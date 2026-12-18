use super::*;
use ae_chain::repository::retention::Reachability;
use std::{
    sync::Condvar,
    thread::{self, JoinHandle},
    time::Duration,
};

#[derive(Debug, Clone)]
pub struct Info {
    pub version: u64,
    pub running: bool,
    pub enabled: bool,
    pub synced: bool,
    pub faulted: bool,
    pub failures: u8,
    pub pages: u64,
    pub observed_revision: u64,
    pub state: State,
    pub last_error: Option<String>,
}
impl Info {
    fn set_enabled(&mut self, enabled: bool) -> bool {
        let prior = self.enabled;
        self.enabled = enabled;
        if enabled && self.faulted {
            self.faulted = false;
            self.failures = 0;
        }
        prior
    }
    fn sync_done(&mut self, sync_in_progress: bool) {
        self.synced |= !sync_in_progress;
    }
    fn failed(&mut self, error: String) {
        self.failures = self.failures.saturating_add(1).min(2);
        self.last_error = Some(error);
        if self.failures == 2 {
            self.enabled = false;
            self.faulted = true;
        }
    }
}
fn schedule_baseline(state: &State, height: u64) -> u64 {
    if state.epoch == 0 { height } else { 0 }
}
/// A raw scan permit is retained through the acknowledged storage-page write.
/// This interface carries no aec_jobs_queues outcome instrumentation.
pub trait ScanPermit: Send {}
impl<T: Send> ScanPermit for T {}
pub trait ScanAdmission: std::fmt::Debug + Send + Sync {
    /// None means this worker's queued admission was ordinarily cancelled.
    fn acquire(&self) -> Result<Option<Box<dyn ScanPermit>>, Error>;
    /// Cancels this worker's wait; it must not close the shared root queue.
    fn cancel(&self);
}
struct Scan {
    admission: Arc<dyn ScanAdmission>,
    permit: Option<Box<dyn ScanPermit>>,
    epoch: Option<u64>,
    scope: Option<Vec<u8>>,
    expected: Option<logical::Work>,
    visited: usize,
}
impl Scan {
    fn clear(&mut self) {
        self.permit = None;
        self.epoch = None;
        self.scope = None;
        self.expected = None;
        self.visited = 0;
    }
    fn acquire(&mut self) -> Result<bool, Error> {
        if self.permit.is_none() {
            self.permit = self.admission.acquire()?;
        }
        Ok(self.permit.is_some())
    }
    fn logical_page(
        &mut self,
        db: &Database,
        work: &logical::Work,
        limits: Limits,
    ) -> Result<bool, Error> {
        if self.epoch != Some(work.epoch)
            || self.scope.as_ref() != Some(&work.key)
            || self.expected.as_ref() != Some(work)
        {
            self.clear();
            self.epoch = Some(work.epoch);
            self.scope = Some(work.key.clone());
        }
        if work.needs_permit() && !self.acquire()? {
            return Ok(false);
        }
        // Snapshot, writer, registration and owner control are all absent while
        // asking. The accepted page rechecks the exact durable cursor afterward.
        let page =
            db.gc_logical_page(work, limits, 100 - self.visited, work.renewal(), || Ok(()))?;
        self.visited = self
            .visited
            .checked_add(page.visited)
            .filter(|n| *n <= 100)
            .ok_or(Error::ResourceLimit)?;
        if page.finished {
            self.clear();
        } else {
            self.expected = page.next;
            if self.visited == 100 {
                // Write acknowledgement owns the old permit. The next pass must
                // acquire a new one, including a zero-visit terminal renewal page.
                self.permit = None;
                self.visited = 0;
            }
        }
        Ok(true)
    }
    fn page(&mut self, db: &Database, observed: &State, limits: Limits) -> Result<bool, Error> {
        if self.epoch != Some(observed.epoch) || self.scope.is_some() {
            self.clear();
        }
        if observed.pending == 0 {
            self.clear();
            db.gc_page(limits, PageKind::Other(observed.epoch), || Ok(()))?;
            return Ok(true);
        }
        self.epoch = Some(observed.epoch);
        // No database view, writer mutex or transaction is retained here.
        if !self.acquire()? {
            return Ok(false);
        }
        let page = db.gc_page(
            Limits {
                rows: limits.rows.min(100 - self.visited),
                ..limits
            },
            PageKind::Scan(observed.epoch),
            || Ok(()),
        )?;
        self.visited = self
            .visited
            .checked_add(page.visited)
            .filter(|n| *n <= 100)
            .ok_or(Error::ResourceLimit)?;
        if page.state.epoch != observed.epoch || !page.state.active() {
            self.clear();
        } else {
            if self.visited == 100 {
                // Native visit_count renews even when the hundredth visit is
                // terminal. Release only after this page's write returned.
                self.permit = None;
                self.visited = 0;
                if !self.acquire()? {
                    return Ok(true);
                }
            }
            if page.state.pending == 0 {
                self.clear();
            }
        }
        Ok(true)
    }
}
struct Control {
    info: Info,
    pending: bool,
    stop: bool,
}
pub(crate) struct Shared {
    reachability: Reachability,
    admission: Option<Arc<dyn ScanAdmission>>,
    control: Mutex<Control>,
    changed: Condvar,
}
impl Shared {
    pub(super) fn regulated(&self) -> bool {
        self.admission.is_some()
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Control> {
        self.control.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn signal(&self, control: &mut Control) {
        control.info.version = control.info.version.wrapping_add(1);
        self.changed.notify_all();
    }
    fn wake(&self) {
        let mut control = self.lock();
        control.pending = true;
        self.changed.notify_all();
    }
}

// One owned worker per database. Dropping the handle joins the thread; dropping
// or disabling a worker never cancels durable collection or resets retention.
pub struct Worker {
    database: std::sync::Weak<Database>,
    shared: Arc<Shared>,
    join: Option<JoinHandle<()>>,
}
// A client identifies this exact worker lifetime without keeping its thread
// alive or silently following a replacement registered on the same database.
#[derive(Clone)]
pub struct Client {
    database: std::sync::Weak<Database>,
    shared: std::sync::Weak<Shared>,
}
impl Client {
    pub fn same_worker(&self, other: &Self) -> bool {
        self.shared.ptr_eq(&other.shared) && self.database.ptr_eq(&other.database)
    }
    pub fn uses_database(&self, db: &Arc<Database>) -> bool {
        self.database.ptr_eq(&Arc::downgrade(db))
    }
    // aec_db_gc caches reachability on init. Runtime scheduling changes
    // do not rewrite this switch until a new worker takes ownership.
    pub fn reachability(&self) -> Option<Reachability> {
        let shared = self.shared.upgrade()?;
        let running = shared.lock().info.running;
        running.then_some(shared.reachability)
    }
    pub fn info(&self) -> Option<Info> {
        self.shared.upgrade().map(|s| s.lock().info.clone())
    }
    pub fn on_sync_done(&self, sync_in_progress: bool) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        let mut control = shared.lock();
        if control.stop || !control.info.running {
            return false;
        }
        control.info.sync_done(sync_in_progress);
        control.pending = true;
        shared.signal(&mut control);
        true
    }
}
impl Worker {
    pub fn client(&self) -> Client {
        Client {
            database: self.database.clone(),
            shared: Arc::downgrade(&self.shared),
        }
    }
    pub fn spawn(db: Arc<Database>, config: Config, limits: Limits) -> Result<Self, Error> {
        Self::spawn_inner(db, config, limits, None)
    }
    pub fn spawn_with_scan_admission(
        db: Arc<Database>,
        config: Config,
        limits: Limits,
        admission: Arc<dyn ScanAdmission>,
    ) -> Result<Self, Error> {
        Self::spawn_inner(db, config, limits, Some(admission))
    }
    fn spawn_inner(
        db: Arc<Database>,
        config: Config,
        limits: Limits,
        admission: Option<Arc<dyn ScanAdmission>>,
    ) -> Result<Self, Error> {
        config.validate()?;
        if limits.rows == 0 || limits.bytes == 0 {
            return Err(Error::ResourceLimit);
        }
        let policy = db.writer.lock().map_err(|_| backend_lock())?;
        db.ensure_policy_recovered()?;
        let view = db.view_locked(&policy)?;
        let state = view.retention()?;
        // The native first startup starts its history interval at the current
        // height when no collection has ever been recorded. Use this for
        // scheduling and client reads without advancing physical retention.
        let baseline = schedule_baseline(
            &state,
            view.status()
                .tip
                .map(|hash| view.require_block(hash).map(|b| b.header().common().height))
                .transpose()?
                .unwrap_or(0),
        );
        let shared = Arc::new(Shared {
            reachability: if config.enabled {
                Reachability::Enabled {
                    initial_height: baseline,
                }
            } else {
                Reachability::Disabled
            },
            admission,
            control: Mutex::new(Control {
                info: Info {
                    version: 0,
                    running: true,
                    enabled: config.enabled,
                    synced: false,
                    faulted: false,
                    failures: 0,
                    pages: 0,
                    observed_revision: view.status().revision,
                    state,
                    last_error: None,
                },
                pending: true,
                stop: false,
            }),
            changed: Condvar::new(),
        });
        drop(view);
        let mut registration = db.gc_worker.lock().map_err(|_| backend_lock())?;
        if registration
            .upgrade()
            .is_some_and(|s| s.lock().info.running)
        {
            return Err(Error::GcActive);
        }
        *registration = Arc::downgrade(&shared);
        drop(registration);
        drop(policy);
        let thread_shared = shared.clone();
        let thread_db = db.clone();
        let join = thread::Builder::new()
            .name("ae-state-gc".into())
            .spawn(move || run(thread_db, thread_shared, config, limits, baseline))
            .map_err(|e| {
                let _policy = db.writer.lock().unwrap_or_else(|e| e.into_inner());
                shared.lock().info.running = false;
                Error::Backend(e.to_string())
            })?;
        Ok(Self {
            database: Arc::downgrade(&db),
            shared,
            join: Some(join),
        })
    }
    pub fn info(&self) -> Info {
        self.shared.lock().info.clone()
    }
    // Serialize with cycle starts: after disabling returns, later commits cannot
    // start collection using an earlier enabled snapshot. Active work drains.
    pub fn set_enabled(&self, enabled: bool) -> bool {
        let Some(db) = self.database.upgrade() else {
            return self.info().enabled;
        };
        let _policy = db.writer.lock().unwrap_or_else(|e| e.into_inner());
        if db.gc_owner_policy(&self.shared).is_none() {
            return self.info().enabled;
        }
        let mut control = self.shared.lock();
        let prior = control.info.set_enabled(enabled);
        control.pending = true;
        self.shared.signal(&mut control);
        prior
    }
    // Call after a chain_sync_done notification, with the synchronization
    // service's current progress. A later syncing episode cannot undo the latch.
    pub fn on_sync_done(&self, sync_in_progress: bool) {
        let mut control = self.shared.lock();
        control.info.sync_done(sync_in_progress);
        control.pending = true;
        self.shared.signal(&mut control);
    }
    // Latest-state notifications are bounded and coalesced. Callers use version
    // to avoid a race between reading info and waiting; no unbounded event queue.
    pub fn wait_for_change(&self, version: u64, timeout: Duration) -> Info {
        let (control, _) = self
            .shared
            .changed
            .wait_timeout_while(self.shared.lock(), timeout, |c| {
                c.info.running && c.info.version == version
            })
            .unwrap_or_else(|e| e.into_inner());
        control.info.clone()
    }
    pub fn shutdown(mut self) -> Result<Info, Error> {
        self.stop()?;
        Ok(self.info())
    }
    pub fn request_shutdown(&self) {
        let db = self.database.upgrade();
        let policy = db
            .as_ref()
            .map(|db| db.writer.lock().unwrap_or_else(|e| e.into_inner()));
        let mut control = self.shared.lock();
        control.stop = true;
        self.shared.changed.notify_all();
        drop(control);
        drop(policy);
        if let Some(admission) = &self.shared.admission {
            admission.cancel();
        }
    }
    fn stop(&mut self) -> Result<(), Error> {
        self.request_shutdown();
        if let Some(join) = self.join.take() {
            join.join()
                .map_err(|_| Error::Backend("GC worker panicked".into()))?;
        }
        Ok(())
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
impl Database {
    // Call only while the chain writer is held. All policy writers use the
    // same writer -> registration -> control ordering; no await occurs here.
    pub(super) fn gc_owner_policy(&self, owner: &Arc<Shared>) -> Option<(bool, bool)> {
        let registered = self
            .gc_worker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()?;
        if !Arc::ptr_eq(&registered, owner) {
            return None;
        }
        let control = registered.lock();
        (!control.stop && control.info.running).then_some((
            control.info.enabled && !control.info.faulted,
            control.info.synced,
        ))
    }
    pub(super) fn gc_admission_enabled(&self, owner: Option<&Arc<Shared>>) -> bool {
        let registered = self
            .gc_worker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade();
        let Some(registered) = registered else {
            return false;
        };
        if owner.is_some_and(|owner| !Arc::ptr_eq(owner, &registered)) {
            return false;
        }
        let control = registered.lock();
        !control.stop && control.info.running && control.info.enabled && !control.info.faulted
    }
    pub(crate) fn wake_gc(&self) {
        // A notification cannot turn an acknowledged durable commit into an
        // error. Poison recovery is safe here: only an optional weak handle is
        // stored under this mutex, never chain or retention state.
        let shared = self
            .gc_worker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade();
        if let Some(shared) = shared {
            shared.wake();
        }
    }
}
struct Running(Arc<Shared>, Arc<Database>);
impl Drop for Running {
    fn drop(&mut self) {
        let _policy = self.1.writer.lock().unwrap_or_else(|e| e.into_inner());
        let mut control = self.0.lock();
        control.info.running = false;
        if thread::panicking() {
            control.info.faulted = true;
            control.info.last_error = Some("GC worker panicked".into());
        }
        self.0.signal(&mut control);
    }
}
fn observe(db: &Database) -> Result<(Status, State), Error> {
    let view = db.view()?;
    Ok((view.status(), view.retention()?))
}
fn run(db: Arc<Database>, shared: Arc<Shared>, config: Config, limits: Limits, baseline: u64) {
    let _running = Running(shared.clone(), db.clone());
    let mut scan = shared.admission.as_ref().map(|admission| Scan {
        admission: admission.clone(),
        permit: None,
        epoch: None,
        scope: None,
        expected: None,
        visited: 0,
    });
    let mut cleanup_turn = true;
    let mut discovery = None;
    let mut start_discovery = true;
    loop {
        let (enabled, faulted) = {
            let mut control = shared
                .changed
                .wait_while(shared.lock(), |c| !c.pending && !c.stop)
                .unwrap_or_else(|e| e.into_inner());
            if control.stop {
                return;
            }
            control.pending = false;
            (control.info.enabled, control.info.faulted)
        };
        let discovery_turn = start_discovery;
        let result = observe(&db).and_then(|(status, state)| {
            {
                let mut control = shared.lock();
                if state.epoch != control.info.state.epoch && !control.info.faulted {
                    control.info.failures = 0;
                }
                control.info.observed_revision = status.revision;
                control.info.state = state.clone();
            }
            if (!state.has_work() || state.phase == Phase::Cancelled || faulted)
                && let Some(scan) = &mut scan
            {
                scan.clear();
            }
            if faulted {
                discovery = None;
                return Ok(false);
            }
            if discovery_turn {
                start_discovery = false;
                if let Some(scan) = &mut scan {
                    scan.clear();
                }
                discovery = db.gc_start_discovery(&shared)?;
                shared.wake();
                // Reload after the acknowledged startup disposition; do not
                // use the preceding state to skip its metadata work.
                return Ok(false);
            }
            if state.phase == Phase::Cancelled
                || discovery
                    .as_ref()
                    .is_some_and(|d: &logical::Discovery<'_>| d.epoch != state.epoch)
            {
                discovery = None;
            }
            if state.has_work() {
                let cleanup = state.scans.as_ref().is_some_and(|s| {
                    s.retiring.is_some() || (state.phase == Phase::Cancelled && s.rows != 0)
                });
                // Metadata retirement never borrows an unfinished scan lease.
                // Offer it at a permit boundary (at most 100 progressing visits)
                // and before the next ask, preserving native renewal counts.
                if cleanup && cleanup_turn && scan.as_ref().is_none_or(|s| s.permit.is_none()) {
                    cleanup_turn = false;
                    return db.gc_cleanup_page(limits, || Ok(())).map(|s| s.is_some());
                }
                cleanup_turn = true;
                if state.scans.as_ref().is_some_and(|s| s.discovery.is_some()) {
                    let Some(snapshot) = &discovery else {
                        start_discovery = true;
                        return Ok(false);
                    };
                    let page = db.gc_discovery_page(snapshot, limits, || Ok(()))?;
                    if page
                        .as_ref()
                        .is_none_or(|s| s.scans.as_ref().is_none_or(|s| s.discovery.is_none()))
                    {
                        discovery = None;
                    }
                    return Ok(page.is_some());
                }
                discovery = None;
                if let Some(work) = db.gc_scan_work()? {
                    if let Some(scan) = &mut scan {
                        return scan.logical_page(&db, &work, limits);
                    }
                    return db
                        .gc_logical_page(&work, limits, 100, work.renewal(), || Ok(()))
                        .map(|_| true);
                }
                if state.active() {
                    if let Some(scan) = &mut scan {
                        return scan.page(&db, &state, limits);
                    }
                    db.gc_step(limits)?;
                    return Ok(true);
                }
                return db.gc_cleanup_page(limits, || Ok(())).map(|s| s.is_some());
            }
            if enabled {
                db.begin_gc_at(
                    config.trees,
                    Some((config, false)),
                    Some(baseline),
                    Some(&shared),
                    limits,
                    || Ok(()),
                )?;
            }
            Ok(false)
        });
        if result.is_err() {
            discovery = None;
            start_discovery = true;
            if let Some(scan) = &mut scan {
                scan.clear();
            }
        }
        let observed = observe(&db);
        // Failure-disable is an admission-policy transition too.
        let policy = db.writer.lock().unwrap_or_else(|e| e.into_inner());
        let mut control = shared.lock();
        if let Ok((status, state)) = &observed {
            control.info.observed_revision = status.revision;
            control.info.state = state.clone();
        }
        match result.and_then(|page| observed.map(|_| page)) {
            Ok(page) => {
                control.info.pages = control.info.pages.saturating_add(u64::from(page));
                // Discovery also runs between failed scheduling attempts. An
                // empty scan queue there says nothing about the next retry.
                if !discovery_turn && !control.info.state.has_work() && !control.info.faulted {
                    control.info.failures = 0;
                    control.info.last_error = None;
                }
                control.pending |= control.info.state.has_work() && !control.info.faulted;
            }
            Err(error) => {
                control.info.failed(format!("{error:?}"));
                if !control.info.faulted {
                    control.pending = true;
                }
            }
        }
        shared.signal(&mut control);
        drop(control);
        drop(policy);
        thread::yield_now();
    }
}

#[cfg(test)]
mod tests;
