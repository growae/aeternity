// Node-owned aesc_state_cache lifecycle. The storage worker survives importer
// retirement so accepted RAM state can still be persisted during shutdown.
use super::watch;
use crate::runtime;
use ae_chain::repository;
use ae_channels::cache as core;
use ae_execution::channels::state::State;
use ae_storage::channel_cache::Writer;
pub use core::{Fetched, Id, Options, Token};
use std::{
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::JoinHandle,
    time::Duration,
};
use tokio::{
    sync::{Semaphore, oneshot},
    time::{Instant, timeout_at},
};
mod recovery;
mod worker;
pub use recovery::{Failure, Recovery};

const JOBS: usize = 64;
const BYTES: usize = 64 << 20;
const STATE_JOB: u32 = 12 << 20;
const OWNERS: usize = 128;
#[cfg(test)]
pub(crate) async fn fault(parent: &runtime::Handle) {
    let result = call::<()>(
        parent,
        Instant::now() + Duration::from_secs(15),
        1024,
        |_| panic!("isolated cache worker fault"),
    )
    .await;
    assert!(matches!(result, Err(Error::Closed)));
}
type Stored = core::Cache<Writer>;
type CoreError = core::Error<repository::Error>;
type Task = Box<dyn FnOnce(Result<&mut worker::Worker, Error>) + Send>;

#[derive(Debug)]
pub enum Error {
    WorkerPanic,
    Closed,
    Timeout,
    Capacity,
    AlreadyOwned,
    StateChanged,
    Node(watch::Error),
    Storage(ae_storage::channel_cache::Failure),
    Watcher(super::watcher::Error),
    Cache(Box<CoreError>),
    Failed(Failure),
}
impl From<CoreError> for Error {
    fn from(e: CoreError) -> Self {
        Self::Cache(Box::new(e))
    }
}
#[derive(Debug)]
pub struct Status {
    pub state: core::Status,
    pub close_watch_registered: bool,
    pub close_watch_pending: bool,
    pub last_failure: Option<Arc<Error>>,
}
struct Connection {
    sender: mpsc::SyncSender<Task>,
    thread: JoinHandle<Result<(), Failure>>,
}
pub(crate) struct Hub {
    connection: Mutex<Option<Connection>>,
    failure: Mutex<Option<Failure>>,
    closed: Arc<AtomicBool>,
    jobs: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    owners: Arc<Semaphore>,
}
impl Default for Hub {
    fn default() -> Self {
        Self {
            connection: Mutex::new(None),
            failure: Mutex::new(None),
            closed: Arc::new(AtomicBool::new(false)),
            jobs: Arc::new(Semaphore::new(JOBS)),
            bytes: Arc::new(Semaphore::new(BYTES)),
            owners: Arc::new(Semaphore::new(OWNERS)),
        }
    }
}
impl Hub {
    fn connect(&self, parent: runtime::Handle) -> Result<mpsc::SyncSender<Task>, Error> {
        let mut connection = self.connection.lock().unwrap_or_else(|e| e.into_inner());
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if connection.as_ref().is_some_and(|c| c.thread.is_finished()) {
            let result = connection
                .take()
                .expect("finished worker")
                .thread
                .join()
                .unwrap_or_else(|_| Err(Failure::without_recovery(Error::Closed)));
            if let Err(failure) = result {
                *self.failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(failure);
            }
        }
        if let Some(failure) = self
            .failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            return Err(Error::Failed(failure));
        }
        if let Some(c) = connection.as_ref() {
            return Ok(c.sender.clone());
        }
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::Closed)?;
        let importer = Arc::downgrade(&parent.importer().ok_or(Error::Closed)?);
        watch::live(&parent, &importer).map_err(Error::Node)?;
        let database = parent
            .information
            .channel_watches
            .database
            .upgrade()
            .ok_or(Error::Closed)?;
        let (sender, receiver) = mpsc::sync_channel(JOBS);
        let closed = self.closed.clone();
        let thread = std::thread::Builder::new()
            .name("ae-channel-cache".into())
            .spawn(move || worker::run(parent, importer, database, executor, closed, receiver))
            .map_err(|_| Error::Closed)?;
        *connection = Some(Connection {
            sender: sender.clone(),
            thread,
        });
        Ok(sender)
    }
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    pub(crate) fn finished(&self) -> bool {
        // connect checks parent status while holding this lock. Status must
        // remain nonblocking and conservatively report an unfinished worker.
        let connection = match self.connection.try_lock() {
            Ok(connection) => connection,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return false,
        };
        connection.as_ref().is_none_or(|c| c.thread.is_finished())
    }
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.jobs.close();
        self.bytes.close();
        self.owners.close();
    }
    pub(crate) async fn finish(&self) -> Result<(), Failure> {
        self.close();
        loop {
            let finished = self
                .connection
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .is_none_or(|c| c.thread.is_finished());
            if finished {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Keep ownership in the hub until the thread actually terminates.
        if let Some(c) = self
            .connection
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            && let Err(failure) = c
                .thread
                .join()
                .unwrap_or_else(|_| Err(Failure::without_recovery(Error::Closed)))
        {
            *self.failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(failure);
        }
        self.failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .map_or(Ok(()), Err)
    }
}
pub(crate) struct Owner(pub Arc<Hub>);
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.close();
    }
}

struct Active {
    live: AtomicBool,
    _permit: tokio::sync::OwnedSemaphorePermit,
}
pub struct Lease {
    parent: runtime::Handle,
    importer: Weak<ae_sync::chain::Importer>,
    id: Id,
    active: Arc<Active>,
}
// Observers fence report delivery without retaining an FSM ownership permit.
pub(super) struct Observer {
    parent: runtime::Handle,
    importer: Weak<ae_sync::chain::Importer>,
    active: Weak<Active>,
}
impl Observer {
    pub fn check(&self) -> Result<(), Error> {
        let active = self.active.upgrade().ok_or(Error::Closed)?;
        if !active.live.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        Ok(())
    }
    pub fn matches(&self, owner: &Lease) -> bool {
        Weak::ptr_eq(&self.active, &Arc::downgrade(&owner.active))
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.active.live.store(false, Ordering::Release);
    }
}
struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

async fn call<T: Send + 'static>(
    parent: &runtime::Handle,
    deadline: Instant,
    bytes: u32,
    operation: impl FnOnce(&mut worker::Worker) -> Result<T, Error> + Send + 'static,
) -> Result<T, Error> {
    if deadline <= Instant::now() {
        return Err(Error::Timeout);
    }
    let hub = &parent.information.channel_cache;
    let job = timeout_at(deadline, hub.jobs.clone().acquire_owned())
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Closed)?;
    let memory = timeout_at(deadline, hub.bytes.clone().acquire_many_owned(bytes))
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Closed)?;
    let sender = hub.connect(parent.clone().without_http())?;
    let (send, receive) = oneshot::channel();
    let cancel = Cancel(Arc::new(AtomicBool::new(false)));
    let canceled = cancel.0.clone();
    sender
        .try_send(Box::new(move |worker| {
            let _permits = (job, memory);
            if canceled.load(Ordering::Acquire) || send.is_closed() {
                return;
            }
            let result = if Instant::now() >= deadline {
                Err(Error::Timeout)
            } else {
                worker.and_then(operation)
            };
            let _ = send.send(result);
        }))
        .map_err(|e| match e {
            mpsc::TrySendError::Full(_) => Error::Capacity,
            _ => Error::Closed,
        })?;
    // A mutation already executing may finish after timeout. Lease admission is
    // guarded by Drop, so an undelivered owner is subsequently persisted.
    timeout_at(deadline, receive)
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Closed)?
}
pub(super) fn bounded_options(options: &Options) -> Result<(), Error> {
    let limits = core::Limits::default();
    if options.len() > limits.option_entries {
        return Err(Error::Capacity);
    }
    let bytes = options.iter().try_fold(0usize, |n, (k, v)| {
        n.checked_add(k.len())?
            .checked_add(v.len())?
            .checked_add(32)
    });
    if bytes.is_none_or(|n| n > limits.option_bytes) {
        return Err(Error::Capacity);
    }
    Ok(())
}
impl runtime::Handle {
    fn channel_cache_lease(&self, id: Id) -> Result<Lease, Error> {
        let parent = self.clone().without_http();
        let importer = Arc::downgrade(&parent.importer().ok_or(Error::Closed)?);
        watch::live(&parent, &importer).map_err(Error::Node)?;
        let permit = parent
            .information
            .channel_cache
            .owners
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        Ok(Lease {
            parent,
            importer,
            id,
            active: Arc::new(Active {
                live: AtomicBool::new(true),
                _permit: permit,
            }),
        })
    }
    pub async fn cache_channel(
        &self,
        id: Id,
        state: Arc<State>,
        options: Options,
        token: Token,
        deadline: Instant,
    ) -> Result<Lease, Error> {
        bounded_options(&options)?;
        let lease = self.channel_cache_lease(id)?;
        let active = lease.active.clone();
        call(&lease.parent, deadline, STATE_JOB, move |w| {
            w.admit(id)?;
            let monitor = w.cache.insert(id, state, options, token)?;
            w.owners.insert(id, worker::Registered { monitor, active });
            Ok(())
        })
        .await?;
        lease.check()?;
        Ok(lease)
    }
    pub async fn restore_channel(
        &self,
        id: Id,
        token: Token,
        deadline: Instant,
    ) -> Result<(Lease, Fetched), Error> {
        let lease = self.channel_cache_lease(id)?;
        let active = lease.active.clone();
        let fetched = call(&lease.parent, deadline, STATE_JOB, move |w| {
            w.admit(id)?;
            let restored = w.cache.reestablish(id, token)?;
            w.owners.insert(
                id,
                worker::Registered {
                    monitor: restored.monitor,
                    active,
                },
            );
            w.effect(restored.effect);
            Ok(Fetched {
                state: restored.state,
                options: restored.options,
            })
        })
        .await?;
        lease.check()?;
        Ok((lease, fetched))
    }
    pub async fn channel_cache_status(
        &self,
        channel: [u8; 32],
        deadline: Instant,
    ) -> Result<Status, Error> {
        call(self, deadline, 64 << 10, move |w| w.status(channel)).await
    }
    pub async fn delete_channel_cache(
        &self,
        channel: [u8; 32],
        deadline: Instant,
    ) -> Result<(), Error> {
        call(self, deadline, 64 << 10, move |w| w.delete(channel)).await
    }
}
impl Lease {
    pub(super) fn belongs_to(&self, parent: &runtime::Handle) -> bool {
        match (self.importer.upgrade(), parent.importer()) {
            (Some(a), Some(b)) => Arc::ptr_eq(&a, &b),
            _ => false,
        }
    }
    pub(super) fn observe(&self) -> Observer {
        Observer {
            parent: self.parent.clone(),
            importer: self.importer.clone(),
            active: Arc::downgrade(&self.active),
        }
    }
    pub fn id(&self) -> Id {
        self.id
    }
    fn check(&self) -> Result<(), Error> {
        if !self.active.live.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        Ok(())
    }
    async fn operation<T: Send + 'static>(
        &self,
        bytes: u32,
        deadline: Instant,
        f: impl FnOnce(&mut Stored, Id) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        self.check()?;
        let id = self.id;
        let active = self.active.clone();
        let result = call(&self.parent, deadline, bytes, move |w| {
            if !active.live.load(Ordering::Acquire)
                || w.owners
                    .get(&id)
                    .is_none_or(|o| !Arc::ptr_eq(&o.active, &active))
            {
                return Err(Error::Closed);
            }
            f(&mut w.cache, id)
        })
        .await?;
        self.check()?;
        Ok(result)
    }
    pub async fn fetch(&self, deadline: Instant) -> Result<Fetched, Error> {
        self.operation(64 << 10, deadline, |cache, id| {
            cache.fetch(id).ok_or(Error::Closed)
        })
        .await
    }
    pub async fn update(
        &self,
        state: Arc<State>,
        dynamic: Options,
        deadline: Instant,
    ) -> Result<(), Error> {
        bounded_options(&dynamic)?;
        self.operation(STATE_JOB, deadline, move |cache, id| {
            if cache.update(id, state, dynamic)? {
                Ok(())
            } else {
                Err(Error::Closed)
            }
        })
        .await
    }
    pub(super) async fn replace_state_if_current(
        &self,
        previous: Arc<State>,
        next: Arc<State>,
        dynamic: Options,
        deadline: Instant,
    ) -> Result<(), Error> {
        bounded_options(&dynamic)?;
        self.operation(STATE_JOB, deadline, move |cache, id| {
            let current = cache.fetch(id).ok_or(Error::Closed)?;
            if Arc::ptr_eq(&current.state, &next) {
                return Ok(());
            }
            if !Arc::ptr_eq(&current.state, &previous) {
                return Err(Error::StateChanged);
            }
            if cache.update(id, next, dynamic)? {
                Ok(())
            } else {
                Err(Error::Closed)
            }
        })
        .await
    }
    pub async fn authenticate(&self, token: Token, deadline: Instant) -> Result<bool, Error> {
        self.operation(1, deadline, move |cache, id| {
            Ok(cache.authenticate(id, &token))
        })
        .await
    }
    pub async fn update_options_if_current(
        &self,
        state: Arc<State>,
        dynamic: Options,
        deadline: Instant,
    ) -> Result<(), Error> {
        bounded_options(&dynamic)?;
        self.operation(STATE_JOB, deadline, move |cache, id| {
            let current = cache.fetch(id).ok_or(Error::Closed)?;
            if !Arc::ptr_eq(&current.state, &state) {
                return Err(Error::StateChanged);
            }
            cache.update(id, state, dynamic)?;
            Ok(())
        })
        .await
    }
    // The enclosing client-report flow must deliver the new FSM token first.
    pub async fn change_token(&self, token: Token, deadline: Instant) -> Result<(), Error> {
        self.operation(1, deadline, move |cache, id| {
            Ok(cache.change_token(id, token)?)
        })
        .await
    }
}
