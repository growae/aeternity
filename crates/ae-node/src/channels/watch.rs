// Transaction-depth subscriptions bound to the launched node's real database.
use crate::runtime;
use ae_chain::{
    channel::confirmation::{self, Observation, Progress},
    repository::{self as repo, point},
};
use ae_storage::{Database, events};
use ae_sync::chain;
use ae_types::{Hash256, Unsigned};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep_until, timeout_at},
};

const MAXIMUM_WATCHES: usize = 1024;
pub(crate) struct Bound {
    pub(super) database: Weak<Database>,
    pub(super) identity: repo::Identity,
    pub(super) slots: Arc<Semaphore>,
    pub(crate) hub: Arc<super::watcher::Hub>,
}
impl Bound {
    pub fn capture(prepared: &runtime::Prepared) -> Self {
        let chain = prepared.configured().chain();
        Self {
            database: Arc::downgrade(chain.database()),
            identity: chain.identity().clone(),
            slots: Arc::new(Semaphore::new(MAXIMUM_WATCHES)),
            hub: Arc::new(super::watcher::Hub::default()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tag {
    Funding,
    Deposit,
    Withdraw,
}
#[derive(Debug, Clone)]
pub struct Request {
    pub channel: [u8; 32],
    pub transaction: Hash256,
    pub minimum_depth: Unsigned,
    pub tag: Tag,
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub poll: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            reads: point::Limits {
                read_bytes: 1 << 20,
                reads: 32,
                ..Default::default()
            },
            poll: Duration::from_millis(50),
        }
    }
}
#[derive(Debug)]
pub enum Error {
    Configuration,
    Capacity,
    Unavailable,
    Timeout,
    Completed,
    Storage(repo::Error),
    Repository(repo::Error),
    Importer(chain::Error),
    Source(events::Failure),
}
#[derive(Debug, Clone)]
pub struct Confirmed {
    pub request: Request,
    pub observation: Observation,
    pub depth: Unsigned,
}
struct Sample {
    observation: Observation,
    cursor: events::Cursor,
}

// No detached task or per-watch thread. The owning FSM polls this registration;
// idle waits use timers, and short snapshot reads use the node's bounded executor.
// The permit is cloned into in-flight reads, so cancellation cannot evade limits.
pub struct Registration {
    parent: runtime::Handle,
    importer: Weak<chain::Importer>,
    source: events::Reader,
    sample: Sample,
    request: Request,
    limits: Limits,
    lease: Option<Arc<OwnedSemaphorePermit>>,
    completed: bool,
}
pub(super) fn live(
    parent: &runtime::Handle,
    expected: &Weak<chain::Importer>,
) -> Result<Arc<chain::Importer>, Error> {
    if !parent.channel_work_ready() {
        return Err(Error::Unavailable);
    }
    let importer = expected.upgrade().ok_or(Error::Unavailable)?;
    if parent
        .importer()
        .is_none_or(|current| !Arc::ptr_eq(&current, &importer))
    {
        return Err(Error::Unavailable);
    }
    Ok(importer)
}
async fn sample(
    parent: &runtime::Handle,
    expected: &Weak<chain::Importer>,
    request: &Request,
    limits: Limits,
    lease: &Arc<OwnedSemaphorePermit>,
    deadline: Instant,
) -> Result<Sample, Error> {
    let importer = live(parent, expected)?;
    let bound = parent.information.channel_watches.clone();
    let database = bound.database.upgrade().ok_or(Error::Unavailable)?;
    let lease = lease.clone();
    let transaction = request.transaction;
    let pending = importer
        .service_work(limits.reads.read_bytes)
        .map_err(Error::Importer)?
        .submit(move || {
            let _lease = lease;
            let (view, cursor) = database.event_snapshot().map_err(Error::Storage)?;
            if view.identity() != &bound.identity {
                return Err(Error::Unavailable);
            }
            let observation = confirmation::observe(&view, transaction, limits.reads)
                .map_err(Error::Repository)?;
            Ok(Sample {
                observation,
                cursor,
            })
        })
        .map_err(Error::Importer)?;
    let sample = timeout_at(deadline, pending.wait())
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(Error::Importer)??;
    live(parent, expected)?;
    Ok(sample)
}
impl runtime::Handle {
    pub fn channel_watch_count(&self) -> usize {
        MAXIMUM_WATCHES - self.information.channel_watches.slots.available_permits()
    }
    pub async fn watch_channel_transaction(
        &self,
        request: Request,
        limits: Limits,
        deadline: Instant,
    ) -> Result<Registration, Error> {
        if limits.poll.is_zero()
            || limits.poll > Duration::from_secs(1)
            || limits.reads.read_bytes == 0
            || limits.reads.read_bytes > 64 << 20
            || request.minimum_depth.as_bytes().len() > 4096
        {
            return Err(Error::Configuration);
        }
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        // The watcher follows chain lifecycle, independently of HTTP listener
        // replacement or shutdown. Keep all core readiness checks intact.
        let parent = self.clone().without_http();
        let importer = Arc::downgrade(&parent.importer().ok_or(Error::Unavailable)?);
        live(&parent, &importer)?;
        let bound = &parent.information.channel_watches;
        let lease = Arc::new(
            bound
                .slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Capacity)?,
        );
        let source = bound.database.upgrade().ok_or(Error::Unavailable)?.events();
        let sample = sample(&parent, &importer, &request, limits, &lease, deadline).await?;
        Ok(Registration {
            parent,
            importer,
            source,
            sample,
            request,
            limits,
            lease: Some(lease),
            completed: false,
        })
    }
}
impl Registration {
    pub fn request(&self) -> &Request {
        &self.request
    }
    pub fn observation(&self) -> &Observation {
        &self.sample.observation
    }
    pub async fn wait(&mut self, deadline: Instant) -> Result<Confirmed, Error> {
        if self.completed {
            return Err(Error::Completed);
        }
        loop {
            live(&self.parent, &self.importer)?;
            if deadline <= Instant::now() {
                return Err(Error::Timeout);
            }
            let info = self.source.info();
            if let Some(failure) = info.failure {
                return Err(Error::Source(failure));
            }
            if info.closed {
                return Err(Error::Unavailable);
            }
            // Like the native one-shot callback, confirmation belongs to the
            // snapshot where depth was observed; a later fork cannot retract
            // it. Core retirement and source failures still fence delivery.
            if let Progress::Confirmed { depth } = self
                .sample
                .observation
                .progress(&self.request.minimum_depth)
            {
                self.completed = true;
                self.lease = None;
                return Ok(Confirmed {
                    request: self.request.clone(),
                    observation: self.sample.observation.clone(),
                    depth,
                });
            }
            if info.status.revision != self.sample.cursor.revision() {
                // Reconcile from a new atomic snapshot even if the retained
                // event feed has a gap. Do not infer depth from stale locations.
                self.sample = sample(
                    &self.parent,
                    &self.importer,
                    &self.request,
                    self.limits,
                    self.lease.as_ref().expect("active registration"),
                    deadline,
                )
                .await?;
                continue;
            }
            sleep_until((Instant::now() + self.limits.poll).min(deadline)).await;
        }
    }
}
