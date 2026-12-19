// Owned continuous aesc_chain_watcher subscriptions. Source: aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::watch;
use crate::runtime;
use ae_chain::channel::report;
use ae_chain::channel::schedule;
pub use ae_chain::channel::schedule::Request;
use ae_chain::repository::Status;
use ae_storage::events;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch as signal},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

mod read;
#[cfg(test)]
mod tests;
mod worker;

const CLIENTS: usize = 1024;
const MAILBOX: usize = 32;
const CALLBACK_BYTES: usize = 64 << 20;

// Native exceptions consume an event without completing its callbacks. Keep a
// bounded, explicit range for each affected client rather than reporting that
// the consumed source cursor proves an uninterrupted callback stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interruption {
    pub first_revision: u64,
    pub last_revision: u64,
    pub failures: u64,
    pub channel: [u8; 32],
    pub error: ae_chain::channel::closing::Error,
}
#[derive(Debug, Clone)]
pub struct Progress {
    pub observed: Status,
    pub interruption: Option<Arc<Interruption>>,
}
#[derive(Debug, Clone)]
pub enum Error {
    Interrupted(Arc<Interruption>),
    Unavailable,
    Timeout,
    Completed,
    Capacity,
    AlreadyRegistered,
    UnknownChannel,
    Configuration,
    Binding,
    Request(ae_chain::channel::closing::Error),
    Source(events::Error),
    Runtime(Arc<watch::Error>),
    Data(Arc<read::Error>),
}
impl From<schedule::Error> for Error {
    fn from(error: schedule::Error) -> Self {
        match error {
            schedule::Error::Capacity => Self::Capacity,
            schedule::Error::Configuration => Self::Configuration,
        }
    }
}
impl From<watch::Error> for Error {
    fn from(error: watch::Error) -> Self {
        Self::Runtime(Arc::new(error))
    }
}
pub use ae_chain::channel::report::replay::Notification;
struct Delivery {
    notification: Notification,
    _bytes: OwnedSemaphorePermit,
}
struct Active {
    live: Arc<AtomicBool>,
    wake: Arc<Notify>,
}
#[derive(Clone)]
struct Position {
    source: events::Cursor,
    status: Status,
    interruptions: u64,
}
// A checkpoint belongs to one actual registration. Cloning it keeps neither
// the subscription nor its worker alive. The position is the registration's
// consumed-event fence, not a later database tip. A subsequent interruption
// invalidates its claim that historical pages and live reports form one stream.
#[derive(Clone)]
pub struct Checkpoint {
    position: Position,
    channel: [u8; 32],
    live: std::sync::Weak<AtomicBool>,
    failure: signal::Receiver<Option<Error>>,
    interruptions: signal::Receiver<Option<Arc<Interruption>>>,
}
impl Checkpoint {
    pub fn channel(&self) -> [u8; 32] {
        self.channel
    }
    pub fn revision(&self) -> u64 {
        self.position.status.revision
    }
    pub fn tip(&self) -> ae_types::Hash256 {
        self.position.status.tip.expect("initialized registration")
    }
    pub(super) fn status(&self) -> Status {
        self.position.status
    }
    pub(super) fn check(&self) -> Result<(), Error> {
        if let Some(error) = self.failure.borrow().as_ref() {
            return Err(error.clone());
        }
        if let Some(interruption) = self.interruptions.borrow().as_ref()
            && interruption.failures > self.position.interruptions
        {
            return Err(Error::Interrupted(interruption.clone()));
        }
        if self.failure.has_changed().is_err()
            || !self
                .live
                .upgrade()
                .is_some_and(|live| live.load(Ordering::Acquire))
        {
            return Err(Error::Unavailable);
        }
        Ok(())
    }
    pub(super) fn check_source(&self, source: &events::Reader) -> Result<(), Error> {
        self.check()?;
        if source.at_revision(self.revision()).map_err(Error::Source)? != self.position.source {
            return Err(Error::Binding);
        }
        Ok(())
    }
}
impl Drop for Active {
    fn drop(&mut self) {
        self.live.store(false, Ordering::Release);
        self.wake.notify_one();
    }
}
struct Connection {
    importer: std::sync::Weak<ae_sync::chain::Importer>,
    commands: mpsc::Sender<Command>,
    stop: signal::Sender<bool>,
    task: JoinHandle<()>,
}
pub(crate) struct Hub {
    #[cfg(test)]
    probes: worker::tests::Probes,
    connection: Mutex<Option<Connection>>,
    closed: AtomicBool,
    next: AtomicU64,
    clients: Arc<Semaphore>,
    request_bytes: Arc<Semaphore>,
    wake: Arc<Notify>,
}
impl Default for Hub {
    fn default() -> Self {
        Self {
            #[cfg(test)]
            probes: Default::default(),
            connection: Mutex::new(None),
            closed: AtomicBool::new(false),
            next: AtomicU64::new(1),
            clients: Arc::new(Semaphore::new(CLIENTS)),
            request_bytes: Arc::new(Semaphore::new(16 << 20)),
            wake: Arc::new(Notify::new()),
        }
    }
}
impl Hub {
    fn connect(&self, parent: runtime::Handle) -> Result<mpsc::Sender<Command>, Error> {
        let mut connection = self.connection.lock().unwrap_or_else(|e| e.into_inner());
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Unavailable);
        }
        // A failed source stays failed for that importer generation. Only a
        // new generation may replace a worker, after its actual termination.
        if let Some(previous) = connection.as_ref()
            && previous.task.is_finished()
        {
            let current = parent.importer().ok_or(Error::Unavailable)?;
            if previous
                .importer
                .upgrade()
                .is_some_and(|old| Arc::ptr_eq(&old, &current))
            {
                return Err(Error::Unavailable);
            }
            connection.take();
        }
        if let Some(connection) = connection.as_ref() {
            return Ok(connection.commands.clone());
        }
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::Unavailable)?;
        let importer = Arc::downgrade(&parent.importer().ok_or(Error::Unavailable)?);
        watch::live(&parent, &importer)?;
        let database = parent
            .information
            .channel_watches
            .database
            .upgrade()
            .ok_or(Error::Unavailable)?;
        let source = database.events();
        // Capture both fields from the same source status. Binding that
        // revision afterwards is safe even if another commit arrives: the
        // worker must process it from this exact initial position.
        let status = source.info().status;
        let cursor = source.at_revision(status.revision).map_err(Error::Source)?;
        let (commands, receiver) = mpsc::channel(64);
        let (stop, stopped) = signal::channel(false);
        let worker = worker::Worker::new(
            parent,
            importer.clone(),
            source,
            cursor,
            status,
            self.wake.clone(),
        );
        let task = executor.spawn(worker.run(receiver, stopped));
        *connection = Some(Connection {
            importer,
            commands: commands.clone(),
            stop,
            task,
        });
        Ok(commands)
    }
    pub(crate) fn finished(&self) -> bool {
        // connect checks parent status under this lock; do not recurse into a
        // blocking lock when observing node completion.
        let connection = match self.connection.try_lock() {
            Ok(connection) => connection,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return false,
        };
        connection.as_ref().is_none_or(|c| c.task.is_finished())
    }
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        if let Some(connection) = self
            .connection
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            connection.stop.send_replace(true);
        }
    }
    fn abort(&self) {
        self.close();
        if let Some(connection) = self
            .connection
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            connection.task.abort();
        }
    }
    pub(crate) async fn finish(&self) {
        self.close();
        // Keep the join handle in the hub while awaiting. Owner::drop can still
        // abort it when a caller abandons Running::wait during shutdown.
        loop {
            let finished = self
                .connection
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .is_none_or(|c| c.task.is_finished());
            if finished {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let connection = self
            .connection
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(connection) = connection {
            let _ = connection.task.await;
        }
    }
}
pub(crate) struct Owner(pub Arc<Hub>);
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum Command {
    #[cfg(test)]
    Probe(Box<dyn FnOnce(&mut worker::Worker) + Send>),
    Open {
        id: u64,
        sender: mpsc::Sender<Delivery>,
        failure: signal::Sender<Option<Error>>,
        interruptions: signal::Sender<Option<Arc<Interruption>>>,
        permit: Arc<OwnedSemaphorePermit>,
        reply: oneshot::Sender<()>,
    },
    Register {
        id: u64,
        channel: [u8; 32],
        permit: OwnedSemaphorePermit,
        reply: oneshot::Sender<Result<(Position, Active), Error>>,
        requests: Vec<Request>,
        _input: OwnedSemaphorePermit,
    },
    Request {
        id: u64,
        channel: [u8; 32],
        request: Request,
        _input: OwnedSemaphorePermit,
        reply: oneshot::Sender<Result<u64, Error>>,
    },
    Barrier {
        id: u64,
        reply: oneshot::Sender<Result<Progress, Error>>,
    },
}

pub struct Client {
    id: u64,
    parent: runtime::Handle,
    commands: mpsc::Sender<Command>,
    receiver: mpsc::Receiver<Delivery>,
    failure: signal::Receiver<Option<Error>>,
    interruptions: signal::Receiver<Option<Arc<Interruption>>>,
    registrations: BTreeMap<[u8; 32], Active>,
    wake: Arc<Notify>,
    _permit: Arc<OwnedSemaphorePermit>,
}

// Once accepted, a request belongs to the watcher. Retaining its receipt
// prevents a timed-out caller from reinstalling the same watch on retry.
pub struct RequestTicket(Option<oneshot::Receiver<Result<u64, Error>>>);
impl RequestTicket {
    pub async fn wait(&mut self, deadline: Instant) -> Result<u64, Error> {
        let receive = self.0.as_mut().ok_or(Error::Completed)?;
        let result = timeout_at(deadline, receive)
            .await
            .map_err(|_| Error::Timeout)?;
        self.0 = None;
        result.map_err(|_| Error::Unavailable)?
    }
}
impl Drop for Client {
    fn drop(&mut self) {
        self.receiver.close();
        self.wake.notify_one();
    }
}
impl Client {
    fn check(&self) -> Result<(), Error> {
        if let Some(error) = self.failure.borrow().as_ref() {
            return Err(error.clone());
        }
        if !self.parent.channel_work_ready()
            || self
                .parent
                .information
                .channel_watches
                .hub
                .closed
                .load(Ordering::Acquire)
            || self.failure.has_changed().is_err()
        {
            return Err(Error::Unavailable);
        }
        Ok(())
    }
    // Registration is ordered after the committed-event fence sampled by the
    // worker. It performs no initial audit, as in the native register call.
    pub async fn register(&mut self, channel: [u8; 32], deadline: Instant) -> Result<u64, Error> {
        self.register_requests(channel, vec![Request::Watch], deadline)
            .await
    }
    fn prepare_requests(
        &self,
        requests: Vec<Request>,
    ) -> Result<(Vec<Request>, OwnedSemaphorePermit), Error> {
        if requests.len() > 4096 {
            return Err(Error::Capacity);
        }
        // Allocate explicitly: in-place iterator collection can retain a
        // caller's large spare capacity even when only one request is queued.
        let mut bounded = Vec::with_capacity(requests.len());
        for request in requests {
            bounded.push(request.normalized()?);
        }
        let requests = bounded;
        let bytes = requests
            .iter()
            .try_fold(1024usize, |n, r| n.checked_add(r.credit()))
            .filter(|n| *n <= 16 << 20)
            .ok_or(Error::Capacity)?;
        let input = self
            .parent
            .information
            .channel_watches
            .hub
            .request_bytes
            .clone()
            .try_acquire_many_owned(bytes as u32)
            .map_err(|_| Error::Capacity)?;
        Ok((requests, input))
    }
    pub async fn register_requests(
        &mut self,
        channel: [u8; 32],
        requests: Vec<Request>,
        deadline: Instant,
    ) -> Result<u64, Error> {
        self.register_checkpoint(channel, requests, deadline)
            .await
            .map(|checkpoint| checkpoint.revision())
    }
    pub async fn register_checkpoint(
        &mut self,
        channel: [u8; 32],
        requests: Vec<Request>,
        deadline: Instant,
    ) -> Result<Checkpoint, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        self.check()?;
        if self.registrations.contains_key(&channel) {
            return Err(Error::AlreadyRegistered);
        }
        #[cfg(test)]
        if matches!(requests.as_slice(), [Request::Watch]) {
            self.parent
                .information
                .channel_watches
                .hub
                .probes
                .before_watch(channel)
                .await;
        }
        let (requests, input) = self.prepare_requests(requests)?;
        let permit = self
            .parent
            .information
            .channel_watches
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let (reply, receive) = oneshot::channel();
        timeout_at(
            deadline,
            self.commands.send(Command::Register {
                id: self.id,
                channel,
                permit,
                reply,
                requests,
                _input: input,
            }),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Unavailable)?;
        let (position, active) = timeout_at(deadline, receive)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Unavailable)??;
        let checkpoint = Checkpoint {
            position,
            channel,
            live: Arc::downgrade(&active.live),
            failure: self.failure.clone(),
            interruptions: self.interruptions.clone(),
        };
        self.registrations.insert(channel, active);
        self.check()?;
        Ok(checkpoint)
    }
    pub async fn history_since(
        &self,
        checkpoint: &Checkpoint,
        after: Status,
        reads: ae_chain::repository::point::Limits,
        deadline: Instant,
    ) -> Result<super::history::Cursor, super::history::Error> {
        self.check().map_err(super::history::Error::Watcher)?;
        if !self
            .registrations
            .get(&checkpoint.channel)
            .is_some_and(|active| checkpoint.live.ptr_eq(&Arc::downgrade(&active.live)))
        {
            return Err(super::history::Error::Watcher(Error::Binding));
        }
        super::history::Cursor::between(&self.parent, checkpoint.clone(), after, reads, deadline)
            .await
    }
    // Same mode/hash replaces its pending request. As with a native server
    // call, a replacement accepted by the worker may survive caller timeout.
    pub async fn request(
        &self,
        channel: [u8; 32],
        request: Request,
        deadline: Instant,
    ) -> Result<u64, Error> {
        self.begin_request(channel, request, deadline)
            .await?
            .wait(deadline)
            .await
    }
    pub async fn begin_request(
        &self,
        channel: [u8; 32],
        request: Request,
        deadline: Instant,
    ) -> Result<RequestTicket, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        self.check()?;
        if !self.registrations.contains_key(&channel) {
            return Err(Error::UnknownChannel);
        }
        let (mut requests, input) = self.prepare_requests(vec![request])?;
        let request = requests.pop().expect("one request");
        let (reply, receive) = oneshot::channel();
        timeout_at(
            deadline,
            self.commands.send(Command::Request {
                id: self.id,
                channel,
                request,
                _input: input,
                reply,
            }),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Unavailable)?;
        Ok(RequestTicket(Some(receive)))
    }
    pub async fn barrier(&self, deadline: Instant) -> Result<u64, Error> {
        let progress = self.progress(deadline).await?;
        match progress.interruption {
            Some(interruption) => Err(Error::Interrupted(interruption)),
            None => Ok(progress.observed.revision),
        }
    }
    #[cfg(test)]
    pub(super) fn pending_notifications(&self) -> usize {
        self.receiver.len()
    }
    // Inspect the consumed source position together with any callback gap.
    // This does not acknowledge, clear or repair an earlier interruption.
    pub async fn progress(&self, deadline: Instant) -> Result<Progress, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        self.check()?;
        let (reply, receive) = oneshot::channel();
        timeout_at(
            deadline,
            self.commands.send(Command::Barrier { id: self.id, reply }),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Unavailable)?;
        let progress = timeout_at(deadline, receive)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Unavailable)??;
        self.check()?;
        Ok(progress)
    }
    // Cancellation leaves the next notification queued. Terminal source errors
    // close the stream; recoverable callback interruptions remain visible via
    // progress/barrier and invalidate earlier history checkpoints.
    pub async fn recv(&mut self, deadline: Instant) -> Result<Notification, Error> {
        self.check()?;
        tokio::select! {
            biased;
            _ = self.failure.changed() => { self.check()?; Err(Error::Unavailable) }
            item = timeout_at(deadline, self.receiver.recv()) => {
                let item = item.map_err(|_| Error::Timeout)?.ok_or(Error::Unavailable)?;
                self.check()?;
                Ok(item.notification)
            }
        }
    }
}
impl runtime::Handle {
    pub async fn watch_channels(&self, deadline: Instant) -> Result<Client, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let parent = self.clone().without_http();
        let hub = parent.information.channel_watches.hub.clone();
        let permit = Arc::new(
            hub.clients
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Capacity)?,
        );
        let id = hub
            .next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::Capacity)?;
        let commands = hub.connect(parent.clone())?;
        let (sender, receiver) = mpsc::channel(MAILBOX);
        let (failure, updates) = signal::channel(None);
        let (interruptions, interrupted) = signal::channel(None);
        let (reply, receive) = oneshot::channel();
        let client = Client {
            id,
            parent,
            commands: commands.clone(),
            receiver,
            failure: updates,
            interruptions: interrupted,
            registrations: BTreeMap::new(),
            wake: hub.wake.clone(),
            _permit: permit.clone(),
        };
        timeout_at(
            deadline,
            commands.send(Command::Open {
                id,
                sender,
                failure,
                interruptions,
                permit,
                reply,
            }),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Unavailable)?;
        timeout_at(deadline, receive)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Unavailable)?;
        client.check()?;
        Ok(client)
    }
}
