use super::{
    Error as NoiseError, Transport,
    connection::{Connection, Frame},
};
use crate::codec::{self, Limits, Message};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};
use zeroize::Zeroizing;

mod closing;
mod driver;
pub use closing::{Closing, LogicalExit};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Closed,
    Requested,
    Aborted,
    Capacity,
    Timeout,
    CallTimeout,
    Cancelled,
    PeerClosed,
    Io(std::io::ErrorKind),
    Noise(NoiseError),
    Codec(codec::Error),
}
impl From<NoiseError> for Error {
    fn from(e: NoiseError) -> Self {
        Self::Noise(e)
    }
}
impl From<codec::Error> for Error {
    fn from(e: codec::Error) -> Self {
        Self::Codec(e)
    }
}

#[derive(Debug, Clone)]
pub struct Generation(Arc<()>);
impl PartialEq for Generation {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Generation {}

#[derive(Clone)]
pub struct Budget {
    incoming: Arc<Semaphore>,
    outgoing: Arc<Semaphore>,
    incoming_size: usize,
    outgoing_size: usize,
}
impl Budget {
    pub fn new(incoming: usize, outgoing: usize) -> Result<Self, Error> {
        let max = Semaphore::MAX_PERMITS.min(u32::MAX as usize);
        if incoming == 0 || outgoing == 0 || incoming > max || outgoing > max {
            return Err(Error::Configuration);
        }
        Ok(Self {
            incoming: Arc::new(Semaphore::new(incoming)),
            outgoing: Arc::new(Semaphore::new(outgoing)),
            incoming_size: incoming,
            outgoing_size: outgoing,
        })
    }
    #[cfg(feature = "test-support")]
    pub fn hold_all_but_one_outgoing_credit(&self) -> OwnedSemaphorePermit {
        self.outgoing
            .clone()
            .try_acquire_many_owned((self.outgoing_size - 1) as u32)
            .expect("uncontended test budget")
    }
    pub fn available(&self) -> (usize, usize) {
        (
            self.incoming.available_permits(),
            self.outgoing.available_permits(),
        )
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub queued_messages: usize,
    pub incoming_messages: usize,
    pub frame_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            queued_messages: 64,
            incoming_messages: 64,
            frame_timeout: Duration::from_secs(30),
        }
    }
}
impl Config {
    pub(crate) fn validate(self) -> Result<(), Error> {
        if !(1..=65_536).contains(&self.queued_messages)
            || !(1..=65_536).contains(&self.incoming_messages)
            || self.frame_timeout.is_zero()
            || Instant::now().checked_add(self.frame_timeout).is_none()
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
}

pub struct Received {
    frame: Frame,
    generation: Generation,
    _credits: OwnedSemaphorePermit,
}
impl Received {
    pub fn bytes(&self) -> &[u8] {
        self.frame.bytes()
    }
    pub fn message(&self) -> Result<Message<'_>, codec::Error> {
        self.frame.message()
    }
    pub fn generation(&self) -> &Generation {
        &self.generation
    }
}

#[derive(Clone, Copy)]
enum CloseKind {
    Requested,
    OwnerExited,
}

#[derive(Clone, Copy)]
enum Stop {
    Running,
    Drain {
        deadline: Instant,
        started: Instant,
        kind: CloseKind,
    },
    Abort,
}

struct Shared {
    live: AtomicBool,
    handshake_hash: [u8; 64],
    generation: Generation,
    stop: watch::Sender<Stop>,
    terminal: watch::Sender<Option<Error>>,
    logical: watch::Sender<Option<LogicalExit>>,
    diagnostics: Option<Arc<dyn crate::diagnostics::Output>>,
    cancellation: Arc<Notify>,
}
struct Command {
    bytes: Result<Zeroizing<Vec<u8>>, codec::Error>,
    deadline: Instant,
    reply: Option<oneshot::Sender<Result<(), Error>>>,
    _credits: OwnedSemaphorePermit,
}

pub struct Ticket(oneshot::Receiver<Result<(), Error>>, Option<Arc<Notify>>);
impl Ticket {
    pub async fn wait(mut self) -> Result<(), Error> {
        let result = (&mut self.0).await.unwrap_or(Err(Error::Closed));
        self.1 = None;
        result
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        if let Some(cancellation) = &self.1
            && matches!(self.0.try_recv(), Err(oneshot::error::TryRecvError::Empty))
        {
            // Close before notifying: another runtime worker must observe the
            // cancelled sender when it wakes, not race with receiver Drop.
            self.0.close();
            cancellation.notify_one();
        }
    }
}

#[derive(Clone)]
pub struct Sender {
    shared: Arc<Shared>,
    queue: mpsc::Sender<Command>,
    budget: Budget,
    limits: Limits,
}
impl Sender {
    pub fn generation(&self) -> &Generation {
        &self.shared.generation
    }
    pub fn is_running(&self) -> bool {
        self.shared.live.load(Ordering::Acquire)
    }
    pub fn try_send(&self, message: &Message<'_>, deadline: Instant) -> Result<Ticket, Error> {
        let (reply, receiver) = oneshot::channel();
        self.enqueue(message, deadline, Some(reply))?;
        Ok(Ticket(receiver, Some(self.shared.cancellation.clone())))
    }
    /// Await temporary queue and outgoing byte pressure within the caller's
    /// deadline. An impossible frame fails immediately. Cancelling before
    /// admission releases all reservations without publishing the message.
    pub async fn send_when_ready(
        &self,
        message: &Message<'_>,
        deadline: Instant,
    ) -> Result<Ticket, Error> {
        match self.try_send(message, deadline) {
            Err(Error::Capacity) => (),
            result => return result,
        }
        let (reply, receiver) = oneshot::channel();
        self.enqueue_after_pressure(message, deadline, Some(reply))
            .await?;
        Ok(Ticket(receiver, Some(self.shared.cancellation.clone())))
    }
    // Wait for admission only. Once posted, the driver owns the write,
    // even if the client stops observing its command receipt.
    pub async fn post_when_ready(
        &self,
        message: &Message<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        match self.post(message, deadline) {
            Err(Error::Capacity) => self.enqueue_after_pressure(message, deadline, None).await,
            result => result,
        }
    }
    async fn enqueue_after_pressure(
        &self,
        message: &Message<'_>,
        deadline: Instant,
        reply: Option<oneshot::Sender<Result<(), Error>>>,
    ) -> Result<(), Error> {
        let cost = outgoing_cost(message.encoded_len(self.limits)?);
        if cost > self.budget.outgoing_size {
            return Err(Error::Capacity);
        }
        let mut stop = self.shared.stop.subscribe();
        if !self.is_running() {
            return Err(Error::Closed);
        }
        let reserve = async {
            let slot = self.queue.reserve().await.map_err(|_| Error::Closed)?;
            let credits = self
                .budget
                .outgoing
                .clone()
                .acquire_many_owned(cost as u32)
                .await
                .map_err(|_| Error::Closed)?;
            Ok::<_, Error>((slot, credits))
        };
        // The queue may close while this owner is blocked on shared credit.
        // Release its slot promptly even if a different channel stays busy.
        let (slot, credits) = tokio::select! {
            biased;
            _ = stop.changed() => return Err(Error::Closed),
            _ = self.queue.closed() => return Err(Error::Closed),
            _ = tokio::time::sleep_until(deadline) => return Err(Error::Timeout),
            reserved = reserve => reserved?,
        };
        self.publish(message, deadline, reply, slot, credits)
    }
    // Fire-and-forget posting is explicit; dropping a Ticket instead cancels it.
    pub fn post(&self, message: &Message<'_>, deadline: Instant) -> Result<(), Error> {
        self.enqueue(message, deadline, None)
    }
    // A native logical cast can be accepted before its encoder fails. Queue
    // that failure behind earlier sends; it must not bypass their writes or
    // manufacture a successful transport receipt.
    pub fn post_encoding_failure(
        &self,
        error: codec::Error,
        deadline: Instant,
    ) -> Result<(), Error> {
        if !self.is_running() {
            return Err(Error::Closed);
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let slot = self.queue.try_reserve().map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Error::Capacity,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
        let credits = self
            .budget
            .outgoing
            .clone()
            .try_acquire_many_owned(outgoing_cost(0) as u32)
            .map_err(|_| Error::Capacity)?;
        if !self.is_running() {
            return Err(Error::Closed);
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        slot.send(Command {
            bytes: Err(error),
            deadline,
            reply: None,
            _credits: credits,
        });
        Ok(())
    }
    fn enqueue(
        &self,
        message: &Message<'_>,
        deadline: Instant,
        reply: Option<oneshot::Sender<Result<(), Error>>>,
    ) -> Result<(), Error> {
        if !self.is_running() {
            return Err(Error::Closed);
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let slot = self.queue.try_reserve().map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Error::Capacity,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
        let n = message.encoded_len(self.limits)?;
        let cost = outgoing_cost(n);
        if cost > self.budget.outgoing_size {
            return Err(Error::Capacity);
        }
        let credits = self
            .budget
            .outgoing
            .clone()
            .try_acquire_many_owned(cost as u32)
            .map_err(|_| Error::Capacity)?;
        self.publish(message, deadline, reply, slot, credits)
    }
    fn publish(
        &self,
        message: &Message<'_>,
        deadline: Instant,
        reply: Option<oneshot::Sender<Result<(), Error>>>,
        slot: mpsc::Permit<'_, Command>,
        credits: OwnedSemaphorePermit,
    ) -> Result<(), Error> {
        let bytes = Zeroizing::new(message.encode(self.limits)?);
        if !self.is_running() {
            return Err(Error::Closed);
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        crate::diagnostics::record(
            &self.shared.diagnostics,
            crate::diagnostics::Direction::Outgoing,
            message,
        );
        slot.send(Command {
            bytes: Ok(bytes),
            deadline,
            reply,
            _credits: credits,
        });
        Ok(())
    }
}

pub struct Session {
    sender: Sender,
    events: mpsc::Receiver<Received>,
    status: watch::Receiver<Option<Error>>,
    task: Option<JoinHandle<Error>>,
    cleanup: Option<watch::Receiver<bool>>,
}
impl Session {
    pub fn spawn(connection: Connection, budget: Budget, config: Config) -> Result<Self, Error> {
        Self::spawn_retained(connection, budget, config, None)
    }
    pub(crate) fn spawn_retained(
        mut connection: Connection,
        budget: Budget,
        config: Config,
        retained: Option<Box<dyn Send>>,
    ) -> Result<Self, Error> {
        config.validate()?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Configuration)?;
        let diagnostics = connection.diagnostics.take();
        let watermarks = connection.watermarks;
        let (socket, crypto, limits) = connection.into_parts()?;
        let cleanup = socket.completion();
        let (queue, commands) = mpsc::channel(config.queued_messages);
        let (publish, events) = mpsc::channel(config.incoming_messages);
        let (stop, stopping) = watch::channel(Stop::Running);
        let (terminal, status) = watch::channel(None);
        let (logical, _) = watch::channel(None);
        let shared = Arc::new(Shared {
            live: AtomicBool::new(true),
            handshake_hash: *crypto.handshake_hash(),
            generation: Generation(Arc::new(())),
            stop,
            terminal,
            logical,
            diagnostics,
            cancellation: Arc::new(Notify::new()),
        });
        let sender = Sender {
            shared: shared.clone(),
            queue,
            budget: budget.clone(),
            limits,
        };
        let driver = driver::Driver::new(
            socket, crypto, commands, publish, stopping, shared, budget, config, limits, retained,
            watermarks,
        );
        let task = runtime.spawn(driver.run());
        Ok(Self {
            sender,
            events,
            status,
            task: Some(task),
            cleanup,
        })
    }
    pub fn sender(&self) -> Sender {
        self.sender.clone()
    }
    pub fn handshake_hash(&self) -> &[u8; 64] {
        &self.sender.shared.handshake_hash
    }
    pub fn generation(&self) -> &Generation {
        self.sender.generation()
    }
    // Completed messages precede receive closure. Logical closure may precede
    // status(), which is published only after final worker resource retirement.
    pub async fn receive(&mut self) -> Option<Received> {
        self.events.recv().await
    }
    pub fn status(&self) -> Option<Error> {
        *self.status.borrow()
    }
    /// Logical session closure can precede final socket/output retirement.
    /// Retain this Session or its Closing owner until the driver is joined.
    pub fn logical_status(&self) -> Option<LogicalExit> {
        *self.sender.shared.logical.borrow()
    }
    pub fn close(&self) {
        self.sender.shared.live.store(false, Ordering::Release);
        self.sender.shared.stop.send_replace(Stop::Abort);
    }
    // Native call deadlines bound consumption of earlier application casts.
    // Already accepted ciphertext stays owned after logical closure. This cap
    // bounds final retirement; it does not configure OS linger or promise that
    // the peer has acknowledged the bytes.
    // A peer closing during the drain also completes requested shutdown;
    // individual tickets still distinguish successful writes from unsent data.
    pub async fn shutdown(self) -> Error {
        self.begin_shutdown().join().await
    }
    pub async fn shutdown_until(self, deadline: Instant) -> Error {
        self.begin_shutdown_until(deadline).join().await
    }
    /// Stop admission and retain the driver until its complete shutdown is joined.
    pub fn begin_shutdown(self) -> Closing {
        self.begin_shutdown_until(Instant::now() + Duration::from_secs(180))
    }
    /// The deadline bounds the transport drain. A shorter wait on the returned
    /// owner does not change this deadline or discard admitted output.
    pub fn begin_shutdown_until(self, deadline: Instant) -> Closing {
        self.begin_close(CloseKind::Requested, deadline)
    }
    /// Model the owning FSM's exit: its monitor handler and terminate callback
    /// close the transport without an outer public close-call deadline.
    pub fn begin_owner_shutdown_until(self, deadline: Instant) -> Closing {
        self.begin_close(CloseKind::OwnerExited, deadline)
    }
    fn begin_close(self, kind: CloseKind, deadline: Instant) -> Closing {
        let started = Instant::now();
        self.sender.shared.live.store(false, Ordering::Release);
        self.sender.shared.stop.send_if_modified(|stop| {
            if matches!(stop, Stop::Running) {
                *stop = Stop::Drain {
                    deadline,
                    started,
                    kind,
                };
                true
            } else {
                false
            }
        });
        Closing::new(self)
    }
}
impl Drop for Session {
    fn drop(&mut self) {
        self.close();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

const OUTGOING_METADATA: usize = 512;
fn outgoing_cost(n: usize) -> usize {
    OUTGOING_METADATA + 2 * n + 18
}
fn incoming_cost(n: usize, limits: Limits) -> usize {
    1024 + 2 * n + limits.updates.min(n / 2) * std::mem::size_of::<&[u8]>()
}

#[cfg(test)]
mod tests;
