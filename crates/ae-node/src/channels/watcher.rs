// Owned continuous aesc_chain_watcher subscriptions. Source: aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::watch;
use crate::runtime;
use ae_chain::channel::report;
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
mod worker;

const CLIENTS: usize = 1024;
const MAILBOX: usize = 32;
const CALLBACK_BYTES: usize = 64 << 20;

#[derive(Debug, Clone)]
pub enum Error {
    Unavailable,
    Timeout,
    Capacity,
    AlreadyRegistered,
    Source(events::Error),
    Runtime(Arc<watch::Error>),
    Data(Arc<read::Error>),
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
impl Drop for Active {
    fn drop(&mut self) {
        self.live.store(false, Ordering::Release);
        self.wake.notify_one();
    }
}
struct Connection {
    commands: mpsc::Sender<Command>,
    stop: signal::Sender<bool>,
    task: JoinHandle<()>,
}
pub(crate) struct Hub {
    connection: Mutex<Option<Connection>>,
    closed: AtomicBool,
    next: AtomicU64,
    clients: Arc<Semaphore>,
    wake: Arc<Notify>,
}
impl Default for Hub {
    fn default() -> Self {
        Self {
            connection: Mutex::new(None),
            closed: AtomicBool::new(false),
            next: AtomicU64::new(1),
            clients: Arc::new(Semaphore::new(CLIENTS)),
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
        let cursor = source.cursor();
        let (commands, receiver) = mpsc::channel(64);
        let (stop, stopped) = signal::channel(false);
        let worker = worker::Worker::new(parent, importer, source, cursor, self.wake.clone());
        let task = executor.spawn(worker.run(receiver, stopped));
        *connection = Some(Connection {
            commands: commands.clone(),
            stop,
            task,
        });
        Ok(commands)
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
    Open {
        id: u64,
        sender: mpsc::Sender<Delivery>,
        failure: signal::Sender<Option<Error>>,
        permit: Arc<OwnedSemaphorePermit>,
        reply: oneshot::Sender<()>,
    },
    Register {
        id: u64,
        channel: [u8; 32],
        permit: OwnedSemaphorePermit,
        reply: oneshot::Sender<Result<(u64, Active), Error>>,
    },
    Barrier {
        reply: oneshot::Sender<u64>,
    },
}

pub struct Client {
    id: u64,
    parent: runtime::Handle,
    commands: mpsc::Sender<Command>,
    receiver: mpsc::Receiver<Delivery>,
    failure: signal::Receiver<Option<Error>>,
    registrations: BTreeMap<[u8; 32], Active>,
    wake: Arc<Notify>,
    _permit: Arc<OwnedSemaphorePermit>,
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
        if !self.parent.status().ready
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
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        self.check()?;
        if self.registrations.contains_key(&channel) {
            return Err(Error::AlreadyRegistered);
        }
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
            }),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Unavailable)?;
        let (revision, active) = timeout_at(deadline, receive)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Unavailable)??;
        self.registrations.insert(channel, active);
        Ok(revision)
    }
    pub async fn barrier(&self, deadline: Instant) -> Result<u64, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        self.check()?;
        let (reply, receive) = oneshot::channel();
        timeout_at(deadline, self.commands.send(Command::Barrier { reply }))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Unavailable)?;
        let revision = timeout_at(deadline, receive)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Unavailable)?;
        self.check()?;
        Ok(revision)
    }
    // Cancellation leaves the next notification queued. Failure is explicit;
    // the worker never silently drops callbacks or skips a source gap.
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
        let (reply, receive) = oneshot::channel();
        let client = Client {
            id,
            parent,
            commands: commands.clone(),
            receiver,
            failure: updates,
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
