// Active aemon application, aeternity fa2a6d7. ISC: repository LICENSE.
mod metrics;
mod observe;
mod publish;
#[cfg(feature = "test-support")]
pub mod test_support;
mod ttl;
use crate::{configuration::monitor::Settings, runtime};
use ae_storage::Database;
use ae_types::Hash256;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Closed,
    Busy,
    NoSigningKey,
    Unavailable,
    Capacity,
    Data(&'static str),
    Settings(crate::configuration::resolution::Error),
    Configuration(crate::configuration::updates::CacheError),
    Pool(ae_storage::pool::worker::Error),
    MaximumFeeAdjustments,
    WorkerPanicked,
    JoinFailed,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Status {
    pub running: bool,
    pub joined: bool,
    pub publishing: bool,
    pub submitted: u64,
    pub confirmed: u64,
    pub expired: u64,
    pub queued: usize,
    pub generations: u64,
    pub revision: Option<u64>,
    // Journal entries skipped after a witnessed rollback, not fictitious
    // block/transaction confirmations. Missing data alone never permits this.
    pub skipped_observations: u64,
    pub rollback_recoveries: u64,
    pub recovery_pending: bool,
    pub recovery_lookahead_limit: u64,
    pub last_rollback_witness: Option<u64>,
    pub last_transaction: Option<Hash256>,
    pub last_error: Option<Error>,
    pub failure: Option<Error>,
    pub metric_errors: u64,
}
enum Command {
    Start,
    Stop,
    Single(tokio::sync::oneshot::Sender<Result<Hash256, Error>>),
}
#[derive(Clone)]
pub struct Handle {
    commands: mpsc::SyncSender<Command>,
    closing: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    #[cfg(feature = "test-support")]
    observation: test_support::ObservationProbe,
    #[cfg(feature = "test-support")]
    publication: test_support::PublicationProbe,
}
impl Handle {
    #[cfg(feature = "test-support")]
    pub fn observation_probe(&self) -> &test_support::ObservationProbe {
        &self.observation
    }
    #[cfg(feature = "test-support")]
    pub fn publication_probe(&self) -> &test_support::PublicationProbe {
        &self.publication
    }
    pub fn status(&self) -> Status {
        self.status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    fn send(&self, command: Command) -> Result<(), Error> {
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        self.commands.try_send(command).map_err(|e| match e {
            mpsc::TrySendError::Full(_) => Error::Busy,
            mpsc::TrySendError::Disconnected(_) => Error::Closed,
        })
    }
    pub fn start_publishing(&self) -> Result<(), Error> {
        self.send(Command::Start)
    }
    pub fn stop_publishing(&self) -> Result<(), Error> {
        self.send(Command::Stop)
    }
    pub async fn single_transaction(&self) -> Result<Hash256, Error> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.send(Command::Single(tx))?;
        rx.await.map_err(|_| Error::Closed)?
    }
    pub(crate) fn close(&self) {
        self.closing.store(true, Ordering::Release);
    }
}
pub(crate) struct Owner {
    handle: Handle,
    bind: Option<mpsc::Sender<runtime::Handle>>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Owner {
    pub fn prepare(settings: Settings, database: Arc<Database>) -> Result<Self, Error> {
        let (commands, receiver) = mpsc::sync_channel(8);
        let (bind, parent) = mpsc::channel::<runtime::Handle>();
        let handle = Handle {
            commands,
            closing: Arc::new(AtomicBool::new(false)),
            status: Arc::new(Mutex::new(Status {
                running: true,
                recovery_lookahead_limit: observe::RECOVERY_LOOKAHEAD,
                ..Default::default()
            })),
            #[cfg(feature = "test-support")]
            observation: Default::default(),
            #[cfg(feature = "test-support")]
            publication: Default::default(),
        };
        let worker = handle.clone();
        let thread = thread::Builder::new()
            .name("aemon".into())
            .spawn(move || {
                if let Ok(parent) = parent.recv() {
                    let mut engine = Engine {
                        settings,
                        database,
                        parent: parent.clone(),
                        state: worker.clone(),
                        metrics: metrics::Metrics::default(),
                        queue: ttl::Queue::default(),
                        last_height: None,
                        revision: None,
                        seen: vec![],
                        gap: None,
                    };
                    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        engine.run(receiver)
                    }))
                    .is_err()
                    {
                        worker
                            .status
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .failure = Some(Error::WorkerPanicked);
                        // An unobserved terminal monitor failure must not leave a
                        // configured publisher apparently healthy and running.
                        parent.request_shutdown();
                    }
                }
                worker.close();
                let mut status = worker.status.lock().unwrap_or_else(|e| e.into_inner());
                status.running = false;
                status.publishing = false;
            })
            .map_err(|_| Error::Unavailable)?;
        Ok(Self {
            handle,
            bind: Some(bind),
            thread: Some(thread),
        })
    }
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
    pub fn bind(&mut self, parent: runtime::Handle) {
        let _ = self.bind.take().expect("monitor bound once").send(parent);
    }
    pub async fn finish(mut self) -> Result<(), Error> {
        self.handle.close();
        self.bind.take();
        let joined = match self.thread.take() {
            Some(thread) => tokio::task::spawn_blocking(move || thread.join()).await,
            None => return Err(Error::JoinFailed),
        };
        let mut status = self.handle.status.lock().unwrap_or_else(|e| e.into_inner());
        match joined {
            Ok(result) => {
                status.joined = true;
                status.running = false;
                if result.is_err() {
                    status.failure = Some(Error::WorkerPanicked);
                }
            }
            Err(_) => status.failure = Some(Error::JoinFailed),
        }
        status.failure.clone().map_or(Ok(()), Err)
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.handle.close();
        self.bind.take();
    }
}
struct Engine {
    settings: Settings,
    database: Arc<Database>,
    parent: runtime::Handle,
    state: Handle,
    metrics: metrics::Metrics,
    queue: ttl::Queue,
    last_height: Option<u64>,
    revision: Option<u64>,
    seen: Vec<Hash256>,
    gap: Option<observe::Gap>,
}
impl Engine {
    fn publisher_policy(&self) -> Result<Arc<crate::configuration::monitor::Policy>, Error> {
        match &self.parent.information.configuration {
            Some(source) => source.monitoring_policy().map_err(Error::Configuration),
            None => Ok(Arc::new(crate::configuration::monitor::Policy::fixed(
                &self.settings,
            ))),
        }
    }
    fn record(&self, error: Error) {
        self.state
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_error = Some(error);
    }
    fn active(&self) -> Result<(), Error> {
        // Observation and publication read the actual pinned snapshot.
        // A rollback invalidates the importer's derived height cache until
        // another current() query; that cache cannot gate its own observer.
        if self.state.closing.load(Ordering::Acquire) {
            Err(Error::Closed)
        } else if !self.parent.status().ready {
            Err(Error::Unavailable)
        } else {
            Ok(())
        }
    }
    fn run(&mut self, receiver: mpsc::Receiver<Command>) {
        let mut publishing = self.settings.autostart;
        let mut next = Instant::now();
        let mut initialized = false;
        while !self.state.closing.load(Ordering::Acquire) {
            if self.active().is_ok() {
                if !initialized {
                    self.metrics =
                        metrics::Metrics::install(self.parent.metrics().and_then(|c| c.registry()));
                    initialized = true;
                }
                #[cfg(feature = "test-support")]
                self.state.observation.before_observation();
                if let Err(error) = self.observe() {
                    self.record(error);
                }
                if publishing && Instant::now() >= next {
                    if let Err(error) = self.publish(true) {
                        self.record(error);
                    }
                    // Native periodic posts read the interval only after the
                    // publication completes. A later patch does not rewrite
                    // an already scheduled deadline; single posts do not read it.
                    match self.publisher_policy().and_then(|policy| {
                        let interval = policy.interval().map_err(Error::Settings)?;
                        Instant::now().checked_add(interval).ok_or(Error::Settings(
                            crate::configuration::resolution::Error::Field(
                                "monitoring_publisher_interval",
                            ),
                        ))
                    }) {
                        Ok(deadline) => {
                            next = deadline;
                        }
                        Err(error) => {
                            self.record(error);
                            publishing = false;
                        }
                    }
                }
            }
            {
                let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                status.publishing = publishing;
                status.queued = self.queue.len();
                status.revision = self.revision;
                status.recovery_pending = self.gap.is_some();
                status.metric_errors = self.metrics.errors;
            }
            // A zero interval remains supported but cannot spin a CPU. Commands
            // and shutdown are serviced between every publication/observation.
            let pause = if publishing {
                next.saturating_duration_since(Instant::now())
                    .clamp(Duration::from_millis(1), Duration::from_millis(50))
            } else {
                Duration::from_millis(50)
            };
            match receiver.recv_timeout(pause) {
                Ok(Command::Start) => {
                    if self.settings.secret.is_none() {
                        self.record(Error::NoSigningKey);
                    } else {
                        publishing = true;
                        next = Instant::now();
                    }
                }
                Ok(Command::Stop) => publishing = false,
                Ok(Command::Single(reply)) => {
                    let result = self.publish(false);
                    if let Err(error) = &result {
                        self.record(error.clone());
                    }
                    let _ = reply.send(result);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => (),
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
    }
}
