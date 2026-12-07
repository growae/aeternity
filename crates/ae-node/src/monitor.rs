// Active aemon application, aeternity fa2a6d7. ISC: repository LICENSE.
pub use crate::configuration::updates::publication::State as PublicationState;
mod metrics;
mod observe;
pub use observe::{ObservationProgress, ObservationStage};
mod publish;
mod publisher_owner;
#[cfg(feature = "test-support")]
pub mod test_support;
mod ttl;
use crate::{configuration::monitor::Settings, runtime};
use ae_storage::Database;
use ae_types::Hash256;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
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
    RestartExhausted,
    JoinFailed,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Status {
    pub publication: PublicationState,
    pub running: bool,
    pub joined: bool,
    pub joining: bool,
    pub publishing: bool,
    pub publisher_running: bool,
    pub publisher_joined: bool,
    pub publisher_restarts: u64,
    pub publication_in_flight: bool,
    pub publication_attempts: u64,
    pub outstanding_commands: usize,
    pub submitted: u64,
    pub confirmed: u64,
    pub expired: u64,
    pub queued: usize,
    pub generations: u64,
    pub revision: Option<u64>,
    pub observation: Option<ObservationProgress>,
    pub partially_observed_rollbacks: u64,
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
enum Request {
    Start,
    Stop,
    Single(tokio::sync::oneshot::Sender<Result<Hash256, Error>>),
}
struct CommandCredit(Arc<AtomicUsize>);
impl Drop for CommandCredit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
struct Command {
    request: Request,
    credit: CommandCredit,
}
#[derive(Clone)]
pub struct Handle {
    publication_permit: crate::configuration::updates::publication::Permit,
    commands: mpsc::SyncSender<Command>,
    command_credits: Arc<AtomicUsize>,
    closing: Arc<AtomicBool>,
    admission_gate: Arc<Mutex<()>>,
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
        let mut status = self
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        status.publication = self.publication_permit.state();
        status.outstanding_commands = self.command_credits.load(Ordering::Acquire);
        status
    }
    fn publication_active(&self) -> Result<(), Error> {
        match self.publication_permit.state() {
            PublicationState::Active => Ok(()),
            PublicationState::Pending | PublicationState::Ready => Err(Error::Unavailable),
            PublicationState::Discarded => Err(Error::Closed),
        }
    }
    fn send(&self, request: Request) -> Result<(), Error> {
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if !matches!(&request, Request::Stop) {
            self.publication_active()?;
        }
        self.command_credits
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < 8).then_some(n + 1)
            })
            .map_err(|_| Error::Busy)?;
        let command = Command {
            request,
            credit: CommandCredit(self.command_credits.clone()),
        };
        self.commands.try_send(command).map_err(|e| match e {
            mpsc::TrySendError::Full(_) => Error::Busy,
            mpsc::TrySendError::Disconnected(_) => Error::Closed,
        })
    }
    pub fn start_publishing(&self) -> Result<(), Error> {
        self.send(Request::Start)
    }
    pub fn stop_publishing(&self) -> Result<(), Error> {
        self.send(Request::Stop)
    }
    pub async fn single_transaction(&self) -> Result<Hash256, Error> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.send(Request::Single(tx))?;
        rx.await.map_err(|_| Error::Closed)?
    }
    pub(crate) fn close(&self) {
        let _gate = self
            .admission_gate
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.closing.store(true, Ordering::Release);
        self.publication_permit.close();
    }
}
pub(crate) struct Owner {
    handle: Handle,
    bind: Option<mpsc::Sender<runtime::Handle>>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Owner {
    pub(crate) fn prepare_with_publication(
        settings: Settings,
        database: Arc<Database>,
        publication: crate::configuration::updates::publication::Permit,
    ) -> Result<Self, Error> {
        let (commands, receiver) = mpsc::sync_channel(8);
        let (bind, parent) = mpsc::channel::<runtime::Handle>();
        let handle = Handle {
            publication_permit: publication,
            commands,
            command_credits: Arc::new(AtomicUsize::new(0)),
            closing: Arc::new(AtomicBool::new(false)),
            admission_gate: Arc::new(Mutex::new(())),
            status: Arc::new(Mutex::new(Status {
                running: true,
                publisher_joined: true,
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
                        settings: Arc::new(settings),
                        database,
                        parent: parent.clone(),
                        state: worker.clone(),
                        metrics: metrics::Metrics::default(),
                        queue: ttl::Queue::default(),
                        last_height: None,
                        revision: None,
                        seen: vec![],
                        gap: None,
                        delivery: None,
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
        let Some(thread) = self.thread.take() else {
            return Err(Error::JoinFailed);
        };
        let handle = self.handle.clone();
        // The blocking task retains the join and final status even if the
        // caller drops this future after the task has started.
        match tokio::task::spawn_blocking(move || {
            handle
                .status
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .joining = true;
            let joined = thread.join();
            let mut status = handle.status.lock().unwrap_or_else(|e| e.into_inner());
            status.joined = true;
            status.joining = false;
            status.running = false;
            if joined.is_err() {
                status.failure = Some(Error::WorkerPanicked);
            }
            status.failure.clone().map_or(Ok(()), Err)
        })
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.handle
                    .status
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .failure = Some(Error::JoinFailed);
                Err(Error::JoinFailed)
            }
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.handle.close();
        self.bind.take();
    }
}
struct Engine {
    settings: Arc<Settings>,
    database: Arc<Database>,
    parent: runtime::Handle,
    state: Handle,
    metrics: metrics::Metrics,
    queue: ttl::Queue,
    last_height: Option<u64>,
    revision: Option<u64>,
    seen: Vec<Hash256>,
    gap: Option<observe::Gap>,
    delivery: Option<observe::Delivery>,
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

    fn complete(&mut self, completion: publisher_owner::Completion) {
        let result = match completion.result {
            Ok(publication) => {
                self.metrics.value("publisher.post_tx.success", 1);
                if let Some(size) =
                    self.queue
                        .insert(publication.height, publication.hash, publication.ttl)
                {
                    self.metrics.value("publisher.queue.size", size);
                }
                let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                status.submitted = status.submitted.saturating_add(1);
                status.last_transaction = Some(publication.hash);
                status.queued = self.queue.len();
                Ok(publication.hash)
            }
            Err(error) => {
                use ae_mempool::pool as policy;
                use ae_storage::pool::{Failure, worker};
                let metric = match &error {
                    Error::MaximumFeeAdjustments => Some("max_adjustment"),
                    Error::Pool(worker::Error::Service(Failure::Policy(reason))) => {
                        Some(match reason {
                            policy::Error::NonceTooLow => "nonce_too_low",
                            policy::Error::NonceTooHigh => "nonce_too_high",
                            _ => "error",
                        })
                    }
                    _ => None,
                };
                if let Some(suffix) = metric {
                    self.metrics
                        .value(&format!("publisher.post_tx.{suffix}"), 1);
                }
                self.record(error.clone());
                Err(error)
            }
        };
        self.metrics.errors = self.metrics.errors.saturating_add(completion.metric_errors);
        if let Some(reply) = completion.reply {
            let _ = reply.sender.send(result);
            drop(reply.credit);
        }
    }
    fn schedule(&self) -> Result<Instant, Error> {
        let interval = self
            .publisher_policy()?
            .interval()
            .map_err(Error::Settings)?;
        Instant::now().checked_add(interval).ok_or(Error::Settings(
            crate::configuration::resolution::Error::Field("monitoring_publisher_interval"),
        ))
    }
    fn run(&mut self, receiver: mpsc::Receiver<Command>) {
        use std::collections::VecDeque;
        let mut publishing = self.settings.autostart;
        let mut next = Instant::now();
        // Keep both classes live when the periodic deadline remains due (also
        // for interval zero), without accumulating timer work. Initial ties
        // keep the previous single-first behavior; Singles remain FIFO.
        let mut prefer_periodic = false;
        let mut initialized = false;
        let mut publisher = publisher_owner::Publisher::new(self);
        // Every queued/in-flight Single retains a shared capacity-eight credit.
        let mut pending = VecDeque::<publisher_owner::Reply>::new();
        let mut first = None;
        loop {
            // At most eight commands, including parked replies, exist. Drain
            // controls every tick so Stop is not blocked behind a publication.
            for _ in 0..8 {
                let command = first.take().or_else(|| receiver.try_recv().ok());
                let Some(Command { request, credit }) = command else {
                    break;
                };
                match request {
                    Request::Start => {
                        match self.state.publication_active().and_then(|()| {
                            publish::publisher_identity(&self.parent, &self.settings)
                        }) {
                            Ok(identity) if identity.secret.is_some() => {
                                publishing = true;
                                next = Instant::now();
                            }
                            Ok(_) => self.record(Error::NoSigningKey),
                            Err(error) => self.record(error),
                        }
                    }
                    // This changes future periodic intent only. A dispatched
                    // single/periodic job retains all of its fee retries.
                    Request::Stop => publishing = false,
                    Request::Single(sender) => {
                        pending.push_back(publisher_owner::Reply { sender, credit });
                        continue;
                    }
                }
                drop(credit);
            }
            if let Some(completion) = publisher.poll() {
                let periodic = completion.periodic;
                self.complete(completion);
                if periodic {
                    // Exact required boundary: after terminal completion, never
                    // while a receipt is pending; single calls do not reschedule.
                    match self.schedule() {
                        Ok(deadline) => next = deadline,
                        Err(error) => {
                            self.record(error);
                            publishing = false;
                        }
                    }
                }
            }
            let closing = self.state.closing.load(Ordering::Acquire);
            if closing {
                publishing = false;
                for reply in pending.drain(..) {
                    let _ = reply.sender.send(Err(Error::Closed));
                }
                if !publisher.busy() {
                    break;
                }
            } else {
                let ready = self.active().is_ok();
                if ready {
                    if !initialized {
                        self.metrics = metrics::Metrics::install(
                            self.parent.metrics().and_then(|c| c.registry()),
                        );
                        initialized = true;
                    }
                    #[cfg(feature = "test-support")]
                    self.state.observation.before_observation();
                    if let Err(error) = self.observe() {
                        self.record(error);
                    }
                }
                if !publisher.busy() {
                    let due = ready
                        && self.state.publication_active().is_ok()
                        && publishing
                        && Instant::now() >= next;
                    let periodic = due && (pending.is_empty() || prefer_periodic);
                    let reply = if periodic { None } else { pending.pop_front() };
                    if reply.is_some() || periodic {
                        // A continuously eligible class waits for at most one
                        // selection of its peer. This does not cancel or alter
                        // an already dispatched publication or its fee retries.
                        prefer_periodic = !periodic;
                        let attempt = if self.queue.len() >= 16_384 {
                            Err((Error::Capacity, reply))
                        } else {
                            publisher.start(periodic, reply)
                        };
                        if let Err((error, reply)) = attempt {
                            self.complete(publisher_owner::Completion {
                                result: Err(error),
                                periodic,
                                reply,
                                metric_errors: 0,
                            });
                            if periodic {
                                match self.schedule() {
                                    Ok(deadline) => next = deadline,
                                    Err(error) => {
                                        self.record(error);
                                        publishing = false;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            {
                let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                status.publishing = publishing;
                status.publication_in_flight = publisher.busy();
                status.queued = self.queue.len();
                status.revision = self.revision;
                status.observation = self.delivery.as_ref().map(|d| d.progress);
                status.recovery_pending = self.gap.is_some();
                status.metric_errors = self.metrics.errors;
            }
            let pause =
                if publisher.busy() || !publishing || self.state.publication_active().is_err() {
                    Duration::from_millis(50)
                } else {
                    next.saturating_duration_since(Instant::now())
                        .clamp(Duration::from_millis(1), Duration::from_millis(50))
                };
            match receiver.recv_timeout(pause) {
                Ok(command) => first = Some(command),
                Err(mpsc::RecvTimeoutError::Timeout) => (),
                Err(mpsc::RecvTimeoutError::Disconnected) => self.state.close(),
            }
        }
        let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
        status.publication_in_flight = false;
        status.queued = self.queue.len();
        status.metric_errors = self.metrics.errors;
    }
}
