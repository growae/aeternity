// Active aemon application, aeternity fa2a6d7. ISC: repository LICENSE.
pub use crate::configuration::updates::publication::State as PublicationState;
pub(crate) mod continuity;
pub use continuity::Disposition as Continuity;
mod metrics;
mod observe;
pub use observe::{
    ObservationFrontier, ObservationProgress, ObservationRemoved, ObservationStage,
    ObservationSubscriber, ObservationWindow, ObservationWork,
};
mod publish;
mod publisher_owner;
mod statistics_owner;
pub use statistics_owner::Status as StatisticsStatus;
#[cfg(all(test, feature = "test-support"))]
mod startup_tests;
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
    StatisticsChildExited,
    StatisticsStartFailed,
    StatisticsMetricConflict(&'static str),
    StartupMetricConflict(&'static str),
    MetricRegistrationTimeout(&'static str),
    MetricRegistrationUnavailable(&'static str),
    PublisherMetricConflict(&'static str),
    StatisticsProtocol,
    RestartExhausted,
    JoinFailed,
    UnjoinedState,
    UncertainState,
    UninitializedState,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Status {
    pub continuity: Continuity,
    pub publication: PublicationState,
    pub running: bool,
    pub joined: bool,
    pub joining: bool,
    pub publishing: bool,
    pub publisher_registering: bool,
    pub publisher_running: bool,
    pub publisher_joined: bool,
    pub publisher_restarts: u64,
    pub statistics: StatisticsStatus,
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
    pub observation_window: ObservationWindow,
    pub removed_observations: u64,
    pub last_removed_observation: Option<ObservationRemoved>,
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
/// Maximum concurrent periodic schedules for one monitor, including pending Starts.
pub const MAX_PUBLISHER_TIMERS: usize = 64;
enum Request {
    Start(Instant, publisher_owner::TimerSlot),
    Stop,
    Single(
        Instant,
        tokio::sync::oneshot::Sender<Result<Hash256, Error>>,
    ),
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
    timer_slots: Arc<AtomicUsize>,
    closing: Arc<AtomicBool>,
    admission_gate: Arc<Mutex<()>>,
    status: Arc<Mutex<Status>>,
    statistics_status: Arc<Mutex<StatisticsStatus>>,
    #[cfg(feature = "test-support")]
    observation: test_support::ObservationProbe,
    #[cfg(feature = "test-support")]
    publisher_completion: test_support::ObservationProbe,
    #[cfg(feature = "test-support")]
    publisher_registration: test_support::ObservationProbe,
    #[cfg(feature = "test-support")]
    publisher_replacement: test_support::ObservationProbe,
    #[cfg(feature = "test-support")]
    statistics: test_support::StatisticsProbe,
    #[cfg(feature = "test-support")]
    statistics_initialization: test_support::ObservationProbe,
    #[cfg(feature = "test-support")]
    publication: test_support::PublicationProbe,
}
impl Handle {
    #[cfg(feature = "test-support")]
    pub fn statistics_probe(&self) -> &test_support::StatisticsProbe {
        &self.statistics
    }
    #[cfg(feature = "test-support")]
    pub fn hold_next_statistics_initialization(&self) -> test_support::ObservationHold {
        self.statistics_initialization.hold_next()
    }
    #[cfg(feature = "test-support")]
    pub fn hold_next_publisher_registration(&self) -> test_support::ObservationHold {
        self.publisher_registration.hold_next()
    }
    #[cfg(feature = "test-support")]
    pub fn hold_next_publisher_replacement(&self) -> test_support::ObservationHold {
        self.publisher_replacement.hold_next()
    }
    #[cfg(feature = "test-support")]
    pub fn hold_next_publisher_completion(&self) -> test_support::ObservationHold {
        self.publisher_completion.hold_next()
    }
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
        status.statistics = self
            .statistics_status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        status.publication = self.publication_permit.state();
        status.outstanding_commands = self.command_credits.load(Ordering::Acquire);
        status
    }
    // The previous runtime's cache remains visible until a replacement
    // commits. Every observer initialization, including a supervised restart,
    // must select the staged account until this owner's permit becomes active.
    fn observer_account(
        &self,
        parent: &runtime::Handle,
        staged: ae_types::AccountPublicKey,
    ) -> std::task::Poll<Result<Option<ae_types::AccountPublicKey>, Error>> {
        match (
            &parent.information.configuration,
            self.publication_permit.state(),
        ) {
            (Some(source), PublicationState::Active) => source
                .poll_monitoring_statistics_account()
                .map_err(Error::Configuration),
            _ => std::task::Poll::Ready(Ok(Some(staged))),
        }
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
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        self.publication_active()?;
        let slot = publisher_owner::TimerSlot::reserve(&self.timer_slots)?;
        self.send(Request::Start(Instant::now(), slot))
    }
    pub fn stop_publishing(&self) -> Result<(), Error> {
        self.send(Request::Stop)
    }
    pub async fn single_transaction(&self) -> Result<Hash256, Error> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.send(Request::Single(Instant::now(), tx))?;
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
    thread: Option<thread::JoinHandle<continuity::Completion>>,
    continuity: Option<continuity::Reservation>,
}
impl Owner {
    pub(crate) fn prepare_with_publication(
        settings: Settings,
        database: Arc<Database>,
        publication: crate::configuration::updates::publication::Permit,
        continuity: Option<continuity::Reservation>,
    ) -> Result<Self, Error> {
        let continuity = match continuity {
            Some(continuity) => continuity,
            None => continuity::Parent::default().reserve()?,
        };
        let (commands, receiver) = mpsc::sync_channel(8);
        let (bind, parent) = mpsc::channel::<runtime::Handle>();
        let handle = Handle {
            publication_permit: publication,
            commands,
            command_credits: Arc::new(AtomicUsize::new(0)),
            timer_slots: Arc::new(AtomicUsize::new(0)),
            closing: Arc::new(AtomicBool::new(false)),
            admission_gate: Arc::new(Mutex::new(())),
            statistics_status: Arc::new(Mutex::new(StatisticsStatus {
                joined: true,
                ..Default::default()
            })),
            status: Arc::new(Mutex::new(Status {
                running: true,
                publisher_joined: true,
                recovery_lookahead_limit: observe::RECOVERY_LOOKAHEAD,
                ..Default::default()
            })),
            #[cfg(feature = "test-support")]
            observation: Default::default(),
            #[cfg(feature = "test-support")]
            publisher_completion: Default::default(),
            #[cfg(feature = "test-support")]
            publisher_registration: Default::default(),
            #[cfg(feature = "test-support")]
            publisher_replacement: Default::default(),
            #[cfg(feature = "test-support")]
            statistics: Default::default(),
            #[cfg(feature = "test-support")]
            statistics_initialization: Default::default(),
            #[cfg(feature = "test-support")]
            publication: Default::default(),
        };
        let autostart = settings
            .autostart
            .then(|| publisher_owner::TimerSlot::reserve(&handle.timer_slots))
            .transpose()?;
        let worker = handle.clone();
        let (continuity, thread) = continuity.spawn(|start| {
            thread::Builder::new().name("aemon".into()).spawn(move || {
                let result = if let Ok(parent) = parent.recv() {
                    match start.begin(settings.public_key) {
                        Err(error) => {
                            worker
                                .status
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .failure = Some(error.clone());
                            parent.request_shutdown();
                            Err(error)
                        }
                        Ok((checkpoint, disposition)) => {
                            {
                                let mut status =
                                    worker.status.lock().unwrap_or_else(|e| e.into_inner());
                                status.continuity = disposition;
                                status.queued = checkpoint.state.queue.len();
                                status.revision = checkpoint.state.revision;
                                status.observation = checkpoint.state.window.oldest();
                                status.recovery_pending = checkpoint.state.window.recovering();
                                status.observation_window =
                                    checkpoint.state.window.status(checkpoint.state.revision);
                            }
                            let mut engine = Engine {
                                accounts: settings.public_key.into(),
                                settings: Arc::new(settings),
                                database,
                                parent: parent.clone(),
                                state: worker.clone(),
                                metrics: metrics::Metrics::default(),
                                registration: None,
                                observation: checkpoint.state,
                                restarts: checkpoint.restarts,
                                statistics: statistics_owner::Owner::new(
                                    worker.closing.clone(),
                                    worker.admission_gate.clone(),
                                    worker.statistics_status.clone(),
                                    #[cfg(feature = "test-support")]
                                    worker.statistics.clone(),
                                ),
                            };
                            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                engine.run(receiver, autostart)
                            }))
                            .is_err()
                            {
                                worker
                                    .status
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .failure = Some(Error::WorkerPanicked);
                                parent.request_shutdown();
                            }
                            engine.statistics.finish();
                            worker
                                .status
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .statistics = engine.statistics.status();
                            let failure = worker
                                .status
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .failure
                                .clone();
                            match failure {
                                Some(error) => Err(error),
                                None => Ok(Some(continuity::Checkpoint {
                                    key: checkpoint.key,
                                    state: engine.observation,
                                    restarts: engine.restarts,
                                })),
                            }
                        }
                    }
                } else {
                    // Never bound: the untouched reservation is returned
                    // only by the actual join owner, not by this worker.
                    Ok(None)
                };
                worker.close();
                let mut status = worker.status.lock().unwrap_or_else(|e| e.into_inner());
                status.running = false;
                status.publishing = false;
                result
            })
        })?;
        Ok(Self {
            handle,
            bind: Some(bind),
            thread: Some(thread),
            continuity: Some(continuity),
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
        let continuity = self
            .continuity
            .take()
            .expect("monitor join owns reservation");
        // The blocking task retains both join and continuity custody even if
        // the waiting future is dropped. No state is reusable before join.
        match tokio::task::spawn_blocking(move || {
            handle
                .status
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .joining = true;
            Self::joined(&handle, continuity, thread.join())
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
    fn joined(
        handle: &Handle,
        continuity: continuity::Reservation,
        joined: thread::Result<continuity::Completion>,
    ) -> Result<(), Error> {
        let result = joined.unwrap_or(Err(Error::WorkerPanicked));
        let failure = result.as_ref().err().cloned();
        // Actual join already completed. Publish custody before joined status,
        // so an observer of joined=true can immediately attempt replacement.
        continuity.joined(result);
        {
            let mut status = handle.status.lock().unwrap_or_else(|e| e.into_inner());
            status.joined = true;
            status.joining = false;
            status.running = false;
            if let Some(error) = failure {
                status.failure = Some(error);
            }
            status.failure.clone().map_or(Ok(()), Err)
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.handle.close();
        // Failed runtime launch before binding: the thread can only be
        // waiting for this sender. Joining restores the untouched state.
        if self.bind.take().is_some()
            && let (Some(thread), Some(continuity)) = (self.thread.take(), self.continuity.take())
        {
            let _ = Self::joined(&self.handle, continuity, thread.join());
        }
        // A bound unawaited owner does not claim a join. Its reservation drops
        // as Unjoined; a later launch cannot reuse uncertain progress.
    }
}
struct Engine {
    accounts: observe::ObserverAccounts,
    settings: Arc<Settings>,
    database: Arc<Database>,
    parent: runtime::Handle,
    state: Handle,
    metrics: metrics::Metrics,
    registration: Option<metrics::Registration>,
    observation: continuity::State,
    restarts: publisher_owner::RestartBudget,
    statistics: statistics_owner::Owner<ae_storage::snapshots::Reader>,
}
impl Engine {
    fn observation_initialized(&self) -> bool {
        self.observation.revision.is_some() && self.observation.last_height.is_some()
    }
    fn poll_manual_start(&self) -> std::task::Poll<Result<bool, Error>> {
        self.state.publication_active()?;
        match &self.parent.information.configuration {
            Some(source) => source
                .poll_monitoring_publisher_ready()
                .map_err(Error::Configuration),
            None => std::task::Poll::Ready(Ok(self.settings.secret.is_some())),
        }
    }
    fn drain_manual_starts(
        &self,
        timers: &mut publisher_owner::Timers,
        manual: &mut std::collections::VecDeque<(Instant, publisher_owner::TimerSlot)>,
    ) {
        while !manual.is_empty() && !self.state.closing.load(Ordering::Acquire) {
            let std::task::Poll::Ready(result) = self.poll_manual_start() else {
                break;
            };
            let (arrived, slot) = manual.pop_front().expect("queued Start");
            match result {
                Ok(true) => timers.start(arrived, slot),
                Ok(false) => self.record(Error::NoSigningKey),
                Err(error) => self.record(error),
            }
        }
    }
    fn poll_autostart(
        &self,
        timers: &mut publisher_owner::Timers,
        reserved: &mut Option<publisher_owner::TimerSlot>,
    ) -> std::task::Poll<Result<(), Error>> {
        use crate::configuration::updates::CacheError;
        use std::task::{Poll, ready};
        let enabled = match &self.parent.information.configuration {
            Some(source) => match ready!(source.poll_monitoring_publisher_autostart()) {
                Ok(activation) => activation.enabled().map_err(Error::Configuration),
                Err(error @ CacheError::Publication(_)) => {
                    return Poll::Ready(Err(Error::Configuration(error)));
                }
                Err(error) => Err(Error::Configuration(error)),
            },
            None => Ok(self.settings.autostart),
        };
        // A failed replacement init retains its reservation for the next
        // attempt. A disabled or rejected Start consumes the decision once.
        let reserved = reserved.take();
        if let Err(error) = self.enqueue_autostart(timers, reserved, enabled) {
            self.record(error);
        }
        Poll::Ready(Ok(()))
    }
    fn enqueue_autostart(
        &self,
        timers: &mut publisher_owner::Timers,
        reserved: Option<publisher_owner::TimerSlot>,
        enabled: Result<bool, Error>,
    ) -> Result<(), Error> {
        if enabled? {
            // A reservation protects capacity only. aemon_publisher:init/1
            // self-sends Start after reading the flag, behind commands already
            // admitted during setup or while the replacement was initializing.
            let slot = match reserved {
                Some(slot) => slot,
                None => publisher_owner::TimerSlot::reserve(&self.state.timer_slots)?,
            };
            timers.start(Instant::now(), slot);
        }
        Ok(())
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
                if let Some(size) = self.observation.queue.insert(
                    publication.height,
                    publication.hash,
                    publication.ttl,
                ) {
                    self.metrics.value("publisher.queue.size", size);
                }
                // Preserve the native insertion/size transition, then reconcile
                // the exact confirmation observed while this receipt was owned.
                let confirmed = match completion.confirmation {
                    Some(confirmation) if confirmation.hash == publication.hash => {
                        self.observation.queue.confirm(&publication.hash) && !confirmation.counted
                    }
                    _ => false,
                };
                let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                if confirmed {
                    status.confirmed = status.confirmed.saturating_add(1);
                }
                status.submitted = status.submitted.saturating_add(1);
                status.last_transaction = Some(publication.hash);
                status.queued = self.observation.queue.len();
                Ok(publication.hash)
            }
            Err(error) => {
                self.metrics.post_failure(&error);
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
    fn poll_deadline(&self) -> std::task::Poll<Result<Instant, Error>> {
        let policy = match &self.parent.information.configuration {
            Some(source) => {
                std::task::ready!(source.poll_monitoring_policy()).map_err(Error::Configuration)?
            }
            None => Arc::new(crate::configuration::monitor::Policy::fixed(&self.settings)),
        };
        let interval = policy.interval().map_err(Error::Settings)?;
        // aemon_publisher calls timer:send_after only once interval() returns.
        std::task::Poll::Ready(Instant::now().checked_add(interval).ok_or(Error::Settings(
            crate::configuration::resolution::Error::Field("monitoring_publisher_interval"),
        )))
    }
    fn renewal_pending(&self, timers: &mut publisher_owner::Timers) -> bool {
        match timers.poll_renewal(|| self.poll_deadline()) {
            std::task::Poll::Pending => true,
            std::task::Poll::Ready(result) => {
                if let Err(error) = result {
                    self.record(error);
                }
                false
            }
        }
    }
    fn poll_dispatch(
        &mut self,
        publisher: &mut publisher_owner::Publisher,
        timers: &mut publisher_owner::Timers,
        pending: &mut std::collections::VecDeque<publisher_owner::Reply>,
        due_at: Option<Instant>,
        baselined: bool,
    ) -> std::task::Poll<()> {
        use std::task::{Poll, ready};
        // Leave the deadline or Single in place while settings are locked.
        // Stop can still cancel a due post. Singles keep their original arrival
        // and command credit until the identity is known or the owner closes.
        let identity = if self.observation.queue.len() >= 16_384 {
            Err(Error::Capacity)
        } else {
            ready!(publisher.poll_identity())
        };
        let periodic = due_at.is_some_and(|now| timers.take_due(now));
        let reply = if periodic { None } else { pending.pop_front() };
        if !periodic && reply.is_none() {
            return Poll::Ready(());
        }
        let attempt = match identity {
            Ok(identity) => publisher.start(identity, periodic, reply, baselined),
            Err(error) => Err((error, reply)),
        };
        if let Err((error, reply)) = attempt {
            self.complete(publisher_owner::Completion {
                result: Err(error),
                reply,
                metric_errors: 0,
                confirmation: None,
            });
            // If only renewal is pending, the next tick resumes that read.
            if self.renewal_pending(timers) {
                return Poll::Pending;
            }
        }
        Poll::Ready(())
    }
    fn replace_publisher(
        &mut self,
        publisher: &publisher_owner::Publisher,
        pending: &mut std::collections::VecDeque<publisher_owner::Reply>,
        receiver: &mpsc::Receiver<Command>,
        error: Error,
        slot: publisher_owner::TimerSlot,
    ) -> Option<publisher_owner::TimerSlot> {
        debug_assert!(!publisher.busy());
        #[cfg(feature = "test-support")]
        self.state.publisher_replacement.before_observation();
        // Capture the old mailbox before replying. Retaining the credits
        // makes this drain finite even if new callers are arriving.
        let old: Vec<_> = receiver.try_iter().take(8).collect();
        let closing = self.state.closing.load(Ordering::Acquire);
        let reason = if closing {
            Error::Closed
        } else {
            error.clone()
        };
        let mut stopped = false;
        for command in old {
            match command.request {
                Request::Single(_, sender) => {
                    let _ = sender.send(Err(reason.clone()));
                }
                Request::Stop => stopped = true,
                Request::Start(_, _) => (),
            }
        }
        // No dispatched job reaches this path. A previously admitted pool
        // submission must finish and return its own receipt before Start.
        for reply in pending.drain(..) {
            let _ = reply.sender.send(Err(reason.clone()));
        }
        if closing {
            return None;
        }
        self.record(error);
        if !publisher.allowed_restart(&mut self.restarts) {
            self.fail(Error::RestartExhausted);
            return None;
        }
        // The replacement owns this slot until its own autostart decision.
        (!stopped).then_some(slot)
    }
    fn poll_observers(
        &mut self,
        pending: &mut metrics::Registration,
    ) -> std::task::Poll<Result<(), Error>> {
        // Each native observer selects its public account once, after its
        // own metric group succeeds. Check the permit at each boundary.
        let account = || {
            self.state
                .observer_account(&self.parent, self.settings.public_key)
        };
        std::task::ready!(self.metrics.poll_observers(pending, || {
            self.accounts.on_chain = std::task::ready!(account())?;
            std::task::Poll::Ready(Ok(()))
        }))?;
        #[cfg(feature = "test-support")]
        if !std::mem::replace(&mut pending.filter_started, true) {
            self.state.statistics_initialization.before_observation();
        }
        self.accounts.statistics = std::task::ready!(account())?;
        std::task::Poll::Ready(Ok(()))
    }
    fn poll_statistics(&mut self) {
        self.statistics
            .retain(|query| self.observation.window.accepts_statistics(query));
        if self
            .statistics
            .poll_supervised(&mut self.restarts, Instant::now)
        {
            self.registration = Some(Default::default());
        }
        if !self.state.closing.load(Ordering::Acquire)
            && let Some(pending) = &mut self.registration
            && let std::task::Poll::Ready(registration) = self.metrics.poll_registration(pending)
        {
            // aemon_mon_gen_stats:init/1 captures the public filter AFTER
            // recreating the metric group. Other observers keep their filters.
            #[cfg(feature = "test-support")]
            if !std::mem::replace(&mut pending.filter_started, true) {
                self.state.statistics_initialization.before_observation();
            }
            // Keep the completed registration cursor on contention. Do not
            // reissue its ensures or spend a restart while waiting for input.
            let account = match registration {
                Ok(()) => self
                    .state
                    .observer_account(&self.parent, self.settings.public_key),
                Err(error) => std::task::Poll::Ready(Err(error)),
            };
            if let std::task::Poll::Ready(account) = account {
                self.registration = self
                    .statistics
                    .registration_done(account, &mut self.restarts, Instant::now)
                    .then(Default::default);
            }
        }
        if let Some((query, error)) = self.statistics.take_error()
            && self
                .observation
                .window
                .statistics_error(query, error.clone())
        {
            self.record(error);
        }
        if let Some(error) = self.statistics.take_notice() {
            self.record(error);
        }
        if let Some(error) = self.statistics.failure().cloned() {
            self.fail(error);
        }
    }
    fn fail(&self, error: Error) {
        self.state
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .failure = Some(error);
        self.state.close();
        self.parent.request_shutdown();
    }
    fn run(
        &mut self,
        receiver: mpsc::Receiver<Command>,
        autostart: Option<publisher_owner::TimerSlot>,
    ) {
        use std::{collections::VecDeque, task::Poll};
        let mut timers = publisher_owner::Timers::default();
        // Preparation reserves capacity, not the decision to start. A late
        // enable has no reservation and competes for a free timer slot.
        let mut reserved = autostart;
        #[derive(PartialEq)]
        enum PublisherInit {
            AwaitingWatcher,
            ReadingInitial,
            ReadingReplacement,
            Ready,
        }
        impl PublisherInit {
            fn reading(&self) -> bool {
                matches!(self, Self::ReadingInitial | Self::ReadingReplacement)
            }
        }
        let mut initialization = PublisherInit::AwaitingWatcher;
        let mut attached = false;
        let mut startup = None;
        let mut publisher = publisher_owner::Publisher::new(self);
        // Every queued/in-flight Single retains a shared capacity-eight credit.
        let mut pending = VecDeque::<publisher_owner::Reply>::new();
        // An admitted manual Start already owns a timer slot. Retain its
        // original arrival while the cache is busy, without holding up Stop
        // or tying up a command credit. MAX_PUBLISHER_TIMERS bounds this queue.
        let mut manual = VecDeque::new();
        let mut first = None;
        loop {
            self.poll_statistics();
            let drain_started = Instant::now();
            // At most eight commands, including parked replies, exist. Drain
            // controls every tick so Stop is not blocked behind a publication.
            for _ in 0..8 {
                let command = first.take().or_else(|| receiver.try_recv().ok());
                let Some(Command { request, credit }) = command else {
                    break;
                };
                match request {
                    Request::Start(arrived, slot) => {
                        manual.push_back((arrived, slot));
                        // An available setting still takes effect before a
                        // following Stop, including any configuration error.
                        if manual.len() == 1 {
                            self.drain_manual_starts(&mut timers, &mut manual);
                        }
                    }
                    Request::Stop => {
                        initialization = PublisherInit::Ready;
                        reserved = None;
                        manual.clear();
                        timers.stop();
                    }
                    Request::Single(arrived, sender) => {
                        pending.push_back(publisher_owner::Reply {
                            arrived,
                            sender,
                            credit,
                        });
                        continue;
                    }
                }
                drop(credit);
            }
            // Validate in mailbox order. While a setting is unavailable no
            // following Single or self-post can pass the waiting Start.
            self.drain_manual_starts(&mut timers, &mut manual);
            if let Some(completion) = publisher.poll(&mut self.restarts) {
                #[cfg(feature = "test-support")]
                self.state.publisher_completion.before_observation();
                self.complete(completion);
            }
            let mut renewing = false;
            let mut dispatch_pending = false;
            let closing = self.state.closing.load(Ordering::Acquire);
            if closing {
                reserved = None;
                manual.clear();
                timers.stop();
                for reply in pending.drain(..) {
                    let _ = reply.sender.send(Err(Error::Closed));
                }
                if !publisher.busy() && self.statistics.joined() {
                    break;
                }
            } else {
                // The receipt above has been applied exactly once. Only its
                // interval read may be retried. The serial publisher waits
                // for that read, but observation and controls keep running.
                renewing = !publisher.busy() && self.renewal_pending(&mut timers);
                let publisher_busy = publisher.busy() || renewing;
                let ready = self.active().is_ok();
                let single = pending.front().map(|r| r.arrived);
                let mut more_starts =
                    !manual.is_empty() || timers.registering() || initialization.reading();
                if ready && !attached {
                    self.metrics = metrics::Metrics::attach(
                        self.parent.metrics().and_then(|c| c.registry()),
                        self.parent.monitoring_log(),
                    );
                    startup = Some(metrics::Registration::default());
                    attached = true;
                }
                if let Some(registration) = &mut startup
                    && let std::task::Poll::Ready(result) = self.poll_observers(registration)
                {
                    if let Err(error) = result {
                        self.fail(error);
                        // Drain accepted commands through the closing path.
                        continue;
                    }
                    startup = None;
                }
                if ready && startup.is_none() {
                    // Finish any earlier publication before processing the
                    // start's metric creation, as in the serial publisher.
                    if initialization == PublisherInit::Ready
                        && !publisher_busy
                        && manual.is_empty()
                    {
                        more_starts = match timers.try_activate(Instant::now, single, |pending| {
                            let result = self.metrics.poll_publisher(
                                pending,
                                &mut std::task::Context::from_waker(std::task::Waker::noop()),
                            );
                            #[cfg(feature = "test-support")]
                            if matches!(result, std::task::Poll::Ready(Ok(())))
                                && self
                                    .state
                                    .publisher_registration
                                    .registration_held(&mut pending.hold)
                            {
                                return std::task::Poll::Pending;
                            }
                            result
                        }) {
                            Ok(more) => more,
                            Err((error, slot)) => {
                                reserved = self.replace_publisher(
                                    &publisher,
                                    &mut pending,
                                    &receiver,
                                    error,
                                    slot,
                                );
                                if reserved.is_some() {
                                    initialization = PublisherInit::ReadingReplacement;
                                }
                                if self.state.closing.load(Ordering::Acquire) {
                                    continue;
                                }
                                true
                            }
                        };
                    }
                    // A replacement can read immediately. A pending read
                    // keeps the publisher mailbox parked without delaying
                    // the next observation or another command drain.
                    if initialization.reading()
                        && manual.is_empty()
                        && self.state.publication_active().is_ok()
                        && let Poll::Ready(result) = self.poll_autostart(&mut timers, &mut reserved)
                    {
                        match result {
                            Ok(()) => initialization = PublisherInit::Ready,
                            Err(error) if initialization == PublisherInit::ReadingInitial => {
                                self.fail(error);
                                continue;
                            }
                            Err(error) => {
                                // A permanent child's failed init retires its own
                                // mailbox and spends another supervisor restart.
                                // Retry next tick so siblings and Stop still run.
                                timers.stop();
                                reserved = self.replace_publisher(
                                    &publisher,
                                    &mut pending,
                                    &receiver,
                                    error,
                                    reserved.take().expect("replacement reservation"),
                                );
                                if self.state.closing.load(Ordering::Acquire) {
                                    continue;
                                }
                                if reserved.is_none() {
                                    initialization = PublisherInit::Ready;
                                }
                            }
                        }
                    }
                    #[cfg(feature = "test-support")]
                    self.state.observation.before_observation();
                    let publication = publisher.observation_job();
                    if let Err(error) = self.observe(publication.as_deref()) {
                        self.record(error);
                    }
                    // aemon_sup starts the publisher after the watcher has
                    // its top key height. A replacement also needs committed
                    // inputs before consulting the live configuration.
                    if initialization == PublisherInit::AwaitingWatcher
                        && manual.is_empty()
                        && self.observation_initialized()
                        && self.state.publication_active().is_ok()
                    {
                        initialization = match self.poll_autostart(&mut timers, &mut reserved) {
                            Poll::Ready(Ok(())) => PublisherInit::Ready,
                            Poll::Pending => PublisherInit::ReadingInitial,
                            Poll::Ready(Err(error)) => {
                                // aemon_sup cannot complete its first child list.
                                self.fail(error);
                                continue;
                            }
                        };
                        // First process the resulting mailbox in order, including
                        // any Single or explicit Start accepted during startup.
                        more_starts = initialization.reading() || timers.running();
                    }
                }
                if startup.is_none() && !publisher_busy && !more_starts {
                    // A fresh observer establishes its actual current cursor before
                    // any new job can publish. Later query errors keep that cursor.
                    let baselined = self.observation_initialized();
                    let candidate = ready
                        && baselined
                        && self.state.publication_active().is_ok()
                        && timers.precedes(single);
                    // With no active child, each parked Single owns one credit.
                    // Extra credits may belong to callers queued after this
                    // drain but before a new post. Recheck on the next poll.
                    // Later commands cannot postpone an already-due timer.
                    let now = Instant::now();
                    let defer = candidate
                        && self.state.command_credits.load(Ordering::Acquire) > pending.len()
                        && timers.became_due(drain_started, now);
                    let periodic = candidate && timers.next().is_some_and(|due| due <= now);
                    if !defer && (periodic || !pending.is_empty()) {
                        dispatch_pending = self
                            .poll_dispatch(
                                &mut publisher,
                                &mut timers,
                                &mut pending,
                                periodic.then_some(now),
                                baselined,
                            )
                            .is_pending();
                    }
                }
            }
            {
                let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                status.publishing = reserved.is_some() || !manual.is_empty() || timers.running();
                status.publisher_registering = timers.registering();
                status.publication_in_flight = publisher.busy();
                status.queued = self.observation.queue.len();
                status.revision = self.observation.revision;
                status.observation = self.observation.window.oldest();
                status.recovery_pending = self.observation.window.recovering();
                status.observation_window =
                    self.observation.window.status(self.observation.revision);
                status.metric_errors = self.metrics.errors;
            }
            let pause = if startup.is_some()
                || !manual.is_empty()
                || renewing
                || dispatch_pending
                || initialization.reading()
            {
                Duration::from_millis(2)
            } else if publisher.busy()
                || !timers.running()
                || !self.observation_initialized()
                || self.state.publication_active().is_err()
            {
                Duration::from_millis(50)
            } else if timers.registering() {
                // One outstanding ensure at a time, with a bounded poll rate.
                Duration::from_millis(2)
            } else {
                timers
                    .next()
                    .map(|next| next.saturating_duration_since(Instant::now()))
                    .unwrap_or(Duration::from_millis(50))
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
        status.publishing = false;
        status.publisher_registering = false;
        status.queued = self.observation.queue.len();
        status.metric_errors = self.metrics.errors;
    }
}
