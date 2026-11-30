// Continuous native Stratum work lifecycle. Database publication precedes
// notification; backpressure retains one exact undelivered publication.
use super::*;
use ae_storage::snapshots;
use ae_sync::chain::pow::{
    group, preparation, producer,
    stratum::{Prepared, Preparer},
};
use ae_types::AccountPublicKey;
use std::sync::atomic::{AtomicBool, Ordering};

mod source;
pub use source::Source;

pub enum Miner {
    Fixed(AccountPublicKey),
    Managed(ae_sync::keys::Client),
    Coordinated(ae_sync::chain::pow::producer::Client),
    Supervised(Source),
}
struct Identity {
    key: Option<AccountPublicKey>,
    producer: Option<group::GenerationId>,
    owner: u64,
    candidate_revision: Option<u64>,
    eligible: bool,
}
enum RegistrationAttempt {
    Unmanaged,
    Accepted(producer::Registration),
    Busy,
    Stale,
}
struct Registration {
    candidate: ae_stratum::candidate::Candidate,
    ticket: Option<producer::Registration>,
}
impl Identity {
    fn token(&self) -> Option<(u64, group::GenerationId)> {
        self.producer.map(|p| (self.owner, p))
    }
}
impl Miner {
    fn register(
        &self,
        candidate: &ae_stratum::candidate::Candidate,
        producer: Option<(u64, group::GenerationId)>,
        revision: Option<u64>,
    ) -> Result<RegistrationAttempt, Error> {
        let controller = match self {
            Self::Fixed(_) | Self::Managed(_) => return Ok(RegistrationAttempt::Unmanaged),
            Self::Coordinated(controller) => controller.clone(),
            Self::Supervised(source) => {
                let Some((owner, group)) = source.current() else {
                    return Ok(RegistrationAttempt::Stale);
                };
                let Some(current) = group.current() else {
                    return Ok(RegistrationAttempt::Stale);
                };
                if producer != Some((owner, current.id)) {
                    return Ok(RegistrationAttempt::Stale);
                }
                current.producer
            }
        };
        let Some(revision) = revision else {
            return Ok(RegistrationAttempt::Stale);
        };
        match controller.register_stratum(candidate, revision) {
            Ok(Some(ticket)) => Ok(RegistrationAttempt::Accepted(ticket)),
            Ok(None) => Ok(RegistrationAttempt::Busy),
            Err(producer::Error::Closed) => Ok(RegistrationAttempt::Stale),
            Err(error) => Err(Error::ProductionController(error)),
        }
    }
    fn current(&self, parent: Option<ae_types::Hash256>) -> Result<Identity, Error> {
        if let Self::Supervised(source) = self {
            let Some((owner, group)) = source.current() else {
                return Ok(Identity {
                    key: None,
                    producer: None,
                    owner: 0,
                    candidate_revision: None,
                    eligible: false,
                });
            };
            let current = group.current();
            let current = current.filter(|g| {
                let s = g.producer.status();
                s.running && s.accepting
            });
            let Some(current) = current else {
                return Ok(Identity {
                    key: None,
                    producer: None,
                    owner,
                    candidate_revision: None,
                    eligible: false,
                });
            };
            let parent = parent.unwrap_or_else(|| current.producer.status().top);
            return match current.producer.candidate_identity(parent) {
                Ok(candidate) => Ok(Identity {
                    key: candidate.key,
                    producer: Some(current.id),
                    owner,
                    candidate_revision: Some(candidate.revision),
                    eligible: candidate.stratum_eligible,
                }),
                Err(
                    producer::Error::Closed | producer::Error::Keys(ae_sync::keys::Error::Stopped),
                ) => Ok(Identity {
                    key: None,
                    producer: None,
                    owner,
                    candidate_revision: None,
                    eligible: false,
                }),
                Err(error) => Err(Error::ProductionController(error)),
            };
        }
        if let Self::Coordinated(producer) = self {
            let candidate = producer
                .candidate_identity(parent.unwrap_or_else(|| producer.status().top))
                .map_err(Error::ProductionController)?;
            return Ok(Identity {
                key: candidate.key,
                producer: None,
                owner: 0,
                candidate_revision: Some(candidate.revision),
                eligible: candidate.stratum_eligible,
            });
        }
        let key = match self {
            Self::Fixed(key) => Some(*key),
            Self::Managed(keys) => {
                let info = keys.info();
                if !info.running || !info.accepting {
                    return Err(Error::ProductionKeys(ae_sync::keys::Error::Stopped));
                }
                Some(info.keys.candidate)
            }
            Self::Coordinated(_) | Self::Supervised(_) => unreachable!(),
        };
        Ok(Identity {
            key,
            producer: None,
            owner: 0,
            candidate_revision: None,
            eligible: true,
        })
    }
}
pub struct Inputs {
    pub snapshots: snapshots::Owner,
    pub preparation: ae_chain::repository::pow::key::Limits,
    pub miner: Miner,
    pub beneficiary: AccountPublicKey,
    pub release_info: u32,
    pub retry: Duration,
    pub cleanup_interval: Duration,
    pub cache_age: Duration,
}
impl Inputs {
    pub fn new(
        snapshots: snapshots::Owner,
        miner: AccountPublicKey,
        beneficiary: AccountPublicKey,
    ) -> Self {
        Self::with_miner(snapshots, Miner::Fixed(miner), beneficiary)
    }
    pub fn managed(
        snapshots: snapshots::Owner,
        keys: ae_sync::keys::Client,
        beneficiary: AccountPublicKey,
    ) -> Self {
        Self::with_miner(snapshots, Miner::Managed(keys), beneficiary)
    }
    pub fn coordinated(
        snapshots: snapshots::Owner,
        producer: ae_sync::chain::pow::producer::Client,
        beneficiary: AccountPublicKey,
    ) -> Self {
        Self::with_miner(snapshots, Miner::Coordinated(producer), beneficiary)
    }
    pub fn supervised(
        snapshots: snapshots::Owner,
        group: impl Into<Source>,
        beneficiary: AccountPublicKey,
    ) -> Self {
        Self::with_miner(snapshots, Miner::Supervised(group.into()), beneficiary)
    }
    fn with_miner(
        snapshots: snapshots::Owner,
        miner: Miner,
        beneficiary: AccountPublicKey,
    ) -> Self {
        Self {
            snapshots,
            preparation: Default::default(),
            miner,
            beneficiary,
            release_info: 0,
            retry: Duration::from_millis(100),
            cleanup_interval: Duration::from_secs(900),
            cache_age: Duration::from_secs(900),
        }
    }
}
#[derive(Debug, Clone, Default)]
pub struct Status {
    pub running: bool,
    pub waiting_for_services: bool,
    pub preparing: Option<preparation::Id>,
    pub miner: Option<AccountPublicKey>,
    pub waiting_for_identity: bool,
    pub waiting_for_consensus: bool,
    pub producer: Option<group::GenerationId>,
    pub producer_changes: u64,
    pub producer_root: Option<u64>,
    pub published: u64,
    pub broadcasts: u64,
    pub queued: u64,
    pub closed_connections: u64,
    pub stale: u64,
    pub retries: u64,
    pub feed_gaps: u64,
    pub cleanups: u64,
    pub waiting_broadcast: bool,
    pub waiting_registration: bool,
    pub last_error: Option<String>,
    pub last: Option<journal::Publication>,
}
pub(super) struct Shared {
    stopped: AtomicBool,
    services: Mutex<Option<services::Client>>,
    status: Mutex<Status>,
}
impl Shared {
    pub(super) fn status(&self) -> Status {
        self.status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub(super) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }
    pub(super) fn attach(&self, services: services::Client) -> Result<(), Error> {
        if services.is_closed() || self.stopped.load(Ordering::Acquire) {
            return Err(Error::Configuration);
        }
        let mut current = self.services.lock().unwrap_or_else(|e| e.into_inner());
        if current.is_some() {
            return Err(Error::Configuration);
        }
        *current = Some(services);
        Ok(())
    }
}
#[derive(Debug)]
pub struct Report {
    pub status: Status,
    pub last_preparation: Option<Result<Prepared, ae_sync::chain::pow::stratum::Error>>,
    pub pending_publication: Option<journal::Publication>,
    pub last_registration: Option<Result<bool, producer::Error>>,
}
pub(super) struct Worker {
    pub shared: Arc<Shared>,
    builder: Preparer,
    config: Inputs,
    clock: Arc<dyn Clock>,
    task: Option<preparation::Task>,
    task_reset: u64,
    source_producer: Option<(u64, group::GenerationId)>,
    task_producer: Option<(u64, group::GenerationId)>,
    source_candidates: Option<u64>,
    source_eligible: bool,
    task_candidates: Option<u64>,
    last: Option<Result<Prepared, ae_sync::chain::pow::stratum::Error>>,
    registering: Option<Registration>,
    last_registration: Option<Result<bool, producer::Error>>,
    pending: Option<journal::Publication>,
    retry_at: Instant,
    cleanup_at: Instant,
    pub refresh_requested: bool,
}
impl Worker {
    pub(super) fn submit(
        &self,
        admitter: &Admitter,
        solution: &ae_stratum::candidate::Sealed,
        now: u64,
        default_strict: bool,
    ) -> Result<Option<Admission>, Error> {
        let controller = match &self.config.miner {
            Miner::Coordinated(controller) => Some(controller.clone()),
            Miner::Supervised(source) => {
                let Some((_, group)) = source.current() else {
                    return Ok(None);
                };
                let Some(current) = group.current() else {
                    return Ok(None);
                };
                Some(current.producer)
            }
            Miner::Fixed(_) | Miner::Managed(_) => None,
        };
        if let Some(controller) = controller {
            return match controller.queue_stratum(admitter, solution, now) {
                Ok(value) => Ok(value),
                Err(producer::Error::Closed) => Ok(None),
                Err(producer::Error::Admission(error)) => Err(Error::Chain(error)),
                Err(error) => Err(Error::ProductionController(error)),
            };
        }
        admitter
            .submit(solution, now, default_strict)
            .map(Some)
            .map_err(Error::Chain)
    }
    pub fn new(admitter: &Admitter, config: Inputs, clock: Arc<dyn Clock>) -> Result<Self, Error> {
        if config.retry.is_zero()
            || config.retry > Duration::from_secs(3600)
            || config.cleanup_interval.is_zero()
            || config.cleanup_interval > Duration::from_secs(86400)
            || config.cache_age.is_zero()
            || config.cache_age > Duration::from_secs(86400)
        {
            return Err(Error::Configuration);
        }
        let bound = match &config.miner {
            Miner::Coordinated(p) => p.uses_snapshots(&config.snapshots),
            Miner::Supervised(g) => g.uses_snapshots(&config.snapshots),
            _ => true,
        };
        if !bound {
            return Err(Error::ProductionController(
                ae_sync::chain::pow::producer::Error::Binding,
            ));
        }
        let mut identity = config.miner.current(None)?;
        let builder = admitter
            .preparer(config.snapshots.clone(), config.preparation)
            .map_err(Error::PreparationSetup)?;
        identity.eligible &= builder.stratum_eligible(None).map_err(Error::Chain)?;
        let cleanup_at = Instant::now() + config.cleanup_interval;
        Ok(Self {
            shared: Arc::new(Shared {
                stopped: AtomicBool::new(false),
                services: Mutex::new(None),
                status: Mutex::new(Status {
                    running: true,
                    waiting_for_consensus: !identity.eligible,
                    waiting_for_services: true,
                    producer: identity.producer,
                    producer_root: identity.token().map(|(root, _)| root),
                    ..Default::default()
                }),
            }),
            builder,
            config,
            clock,
            task: None,
            task_reset: 0,
            source_producer: identity.token(),
            task_producer: None,
            source_candidates: identity.candidate_revision,
            source_eligible: identity.eligible,
            task_candidates: None,
            last: None,
            registering: None,
            last_registration: None,
            pending: None,
            retry_at: Instant::now(),
            cleanup_at,
            refresh_requested: true,
        })
    }
    fn update(&self, f: impl FnOnce(&mut Status)) {
        f(&mut self.shared.status.lock().unwrap_or_else(|e| e.into_inner()));
    }
    fn backoff(&mut self, message: String) {
        let mut end = message.len().min(4096);
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        self.update(|s| {
            s.retries += 1;
            s.last_error = Some(message[..end].to_owned());
        });
        self.retry_at = Instant::now() + self.config.retry;
    }
    fn millis(&self) -> Result<u64, Error> {
        u64::try_from(self.clock.unix_millis())
            .map_err(|_| Error::Mining("production clock outside u64"))
    }
    fn date(&self) -> Result<Date, Error> {
        Date::from_unix_millis(self.millis()?).map_err(|e| Error::Storage(e.into()))
    }
    pub fn stop(&mut self) {
        self.shared.stop();
        self.cancel_registration();
        if let Some(task) = &self.task {
            task.request_cancel();
        }
    }
    fn cancel_registration(&mut self) {
        if let Some(registration) = self.registering.take()
            && let Some(ticket) = registration.ticket
        {
            ticket.cancel();
            self.last_registration = ticket.poll();
        }
        self.update(|s| s.waiting_registration = false);
    }
    // Retire conductor authority without restarting Stratum accounting or TCP.
    // Accepted admissions/payouts keep their existing tickets; only unclaimed
    // work and undelivered notifications lose authority on producer replacement
    // or explicit Stop. The accounting epoch and original receipts survive.
    pub(super) fn refresh_source(
        &mut self,
        writer: &mut storage::Writer,
        epoch: &journal::Epoch,
        limits: journal::Limits,
    ) -> Result<(), Error> {
        let identity = self.identity(None)?;
        self.bind_source(writer, epoch, limits, &identity)
    }
    fn identity(&self, parent: Option<ae_types::Hash256>) -> Result<Identity, Error> {
        let mut identity = self.config.miner.current(parent)?;
        identity.eligible &= self
            .builder
            .stratum_eligible(parent)
            .map_err(Error::Chain)?;
        Ok(identity)
    }
    fn bind_source(
        &mut self,
        writer: &mut storage::Writer,
        epoch: &journal::Epoch,
        limits: journal::Limits,
        identity: &Identity,
    ) -> Result<(), Error> {
        if self.source_producer != identity.token()
            || self.source_candidates != identity.candidate_revision
            || self.source_eligible != identity.eligible
        {
            self.cancel_registration();
            if let Some(task) = &self.task {
                task.request_cancel();
            }
            retry(writer, |w| w.retire_work(epoch, limits))?;
            self.pending.take();
            let changed_producer = self.source_producer != identity.token();
            self.source_producer = identity.token();
            self.source_candidates = identity.candidate_revision;
            self.source_eligible = identity.eligible;
            self.refresh_requested = true;
            self.retry_at = Instant::now();
            self.update(|s| {
                s.producer = identity.producer;
                s.producer_root = identity.token().map(|(root, _)| root);
                s.producer_changes += u64::from(changed_producer);
                s.waiting_broadcast = false;
            });
        }
        Ok(())
    }
    pub fn tick(
        &mut self,
        writer: &mut storage::Writer,
        epoch: &journal::Epoch,
        limits: journal::Limits,
        mut frame: journal::Frame,
        enabled: bool,
    ) -> Result<(), Error> {
        if !enabled {
            self.stop();
        }
        let running = !self.shared.stopped.load(Ordering::Acquire);
        let identity = if running {
            self.identity(frame.top)?
        } else {
            Identity {
                key: None,
                producer: self.source_producer.map(|(_, p)| p),
                owner: self.source_producer.map_or(0, |(root, _)| root),
                candidate_revision: self.source_candidates,
                eligible: self.source_eligible,
            }
        };
        if self.source_producer != identity.token()
            || self.source_candidates != identity.candidate_revision
            || self.source_eligible != identity.eligible
        {
            self.bind_source(writer, epoch, limits, &identity)?;
            frame = retry(writer, |w| w.refresh_work(epoch, limits))?;
        }
        let miner = identity.key;
        self.update(|s| {
            s.running = running;
            s.waiting_for_identity = running && miner.is_none();
            s.waiting_for_consensus = running && !identity.eligible;
            s.feed_gaps += u64::from(frame.gap);
        });
        if let Some(task) = &self.task
            && (!running
                || !identity.eligible
                || frame.reset_revision != self.task_reset
                || self.task_producer != self.source_producer
                || self.task_candidates != self.source_candidates)
        {
            task.request_cancel();
        }
        let usable = running
            && identity.eligible
            && self.task_reset == frame.reset_revision
            && self.task_producer == self.source_producer
            && self.task_candidates == self.source_candidates;
        let completion = self.task.as_mut().and_then(preparation::Task::try_result);
        if let Some(done) = completion {
            self.task.take();
            self.update(|s| s.preparing = None);
            self.last = Some(Prepared::from_completion(done));
            match self.last.as_ref().expect("completed preparation") {
                Ok(prepared) if usable && frame.top == Some(prepared.parent()) => {
                    self.registering = Some(Registration {
                        candidate: prepared.candidate().as_ref().clone(),
                        ticket: None,
                    });
                }
                Ok(_) => self.update(|s| s.stale += 1),
                Err(_) if !usable && running => self.update(|s| s.stale += 1),
                Err(error) if running => self.backoff(format!("{error:?}")),
                Err(_) => {}
            }
        }
        self.poll_registration(writer, epoch, limits, &frame, usable)?;
        let waiting = self.registering.is_some();
        self.update(|s| s.waiting_registration = waiting);
        if !running {
            return Ok(());
        }
        if Instant::now() >= self.cleanup_at {
            let before = self
                .millis()?
                .saturating_sub(self.config.cache_age.as_millis() as u64);
            let before = Date::from_unix_millis(before).map_err(|e| Error::Storage(e.into()))?;
            retry(writer, |w| w.cleanup_work(epoch, before, limits))?;
            self.cleanup_at = Instant::now() + self.config.cleanup_interval;
            self.update(|s| s.cleanups += 1);
        }
        let services = self
            .shared
            .services
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        self.update(|s| s.waiting_for_services = services.is_none());
        let Some(services) = services else {
            return Ok(());
        };
        if !identity.eligible || Instant::now() < self.retry_at {
            return Ok(());
        }
        if let Some(publication) = &self.pending {
            // Re-read after publication and after any pressure delay. The
            // cached last receipt alone cannot revive retired active work.
            let current = retry(writer, |w| w.refresh_work(epoch, limits))?;
            if !current.info.active.contains(&publication.candidate) {
                self.pending.take();
                self.update(|s| s.stale += 1);
            } else {
                let work = publication
                    .candidate
                    .work()
                    .map_err(|_| Error::Mining("production work encoding"))?;
                if self.shared.stopped.load(Ordering::Acquire) {
                    return Ok(());
                }
                match services.broadcast(ae_stratum::session::Chain::Block(work)) {
                    Ok(result) => {
                        self.pending.take();
                        self.update(|s| {
                            s.broadcasts += 1;
                            s.queued += result.queued as u64;
                            s.closed_connections += result.closed as u64;
                            s.last_error = None;
                        });
                    }
                    Err(services::Error::Busy | services::Error::Limit) => {
                        self.backoff("Stratum notification capacity".into());
                        self.update(|s| s.waiting_broadcast = true);
                        return Ok(());
                    }
                    Err(_) if self.shared.stopped.load(Ordering::Acquire) => return Ok(()),
                    Err(error) => return Err(Error::Services(error)),
                }
            }
            self.update(|s| s.waiting_broadcast = self.pending.is_some());
            // The frame predates this publication. Obtain a fresh frame on
            // the next tick instead of launching a duplicate preparation.
            return Ok(());
        }
        if self.task.is_some()
            || self.registering.is_some()
            || frame.info.counts[0] != 0
            || frame.info.counts[1] != 0
        {
            return Ok(());
        }
        let needs = frame.info.active.is_empty()
            || (self.refresh_requested
                && frame
                    .info
                    .active
                    .first()
                    .is_some_and(|c| Some(c.parent()) != frame.top));
        if !needs {
            self.refresh_requested = false;
            return Ok(());
        }
        let Some(parent) = frame.top else {
            return Ok(());
        };
        let Some(miner) = miner else {
            return Ok(());
        };
        let request = preparation::Request {
            parent,
            // Capture the current candidate key for each new preparation.
            // An accepted task retains that key even if promotion follows.
            miner,
            beneficiary: self.config.beneficiary,
            release_info: self.config.release_info,
        };
        match self.builder.start(request, self.clock.clone()) {
            Ok(task) => {
                self.update(|s| {
                    s.preparing = Some(task.id());
                    s.miner = Some(request.miner);
                });
                self.task_reset = frame.reset_revision;
                self.task_producer = self.source_producer;
                self.task_candidates = self.source_candidates;
                self.task = Some(task);
            }
            Err(error) => self.backoff(format!("{error:?}")),
        }
        Ok(())
    }
    fn poll_registration(
        &mut self,
        writer: &mut storage::Writer,
        epoch: &journal::Epoch,
        limits: journal::Limits,
        frame: &journal::Frame,
        usable: bool,
    ) -> Result<(), Error> {
        if !usable {
            if self.registering.is_some() {
                self.cancel_registration();
                self.update(|s| s.stale += 1);
            }
            return Ok(());
        }
        let Some(mut registration) = self.registering.take() else {
            return Ok(());
        };
        let result = if let Some(ticket) = &registration.ticket {
            ticket.poll()
        } else {
            if frame.top != Some(registration.candidate.parent()) {
                self.update(|s| s.stale += 1);
                return Ok(());
            }
            if Instant::now() < self.retry_at {
                self.registering = Some(registration);
                return Ok(());
            }
            match self.config.miner.register(
                &registration.candidate,
                self.task_producer,
                self.task_candidates,
            )? {
                RegistrationAttempt::Unmanaged => Some(Ok(true)),
                RegistrationAttempt::Accepted(ticket) => {
                    let result = ticket.poll();
                    registration.ticket = Some(ticket);
                    result
                }
                RegistrationAttempt::Busy => {
                    self.backoff("Stratum candidate registration capacity".into());
                    self.registering = Some(registration);
                    return Ok(());
                }
                RegistrationAttempt::Stale => Some(Ok(false)),
            }
        };
        let Some(result) = result else {
            self.registering = Some(registration);
            return Ok(());
        };
        self.last_registration = Some(result.clone());
        match result {
            Ok(true) => (),
            Ok(false) | Err(producer::Error::Closed) => {
                self.update(|s| s.stale += 1);
                return Ok(());
            }
            Err(error) => return Err(Error::ProductionController(error)),
        }
        // Only an acknowledged registration may enter the durable work journal.
        // A queued receipt remains owned across pressure and never gets requeued.
        let sequence = frame
            .info
            .last
            .as_ref()
            .map_or(Some(1), |p| p.sequence.checked_add(1))
            .ok_or(Error::Mining("production sequence exhausted"))?;
        let date = self.date()?;
        let publication = retry(writer, |w| {
            w.publish_work(
                epoch,
                sequence,
                registration.candidate.clone(),
                date,
                limits,
            )
        })?;
        self.update(|s| {
            s.last = Some(publication.clone());
            s.published += u64::from(publication.published);
        });
        self.refresh_requested = false;
        if publication.published {
            self.pending = Some(publication);
        } else {
            self.update(|s| s.stale += 1);
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) fn task_finished(&self) -> bool {
        self.task
            .as_ref()
            .is_some_and(preparation::Task::is_finished)
    }
    pub fn finish(mut self) -> Report {
        self.stop();
        if let Some(task) = self.task.take()
            && let Some(done) = task.wait()
        {
            self.last = Some(Prepared::from_completion(done));
        }
        self.update(|s| {
            s.running = false;
            s.preparing = None;
            s.waiting_broadcast = self.pending.is_some();
        });
        Report {
            status: self.shared.status(),
            last_preparation: self.last.take(),
            pending_publication: self.pending.take(),
            last_registration: self.last_registration.take(),
        }
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.stop(); /* Task Drop cancels and joins before releasing snapshots. */
    }
}
