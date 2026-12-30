// Effect-free generation acquisition. The coordinator owns all metric effects,
// ordered frontiers, publication receipts and the logical restart allowance.
use super::{
    Error,
    observe::{calculations, data, limits},
    publisher_owner::RestartBudget,
};
use ae_chain::{
    block::{Block, MicroBlock},
    repository as repo,
};
use ae_codec::headers::HeaderMode;
use ae_types::{AccountPublicKey, Hash256};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::Poll,
    thread,
    time::Instant,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Status {
    pub running: bool,
    pub joined: bool,
    pub in_flight: bool,
    pub generation: u64,
    pub requests: u64,
    pub completed: u64,
    pub restarts: u64,
    pub interrupted: u64,
    pub initialization_failures: u64,
    pub registering: bool,
    pub acquisition_snapshot: Option<u64>,
    pub validation_snapshot: Option<u64>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Generation {
    Pow(u64),
    Pos(Option<Hash256>),
}
impl Generation {
    pub(super) fn of(block: &Block, mode: HeaderMode, height: u64) -> Self {
        if mode == HeaderMode::Hyperchain {
            Self::Pos(calculations::pos_previous_micro(&block.header()))
        } else {
            Self::Pow(height)
        }
    }
    pub(super) fn read<S: repo::Read>(
        self,
        view: &repo::View<S>,
    ) -> Result<Vec<MicroBlock>, Error> {
        match self {
            Self::Pos(Some(previous)) => match view.require_block(previous).map_err(data)? {
                Block::Micro(micro) => Ok(vec![micro]),
                _ => Err(Error::Data("hyperchain generation")),
            },
            Self::Pos(None) => Ok(vec![]),
            Self::Pow(height) => {
                let key = view
                    .canonical_key(height)
                    .map_err(data)?
                    .ok_or(Error::Data("canonical monitor generation"))?;
                let generation = repo::serving::generation(view, key, true, limits())
                    .map_err(data)?
                    .ok_or(Error::Data("monitor generation"))?;
                generation
                    .micros
                    .into_iter()
                    .map(|block| match block {
                        Block::Micro(micro) => Ok(micro),
                        _ => Err(Error::Data("generation microblock")),
                    })
                    .collect()
            }
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Query {
    pub event_revision: u64,
    pub event: Hash256,
    pub ordinal: u64,
    pub generation: Generation,
    pub public_key: Option<AccountPublicKey>,
}
pub(super) trait Acquisition<S: repo::Read> {
    fn acquire(
        &mut self,
        view: &repo::View<S>,
        query: Query,
        shared: Option<Vec<MicroBlock>>,
    ) -> Poll<Result<calculations::Counts, Error>>;
    fn can_share(&self) -> bool {
        true
    }
    fn new_attempt(&self) -> bool {
        true
    }
    fn yielded(&self) -> bool {
        false
    }
    fn retain(&mut self, _accepts: impl Fn(Query) -> bool) {}
}
#[cfg(test)]
pub(super) struct Inline;
#[cfg(test)]
impl<S: repo::Read> Acquisition<S> for Inline {
    fn acquire(
        &mut self,
        view: &repo::View<S>,
        query: Query,
        shared: Option<Vec<MicroBlock>>,
    ) -> Poll<Result<calculations::Counts, Error>> {
        Poll::Ready(
            shared
                .map_or_else(|| query.generation.read(view), Ok)
                .map(|micros| calculations::Counts::of(&micros, query.public_key)),
        )
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Identity {
    owner: u64,
    request: u64,
    source: u64,
    snapshot_revision: u64,
    query: Query,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Witness {
    Pow {
        key: Hash256,
        closing: Hash256,
    },
    Pos {
        event: Hash256,
        previous: Option<Hash256>,
    },
}
impl Witness {
    fn read<S: repo::Read>(view: &repo::View<S>, query: Query) -> Result<Self, Error> {
        match query.generation {
            Generation::Pow(height) => {
                let key = view
                    .canonical_key(height)
                    .map_err(data)?
                    .ok_or(Error::Data("statistics generation key"))?;
                let next = height.checked_add(1).ok_or(Error::StatisticsProtocol)?;
                let closing = view
                    .canonical_key(next)
                    .map_err(data)?
                    .ok_or(Error::Data("statistics closing key"))?;
                Ok(Self::Pow { key, closing })
            }
            Generation::Pos(previous) => Ok(Self::Pos {
                event: query.event,
                previous,
            }),
        }
    }
}
struct Input<S> {
    view: Box<repo::View<S>>,
    shared: Option<Vec<MicroBlock>>,
}
struct Request<S> {
    identity: Identity,
    input: Input<S>,
}
struct Acquired {
    counts: calculations::Counts,
    witness: Witness,
}
struct Reply {
    identity: Identity,
    result: Result<Acquired, Error>,
}
struct Active {
    identity: Identity,
    result: Option<Result<Acquired, Error>>,
    obsolete: bool,
}
struct Child<S> {
    sender: Option<mpsc::SyncSender<Request<S>>>,
    replies: mpsc::Receiver<Reply>,
    thread: thread::JoinHandle<()>,
}
#[derive(Clone, Copy)]
enum Filter {
    Launch,
    Restarted(Option<AccountPublicKey>),
}
pub(super) struct Owner<S> {
    filter: Filter,
    child: Option<Child<S>>,
    active: Option<Active>,
    closing: Arc<AtomicBool>,
    admission_gate: Arc<Mutex<()>>,
    status: Status,
    observed: Arc<Mutex<Status>>,
    failure: Option<Error>,
    notice: Option<Error>,
    deferred: bool,
    dispatched: bool,
    #[cfg(feature = "test-support")]
    probe: super::test_support::StatisticsProbe,
}
impl<S> Owner<S> {
    pub(super) fn new(
        closing: Arc<AtomicBool>,
        admission_gate: Arc<Mutex<()>>,
        observed: Arc<Mutex<Status>>,
        #[cfg(feature = "test-support")] probe: super::test_support::StatisticsProbe,
    ) -> Self {
        let owner = Self {
            filter: Filter::Launch,
            child: None,
            active: None,
            closing,
            admission_gate,
            status: Status {
                joined: true,
                ..Default::default()
            },
            observed,
            failure: None,
            notice: None,
            deferred: false,
            dispatched: false,
            #[cfg(feature = "test-support")]
            probe,
        };
        owner.publish();
        owner
    }
    fn publish(&self) {
        *self.observed.lock().unwrap_or_else(|e| e.into_inner()) = self.status.clone();
    }
    pub(super) fn status(&self) -> Status {
        self.status.clone()
    }
    pub(super) fn failure(&self) -> Option<&Error> {
        self.failure.as_ref()
    }
    pub(super) fn take_notice(&mut self) -> Option<Error> {
        self.notice.take()
    }
    pub(super) fn joined(&self) -> bool {
        self.child.is_none() && self.active.is_none()
    }
    fn terminal(&mut self, error: Error) -> Error {
        self.failure = Some(error.clone());
        if let Some(child) = &mut self.child {
            child.sender.take();
        }
        error
    }
    fn discard(&mut self) {
        if let Some(active) = &mut self.active {
            active.obsolete = true;
            if active.result.is_some() {
                self.active = None;
            }
        }
    }
    pub(super) fn retain(&mut self, accepts: impl Fn(Query) -> bool) {
        if self
            .active
            .as_ref()
            .is_some_and(|a| !accepts(a.identity.query))
        {
            self.discard();
        }
    }
    pub(super) fn take_error(&mut self) -> Option<(Query, Error)> {
        if self.closing.load(Ordering::Acquire) {
            self.discard();
            return None;
        }
        let active = self.active.as_mut()?;
        if active.obsolete || !active.result.as_ref().is_some_and(Result::is_err) {
            return None;
        }
        let active = self.active.take().expect("error slot");
        self.deferred = true;
        Some((
            active.identity.query,
            active.result.expect("ready error").err().expect("error"),
        ))
    }
    // Used only after the normal loop has observed quiescence, or as a final
    // ownership fallback. A backend that never returns cannot be forcibly joined.
    pub(super) fn finish(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.sender.take();
            let _ = child.thread.join();
            // A single request can still finish between the last poll and join.
            // Count its reply without delivering a result during shutdown.
            if let Ok(reply) = child.replies.try_recv() {
                self.accept_reply(reply, true);
            }
        }
        self.active = None;
        self.status.registering = false;
        self.status.running = false;
        self.status.in_flight = false;
        self.status.joined = true;
        self.publish();
    }
    fn begin_restart(&mut self, budget: &mut RestartBudget, now: impl FnOnce() -> Instant) -> bool {
        if !budget.allow(now()) {
            self.status.registering = false;
            self.terminal(Error::RestartExhausted);
            return false;
        }
        self.status.registering = true;
        self.status.restarts = self.status.restarts.saturating_add(1);
        true
    }

    // Failed child initialization is another permanent-child restart. Share
    // the publisher's allowance and repeat init on a later coordinator tick.
    pub(super) fn registration_done(
        &mut self,
        account: Result<Option<AccountPublicKey>, Error>,
        budget: &mut RestartBudget,
        now: impl FnOnce() -> Instant,
    ) -> bool {
        use crate::configuration::updates::{CacheError, PublishError};
        self.status.registering = false;
        if !self.closing.load(Ordering::Acquire) {
            match account {
                Ok(account) => self.filter = Filter::Restarted(account),
                Err(
                    error @ (Error::StatisticsMetricConflict(_)
                    | Error::MetricRegistrationTimeout(_)
                    | Error::MetricRegistrationUnavailable(_)
                    | Error::Configuration(CacheError::Publication(
                        PublishError::Resolution(_),
                    ))),
                ) => {
                    self.status.initialization_failures =
                        self.status.initialization_failures.saturating_add(1);
                    self.notice = Some(error);
                    self.begin_restart(budget, now);
                }
                Err(error) => {
                    self.terminal(error);
                }
            }
        }
        self.publish();
        self.status.registering
    }

    #[cfg(all(test, feature = "test-support"))]
    pub(super) fn poll(&mut self, budget: &mut RestartBudget, now: impl FnOnce() -> Instant) {
        if self.poll_supervised(budget, now) {
            // Isolated acquisition tests have no registry or live settings.
            self.status.registering = false;
            self.publish();
        }
    }
    // Called once per coordinator tick, even when no fresh snapshot is available.
    // No blocking receive/send/join of a still-running thread is permitted here.
    // True reports one supervisor-approved restart to the effects owner.
    pub(super) fn poll_supervised(
        &mut self,
        budget: &mut RestartBudget,
        now: impl FnOnce() -> Instant,
    ) -> bool {
        let mut restart = false;
        self.deferred = false;
        self.dispatched = false;
        let closing = self.closing.load(Ordering::Acquire);
        if closing {
            if let Some(child) = &mut self.child {
                child.sender.take();
            }
            self.discard();
        }
        self.receive(closing);
        if self.child.as_ref().is_some_and(|c| c.thread.is_finished()) {
            // The thread may have queued its final reply after the first probe.
            self.receive(closing);
            let mut child = self.child.take().expect("finished child");
            child.sender.take();
            let _ = child.thread.join();
            self.status.running = false;
            self.status.joined = true;
            self.status.in_flight = false;
            if closing {
                self.active = None;
            } else if self.failure.is_none() {
                restart = self.begin_restart(budget, now);
                let error = if restart {
                    Error::StatisticsChildExited
                } else {
                    Error::RestartExhausted
                };
                self.deferred = true;
                match &mut self.active {
                    Some(a) if a.obsolete => {
                        self.active = None;
                        self.notice = Some(error);
                    }
                    Some(a) if a.result.is_none() => {
                        if restart {
                            self.status.interrupted = self.status.interrupted.saturating_add(1);
                        }
                        a.result = Some(Err(error));
                    }
                    _ => self.notice = Some(error),
                }
            }
        }
        if closing && self.child.is_none() {
            self.active = None;
        }
        self.publish();
        restart
    }
    fn accept_reply(&mut self, reply: Reply, closing: bool) {
        if self
            .active
            .as_ref()
            .is_none_or(|a| a.identity != reply.identity)
        {
            self.terminal(Error::StatisticsProtocol);
        } else {
            self.status.completed = self.status.completed.saturating_add(1);
            self.status.in_flight = false;
            let active = self.active.as_mut().expect("matched slot");
            if active.obsolete || closing {
                self.active = None;
            } else {
                active.result = Some(reply.result);
            }
        }
    }
    fn receive(&mut self, closing: bool) {
        let received = self.child.as_ref().map(|c| c.replies.try_recv());
        match received {
            Some(Ok(reply)) => self.accept_reply(reply, closing),
            Some(Err(mpsc::TryRecvError::Disconnected)) => {
                // Thread-local destruction may still be running. Wait for
                // is_finished, not merely channel disconnect, before joining.
                if let Some(child) = &mut self.child {
                    child.sender.take();
                }
            }
            Some(Err(mpsc::TryRecvError::Empty)) | None => (),
        }
    }
    fn can_admit(&self) -> bool {
        self.active.is_none()
            && !self.status.registering
            && !self.deferred
            && self.failure.is_none()
            && !self.closing.load(Ordering::Acquire)
            && self
                .child
                .as_ref()
                .is_none_or(|c| c.sender.is_some() && !c.thread.is_finished())
    }
}
impl<S> Drop for Owner<S> {
    fn drop(&mut self) {
        self.finish();
    }
}
impl<S: repo::Read + Send + 'static> Owner<S> {
    fn start(&mut self) -> Result<(), Error> {
        let generation = self
            .status
            .generation
            .checked_add(1)
            .ok_or_else(|| self.terminal(Error::StatisticsProtocol))?;
        let (sender, requests) = mpsc::sync_channel::<Request<S>>(1);
        let (reply, replies) = mpsc::sync_channel(1);
        #[cfg(feature = "test-support")]
        let probe = self.probe.clone();
        let filter = self.filter;
        let thread = thread::Builder::new()
            .name("aemon-statistics-read".into())
            .spawn(move || {
                for request in requests {
                    #[cfg(feature = "test-support")]
                    if probe.at(super::test_support::StatisticsPoint::BeforeAcquisition) {
                        return;
                    }
                    let identity = request.identity;
                    // All inputs, including the shared Reader's final join, are
                    // dropped before a scalar completion is exposed to the parent.
                    let result = evaluate(request.input, identity.query, filter);
                    if reply.send(Reply { identity, result }).is_err() {
                        return;
                    }
                    #[cfg(feature = "test-support")]
                    if probe.at(super::test_support::StatisticsPoint::AfterReply) {
                        return;
                    }
                }
            })
            .map_err(|_| self.terminal(Error::StatisticsStartFailed))?;
        self.child = Some(Child {
            sender: Some(sender),
            replies,
            thread,
        });
        self.status.generation = generation;
        self.status.running = true;
        self.status.joined = false;
        self.publish();
        Ok(())
    }
    // Existing calculation/recovery unit tests drive a whole logical callback.
    // This convenience is absent from production builds; the new scheduling
    // cases exercise Adapter directly and never use this waiting bridge.
    #[cfg(all(test, feature = "test-support"))]
    pub(super) fn query(
        &mut self,
        view: &repo::View<S>,
        query: Query,
        mut shared: Option<Vec<MicroBlock>>,
        budget: &mut RestartBudget,
        now: impl FnOnce() -> Instant,
    ) -> Result<calculations::Counts, Error> {
        let sample = now();
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        loop {
            self.poll(budget, || sample);
            if self.closing.load(Ordering::Acquire) {
                if self.joined() {
                    return Err(Error::Closed);
                }
            } else {
                if let Some((_, error)) = self.take_error() {
                    return Err(error);
                }
                let ready = self.active.as_ref().is_some_and(|a| {
                    a.identity.query == query && a.result.as_ref().is_some_and(Result::is_ok)
                });
                if !ready && let Some(error) = self.take_notice() {
                    return Err(error);
                }
                if let Poll::Ready(result) = self.acquire(view, query, shared.take()) {
                    return result;
                }
            }
            assert!(
                Instant::now() < deadline,
                "statistics unit completion deadline"
            );
            std::thread::yield_now();
        }
    }

    fn acquire(
        &mut self,
        view: &repo::View<S>,
        query: Query,
        shared: Option<Vec<MicroBlock>>,
    ) -> Poll<Result<calculations::Counts, Error>> {
        if self.closing.load(Ordering::Acquire) {
            return Poll::Ready(Err(Error::Closed));
        }
        if let Some(error) = &self.failure {
            return Poll::Ready(Err(error.clone()));
        }
        if self.status.registering {
            return Poll::Pending;
        }
        if let Some(active) = &self.active {
            if active.obsolete || active.identity.query != query {
                return Poll::Pending;
            }
            let Some(Ok(acquired)) = &active.result else {
                return Poll::Pending;
            };
            if active.identity.source != view.source().source_id() {
                return Poll::Ready(Err(self.terminal(Error::StatisticsProtocol)));
            }
            self.status.validation_snapshot = Some(view.status().revision);
            let witness = match Witness::read(view, query) {
                Ok(witness) => witness,
                Err(error) => {
                    self.publish();
                    return Poll::Ready(Err(error));
                }
            };
            if witness != acquired.witness {
                self.active = None;
                self.deferred = true;
                self.publish();
                return Poll::Pending;
            }
            let counts = acquired.counts;
            self.active = None;
            self.publish();
            return Poll::Ready(Ok(counts));
        }
        if !self.can_admit() {
            return Poll::Pending;
        }
        let gate = self.admission_gate.clone();
        let _admission = gate.lock().unwrap_or_else(|e| e.into_inner());
        if self.closing.load(Ordering::Acquire) {
            return Poll::Ready(Err(Error::Closed));
        }
        if self.child.is_none()
            && let Err(error) = self.start()
        {
            return Poll::Ready(Err(error));
        }
        let Some(request) = self.status.requests.checked_add(1) else {
            return Poll::Ready(Err(self.terminal(Error::StatisticsProtocol)));
        };
        let identity = Identity {
            owner: self.status.generation,
            request,
            source: view.source().source_id(),
            snapshot_revision: view.status().revision,
            query,
        };
        let request = Request {
            identity,
            input: Input {
                view: Box::new(view.clone()),
                shared,
            },
        };
        match self
            .child
            .as_ref()
            .expect("started child")
            .sender
            .as_ref()
            .expect("open sender")
            .try_send(request)
        {
            Ok(()) => {
                self.active = Some(Active {
                    identity,
                    result: None,
                    obsolete: false,
                });
                self.status.requests = identity.request;
                self.status.in_flight = true;
                self.status.acquisition_snapshot = Some(identity.snapshot_revision);
                self.dispatched = true;
                self.publish();
                Poll::Pending
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                self.child.as_mut().expect("child").sender.take();
                self.deferred = true;
                Poll::Pending
            }
            Err(mpsc::TrySendError::Full(_)) => {
                Poll::Ready(Err(self.terminal(Error::StatisticsProtocol)))
            }
        }
    }
}
fn evaluate<S: repo::Read>(
    input: Input<S>,
    query: Query,
    filter: Filter,
) -> Result<Acquired, Error> {
    let Input { view, shared } = input;
    let micros = shared.map_or_else(|| query.generation.read(&view), Ok)?;
    let witness = Witness::read(&view, query)?;
    let account = match filter {
        Filter::Launch => query.public_key,
        Filter::Restarted(account) => account,
    };
    let counts = calculations::Counts::of(&micros, account);
    Ok(Acquired { counts, witness })
}
pub(super) struct Adapter<'a, S> {
    pub owner: &'a mut Owner<S>,
}
impl<S: repo::Read + Send + 'static> Acquisition<S> for Adapter<'_, S> {
    fn acquire(
        &mut self,
        view: &repo::View<S>,
        query: Query,
        shared: Option<Vec<MicroBlock>>,
    ) -> Poll<Result<calculations::Counts, Error>> {
        self.owner.acquire(view, query, shared)
    }
    fn can_share(&self) -> bool {
        self.owner.can_admit()
    }
    fn new_attempt(&self) -> bool {
        self.owner.can_admit()
    }
    fn yielded(&self) -> bool {
        self.owner.dispatched
    }
    fn retain(&mut self, accepts: impl Fn(Query) -> bool) {
        self.owner.retain(accepts);
    }
}
