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
    pub public_key: AccountPublicKey,
}
pub(super) trait Acquisition<S: repo::Read> {
    fn acquire(
        &mut self,
        view: &repo::View<S>,
        query: Query,
        shared: Option<Vec<MicroBlock>>,
    ) -> Result<calculations::Counts, Error>;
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
    ) -> Result<calculations::Counts, Error> {
        let micros = shared.map_or_else(|| query.generation.read(view), Ok)?;
        Ok(calculations::Counts::of(&micros, query.public_key))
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
enum Input<S> {
    Shared(Vec<MicroBlock>),
    Read(Box<repo::View<S>>),
}
struct Request<S> {
    identity: Identity,
    input: Input<S>,
}
struct Reply {
    identity: Identity,
    result: Result<calculations::Counts, Error>,
}
struct Child<S> {
    sender: mpsc::SyncSender<Request<S>>,
    replies: mpsc::Receiver<Reply>,
    thread: thread::JoinHandle<()>,
}
pub(super) struct Owner<S> {
    child: Option<Child<S>>,
    closing: Arc<AtomicBool>,
    admission_gate: Arc<Mutex<()>>,
    status: Status,
    observed: Arc<Mutex<Status>>,
    failure: Option<Error>,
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
            child: None,
            closing,
            admission_gate,
            observed,
            status: Status {
                joined: true,
                ..Default::default()
            },
            failure: None,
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
    // No timeout/detach: an in-progress backend call and its actual join can
    // block. Closing the bounded sender cannot invent a completed request.
    pub(super) fn finish(&mut self) {
        if let Some(child) = self.child.take() {
            drop(child.sender);
            let _ = child.thread.join();
        }
        self.status.running = false;
        self.status.in_flight = false;
        self.status.joined = true;
        self.publish();
    }
    fn terminal(&mut self, error: Error) -> Error {
        self.failure = Some(error.clone());
        error
    }
    fn lost(&mut self, budget: &mut RestartBudget, now: impl FnOnce() -> Instant) -> Error {
        // The child can only read/count, including on an unknown unwind. Join
        // precedes allowance accounting; no replacement occurs in this poll.
        self.finish();
        if self.closing.load(Ordering::Acquire) {
            return Error::Closed;
        }
        if !budget.allow(now()) {
            return self.terminal(Error::RestartExhausted);
        }
        self.status.restarts = self.status.restarts.saturating_add(1);
        self.publish();
        Error::StatisticsChildExited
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
        let thread = thread::Builder::new()
            .name("aemon-statistics-read".into())
            .spawn(move || {
                for request in requests {
                    #[cfg(feature = "test-support")]
                    if probe.at(super::test_support::StatisticsPoint::BeforeAcquisition) {
                        return;
                    }
                    let identity = request.identity;
                    // evaluate consumes/drops the moved bundle or cloned view before
                    // exposing only the three scalar counts to the parent.
                    let result = evaluate(request.input, identity.query);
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
            sender,
            replies,
            thread,
        });
        self.status.generation = generation;
        self.status.running = true;
        self.status.joined = false;
        self.publish();
        Ok(())
    }
    pub(super) fn query(
        &mut self,
        view: &repo::View<S>,
        query: Query,
        shared: Option<Vec<MicroBlock>>,
        budget: &mut RestartBudget,
        now: impl FnOnce() -> Instant,
    ) -> Result<calculations::Counts, Error> {
        // Share the monitor's close fence only through admission. Never hold it
        // during a backend result wait, child join or restart accounting.
        let admission_gate = self.admission_gate.clone();
        let admission = admission_gate.lock().unwrap_or_else(|e| e.into_inner());
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        if self.child.as_ref().is_some_and(|c| c.thread.is_finished()) {
            drop(admission);
            return Err(self.lost(budget, now));
        }
        if self.child.is_none() {
            self.start()?;
        }
        let request = self
            .status
            .requests
            .checked_add(1)
            .ok_or_else(|| self.terminal(Error::StatisticsProtocol))?;
        let identity = Identity {
            owner: self.status.generation,
            request,
            source: view.source().source_id(),
            snapshot_revision: view.status().revision,
            query,
        };
        let input = shared.map_or_else(|| Input::Read(Box::new(view.clone())), Input::Shared);
        let child = self.child.as_ref().expect("started child");
        if child.sender.send(Request { identity, input }).is_err() {
            drop(admission);
            return Err(self.lost(budget, now));
        }
        self.status.requests = request;
        self.status.in_flight = true;
        self.publish();
        drop(admission);
        let received = child.replies.recv();
        self.status.in_flight = false;
        let reply = match received {
            Ok(reply) => reply,
            Err(_) => return Err(self.lost(budget, now)),
        };
        if reply.identity != identity {
            self.finish();
            return Err(self.terminal(Error::StatisticsProtocol));
        }
        self.status.completed = self.status.completed.saturating_add(1);
        self.publish();
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        reply.result
    }
}
fn evaluate<S: repo::Read>(input: Input<S>, query: Query) -> Result<calculations::Counts, Error> {
    let micros = match input {
        Input::Shared(micros) => micros,
        Input::Read(view) => query.generation.read(&view)?,
    };
    Ok(calculations::Counts::of(&micros, query.public_key))
}
pub(super) struct Adapter<'a, S> {
    pub owner: &'a mut Owner<S>,
    pub budget: &'a mut RestartBudget,
}
impl<S: repo::Read + Send + 'static> Acquisition<S> for Adapter<'_, S> {
    fn acquire(
        &mut self,
        view: &repo::View<S>,
        query: Query,
        shared: Option<Vec<MicroBlock>>,
    ) -> Result<calculations::Counts, Error> {
        self.owner
            .query(view, query, shared, self.budget, Instant::now)
    }
}
