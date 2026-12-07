// Owned aedevmode application; its consensus commands remain in ae-sync.
pub use crate::configuration::dev_mode::Settings;
pub use crate::configuration::updates::publication::State as PublicationState;
pub(crate) mod event_log;
mod owner;
mod policy;
use ae_chain::publication::Kind;
use ae_sync::chain::on_demand::{control::Command, service};
pub(crate) use owner::Owner;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::Instant,
};
use tokio::sync::{oneshot, watch};

pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> Instant;
}
#[derive(Default)]
pub struct SystemClock;
impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}
#[derive(Clone)]
pub(crate) struct Config {
    settings: Settings,
    clock: Arc<dyn Clock>,
    logging: Option<crate::operational_log::Handle>,
}
impl Config {
    pub(crate) fn new(settings: Settings) -> Self {
        Self {
            settings,
            clock: Arc::new(SystemClock),
            logging: None,
        }
    }
    pub(crate) fn logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        self.logging = logging;
    }
    pub(crate) fn clock(&mut self, clock: Arc<dyn Clock>) {
        self.clock = clock;
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Closed,
    Unavailable,
    Busy,
    Capacity,
    UnsupportedConsensus,
    BootstrapFailed { command_id: u64 },
    Configuration(crate::configuration::resolution::Error),
    Pool(ae_storage::pool::worker::Error),
    Command(service::Error),
    Data(&'static str),
    FeedGap { source: &'static str, missed: u64 },
    ChangedPool,
    PoolGenerationGap { expected: u64, actual: u64 },
    WorkerPanicked,
    JoinFailed,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Status {
    pub running: bool,
    pub joined: bool,
    pub joining: bool,
    pub initialized: bool,
    pub publication: PublicationState,
    pub settings: Settings,
    pub outstanding_controls: usize,
    pub command_in_flight: bool,
    pub pending_hashes: usize,
    pub admitted_commands: u64,
    pub completed_commands: u64,
    pub unsuccessful_commands: u64,
    pub bootstrap_commands: u64,
    pub timer_commands: u64,
    pub transaction_commands: u64,
    pub enable_commands: u64,
    pub pool_peeks: u64,
    pub pool_events: u64,
    pub top_events: u64,
    pub revision: Option<u64>,
    pub key_deadline: Option<Instant>,
    pub micro_deadline: Option<Instant>,
    pub last_command_id: Option<u64>,
    pub failure: Option<Error>,
}
#[derive(Debug)]
pub enum Reply {
    Applied,
    Settings(Settings),
    Command(Arc<service::Completion>),
}
enum Request {
    Read,
    Interval(Kind, u64),
    Auto(bool),
    Emit(Command),
}
struct Credit(Arc<AtomicUsize>);
impl Drop for Credit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
struct Response {
    sender: oneshot::Sender<Result<Reply, Error>>,
    _credit: Arc<Credit>,
}
impl Response {
    fn send(self, result: Result<Reply, Error>) {
        let _ = self.sender.send(result);
    }
}
struct Control {
    request: Request,
    response: Response,
}
pub struct Ticket {
    receiver: oneshot::Receiver<Result<Reply, Error>>,
    _credit: Arc<Credit>,
}
impl Ticket {
    pub async fn wait(self) -> Result<Reply, Error> {
        self.receiver.await.map_err(|_| Error::Closed)?
    }
}
#[derive(Clone)]
pub struct Handle {
    permit: crate::configuration::updates::publication::Permit,
    controls: mpsc::SyncSender<Control>,
    credits: Arc<AtomicUsize>,
    closing: Arc<AtomicBool>,
    gate: Arc<Mutex<()>>,
    state: Arc<Mutex<Status>>,
    notify: watch::Sender<()>,
    observed: watch::Receiver<()>,
}
impl Handle {
    fn lock(&self) -> std::sync::MutexGuard<'_, Status> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn update(&self, change: impl FnOnce(&mut Status)) {
        let mut state = self.lock();
        let before = state.clone();
        change(&mut state);
        let changed = *state != before;
        drop(state);
        if changed {
            self.notify.send_replace(());
        }
    }
    pub fn status(&self) -> Status {
        let mut status = self.lock().clone();
        status.publication = self.permit.state();
        status.outstanding_controls = self.credits.load(Ordering::Acquire);
        status
    }
    pub async fn changed(&mut self) -> Result<Status, Error> {
        self.observed.changed().await.map_err(|_| Error::Closed)?;
        Ok(self.status())
    }
    fn active(&self) -> Result<(), Error> {
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        match self.permit.state() {
            PublicationState::Active => Ok(()),
            PublicationState::Pending | PublicationState::Ready => Err(Error::Unavailable),
            PublicationState::Discarded => Err(Error::Closed),
        }
    }
    fn send(&self, request: Request) -> Result<Ticket, Error> {
        let _gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(request, Request::Read) {
            if self.closing.load(Ordering::Acquire) {
                return Err(Error::Closed);
            }
        } else {
            self.active()?;
        }
        self.credits
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < 8).then_some(n + 1)
            })
            .map_err(|_| Error::Busy)?;
        let credit = Arc::new(Credit(self.credits.clone()));
        let (sender, receiver) = oneshot::channel();
        self.controls
            .try_send(Control {
                request,
                response: Response {
                    sender,
                    _credit: credit.clone(),
                },
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => Error::Busy,
                mpsc::TrySendError::Disconnected(_) => Error::Closed,
            })?;
        Ok(Ticket {
            receiver,
            _credit: credit,
        })
    }
    pub fn settings(&self) -> Result<Ticket, Error> {
        self.send(Request::Read)
    }
    pub fn set_keyblock_interval(&self, seconds: u64) -> Result<Ticket, Error> {
        self.send(Request::Interval(Kind::Key, seconds))
    }
    pub fn set_microblock_interval(&self, seconds: u64) -> Result<Ticket, Error> {
        self.send(Request::Interval(Kind::Micro, seconds))
    }
    pub fn auto_emit_microblocks(&self, enabled: bool) -> Result<Ticket, Error> {
        self.send(Request::Auto(enabled))
    }
    pub fn emit_keyblocks(&self, count: u64) -> Result<Ticket, Error> {
        if count == 0 || count > 1024 {
            return Err(Error::Capacity);
        }
        self.send(Request::Emit(Command::Blocks {
            count: count as i64,
            kind: ae_sync::chain::on_demand::control::Kind::Key,
        }))
    }
    pub fn emit_microblock(&self) -> Result<Ticket, Error> {
        self.send(Request::Emit(Command::Micro))
    }
    pub fn mine_until_txs_on_chain(
        &self,
        hashes: Vec<ae_types::Hash256>,
        maximum: u64,
    ) -> Result<Ticket, Error> {
        if hashes.len() > 1024 || maximum == 0 || maximum > 1024 {
            return Err(Error::Capacity);
        }
        self.send(Request::Emit(Command::Until {
            hashes: hashes.into_iter().map(|h| h.0.to_vec()).collect(),
            maximum,
        }))
    }
    pub(crate) fn close(&self) {
        let _gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
        self.closing.store(true, Ordering::Release);
        self.notify.send_replace(());
    }
}
