// Operational logs are owned output, independent of metric reporting and consensus.
use std::{
    collections::VecDeque,
    fmt, io,
    path::PathBuf,
    sync::{Arc, Condvar, Mutex, MutexGuard},
    thread::JoinHandle,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::oneshot;

mod calendar;
mod channels;
mod console_filter;
pub use console_filter::ConsoleFilter;
mod cpu;
mod gc;
mod history;
pub use history::HistoryLayout;
mod metrics;
mod peers;
mod rate;
mod runtime;
pub use runtime::RuntimeSource;
mod sync;
#[cfg(test)]
mod tests;
mod worker;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Debug,
    Info,
    Notice,
    Warning,
    Error,
    Critical,
    Alert,
    Emergency,
    None,
}
impl Level {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "debug" => Self::Debug,
            "info" => Self::Info,
            "notice" => Self::Notice,
            "warning" => Self::Warning,
            "error" => Self::Error,
            "critical" => Self::Critical,
            "alert" => Self::Alert,
            "emergency" => Self::Emergency,
            "none" => Self::None,
            _ => return None,
        })
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Notice => "notice",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Critical => "critical",
            Self::Alert => "alert",
            Self::Emergency => "emergency",
            Self::None => "none",
        }
    }
    fn accepts(self, level: Self) -> bool {
        self != Self::None && level != Self::None && level >= self
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Sink {
    General,
    Mining,
    Pow,
    Sync,
    Database,
    Stratum,
    Metrics,
}
impl Sink {
    pub const ALL: [Self; 7] = [
        Self::General,
        Self::Mining,
        Self::Pow,
        Self::Sync,
        Self::Database,
        Self::Stratum,
        Self::Metrics,
    ];
    pub fn filename(self) -> &'static str {
        match self {
            Self::General => "aeternity.log",
            Self::Mining => "aeternity_mining.log",
            Self::Pow => "aeternity_pow_cuckoo.log",
            Self::Sync => "aeternity_sync.log",
            Self::Database => "aeternity_db_gc.log",
            Self::Stratum => "aestratum.log",
            Self::Metrics => "aeternity_metrics.log",
        }
    }
    fn default_level(self) -> Level {
        match self {
            Self::General | Self::Pow | Self::Sync => Level::Debug,
            _ => Level::Info,
        }
    }
    fn console(self) -> bool {
        matches!(self, Self::General | Self::Sync | Self::Database)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub root: PathBuf,
    // Absence preserves configured backend defaults; the schema default is not
    // substituted for an absent user logging.level by native check_env/2.
    pub level: Option<Level>,
    // Messages per wall-clock second, independent of queue capacity. This
    // bounds the Rust general file stream, not its console or an OTP bridge.
    pub hwm: Option<u64>,
    // Rust archive-compatibility policy. Absence discovers fresh/native
    // histories or requires an explicit choice for ambiguous legacy files.
    pub history_layout: Option<HistoryLayout>,
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub records: usize,
    pub bytes: usize,
    pub record_bytes: usize,
    pub file_bytes: u64,
    pub console: bool,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            records: 512,
            bytes: 4 << 20,
            record_bytes: 64 << 10,
            file_bytes: 4_194_303,
            console: true,
        }
    }
}
impl Limits {
    fn validate(self) -> Result<Self, Error> {
        if self.records == 0
            || self.records > 65_536
            || self.bytes == 0
            || self.bytes > 64 << 20
            || self.record_bytes == 0
            || self.record_bytes > self.bytes
            || self.record_bytes as u64 > self.file_bytes
            || self.file_bytes < 1024
            || self.file_bytes > 1 << 40
        {
            return Err(Error::Limits);
        }
        Ok(self)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClockError {
    UnixTimestamp,
    LocalOffset,
    LocalDateTime,
    InvalidCivilTime,
    Deadline,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Limits,
    Root,
    RootChanged,
    HistoryAmbiguous(Sink),
    HistoryLayoutChanged,
    HistoryRecord(Sink),
    Closed,
    Full,
    RecordTooLarge,
    Encoding,
    Clock(ClockError),
    Io(io::ErrorKind),
    Worker,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HistoryAmbiguous(sink) => write!(
                f,
                "operational logging: {} has unmarked archives; select logging.history_layout as native or legacy before opening",
                sink.filename()
            ),
            Self::HistoryLayoutChanged => write!(
                f,
                "operational logging: archive layout conflicts with existing history or the active logger; no layout migration was performed"
            ),
            Self::HistoryRecord(sink) => write!(
                f,
                "operational logging: {}.history-layout is incomplete or unsupported; preserve the archives and resolve the record before opening",
                sink.filename()
            ),
            _ => write!(f, "operational logging: {self:?}"),
        }
    }
}
impl std::error::Error for Error {}
impl From<ClockError> for Error {
    fn from(error: ClockError) -> Self {
        Self::Clock(error)
    }
}
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e.kind())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Status {
    pub running: bool,
    pub accepting: bool,
    pub joined: bool,
    pub accepted: u64,
    pub written: u64,
    pub filtered: u64,
    pub queue_dropped: u64,
    pub rate_dropped: u64,
    pub failed_records: u64,
    pub queued: usize,
    pub queued_bytes: usize,
    pub failure: Option<Error>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Accepted,
    Filtered,
}
struct Record {
    sink: Sink,
    level: Level,
    bytes: Vec<u8>,
    file: bool,
    console: bool,
    hwm: Option<u64>,
}
enum FlushReply {
    Async(oneshot::Sender<Result<(), Error>>),
    Blocking(std::sync::mpsc::SyncSender<Result<(), Error>>),
}
impl FlushReply {
    fn send(self, result: Result<(), Error>) {
        match self {
            Self::Async(send) => {
                let _ = send.send(result);
            }
            Self::Blocking(send) => {
                let _ = send.send(result);
            }
        }
    }
}
enum Queued {
    Record(Record),
    Flush(FlushReply),
}
struct State {
    settings: Settings,
    next_cpu_owner: Option<u64>,
    // aeu_log changes General and Sync console backends together. Database
    // console and every file retain their configured thresholds.
    console_filter: ConsoleFilter,
    queue: VecDeque<Queued>,
    status: Status,
}
struct Shared {
    state: Mutex<State>,
    wake: Condvar,
    limits: Limits,
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}
fn disposition(state: &State, limits: &Limits, sink: Sink, level: Level) -> (bool, bool) {
    let file = state
        .settings
        .level
        .unwrap_or(sink.default_level())
        .accepts(level);
    let console_filter = match sink {
        Sink::General | Sink::Sync => state.console_filter,
        _ => state.settings.level.unwrap_or(Level::Info).into(),
    };
    (
        file,
        limits.console && sink.console() && console_filter.accepts(level),
    )
}
#[derive(Clone)]
pub struct Handle(Arc<Shared>);
pub struct Owner {
    handle: Handle,
    worker: Option<JoinHandle<()>>,
}
impl Owner {
    pub fn open(settings: Settings, limits: Limits) -> Result<Self, Error> {
        Self::with_console(settings, limits, Box::new(io::stderr()))
    }
    fn with_console(
        settings: Settings,
        limits: Limits,
        console: Box<dyn io::Write + Send>,
    ) -> Result<Self, Error> {
        let limits = limits.validate()?;
        if !settings.root.is_absolute() {
            return Err(Error::Root);
        }
        if settings.hwm.is_some_and(|v| v < 50) {
            return Err(Error::Limits);
        }
        let outputs =
            worker::Outputs::open(&settings.root, limits, console, settings.history_layout)?;
        Self::start(settings, limits, outputs)
    }
    // Production callers validate policy and open all outputs before spawning.
    fn start(settings: Settings, limits: Limits, outputs: worker::Outputs) -> Result<Self, Error> {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                console_filter: settings.level.unwrap_or(Level::Info).into(),
                next_cpu_owner: Some(1),
                settings,
                queue: VecDeque::new(),
                status: Status {
                    running: true,
                    accepting: true,
                    ..Default::default()
                },
            }),
            wake: Condvar::new(),
            limits,
        });
        let thread_shared = shared.clone();
        let worker = std::thread::Builder::new()
            .name("ae-operational-log".into())
            .spawn(move || worker::run(thread_shared, outputs))
            .map_err(Error::from)?;
        Ok(Self {
            handle: Handle(shared),
            worker: Some(worker),
        })
    }
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
    pub async fn shutdown(mut self) -> Result<Status, Error> {
        self.handle.close();
        let thread = self.worker.take().expect("owned worker");
        let handle = self.handle.clone();
        // The blocking task owns join even if this async waiter is dropped.
        tokio::task::spawn_blocking(move || joined(thread, handle))
            .await
            .map_err(|_| Error::Worker)?
    }
}
fn joined(thread: JoinHandle<()>, handle: Handle) -> Result<Status, Error> {
    let result = thread.join();
    let mut state = lock(&handle.0.state);
    state.status.running = false;
    state.status.accepting = false;
    state.status.joined = true;
    if result.is_err() {
        state.status.failure.get_or_insert(Error::Worker);
    }
    match state.status.failure.clone() {
        Some(error) => Err(error),
        None => Ok(state.status.clone()),
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.handle.close();
        // Explicit shutdown moves this join off the async thread. An abandoned
        // owner still closes and drains its file work; OS file stalls cannot be
        // preempted, and Drop may block until that already-owned I/O finishes.
        if let Some(thread) = self.worker.take() {
            let _ = joined(thread, self.handle.clone());
        }
    }
}
impl Handle {
    /// Check current output policy before constructing an optional diagnostic.
    /// `record` checks again, since a concurrent reload may change this policy.
    pub fn enabled(&self, sink: Sink, level: Level) -> bool {
        let state = lock(&self.0.state);
        let (file, console) = disposition(&state, &self.0.limits, sink, level);
        state.status.accepting && (file || console)
    }
    pub fn settings(&self) -> Settings {
        lock(&self.0.state).settings.clone()
    }
    pub fn status(&self) -> Status {
        lock(&self.0.state).status.clone()
    }
    pub fn configure(&self, settings: Settings) -> Result<(), Error> {
        let mut state = lock(&self.0.state);
        if !state.status.accepting {
            return Err(Error::Closed);
        }
        if state.settings.root != settings.root {
            return Err(Error::RootChanged);
        }
        if state.settings.history_layout != settings.history_layout {
            return Err(Error::HistoryLayoutChanged);
        }
        if settings.hwm.is_some_and(|v| v < 50) {
            return Err(Error::Limits);
        }
        // Already accepted bytes keep their disposition. Changing policy affects
        // later records and never silently discards an accepted queue prefix.
        // A committed captured-snapshot reload resets the temporary console
        // override too, including restoring Info when the user field is absent.
        state.console_filter = settings.level.unwrap_or(Level::Info).into();
        state.settings = settings;
        Ok(())
    }
    // aeu_log:set_console_log_level/1: return the lowest enabled General
    // console level and change General + Sync only. Accepted records already own
    // their file/console disposition; no I/O occurs under this policy lock.
    pub fn set_console_log_level(&self, level: Level) -> Result<Level, Error> {
        self.set_console_log_filter(level.into())
    }
    /// Change General and Sync console filtering, returning the lowest level
    /// enabled by their previous filter (None if empty), as native get_loglevel.
    /// This owner changes both outputs atomically; file and Database policies
    /// and the disposition of already admitted records remain intact.
    pub fn set_console_log_filter(&self, filter: ConsoleFilter) -> Result<Level, Error> {
        let mut state = lock(&self.0.state);
        if !state.status.accepting {
            return Err(Error::Closed);
        }
        Ok(std::mem::replace(&mut state.console_filter, filter).lowest_level())
    }
    pub fn record(&self, sink: Sink, level: Level, message: &str) -> Result<Admission, Error> {
        self.record_inner(sink, level, message, None)
    }

    fn record_inner(
        &self,
        sink: Sink,
        level: Level,
        message: &str,
        origin: Option<runtime::Origin>,
    ) -> Result<Admission, Error> {
        if message.len() > self.0.limits.record_bytes {
            return Err(Error::RecordTooLarge);
        }
        let mut state = lock(&self.0.state);
        if !state.status.accepting {
            return Err(Error::Closed);
        }
        let (file, console) = disposition(&state, &self.0.limits, sink, level);
        if (!file && !console)
            || origin.is_some_and(|o| !o.source.allows(level, state.settings.level))
        {
            state.status.filtered = state.status.filtered.saturating_add(1);
            return Ok(Admission::Filtered);
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let mut event = serde_json::json!({
            "time_ms": now.as_millis(),
            "level": level.name(),
            "sink": sink.filename(),
            "message": message
        });
        if let Some(origin) = origin {
            event["origin"] = origin.fields();
        }
        let mut bytes = serde_json::to_vec(&event).map_err(|_| Error::Encoding)?;
        bytes.push(b'\n');
        if bytes.len() > self.0.limits.record_bytes {
            return Err(Error::RecordTooLarge);
        }
        if state.queue.len() >= self.0.limits.records
            || bytes.len() > self.0.limits.bytes - state.status.queued_bytes
        {
            state.status.queue_dropped = state.status.queue_dropped.saturating_add(1);
            return Err(Error::Full);
        }
        let hwm = (sink == Sink::General)
            .then_some(state.settings.hwm)
            .flatten();
        state.status.queued_bytes += bytes.len();
        state.status.accepted = state.status.accepted.saturating_add(1);
        state.queue.push_back(Queued::Record(Record {
            sink,
            level,
            bytes,
            file,
            console,
            hwm,
        }));
        state.status.queued = state.queue.len();
        self.0.wake.notify_one();
        Ok(Admission::Accepted)
    }
    fn enqueue_flush(&self, reply: FlushReply) -> Result<(), Error> {
        let mut state = lock(&self.0.state);
        if !state.status.accepting {
            return Err(Error::Closed);
        }
        if state.queue.len() >= self.0.limits.records {
            return Err(Error::Full);
        }
        state.queue.push_back(Queued::Flush(reply));
        state.status.queued = state.queue.len();
        self.0.wake.notify_one();
        Ok(())
    }
    pub async fn flush(&self) -> Result<(), Error> {
        let (send, receive) = oneshot::channel();
        self.enqueue_flush(FlushReply::Async(send))?;
        receive.await.map_err(|_| Error::Worker)?
    }
    fn flush_blocking(&self) -> Result<(), Error> {
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        self.enqueue_flush(FlushReply::Blocking(send))?;
        receive.recv().map_err(|_| Error::Worker)?
    }
    pub fn close(&self) {
        let mut state = lock(&self.0.state);
        state.status.accepting = false;
        self.0.wake.notify_all();
    }
}
