//! Isolated ordinary mempool sampling; application/current-pool selection is supplied.
//! The fixed sample timer and the default zero-delay report are separate messages.
use crate::{
    feedback,
    scalar::{self, Bounds, History, Thresholds},
};
use num_bigint::BigInt;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, mpsc, watch},
    task::JoinHandle,
    time::Instant,
};

const PERIOD: Duration = Duration::from_secs(10);
const HISTORY: usize = 10;
const KEY: &[u8] = b"mempool.size";

/// Native missing ETS tables each contribute a successful zero. Counts are
/// converted separately before addition; there is no machine-integer sum.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Size {
    pub not_visited: Option<usize>,
    pub visited: Option<usize>,
}
impl Size {
    fn total(self) -> BigInt {
        BigInt::from(self.not_visited.unwrap_or(0)) + BigInt::from(self.visited.unwrap_or(0))
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SampleError {
    Read,
    Limit,
}

/// Resolve current pool ownership inside every call. No pool/database dependency
/// or cached application worker is introduced in this crate.
pub trait Source: Send + 'static {
    fn sample(&mut self) -> Result<Size, SampleError>;
}
impl<F> Source for F
where
    F: FnMut() -> Result<Size, SampleError> + Send + 'static,
{
    fn sample(&mut self) -> Result<Size, SampleError> {
        self()
    }
}

pub struct Settings {
    pub thresholds: Thresholds,
    pub bounds: Bounds,
    /// Local retained-event allowance, not the native mailbox's capacity.
    pub pending_events: usize,
}
impl Settings {
    /// The native module's final fallback. An application adapter must first
    /// resolve user configuration and schema defaults, which can differ.
    pub fn native_fallback(bounds: Bounds, pending_events: usize) -> Result<Self, Error> {
        Ok(Self {
            thresholds: Thresholds::new(
                (1..=10).map(|n| ((n * 1000).into(), n.into())).collect(),
                bounds,
            )?,
            bounds,
            pending_events,
        })
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Closed,
    Capacity,
    Clock,
    Driver,
    Scalar(scalar::Error),
    Feedback(feedback::Error),
}
impl From<scalar::Error> for Error {
    fn from(value: scalar::Error) -> Self {
        Self::Scalar(value)
    }
}

/// Bounded scalar diagnostics. History and all values retain scalar allowances;
/// counters saturate and do not change scheduling or feedback decisions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Status {
    pub samples: u64,
    pub successful: u64,
    pub sample_errors: u64,
    pub reports: u64,
    pub redundant_reports: u64,
    pub history_len: usize,
    pub latest: Option<BigInt>,
    pub level: BigInt,
    pub modified: bool,
    pub last_sample_error: Option<SampleError>,
    pub failure: Option<Error>,
    pub closed: bool,
    pub joined: bool,
}
struct Shared {
    closed: AtomicBool,
    stop: watch::Sender<bool>,
    status: Mutex<Status>,
}
impl Shared {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.status.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        self.stop.send_replace(true);
    }
    fn failed(&self, error: Error) {
        self.status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .failure = Some(error);
        self.close();
    }
}
#[derive(Clone, Copy)]
enum Event {
    Sample,
    Report,
}
#[derive(Clone)]
pub struct Handle {
    sender: mpsc::Sender<Event>,
    shared: Arc<Shared>,
}
impl Handle {
    pub fn status(&self) -> Status {
        self.shared
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    /// Like an ordinary trigger_sample cast: admission means queued, not sampled.
    /// Close may discard queued events; finish joins all in-progress callbacks.
    pub fn trigger(&self) -> Result<(), Error> {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        self.sender.try_send(Event::Sample).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Error::Capacity,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })
    }
    pub fn close(&self) {
        self.shared.close();
    }
}
struct Tasks {
    ticker: JoinHandle<Result<(), Error>>,
    worker: JoinHandle<Result<(), Error>>,
    ticker_result: Option<Result<(), Error>>,
    worker_result: Option<Result<(), Error>>,
}
pub struct Owner {
    handle: Handle,
    tasks: AsyncMutex<Tasks>,
}
fn prepare(settings: Settings) -> Result<(Thresholds, History, usize), Error> {
    if settings.pending_events == 0
        || settings.pending_events > settings.bounds.entries
        || settings.thresholds.pairs().len() > settings.bounds.entries
    {
        return Err(Error::Configuration);
    }
    // Revalidate already-owned threshold values before copying them under
    // this sampler's allowance, independently of the creator's allowance.
    for (threshold, level) in settings.thresholds.pairs() {
        if threshold.bits() > settings.bounds.integer_bits
            || level.bits() > settings.bounds.integer_bits
        {
            return Err(scalar::Error::Limit.into());
        }
    }
    let thresholds = Thresholds::new(settings.thresholds.pairs().to_vec(), settings.bounds)?;
    let history = History::new(HISTORY, settings.bounds)?;
    Ok((thresholds, history, settings.pending_events))
}
pub fn validate(settings: Settings) -> Result<(), Error> {
    prepare(settings).map(|_| ())
}
impl Owner {
    pub fn new(
        source: impl Source,
        feedback: feedback::Handle,
        settings: Settings,
    ) -> Result<Self, Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Driver)?;
        let (thresholds, history, pending_events) = prepare(settings)?;
        let first = Instant::now().checked_add(PERIOD).ok_or(Error::Clock)?;
        let (sender, receiver) = mpsc::channel(pending_events);
        let (stop, _) = watch::channel(false);
        let shared = Arc::new(Shared {
            closed: AtomicBool::new(false),
            stop,
            status: Mutex::new(Status::default()),
        });
        let ticker = runtime.spawn(tick(shared.clone(), sender.clone(), first));
        let worker = runtime.spawn(work(
            shared.clone(),
            sender.clone(),
            receiver,
            source,
            feedback,
            thresholds,
            history,
        ));
        Ok(Self {
            handle: Handle { sender, shared },
            tasks: AsyncMutex::new(Tasks {
                ticker,
                worker,
                ticker_result: None,
                worker_result: None,
            }),
        })
    }
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
    pub fn close(&self) {
        self.handle.close();
    }
    pub async fn finish(&self) -> Result<(), Error> {
        self.close();
        let mut tasks = self.tasks.lock().await;
        // Retain both JoinHandles across cancellation; attempt both joins even
        // if one task returned an error. The feedback gate remains caller-owned.
        if tasks.ticker_result.is_none() {
            tasks.ticker_result = Some(
                (&mut tasks.ticker)
                    .await
                    .map_err(|_| Error::Driver)
                    .and_then(|r| r),
            );
        }
        if tasks.worker_result.is_none() {
            tasks.worker_result = Some(
                (&mut tasks.worker)
                    .await
                    .map_err(|_| Error::Driver)
                    .and_then(|r| r),
            );
        }
        let result = tasks
            .worker_result
            .unwrap()
            .and(tasks.ticker_result.unwrap());
        let mut status = self
            .handle
            .shared
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        status.joined = true;
        if let Err(error) = result {
            status.failure = Some(error);
        }
        result
    }
    pub async fn shutdown(self) -> Result<(), Error> {
        self.finish().await
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.close();
        let tasks = self.tasks.get_mut();
        tasks.ticker.abort();
        tasks.worker.abort();
    }
}

async fn tick(
    shared: Arc<Shared>,
    sender: mpsc::Sender<Event>,
    mut next: Instant,
) -> Result<(), Error> {
    let mut stop = shared.stop.subscribe();
    loop {
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        tokio::select! {
            biased;
            _ = stop.changed() => return Ok(()),
            _ = tokio::time::sleep_until(next) => {},
        }
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Err(error) = sender.try_send(Event::Sample) {
            let error = match error {
                mpsc::error::TrySendError::Full(_) => Error::Capacity,
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            };
            shared.failed(error);
            return Err(error);
        }
        next = match next.checked_add(PERIOD) {
            Some(next) => next,
            None => {
                shared.failed(Error::Clock);
                return Err(Error::Clock);
            }
        };
        // Absolute cadence: an overdue next deadline remains due. No skipped
        // samples or completion-relative rearming; exact native interleaving of
        // independently spawned trigger casts still requires runtime evidence.
        tokio::task::yield_now().await;
    }
}

async fn work(
    shared: Arc<Shared>,
    sender: mpsc::Sender<Event>,
    mut receiver: mpsc::Receiver<Event>,
    mut source: impl Source,
    feedback: feedback::Handle,
    thresholds: Thresholds,
    mut history: History,
) -> Result<(), Error> {
    let mut stop = shared.stop.subscribe();
    let mut modified = false;
    let mut level = BigInt::from(0);
    loop {
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let event = tokio::select! {
            biased;
            _ = stop.changed() => return Ok(()),
            event = receiver.recv() => match event { Some(e) => e, None => return Ok(()) },
        };
        match event {
            Event::Sample => {
                // No sampler mutex is held while the supplied pool adapter runs.
                // A synchronous adapter must return for orderly shutdown to join.
                let result = source.sample().and_then(|size| {
                    history
                        .record(Some(&size.total()))
                        .map_err(|_| SampleError::Limit)
                });
                level = thresholds.level(history.latest());
                modified = true;
                {
                    let mut status = shared.status.lock().unwrap_or_else(|e| e.into_inner());
                    status.samples = status.samples.saturating_add(1);
                    match result {
                        Ok(()) => {
                            status.successful = status.successful.saturating_add(1);
                            status.last_sample_error = None;
                        }
                        Err(e) => {
                            status.sample_errors = status.sample_errors.saturating_add(1);
                            status.last_sample_error = Some(e);
                        }
                    }
                    status.history_len = history.len();
                    status.latest = history.latest().cloned();
                    status.level = level.clone();
                    status.modified = true;
                }
                if shared.closed.load(Ordering::Acquire) {
                    return Ok(());
                }
                // Default send_after(0) is a separate later update message. Every
                // calc queues one; do not collapse Sample messages into latest.
                if let Err(error) = sender.try_send(Event::Report) {
                    let error = match error {
                        mpsc::error::TrySendError::Full(_) => Error::Capacity,
                        mpsc::error::TrySendError::Closed(_) => Error::Closed,
                    };
                    shared.failed(error);
                    return Err(error);
                }
            }
            Event::Report => {
                if !modified {
                    let mut status = shared.status.lock().unwrap_or_else(|e| e.into_inner());
                    status.redundant_reports = status.redundant_reports.saturating_add(1);
                    continue;
                }
                modified = false;
                shared
                    .status
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .modified = false;
                if let Err(error) = feedback.set_local(KEY, &level) {
                    let error = Error::Feedback(error);
                    shared.failed(error);
                    return Err(error);
                }
                let mut status = shared.status.lock().unwrap_or_else(|e| e.into_inner());
                status.reports = status.reports.saturating_add(1);
            }
        }
    }
}

#[cfg(test)]
mod tests;
