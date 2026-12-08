//! Isolated ordinary mempool sampling; application/current-pool selection is supplied.
//! Sample timers and delayed reports are separate bounded messages.
use crate::{
    feedback,
    scalar::{self, Bounds, History, Thresholds},
};
use num_bigint::BigInt;
#[cfg(test)]
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
pub mod cpu;
mod engine;
pub mod group;
mod subscription;
mod timing;
pub use subscription::Subscription;
pub use timing::Timing;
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

struct Mempool<S> {
    source: S,
    thresholds: Thresholds,
    history: History,
}
impl<S: Source> Mempool<S> {
    fn level(&self) -> BigInt {
        self.thresholds.level(self.history.latest())
    }
}
impl<S: Source> engine::Callback for Mempool<S> {
    type Value = BigInt;
    type SampleError = SampleError;
    type Report = BigInt;
    fn sample(&mut self) -> Result<(), SampleError> {
        self.source.sample().and_then(|size| {
            self.history
                .record(Some(&size.total()))
                .map_err(|_| SampleError::Limit)
        })
    }
    fn latest(&self) -> Option<&BigInt> {
        self.history.latest()
    }
    fn history_len(&self) -> usize {
        self.history.len()
    }
    fn report(&self) -> BigInt {
        self.level()
    }
    fn publish(&self, feedback: &feedback::Handle, level: &BigInt) -> Result<(), feedback::Error> {
        feedback.set_local(KEY, level)
    }
}
#[derive(Clone)]
pub struct Handle(engine::Handle<BigInt, SampleError>);
impl Handle {
    pub fn status(&self) -> Status {
        let s = self.0.status();
        Status {
            samples: s.samples,
            successful: s.successful,
            sample_errors: s.sample_errors,
            reports: s.reports,
            redundant_reports: s.redundant_reports,
            history_len: s.history_len,
            latest: s.latest,
            level: s.report,
            modified: s.modified,
            last_sample_error: s.last_sample_error,
            failure: s.failure,
            closed: s.closed,
            joined: s.joined,
        }
    }
    /// Admission means queued, not sampled. Close may discard queued events.
    pub fn trigger(&self) -> Result<(), Error> {
        self.0.trigger()
    }
    /// Subscribe to committed local mempool levels; no initial replay.
    pub fn subscribe(&self) -> Result<Subscription<BigInt>, Error> {
        self.0.subscribe()
    }
    pub fn close(&self) {
        self.0.close();
    }
}
pub struct Owner(engine::Owner<BigInt, SampleError>);
impl Owner {
    pub fn new(
        source: impl Source,
        feedback: feedback::Handle,
        settings: Settings,
    ) -> Result<Self, Error> {
        Self::with_timing(source, feedback, settings, Timing::default())
    }
    /// Select startup timing while retaining the caller-owned feedback gate.
    pub fn with_timing(
        source: impl Source,
        feedback: feedback::Handle,
        settings: Settings,
        timing: Timing,
    ) -> Result<Self, Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Driver)?;
        let (thresholds, history, pending_events) = prepare(settings)?;
        Ok(Self(engine::Owner::start(
            runtime,
            Mempool {
                source,
                thresholds,
                history,
            },
            feedback,
            pending_events,
            timing,
        )?))
    }
    pub fn handle(&self) -> Handle {
        Handle(self.0.handle())
    }
    pub fn close(&self) {
        self.0.close();
    }
    pub async fn finish(&self) -> Result<(), Error> {
        self.0.finish().await
    }
    pub async fn shutdown(self) -> Result<(), Error> {
        self.finish().await
    }
}
#[cfg(test)]
mod tests;
