//! Explicit CPU reading types. Host acquisition is opt-in; no default owner.
//! Bounded callback/history with a caller-owned feedback gate.
pub mod counters;
pub mod host;
pub mod unavailable;

use super::engine;
use crate::{
    feedback,
    scalar::{Bounds, Indicator},
};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::{cmp::Ordering, collections::VecDeque};

const HISTORY: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FiniteF64(f64);
impl FiniteF64 {
    pub fn new(value: f64) -> Result<Self, SampleError> {
        if value.is_finite() {
            Ok(Self(value))
        } else {
            Err(SampleError::NonFinite)
        }
    }
    pub fn get(self) -> f64 {
        self.0
    }
}
#[derive(Clone, Debug, PartialEq)]
pub enum Number {
    Integer(BigInt),
    Float(FiniteF64),
}
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Number(Number),
    Undefined,
}
/// Projection of utilization fields, not a general Erlang-term codec.
#[derive(Debug)]
pub enum Reading {
    PerCpu(Vec<Number>),
    NonList,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadError {
    Read,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SampleError {
    Read(ReadError),
    EmptyCpuList,
    Limit,
    NonFinite,
    NumericDomain,
}
/// Caller allocations and synchronous read latency are outside sampler bounds.
pub trait Source: Send + 'static {
    fn read(&mut self) -> Result<Reading, ReadError>;
    /// Explicit unavailable-service metadata for operational diagnostics.
    /// A non-list result or read failure alone never declares unavailability.
    fn unavailable_reason(&self) -> Option<unavailable::Reason> {
        None
    }
}
impl<F> Source for F
where
    F: FnMut() -> Result<Reading, ReadError> + Send + 'static,
{
    fn read(&mut self) -> Result<Reading, ReadError> {
        self()
    }
}

/// CPU sample thresholds retain their supplied order and duplicate entries.
#[derive(Debug)]
pub struct Levels(Vec<(Number, BigInt)>);
impl Levels {
    pub fn new(pairs: Vec<(Number, BigInt)>, bounds: Bounds) -> Result<Self, SampleError> {
        let levels = Self(pairs);
        levels.check(bounds)?;
        Ok(levels)
    }
    pub fn pairs(&self) -> &[(Number, BigInt)] {
        &self.0
    }
    fn check(&self, bounds: Bounds) -> Result<(), SampleError> {
        check_bounds(bounds)?;
        if self.0.len() > bounds.entries {
            return Err(SampleError::Limit);
        }
        for (threshold, level) in &self.0 {
            threshold.check(bounds.integer_bits)?;
            if level.bits() > bounds.integer_bits {
                return Err(SampleError::Limit);
            }
        }
        Ok(())
    }
    fn level(&self, latest: &Value) -> BigInt {
        let mut level = BigInt::from(0);
        for (threshold, next) in &self.0 {
            if let Value::Number(value) = latest
                && value.compare(threshold) == Ordering::Less
            {
                break;
            }
            // Native atom undefined sorts after all numeric thresholds.
            level = next.clone();
        }
        level
    }
}
pub struct Settings {
    pub levels: Levels,
    pub bounds: Bounds,
    pub pending_events: usize,
}
impl Settings {
    /// Construct settings only; no source or sampler is created implicitly.
    pub fn native_fallback(bounds: Bounds, pending_events: usize) -> Result<Self, Error> {
        Ok(Self {
            levels: Levels::new(
                vec![
                    (Number::Integer(80.into()), 1.into()),
                    (Number::Integer(90.into()), 2.into()),
                    (Number::Integer(100.into()), 3.into()),
                ],
                bounds,
            )
            .map_err(Error::Sample)?,
            bounds,
            pending_events,
        })
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Initialization(ReadError),
    Sample(SampleError),
    Runtime(super::Error),
}
fn check_bounds(bounds: Bounds) -> Result<(), SampleError> {
    let maximum = Bounds::default();
    if bounds.entries == 0
        || bounds.entries > maximum.entries
        || bounds.integer_bits == 0
        || bounds.integer_bits > maximum.integer_bits
    {
        return Err(SampleError::Limit);
    }
    Ok(())
}
pub(super) fn prepare(settings: Settings) -> Result<Settings, Error> {
    settings
        .levels
        .check(settings.bounds)
        .map_err(Error::Sample)?;
    if settings.bounds.entries < HISTORY
        || settings.pending_events == 0
        || settings.pending_events > settings.bounds.entries
    {
        return Err(Error::Configuration);
    }
    Ok(settings)
}
pub fn validate(settings: Settings) -> Result<(), Error> {
    prepare(settings).map(|_| ())
}

impl Number {
    fn check(&self, integer_bits: u64) -> Result<(), SampleError> {
        match self {
            Self::Integer(value) if value.bits() > integer_bits => Err(SampleError::Limit),
            _ => Ok(()),
        }
    }
    fn finite(&self) -> Result<f64, SampleError> {
        match self {
            Self::Integer(value) => value
                .to_f64()
                .filter(|v| v.is_finite())
                .ok_or(SampleError::NumericDomain),
            Self::Float(value) => Ok(value.get()),
        }
    }
    /// Numeric order is independent of the enum's type-sensitive equality.
    fn compare(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Integer(a), Self::Integer(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => {
                a.get().partial_cmp(&b.get()).expect("finite floats")
            }
            (Self::Integer(a), Self::Float(b)) => integer_float(a, b.get()),
            (Self::Float(a), Self::Integer(b)) => integer_float(b, a.get()).reverse(),
        }
    }
    fn arithmetic(
        &self,
        other: &Self,
        subtract: bool,
        scratch_bits: u64,
    ) -> Result<Self, SampleError> {
        match (self, other) {
            (Self::Integer(a), Self::Integer(b)) => {
                let value = if subtract { a - b } else { a + b };
                if value.bits() > scratch_bits {
                    return Err(SampleError::Limit);
                }
                Ok(Self::Integer(value))
            }
            _ => {
                let (a, b) = (self.finite()?, other.finite()?);
                let value = if subtract { a - b } else { a + b };
                Ok(Self::Float(
                    FiniteF64::new(value).map_err(|_| SampleError::NumericDomain)?,
                ))
            }
        }
    }
}
fn integer_float(integer: &BigInt, float: f64) -> Ordering {
    let bits = float.to_bits();
    let encoded_exponent = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1_u64 << 52) - 1);
    let (significand, exponent) = if encoded_exponent == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1_u64 << 52), encoded_exponent - 1023 - 52)
    };
    let mut numerator = BigInt::from(significand);
    if bits >> 63 != 0 {
        numerator = -numerator;
    }
    if exponent >= 0 {
        integer.cmp(&(numerator << exponent as usize))
    } else {
        (integer << (-exponent) as usize).cmp(&numerator)
    }
}
fn minmax(values: &[Number]) -> (&Number, &Number) {
    let (mut low, mut high) = (&values[0], &values[0]);
    for value in &values[1..] {
        // Native min(X, Min)/max(X, Max) preserves the first argument on
        // numeric equality, so an equal later value supplies both types.
        if value.compare(low) != Ordering::Greater {
            low = value;
        }
        if value.compare(high) != Ordering::Less {
            high = value;
        }
    }
    (low, high)
}
fn reduce(reading: Reading, bounds: Bounds) -> Result<Value, SampleError> {
    let Reading::PerCpu(mut values) = reading else {
        return Ok(Value::Undefined);
    };
    if values.len() > bounds.entries {
        return Err(SampleError::Limit);
    }
    // No internal cloning, comparison or arithmetic precedes full validation.
    for value in &values {
        value.check(bounds.integer_bits)?;
    }
    match values.len() {
        0 => return Err(SampleError::EmptyCpuList),
        1 => return Ok(Value::Number(values.pop().unwrap())),
        _ => {}
    }
    let growth = usize::BITS - (values.len() - 1).leading_zeros();
    let scratch = bounds
        .integer_bits
        .checked_add(u64::from(growth))
        .and_then(|n| n.checked_add(1))
        .ok_or(SampleError::Limit)?;
    let (low, high) = minmax(&values);
    let range = high.arithmetic(low, true, scratch)?;
    let result = if range.compare(&Number::Integer(50.into())) == Ordering::Greater {
        let mut sum = Number::Integer(0.into());
        let mut count = 0usize;
        for value in &values {
            if high
                .arithmetic(value, true, scratch)?
                .compare(&Number::Integer(20.into()))
                == Ordering::Greater
            {
                sum = sum.arithmetic(value, false, scratch)?;
                count = count.checked_add(1).ok_or(SampleError::Limit)?;
            }
        }
        if count == 0 {
            return Err(SampleError::NumericDomain);
        }
        sum.finite()? / count as f64
    } else {
        high.arithmetic(low, false, scratch)?.finite()? / 2.0
    };
    Ok(Value::Number(Number::Float(
        FiniteF64::new(result).map_err(|_| SampleError::NumericDomain)?,
    )))
}
pub(super) struct Cpu<S> {
    source: S,
    levels: Levels,
    bounds: Bounds,
    history: VecDeque<Value>,
    level: BigInt,
}
impl<S: Source> Cpu<S> {
    fn level(&self) -> BigInt {
        self.level.clone()
    }

    pub(super) fn initialize(mut source: S, settings: Settings) -> Result<Self, Error> {
        // Discard success without reduction, clone or retained history. The
        // source's allocations and synchronous latency are outside our cap.
        drop(source.read().map_err(Error::Initialization)?);
        Ok(Self {
            source,
            levels: settings.levels,
            bounds: settings.bounds,
            history: VecDeque::new(),
            level: 0.into(),
        })
    }
}
impl<S: Source> engine::Callback for Cpu<S> {
    type Value = Value;
    type SampleError = SampleError;
    type Report = BigInt;
    fn sample(&mut self) -> Result<(), SampleError> {
        let reading = self.source.read().map_err(SampleError::Read)?;
        let value = reduce(reading, self.bounds)?;
        let level = self.levels.level(&value);
        // All local fallible work is complete before history/level changes.
        if self.history.len() == HISTORY {
            self.history.pop_front();
        }
        self.history.push_back(value);
        self.level = level;
        Ok(())
    }
    fn latest(&self) -> Option<&Value> {
        self.history.back()
    }
    fn history_len(&self) -> usize {
        self.history.len()
    }
    fn report(&self) -> BigInt {
        self.level()
    }
    fn publish(&self, feedback: &feedback::Handle, level: &BigInt) -> Result<(), feedback::Error> {
        feedback.set_indicator(&Indicator::Cpu, level)
    }
}
/// Bounded diagnostic values; no native timestamp equivalence is implied.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Status {
    pub samples: u64,
    pub successful: u64,
    pub sample_errors: u64,
    pub reports: u64,
    pub redundant_reports: u64,
    pub history_len: usize,
    pub latest: Option<Value>,
    pub level: BigInt,
    pub modified: bool,
    pub last_sample_error: Option<SampleError>,
    pub failure: Option<super::Error>,
    pub closed: bool,
    pub joined: bool,
}
#[derive(Clone)]
pub struct Handle(engine::Handle<Value, SampleError>);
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
    pub fn trigger(&self) -> Result<(), super::Error> {
        self.0.trigger()
    }
    /// Subscribe to committed local CPU levels; no initial replay.
    pub fn subscribe(&self) -> Result<super::Subscription<BigInt>, super::Error> {
        self.0.subscribe()
    }
    pub fn close(&self) {
        self.0.close();
    }
}
pub struct Owner(engine::Owner<Value, SampleError>);
impl Owner {
    pub fn new(
        source: impl Source,
        feedback: feedback::Handle,
        settings: Settings,
    ) -> Result<Self, Error> {
        Self::with_timing(source, feedback, settings, super::Timing::default())
    }
    /// Select startup timing; initialization still performs the original first read.
    pub fn with_timing(
        source: impl Source,
        feedback: feedback::Handle,
        settings: Settings,
        timing: super::Timing,
    ) -> Result<Self, Error> {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| Error::Runtime(super::Error::Driver))?;
        let settings = prepare(settings)?;
        let pending_events = settings.pending_events;
        let callback = Cpu::initialize(source, settings)?;
        Ok(Self(
            engine::Owner::start(runtime, callback, feedback, pending_events, timing)
                .map_err(Error::Runtime)?,
        ))
    }
    pub fn handle(&self) -> Handle {
        Handle(self.0.handle())
    }
    pub fn close(&self) {
        self.0.close();
    }
    pub async fn finish(&self) -> Result<(), super::Error> {
        self.0.finish().await
    }
    pub async fn shutdown(self) -> Result<(), super::Error> {
        self.finish().await
    }
}

#[cfg(test)]
mod tests;
