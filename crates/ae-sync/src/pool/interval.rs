//! Selection at successful Finish, before installing its one-shot cooldown.
use num_bigint::{BigInt, Sign};
use std::{fmt, sync::Arc, time::Duration};
use tokio::time::Instant;

/// Existing portable support profile, not OTP's moving absolute end_time.
pub const CAPTURED_MAX_MS: u64 = 9_223_372_035_000;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadError {
    Value,
    Expansion,
    Unavailable,
    /// Unsupported local horizon, not an assertion of native badarg.
    TimerRange,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Selection(u64);
impl Selection {
    /// Legacy callers keep their u64 domain and eager constructor validation.
    pub fn legacy(millis: u64) -> Self {
        Self(millis)
    }
    pub fn captured(value: BigInt) -> Result<Self, ReadError> {
        let (sign, value) = value.into_parts();
        if sign == Sign::Minus {
            return Err(ReadError::Value);
        }
        if value > num_bigint::BigUint::from(CAPTURED_MAX_MS) {
            return Err(ReadError::TimerRange);
        }
        Ok(Self(value.to_u64_digits().first().copied().unwrap_or(0)))
    }
    pub fn millis(self) -> u64 {
        self.0
    }
    pub(crate) fn deadline(self, now: Instant) -> Result<Instant, ReadError> {
        now.checked_add(Duration::from_millis(self.0))
            .ok_or(ReadError::TimerRange)
    }
}
pub trait Source: Send + Sync {
    fn read(&self) -> Result<Selection, ReadError>;
}
impl<F: Fn() -> Result<Selection, ReadError> + Send + Sync> Source for F {
    fn read(&self) -> Result<Selection, ReadError> {
        self()
    }
}
#[derive(Clone)]
pub struct Reader(Arc<dyn Source>);
impl Reader {
    pub fn new(source: impl Source + 'static) -> Self {
        Self(Arc::new(source))
    }
    pub fn read(&self) -> Result<Selection, ReadError> {
        self.0.read()
    }
}
impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IntervalReader").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
