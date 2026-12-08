use super::Error;
use std::time::Duration;

/// Startup timing for the local sampler owner. Existing constructors use the
/// native defaults: a ten-second sample interval and separate zero-delay update.
///
/// This typed ordinary domain accepts positive intervals and nonnegative delays
/// in milliseconds. It does not model native zero intervals, invalid arguments or
/// arbitrary-sized timing integers. It adds no live reconfiguration operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timing {
    sample_interval_ms: u64,
    update_delay_ms: u64,
}
impl Timing {
    pub fn new(sample_interval_ms: u64, update_delay_ms: u64) -> Result<Self, Error> {
        if sample_interval_ms == 0 {
            return Err(Error::Configuration);
        }
        Ok(Self {
            sample_interval_ms,
            update_delay_ms,
        })
    }
    pub fn sample_interval(self) -> Duration {
        Duration::from_millis(self.sample_interval_ms)
    }
    pub fn update_delay(self) -> Duration {
        Duration::from_millis(self.update_delay_ms)
    }
}
impl Default for Timing {
    fn default() -> Self {
        Self {
            sample_interval_ms: 10_000,
            update_delay_ms: 0,
        }
    }
}

#[cfg(test)]
mod tests;
