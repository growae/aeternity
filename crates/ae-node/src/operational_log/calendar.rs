// lager_util:calculate_next_rotation($D0) subtracts local civil seconds,
// then arms a relative timer. It does not resolve a future DST transition.
use super::ClockError;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use time::{OffsetDateTime, UtcOffset};

pub(super) trait Clock: Send {
    fn now(&self) -> Instant;
    fn civil(&self) -> Result<(u8, u8, u8), ClockError>;
}
pub(super) struct SystemClock;
impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn civil(&self) -> Result<(u8, u8, u8), ClockError> {
        from_unix_nanos(unix_nanos(SystemTime::now())?, |utc| {
            UtcOffset::local_offset_at(utc).map_err(|_| ClockError::LocalOffset)
        })
    }
}
fn unix_nanos(now: SystemTime) -> Result<i128, ClockError> {
    match now.duration_since(UNIX_EPOCH) {
        Ok(d) => i128::try_from(d.as_nanos()).map_err(|_| ClockError::UnixTimestamp),
        Err(e) => i128::try_from(e.duration().as_nanos())
            .ok()
            .and_then(i128::checked_neg)
            .ok_or(ClockError::UnixTimestamp),
    }
}
fn from_unix_nanos(
    nanos: i128,
    offset: impl FnOnce(OffsetDateTime) -> Result<UtcOffset, ClockError>,
) -> Result<(u8, u8, u8), ClockError> {
    let utc =
        OffsetDateTime::from_unix_timestamp_nanos(nanos).map_err(|_| ClockError::UnixTimestamp)?;
    let offset = offset(utc)?;
    let local = utc
        .checked_to_offset(offset)
        .ok_or(ClockError::LocalDateTime)?;
    Ok((local.hour(), local.minute(), local.second()))
}
fn delay((hour, minute, second): (u8, u8, u8)) -> Result<Duration, ClockError> {
    if hour > 23 || minute > 59 || second > 59 {
        return Err(ClockError::InvalidCivilTime);
    }
    Ok(Duration::from_secs(
        86_400 - (u64::from(hour) * 3600 + u64::from(minute) * 60 + u64::from(second)),
    ))
}
pub(super) struct Daily {
    clock: Box<dyn Clock>,
    deadline: Instant,
}
impl Daily {
    pub(super) fn new(clock: Box<dyn Clock>) -> Result<Self, ClockError> {
        let delay = delay(clock.civil()?)?;
        let deadline = clock.now().checked_add(delay).ok_or(ClockError::Deadline)?;
        Ok(Self { clock, deadline })
    }
    pub(super) fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(self.clock.now())
    }
    pub(super) fn due(&self) -> bool {
        self.clock.now() >= self.deadline
    }
    pub(super) fn rearm(&mut self) -> Result<(), ClockError> {
        let delay = delay(self.clock.civil()?)?;
        self.deadline = self
            .clock
            .now()
            .checked_add(delay)
            .ok_or(ClockError::Deadline)?;
        Ok(())
    }
}
#[cfg(test)]
mod tests;
