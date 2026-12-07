// calendar Gregorian conversion / cowboy_clock:rfc1123, OTP 26 / Cowboy 2.
// Pure arithmetic also serves the real writer clock; no local timezone input.
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Error {
    BeforeCalendar,
    Limit,
}

pub(super) fn now() -> BigInt {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => BigInt::from(d.as_secs()),
        Err(e) => {
            let d = e.duration();
            -BigInt::from(d.as_secs()) - u8::from(d.subsec_nanos() != 0)
        }
    }
}
fn floor(value: BigInt, divisor: u32) -> (BigInt, u32) {
    let mut quotient = &value / divisor;
    let mut remainder = &value % divisor;
    if remainder < BigInt::ZERO {
        quotient -= 1;
        remainder += divisor;
    }
    (
        quotient,
        remainder.to_u32().expect("bounded positive remainder"),
    )
}
pub(super) fn format(seconds: &BigInt) -> Result<String, Error> {
    // Explicit response-metadata resource bound, not a native integer clamp.
    // It accommodates years far beyond the time crate's representable range.
    if seconds.bits() > 4096 {
        return Err(Error::Limit);
    }
    if seconds < &BigInt::from(-62_167_219_200i64) {
        return Err(Error::BeforeCalendar);
    }
    let (days, tod) = floor(seconds.clone(), 86_400);
    let weekday = floor(&days + 4, 7).1 as usize;
    // March-based 400-year cycles; all per-cycle arithmetic is bounded.
    let (era, doe) = floor(days + 719_468, 146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = era * 400 + yoe + u32::from(month <= 2);
    let weekdays = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    let months = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    Ok(format!(
        "{}, {day:02} {} {year} {:02}:{:02}:{:02} GMT",
        weekdays[weekday],
        months[(month - 1) as usize],
        tod / 3600,
        tod % 3600 / 60,
        tod % 60
    ))
}

#[cfg(test)]
mod tests;
