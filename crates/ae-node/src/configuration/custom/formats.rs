// Date acceptance adapted from RFC3339 0.2.2, copyright (c) 2016 alisdair
// sullivan. MIT: LICENSE-RFC3339-MIT. Modified: validation-only byte parser.
// Scoped IPv6 acceptance follows OTP26 inet_parse; copyright Ericsson AB
// 1997-2023. Apache-2.0: LICENSE-APACHE-2.0. Modified: address validation only.
use super::{Evaluator, Result, require};
use serde_json::Value;
use std::net::{Ipv4Addr, Ipv6Addr};

impl Evaluator<'_> {
    pub(super) fn format(&mut self, text: &str, format: &Value) -> Result {
        self.charge(text.len() + 1)?;
        require(match format.as_str() {
            Some("date-time") => date_time(text),
            Some("email") => self.matches(text, "^[^@]+@[^@]+$")?,
            Some("ipv4") => text.parse::<Ipv4Addr>().is_ok(),
            Some("ipv6") => ipv6(text),
            // The original ignores hostname, URI and unknown formats.
            _ => true,
        })
    }
}

fn ipv6(text: &str) -> bool {
    let Some((address, scope)) = text.split_once('%') else {
        return text.parse::<Ipv6Addr>().is_ok();
    };
    // OTP26 inet_parse only admits scopes on fe80/ff02 with a zero second
    // word. Embedded IPv4 tails do not enter its scope parsing clause.
    let Ok(address) = address.parse::<Ipv6Addr>() else {
        return false;
    };
    let words = address.segments();
    if !matches!(words[0], 0xfe80 | 0xff02)
        || words[1] != 0
        || text.split('%').next().unwrap().contains('.')
    {
        return false;
    }
    scope.strip_prefix('0').is_none_or(|digits| {
        digits.bytes().all(|b| b.is_ascii_digit())
            && (digits.is_empty() || digits.parse::<u16>().is_ok())
    })
}

// RFC3339 0.2.2 acceptance, including day zero, leap seconds, a space/t/T
// separator, empty fractional digits, and signed fixed-width numeric fields.
fn date_time(text: &str) -> bool {
    let s = text.as_bytes();
    if !s.is_ascii()
        || s.len() < 20
        || s[4] != b'-'
        || s[7] != b'-'
        || !matches!(s[10], b' ' | b't' | b'T')
        || s[13] != b':'
        || s[16] != b':'
    {
        return false;
    }
    fn field(bytes: &[u8], min: i32, max: i32) -> Option<i32> {
        std::str::from_utf8(bytes)
            .ok()?
            .parse()
            .ok()
            .filter(|n| (min..=max).contains(n))
    }
    let Some(year) = field(&s[..4], 0, 9999) else {
        return false;
    };
    let Some(month) = field(&s[5..7], 1, 12) else {
        return false;
    };
    let Some(day) = field(&s[8..10], 0, 31) else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if day > days
        || field(&s[11..13], 0, 23).is_none()
        || field(&s[14..16], 0, 59).is_none()
        || field(&s[17..19], 0, 60).is_none()
    {
        return false;
    }
    let mut offset = 19;
    if s.get(offset) == Some(&b'.') {
        offset += 1;
        while s.get(offset).is_some_and(u8::is_ascii_digit) {
            offset += 1;
        }
    }
    let tail = &s[offset..];
    matches!(tail, b"z" | b"Z")
        || tail.len() == 6
            && matches!(tail[0], b'+' | b'-')
            && tail[3] == b':'
            && field(&tail[1..3], 0, 23).is_some()
            && field(&tail[4..6], 0, 59).is_some()
}
