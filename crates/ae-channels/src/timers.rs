// aesc_fsm timer_for_state / aesc_fsm.hrl TIMER_SUBST, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::cache;
use ae_codec::rlp::{self, Rlp};
use num_bigint::{BigInt, Sign};
use num_traits::ToPrimitive;
use std::{collections::BTreeMap, future::pending, time::Duration};
use tokio::time::{Instant, sleep_until};

// Local configuration/storage budgets, not Erlang term or consensus limits.
const MAX_ENTRIES: usize = 128;
const MAX_NAME: usize = 128;
const MAX_INTEGER: u64 = 4096 * 8;
const MAX_BYTES: usize = 64 * 1024;
const SLEEP_CHUNK: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Malformed,
    UnknownState,
    InvalidValue,
    Negative,
    ClockRange,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Milliseconds(BigInt),
    Infinity,
    // Native normalization retains bad values until their timer is selected.
    // Their precise untyped term is not needed to reproduce that failure.
    Invalid,
    InvalidTerm(crate::options::Value),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy(BTreeMap<String, Value>);
impl Default for Policy {
    fn default() -> Self {
        Self(
            [
                ("accept", 120_000),
                ("funding_create", 120_000),
                ("funding_sign", 120_000),
                ("funding_lock", 360_000),
                ("idle", 600_000),
                ("sign", 500_000),
            ]
            .into_iter()
            .map(|(key, value)| (key.into(), Value::Milliseconds(value.into())))
            .collect(),
        )
    }
}

fn alias(state: &str) -> Option<&'static str> {
    Some(match state {
        "accepted" => "funding_create",
        "awaiting_initial_state"
        | "awaiting_leave_ack"
        | "awaiting_connect"
        | "awaiting_update_ack"
        | "initialized"
        | "mutual_closing"
        | "reestablish_init" => "accept",
        "awaiting_locked" | "dep_signed" | "signed" | "wdraw_signed" => "funding_lock",
        "awaiting_open"
        | "awaiting_reestablish"
        | "channel_closed"
        | "channel_closing"
        | "mutual_closed"
        | "open" => "idle",
        "awaiting_signature" => "sign",
        "dep_half_signed" | "half_signed" | "wdraw_half_signed" => "funding_sign",
        _ => return None,
    })
}

impl Policy {
    pub fn normalize(overrides: BTreeMap<String, Value>) -> Result<Self, Error> {
        // Check before cloning/encoding large caller-owned integers.
        let mut policy = Self(overrides);
        policy.validate()?;
        for (name, value) in Self::default().0 {
            policy.0.entry(name).or_insert(value);
        }
        policy.validate()?;
        Ok(policy)
    }
    fn validate(&self) -> Result<(), Error> {
        if self.0.len() > MAX_ENTRIES {
            return Err(Error::Capacity);
        }
        let mut bytes = 0;
        for (key, value) in &self.0 {
            if key.len() > MAX_NAME {
                return Err(Error::Capacity);
            }
            let size = match value {
                Value::Milliseconds(n) if n.bits() <= MAX_INTEGER => n.bits().div_ceil(8) as usize,
                Value::Milliseconds(_) => return Err(Error::Capacity),
                Value::InvalidTerm(value) => value.encode().map_err(|_| Error::Capacity)?.len(),
                _ => 0,
            };
            bytes += key.len() + size + 32;
        }
        if bytes > MAX_BYTES {
            return Err(Error::Capacity);
        }
        Ok(())
    }
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.0.iter().map(|(key, value)| (key.as_str(), value))
    }
    pub fn action(&self, state: &str) -> Result<Action, Error> {
        if state.len() > MAX_NAME {
            return Err(Error::Capacity);
        }
        let value = self
            .0
            .get(state)
            .or_else(|| alias(state).and_then(|name| self.0.get(name)))
            .ok_or(Error::UnknownState)?;
        if matches!(value, Value::Invalid | Value::InvalidTerm(_)) {
            return Err(Error::InvalidValue);
        }
        Ok(Action {
            state: state.into(),
            timeout: value.clone(),
        })
    }

    // Versioned Rust operational cache value; not an ETF/Mnesia or client format.
    pub fn write_cache(&self, options: &mut cache::Options) {
        let encoded: Vec<_> = self
            .0
            .iter()
            .map(|(key, value)| {
                let (tag, bytes) = match value {
                    Value::Milliseconds(n) => (0, n.to_signed_bytes_be()),
                    Value::Infinity => (1, vec![]),
                    Value::Invalid => (2, vec![]),
                    Value::InvalidTerm(value) => {
                        (3, value.encode().expect("validated policy term"))
                    }
                };
                (key.as_bytes(), [tag], bytes)
            })
            .collect();
        let rows = encoded
            .iter()
            .map(|(key, tag, bytes)| {
                Rlp::List(vec![Rlp::Bytes(key), Rlp::Bytes(tag), Rlp::Bytes(bytes)])
            })
            .collect();
        options.insert(
            "timeouts".into(),
            rlp::encode(&Rlp::List(vec![Rlp::Bytes(&[1]), Rlp::List(rows)])),
        );
    }
    pub fn from_cache(options: &cache::Options) -> Result<Self, Error> {
        let Some(raw) = options.get("timeouts") else {
            return Ok(Self::default());
        };
        let value = rlp::decode_with_limits(
            raw,
            rlp::DecodeLimits {
                max_input_bytes: MAX_BYTES,
                max_items: MAX_ENTRIES * 4 + 3,
                max_depth: 3,
            },
        )
        .map_err(|_| Error::Malformed)?;
        let Rlp::List(value) = value else {
            return Err(Error::Malformed);
        };
        let [Rlp::Bytes([1]), Rlp::List(rows)] = value.as_slice() else {
            return Err(Error::Malformed);
        };
        let mut map = BTreeMap::new();
        let mut previous = None;
        for row in rows {
            let Rlp::List(row) = row else {
                return Err(Error::Malformed);
            };
            let [Rlp::Bytes(key), Rlp::Bytes(tag), Rlp::Bytes(bytes)] = row.as_slice() else {
                return Err(Error::Malformed);
            };
            let key = std::str::from_utf8(key).map_err(|_| Error::Malformed)?;
            if previous.is_some_and(|old| old >= key) {
                return Err(Error::Malformed);
            }
            previous = Some(key);
            let value = match *tag {
                [0] if !bytes.is_empty() => {
                    let n = BigInt::from_signed_bytes_be(bytes);
                    if n.to_signed_bytes_be() != *bytes {
                        return Err(Error::Malformed);
                    }
                    Value::Milliseconds(n)
                }
                [1] if bytes.is_empty() => Value::Infinity,
                [2] if bytes.is_empty() => Value::Invalid,
                [3] => Value::InvalidTerm(
                    crate::options::Value::decode(bytes).map_err(|_| Error::Malformed)?,
                ),
                _ => return Err(Error::Malformed),
            };
            map.insert(key.into(), value);
        }
        let policy = Self::normalize(map)?;
        // Reject incomplete or noncanonical locally encoded policies.
        let mut encoded = cache::Options::new();
        policy.write_cache(&mut encoded);
        if encoded["timeouts"] != *raw {
            return Err(Error::Malformed);
        }
        Ok(policy)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Action {
    pub state: String,
    pub timeout: Value,
}

#[derive(Debug)]
struct Armed {
    state: String,
    deadline: Option<Instant>,
    zero: bool,
}

// An owned event timer: dropping a wait future does not reset its deadline.
// The caller consumes queued internal/postponed events first, then zero(),
// then selects between wait() and external events. on_event() cancels even
// without a subsequent arm, matching a bare keep_state_and_data callback.
#[derive(Debug, Default)]
pub struct Clock(Option<Armed>);
impl Clock {
    pub fn arm(&mut self, action: Action) -> Result<(), Error> {
        let (deadline, zero) = match action.timeout {
            Value::Infinity => (None, false),
            Value::Milliseconds(n) => {
                if n.sign() == Sign::Minus {
                    return Err(Error::Negative);
                }
                // The pinned OTP clock spans this many milliseconds from
                // start_time to end_time. A delay spanning its whole lifetime
                // cannot be armed. Keep the original integer until this point.
                const OTP_CLOCK_SPAN_MS: u64 = 9_223_372_035_000;
                let ms = n
                    .to_u64()
                    .filter(|ms| *ms < OTP_CLOCK_SPAN_MS)
                    .ok_or(Error::ClockRange)?;
                let deadline = Instant::now()
                    .checked_add(Duration::from_millis(ms))
                    .ok_or(Error::ClockRange)?;
                (Some(deadline), ms == 0)
            }
            Value::Invalid | Value::InvalidTerm(_) => return Err(Error::InvalidValue),
        };
        self.0 = Some(Armed {
            state: action.state,
            deadline,
            zero,
        });
        Ok(())
    }
    pub fn state(&self) -> Option<&str> {
        self.0.as_ref().map(|armed| armed.state.as_str())
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.0.as_ref().and_then(|armed| armed.deadline)
    }
    pub fn zero(&self) -> Option<&str> {
        self.0
            .as_ref()
            .filter(|armed| armed.zero)
            .map(|armed| armed.state.as_str())
    }
    pub fn on_event(&mut self) {
        self.0 = None;
    }
    pub async fn wait(&self) -> &str {
        let Some(Armed {
            state,
            deadline: Some(deadline),
            ..
        }) = &self.0
        else {
            return pending().await;
        };
        // Tokio's timer wheel has a finite horizon. Long local policies stay
        // accurate without overflowing that horizon or spinning on expiry.
        while Instant::now() < *deadline {
            sleep_until((*deadline).min(Instant::now() + SLEEP_CHUNK)).await;
        }
        state
    }
}

#[cfg(test)]
mod tests;
