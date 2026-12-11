// aec_chain_metrics_probe, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{pool, report};
use ae_chain::repository;
use ae_storage::Database;
use num_bigint::{BigInt, Sign};
use std::sync::{Arc, Weak};

pub const DATAPOINT: &str = "total_difficulty";
pub fn default_options() -> pool::worker::Options {
    pool::worker::Options {
        datapoints: vec![crate::routing::Part::atom(DATAPOINT)],
        ..Default::default()
    }
}

/// Native timestamp tuples are retained independently for the two event kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Timestamp {
    pub megaseconds: BigInt,
    pub seconds: BigInt,
    pub microseconds: BigInt,
}
impl Timestamp {
    pub fn from_microseconds(time: i128) -> Self {
        Self {
            megaseconds: time.div_euclid(1_000_000_000_000).into(),
            seconds: time.div_euclid(1_000_000).rem_euclid(1_000_000).into(),
            microseconds: time.rem_euclid(1_000_000).into(),
        }
    }
    fn microseconds(&self) -> BigInt {
        (&self.megaseconds * 1_000_000 + &self.seconds) * 1_000_000 + &self.microseconds
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    BlockCreated,
    TopChanged,
}
impl Event {
    pub(crate) fn suffix(self) -> &'static str {
        match self {
            Self::BlockCreated => "mining.interval",
            Self::TopChanged => "chain.top_change.interval",
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Intervals {
    mining: Option<Timestamp>,
    top: Option<Timestamp>,
}
impl Intervals {
    pub fn last(&self, event: Event) -> Option<&Timestamp> {
        match event {
            Event::BlockCreated => self.mining.as_ref(),
            Event::TopChanged => self.top.as_ref(),
        }
    }
    pub fn event(
        &mut self,
        event: Event,
        time: Timestamp,
        limits: report::Limits,
    ) -> Result<Option<BigInt>, pool::Error> {
        let mut bytes = 64usize;
        for n in [&time.megaseconds, &time.seconds, &time.microseconds] {
            if n.bits() > limits.integer_bits {
                return Err(pool::Error::Limit);
            }
            bytes = bytes.saturating_add(32 + n.to_signed_bytes_le().len());
        }
        if bytes.saturating_mul(2) > limits.bytes {
            return Err(pool::Error::Limit);
        }
        let last = match event {
            Event::BlockCreated => &mut self.mining,
            Event::TopChanged => &mut self.top,
        };
        let elapsed: Option<BigInt> = last
            .as_ref()
            .map(|last| (time.microseconds() - last.microseconds()).max(0.into()) / 1000);
        if elapsed
            .as_ref()
            .is_some_and(|n| n.bits() > limits.integer_bits)
        {
            return Err(pool::Error::Limit);
        }
        *last = Some(time);
        Ok(elapsed)
    }
}

// Current pinned PoW, on-demand and Hyperchain rules store integer difficulty.
// Native total_difficulty catches database errors and bad {ok,Value} matches,
// returning zero. Failed callback tasks remain errors in the sampling worker.
pub(super) fn read_with(read: impl FnOnce() -> Result<BigInt, repository::Error>) -> BigInt {
    read().unwrap_or_default()
}
#[derive(Clone, Default)]
pub(super) struct Input(Weak<Database>);
impl Input {
    pub(super) fn new(database: &Arc<Database>) -> Self {
        Self(Arc::downgrade(database))
    }
    pub(super) fn sample(&self) -> Result<BigInt, pool::Error> {
        let Some(database) = self.0.upgrade() else {
            return Ok(0.into());
        };
        Ok(read_with(|| {
            let view = database.view()?;
            let Some(tip) = view.status().tip else {
                return Ok(0.into());
            };
            let record = view.require_record(tip)?;
            Ok(BigInt::from_bytes_be(
                Sign::Plus,
                record.difficulty.as_bytes(),
            ))
        }))
    }
}

#[cfg(test)]
mod tests;
