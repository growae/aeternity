// aec_monitor_metrics_probe, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::report;
use crate::routing::{Name, Part};
use num_bigint::{BigInt, Sign};
use std::{collections::BTreeMap, time::Duration};

pub const FIRST_UPDATE: Duration = Duration::from_secs(2);
pub const UPDATE_INTERVAL: Duration = Duration::from_secs(5);
pub mod worker;

/// Original system-monitor arguments. These are callback contract values;
/// this module does not install a BEAM monitor or reinterpret its thresholds.
pub const TRIGGERS: [(&str, Option<u64>); 5] = [
    ("long_gc", Some(500)),
    ("long_schedule", Some(500)),
    ("large_heap", Some(42 * 1024 * 1024)),
    ("busy_port", None),
    ("busy_dist_port", None),
];

pub fn name(suffix: &[&str]) -> Name {
    ["ae", "epoch", "system"]
        .into_iter()
        .chain(suffix.iter().copied())
        .map(Part::atom)
        .collect()
}

/// Runtime observations supplied by the collector. BEAM-specific quantities
/// must not be filled with unrelated host measurements or invented zeroes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statistics {
    pub processes: BigInt,
    pub io_in: BigInt,
    pub io_out: BigInt,
    pub memory_total: BigInt,
    pub memory_processes: BigInt,
    pub memory_processes_used: BigInt,
    pub memory_system: BigInt,
    pub memory_atom: BigInt,
    pub memory_atom_used: BigInt,
    pub memory_binary: BigInt,
    pub memory_ets: BigInt,
}
impl Statistics {
    fn entries(&self, limits: report::Limits) -> Result<BTreeMap<Name, BigInt>, Error> {
        let values = [
            (&["procs"][..], &self.processes),
            (&["io", "in"], &self.io_in),
            (&["io", "out"], &self.io_out),
            (&["memory", "total"], &self.memory_total),
            (&["memory", "processes"], &self.memory_processes),
            (
                &["memory", "processes", "used"],
                &self.memory_processes_used,
            ),
            (&["memory", "system"], &self.memory_system),
            (&["memory", "atom"], &self.memory_atom),
            (&["memory", "atom", "used"], &self.memory_atom_used),
            (&["memory", "binary"], &self.memory_binary),
            (&["memory", "ets"], &self.memory_ets),
        ];
        let mut bytes = 32usize;
        for (suffix, n) in values {
            bytes = bytes
                .saturating_add(limits.name(&name(suffix)).map_err(|_| Error::Limit)?)
                .saturating_add(number_bytes(n, limits)?);
            if bytes > limits.bytes {
                return Err(Error::Limit);
            }
        }
        Ok(values
            .into_iter()
            .map(|(suffix, n)| (name(suffix), n.clone()))
            .collect())
    }
}

/// Native keys include whole metric-name lists, alongside the atom `updates`.
/// This preserves those distinct terms instead of flattening them to strings.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Point {
    Integer(BigInt),
    Atom(String),
    List(Name),
    Binary(Vec<u8>),
}
impl Point {
    pub fn updates() -> Self {
        Self::Atom("updates".into())
    }
    fn bytes(&self, limits: report::Limits) -> Result<usize, Error> {
        let size = match self {
            Self::Integer(n) if n.bits() <= limits.integer_bits => {
                32usize.saturating_add(n.to_signed_bytes_le().len())
            }
            Self::Integer(_) => return Err(Error::Limit),
            Self::Atom(a) if a.chars().count() <= 255 => 32usize.saturating_add(a.len()),
            Self::Atom(_) => return Err(Error::Limit),
            Self::Binary(b) => 32usize.saturating_add(b.len()),
            Self::List(n) => limits.name(n).map_err(|_| Error::Limit)?,
        };
        (size <= limits.bytes).then_some(size).ok_or(Error::Limit)
    }
}
pub type Data = Vec<(Point, BigInt)>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Limit,
    InvalidStatistic,
    MissingStatistic(Name),
    Unsupported,
}

fn number_bytes(value: &BigInt, limits: report::Limits) -> Result<usize, Error> {
    if value.sign() == Sign::Minus {
        return Err(Error::InvalidStatistic);
    }
    if value.bits() > limits.integer_bits {
        return Err(Error::Limit);
    }
    Ok(32usize.saturating_add(value.to_signed_bytes_le().len()))
}

/// Callback state only. Timer ownership, host collection and registry wiring
/// remain separate so supplied observations cannot affect consensus execution.
#[derive(Debug, Clone)]
pub struct Probe {
    updates: BigInt,
    stats: BTreeMap<Name, BigInt>,
    limits: report::Limits,
}
impl Probe {
    pub fn new(statistics: &Statistics, limits: report::Limits) -> Result<Self, Error> {
        limits.validate().map_err(|_| Error::Limit)?;
        let mut stats = statistics.entries(limits)?;
        for (trigger, _) in TRIGGERS {
            stats.insert(name(&["monitor", trigger]), 0.into());
        }
        let out = Self {
            updates: 0.into(),
            stats,
            limits,
        };
        out.retained_bytes()?;
        Ok(out)
    }
    pub fn retained_bytes(&self) -> Result<usize, Error> {
        if self.stats.len().saturating_add(1) > self.limits.parts {
            return Err(Error::Limit);
        }
        let mut bytes = 64usize
            .saturating_add(Point::updates().bytes(self.limits)?)
            .saturating_add(number_bytes(&self.updates, self.limits)?);
        for (name, value) in &self.stats {
            bytes = bytes
                .saturating_add(self.limits.name(name).map_err(|_| Error::Limit)?)
                .saturating_add(number_bytes(value, self.limits)?);
        }
        if bytes > self.limits.bytes {
            return Err(Error::Limit);
        }
        Ok(bytes)
    }
    pub fn updates(&self) -> &BigInt {
        &self.updates
    }
    pub fn statistics(&self) -> &BTreeMap<Name, BigInt> {
        &self.stats
    }
    /// Initialization ensures these gauges; `updates` is not a gauge name.
    pub fn gauges(&self) -> impl Iterator<Item = &Name> {
        self.stats.keys()
    }
    /// Native probe_get_datapoints returns key/value pairs, not bare keys.
    pub fn datapoints(&self) -> Data {
        std::iter::once((Point::updates(), self.updates.clone()))
            .chain(
                self.stats
                    .iter()
                    .map(|(name, n)| (Point::List(name.clone()), n.clone())),
            )
            .collect()
    }
    fn valid_points(&self, points: &[Point]) -> Result<(), Error> {
        if points.len() > self.limits.parts {
            return Err(Error::Limit);
        }
        let bytes = points
            .iter()
            .try_fold(32usize, |bytes, point| -> Result<usize, Error> {
                Ok(bytes.saturating_add(point.bytes(self.limits)?))
            })?;
        if bytes > self.limits.bytes {
            return Err(Error::Limit);
        }
        Ok(())
    }
    /// None is the native `default`: only the event counter. Explicit requests
    /// are map selections: unknown keys and duplicates disappear, map order wins.
    pub fn values(&self, points: Option<&[Point]>) -> Result<Data, Error> {
        let Some(points) = points else {
            return Ok(vec![(Point::updates(), self.updates.clone())]);
        };
        self.valid_points(points)?;
        Ok(self
            .datapoints()
            .into_iter()
            .filter(|(point, _)| points.contains(point))
            .collect())
    }
    /// Direct callback option filtering. The outer exometer public option cast
    /// is a separate lifecycle operation and must not be routed here implicitly.
    pub fn set_datapoints(&mut self, points: Option<&[Point]>) -> Result<(), Error> {
        let Some(points) = points else {
            return Ok(());
        };
        self.valid_points(points)?;
        self.stats
            .retain(|name, _| points.contains(&Point::List(name.clone())));
        Ok(())
    }
    pub fn monitor(&mut self, trigger: &str) -> Result<(), Error> {
        let key = name(&["monitor", trigger]);
        self.limits.name(&key).map_err(|_| Error::Limit)?;
        let value = self
            .stats
            .get(&key)
            .ok_or_else(|| Error::MissingStatistic(key.clone()))?;
        let mut next = self.clone();
        next.stats.insert(key, value + 1);
        next.updates += 1;
        next.retained_bytes()?;
        *self = next;
        Ok(())
    }
    /// A periodic refresh reintroduces all runtime statistics, retains surviving
    /// trigger counters, and emits every datapoint without incrementing updates.
    pub fn refresh(&mut self, statistics: &Statistics) -> Result<Data, Error> {
        let mut next = self.clone();
        next.stats.extend(statistics.entries(self.limits)?);
        next.retained_bytes()?;
        let output = next.datapoints();
        *self = next;
        Ok(output)
    }
    /// Reset restores the complete initial key set, including filtered triggers.
    pub fn reset(&mut self, statistics: &Statistics) -> Result<(), Error> {
        *self = Self::new(statistics, self.limits)?;
        Ok(())
    }
    pub fn sample(&self) -> Result<(), Error> {
        Err(Error::Unsupported)
    }
    pub fn update(&self) -> Result<(), Error> {
        Err(Error::Unsupported)
    }
}

#[cfg(test)]
mod tests;
