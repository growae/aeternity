// aec_tx_pool_metrics_probe, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{report, reporter::Points};
use crate::routing::Part;
use num_bigint::BigInt;
use std::{sync::Arc, time::Duration};

pub const SAMPLE_INTERVAL: Duration = Duration::from_secs(5);
pub type Data = Vec<(Part, BigInt)>;
pub mod worker;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Limit,
    Sequence,
    Source,
    UnsupportedUpdate,
    Closed,
    Busy,
    Spawn,
}

fn points_bytes(points: &[Part], limits: report::Limits) -> Result<usize, Error> {
    if points.len() > limits.parts {
        return Err(Error::Limit);
    }
    points.iter().try_fold(32usize, |bytes, point| {
        let bytes = bytes.saturating_add(limits.part(point).map_err(|_| Error::Limit)?);
        (bytes <= limits.bytes).then_some(bytes).ok_or(Error::Limit)
    })
}
fn data_bytes(data: &Data, limits: report::Limits) -> Result<usize, Error> {
    if data.len() > limits.parts {
        return Err(Error::Limit);
    }
    data.iter().try_fold(32usize, |bytes, (point, value)| {
        if value.bits() > limits.integer_bits {
            return Err(Error::Limit);
        }
        let bytes = bytes
            .saturating_add(limits.part(point).map_err(|_| Error::Limit)?)
            .saturating_add(32 + value.to_signed_bytes_le().len());
        (bytes <= limits.bytes).then_some(bytes).ok_or(Error::Limit)
    })
}

/// Datapoints are captured when a sample is requested. Later configuration
/// changes do not change an already accepted callback.
#[derive(Debug, Clone)]
pub struct Sample {
    owner: Arc<()>,
    sequence: u64,
    points: Vec<Part>,
    limits: report::Limits,
    datapoint: &'static str,
}
impl Sample {
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn collect(
        &self,
        mut source: impl FnMut() -> Result<BigInt, Error>,
    ) -> Result<Data, Error> {
        let mut data = Vec::new();
        // Native lists:foldr evaluates the size reads from right to left.
        // Duplicate pending_txs entries perform independent reads, then retain
        // their original datapoint order in the result.
        for point in self.points.iter().rev() {
            if *point == Part::atom(self.datapoint) {
                let value = source()?;
                if value.bits() > self.limits.integer_bits {
                    return Err(Error::Limit);
                }
                data.push((point.clone(), value));
                data_bytes(&data, self.limits)?;
            }
        }
        data.reverse();
        data_bytes(&data, self.limits)?;
        Ok(data)
    }
}

/// Callback state, separate from timer ownership and metric registration.
/// Reads filter the cached data in data order; they do not implicitly sample
/// an empty cache or reorder it to match the requested datapoints.
#[derive(Debug)]
pub struct Probe {
    owner: Arc<()>,
    limits: report::Limits,
    datapoints: Vec<Part>,
    data: Option<Data>,
    latest: Option<u64>,
    sequence: u64,
    datapoint: &'static str,
}
impl Probe {
    pub fn new(datapoints: &[Part], limits: report::Limits) -> Result<Self, Error> {
        Self::for_datapoint("pending_txs", datapoints, limits)
    }
    pub(in crate::observe) fn for_datapoint(
        datapoint: &'static str,
        datapoints: &[Part],
        limits: report::Limits,
    ) -> Result<Self, Error> {
        limits.validate().map_err(|_| Error::Limit)?;
        let bytes = points_bytes(datapoints, limits)?;
        if bytes.saturating_add(32) > limits.bytes {
            return Err(Error::Limit);
        }
        Ok(Self {
            owner: Arc::new(()),
            limits,
            datapoints: datapoints.to_vec(),
            data: Some(vec![]),
            latest: None,
            sequence: 0,
            datapoint,
        })
    }
    pub fn default_points() -> Vec<Part> {
        vec![Part::atom("pending_txs")]
    }
    pub fn datapoints(&self) -> &[Part] {
        &self.datapoints
    }
    pub fn latest(&self) -> Option<u64> {
        self.latest
    }
    pub fn retained_bytes(&self) -> usize {
        points_bytes(&self.datapoints, self.limits).expect("validated datapoints")
            + self.data.as_ref().map_or(0, |data| {
                data_bytes(data, self.limits).expect("validated data")
            })
    }
    pub fn set_datapoints(&mut self, points: &[Part]) -> Result<(), Error> {
        let bytes = points_bytes(points, self.limits)?;
        let data_bytes = self
            .data
            .as_ref()
            .map_or(Ok(0), |d| data_bytes(d, self.limits))?;
        if bytes.saturating_add(data_bytes) > self.limits.bytes {
            return Err(Error::Limit);
        }
        self.datapoints = points.to_vec();
        Ok(())
    }
    pub fn begin(&mut self) -> Result<Sample, Error> {
        let sequence = self.sequence.checked_add(1).ok_or(Error::Sequence)?;
        let sample = Sample {
            owner: self.owner.clone(),
            sequence,
            points: self.datapoints.clone(),
            limits: self.limits,
            datapoint: self.datapoint,
        };
        self.sequence = sequence;
        self.latest = Some(sequence);
        Ok(sample)
    }
    /// Only the newest accepted sample may replace cached data. A failed
    /// current sample clears its reference but preserves the preceding data.
    /// Stale success/failure completions do not clear a newer reference.
    pub fn complete(
        &mut self,
        sample: &Sample,
        result: Result<Data, Error>,
    ) -> Result<bool, Error> {
        if !Arc::ptr_eq(&self.owner, &sample.owner) || self.latest != Some(sample.sequence) {
            return Ok(false);
        }
        self.latest = None;
        let data = result?;
        let bytes = data_bytes(&data, self.limits)?;
        if bytes.saturating_add(points_bytes(&self.datapoints, self.limits)?) > self.limits.bytes {
            return Err(Error::Limit);
        }
        self.data = Some(data);
        Ok(true)
    }
    pub fn reset(&mut self) {
        // Native reset does not invalidate a running callback.
        self.data = Some(vec![]);
    }
    pub fn update(&mut self) -> Result<(), Error> {
        Err(Error::UnsupportedUpdate)
    }
    pub fn read(
        &mut self,
        points: &Points,
        source: impl FnMut() -> Result<BigInt, Error>,
    ) -> Result<Data, Error> {
        let requested = if *points == Points::default_points() {
            &self.datapoints[..]
        } else {
            match points {
                Points::One(point) => std::slice::from_ref(point),
                Points::Many(points) => points,
            }
        };
        points_bytes(requested, self.limits)?;
        if self.data.is_none() {
            let data = Sample {
                owner: self.owner.clone(),
                sequence: 0,
                points: self.datapoints.clone(),
                limits: self.limits,
                datapoint: self.datapoint,
            }
            .collect(source)?;
            if data_bytes(&data, self.limits)?
                .saturating_add(points_bytes(&self.datapoints, self.limits)?)
                > self.limits.bytes
            {
                return Err(Error::Limit);
            }
            self.data = Some(data);
        }
        let data = self
            .data
            .as_ref()
            .expect("data initialized")
            .iter()
            .filter(|(point, _)| requested.contains(point))
            .cloned()
            .collect();
        data_bytes(&data, self.limits)?;
        Ok(data)
    }
}

#[cfg(test)]
mod chain_tests;
#[cfg(test)]
mod tests;
