//! Managed ordinary mempool feedback. The parent owns this across child restarts.
use crate::{
    bindings,
    jobs::{
        self, feedback, sampler,
        scalar::{Bounds, Thresholds},
    },
};
use num_bigint::BigInt;
use sampler::{cpu, group};
use std::sync::Arc;

/// The embedding supplies acquisition explicitly. Cloning settings does not
/// create or read a source; the root invokes the factory only at actual start.
pub type CpuSourceFactory =
    Arc<dyn Fn() -> Result<Box<dyn cpu::Source>, cpu::ReadError> + Send + Sync + 'static>;
#[derive(Clone)]
pub struct CpuConfig {
    pub levels: Vec<(cpu::Number, BigInt)>,
    pub factory: CpuSourceFactory,
}
impl std::fmt::Debug for CpuConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CpuConfig")
            .field("levels", &self.levels)
            .field("factory", &"explicit source factory")
            .finish()
    }
}
impl CpuConfig {
    /// Keep an explicitly unavailable local service as a successful non-list
    /// reading. This does not create a host provider or replace a failed one.
    pub fn unavailable(reason: cpu::unavailable::Reason) -> Self {
        Self::native_fallback(Arc::new(move || {
            Ok(Box::new(cpu::unavailable::Unavailable::new(reason)) as Box<dyn cpu::Source>)
        }))
    }
    pub fn native_fallback(factory: CpuSourceFactory) -> Self {
        Self {
            levels: vec![
                (cpu::Number::Integer(80.into()), 1.into()),
                (cpu::Number::Integer(90.into()), 2.into()),
                (cpu::Number::Integer(100.into()), 3.into()),
            ],
            factory,
        }
    }
    fn bounded(&self, bounds: Bounds) -> Result<(), Error> {
        let maximum = Bounds::default();
        let limit = || Error::Feedback(feedback::Error::Scalar(jobs::scalar::Error::Limit));
        if bounds.entries == 0
            || bounds.entries > maximum.entries
            || bounds.text_bytes == 0
            || bounds.text_bytes > maximum.text_bytes
            || bounds.integer_bits == 0
            || bounds.integer_bits > maximum.integer_bits
            || self.levels.len() > bounds.entries
        {
            return Err(limit());
        }
        for (threshold, level) in &self.levels {
            if level.bits() > bounds.integer_bits
                || matches!(threshold, cpu::Number::Integer(value) if value.bits() > bounds.integer_bits)
            {
                return Err(limit());
            }
        }
        Ok(())
    }
    fn levels(&self, bounds: Bounds) -> Result<cpu::Levels, Error> {
        self.bounded(bounds)?;
        cpu::Levels::new(self.levels.clone(), bounds)
            .map_err(|error| Error::Cpu(cpu::Error::Sample(error)))
    }
    /// Pure borrowed preflight; validation never invokes the factory or reads CPU.
    pub fn validate(&self, bounds: Bounds, pending_events: usize) -> Result<(), Error> {
        cpu::validate(cpu::Settings {
            levels: self.levels(bounds)?,
            bounds,
            pending_events,
        })
        .map_err(Error::Cpu)
    }
}

/// Selection of the implemented sampling callbacks. The admission queue remains
/// present when sampling is disabled. Configured retains the embedding default;
/// an explicit Mempool selection excludes an optional CPU callback.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Sampling {
    #[default]
    Configured,
    Mempool,
    /// CPU callback only, with an explicitly supplied acquisition provider.
    Cpu,
    /// Ordered mempool then CPU collection in one shared sampler owner.
    MempoolCpu,
    /// Ordered CPU then mempool collection in the same shared sampler owner.
    CpuMempool,
    Disabled,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub policy: jobs::Policy,
    pub limits: jobs::Limits,
    pub feedback: feedback::IndicatorSettings,
    pub thresholds: Vec<(BigInt, BigInt)>,
    pub pending_samples: usize,
    pub sampling: Sampling,
    /// Retained by this root owner across child replacements.
    pub timing: sampler::Timing,
    pub cpu: Option<CpuConfig>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            policy: jobs::Policy {
                counter: Some(5.into()),
                rate: None,
                max_size: Some(5000.into()),
                max_time_ms: None,
            },
            limits: Default::default(),
            feedback: feedback::IndicatorSettings {
                counter_modifiers: vec![(b"mempool.size".to_vec().into(), 15.into())],
                ..Default::default()
            },
            thresholds: (1..=4).map(|n| ((n * 1000).into(), n.into())).collect(),
            pending_samples: 16,
            sampling: Sampling::default(),
            timing: sampler::Timing::default(),
            cpu: None,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Feedback(feedback::Error),
    Sampler(sampler::Error),
    Cpu(cpu::Error),
    Group(group::Error),
    CpuSourceUnavailable,
    CpuFactory(cpu::ReadError),
    Closed,
    Started,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
impl Config {
    // Check retained inputs before copying them into the shared validators.
    fn bounded(&self) -> Result<(), Error> {
        let bounds = self.feedback.bounds;
        let maximum = Bounds::default();
        let limit = || Error::Feedback(feedback::Error::Scalar(jobs::scalar::Error::Limit));
        if bounds.entries == 0
            || bounds.entries > maximum.entries
            || bounds.text_bytes == 0
            || bounds.text_bytes > maximum.text_bytes
            || bounds.integer_bits == 0
            || bounds.integer_bits > maximum.integer_bits
            || self.thresholds.len() > bounds.entries
        {
            return Err(limit());
        }
        if let Some(cpu) = &self.cpu {
            cpu.bounded(bounds)?;
        }
        for list in [
            &self.feedback.counter_modifiers,
            &self.feedback.rate_modifiers,
        ] {
            if list.len() > bounds.entries {
                return Err(limit());
            }
            let mut bytes = 0usize;
            for (key, value) in list {
                bytes = bytes.checked_add(key.text_len()).ok_or_else(limit)?;
                if bytes > bounds.text_bytes || value.bits() > bounds.integer_bits {
                    return Err(limit());
                }
            }
        }
        for (threshold, level) in &self.thresholds {
            if threshold.bits() > bounds.integer_bits || level.bits() > bounds.integer_bits {
                return Err(limit());
            }
        }
        for value in [
            &self.policy.counter,
            &self.policy.rate,
            &self.policy.max_size,
            &self.policy.max_time_ms,
        ]
        .into_iter()
        .flatten()
        {
            if value.bits() > bounds.integer_bits {
                return Err(limit());
            }
        }
        Ok(())
    }
    fn sampler(&self) -> Result<sampler::Settings, Error> {
        Ok(sampler::Settings {
            thresholds: Thresholds::new(self.thresholds.clone(), self.feedback.bounds)
                .map_err(|e| Error::Sampler(sampler::Error::Scalar(e)))?,
            bounds: self.feedback.bounds,
            pending_events: self.pending_samples,
        })
    }
    fn cpu_settings(&self) -> Result<cpu::Settings, Error> {
        let cpu = self.cpu.as_ref().ok_or(Error::CpuSourceUnavailable)?;
        Ok(cpu::Settings {
            levels: cpu.levels(self.feedback.bounds)?,
            bounds: self.feedback.bounds,
            pending_events: self.pending_samples,
        })
    }
    fn group_settings(&self) -> Result<group::Settings, Error> {
        Ok(group::Settings {
            mempool_thresholds: self.sampler()?.thresholds,
            cpu_levels: self
                .cpu
                .as_ref()
                .map(|cpu| cpu.levels(self.feedback.bounds))
                .transpose()?,
            bounds: self.feedback.bounds,
            pending_events: self.pending_samples,
        })
    }
    pub fn validate(&self) -> Result<(), Error> {
        self.bounded()?;
        feedback::validate_indicators(self.policy.clone(), self.limits, self.feedback.clone())
            .map_err(Error::Feedback)?;
        if self.sampling == Sampling::Cpu {
            return cpu::validate(self.cpu_settings()?).map_err(Error::Cpu);
        }
        if matches!(self.sampling, Sampling::MempoolCpu | Sampling::CpuMempool)
            && self.cpu.is_none()
        {
            return Err(Error::CpuSourceUnavailable);
        }
        if self.cpu.is_some() {
            group::validate(self.group_settings()?).map_err(Error::Group)
        } else {
            sampler::validate(self.sampler()?).map_err(Error::Sampler)
        }
    }
}

struct CurrentPool(bindings::Admission);
impl sampler::Source for CurrentPool {
    fn sample(&mut self) -> Result<sampler::Size, sampler::SampleError> {
        // Visibility gates intake, not the existence of the selected pool.
        // Withdraw/close retain the client; no watch borrow survives snapshot().
        let Some(pool) = self.0.snapshot().value else {
            return Ok(Default::default());
        };
        let info = pool.client.info();
        if !info.running {
            return Ok(Default::default());
        }
        Ok(sampler::Size {
            not_visited: Some(info.pool.active),
            visited: Some(info.pool.visited),
        })
    }
}
#[derive(Clone, Debug)]
pub struct Status {
    pub queue: jobs::Status,
    pub sampler: Option<sampler::Status>,
    /// Present only for explicit CPU-only sampling; never a mempool placeholder.
    pub cpu: Option<cpu::Status>,
    /// Present only for explicitly configured CPU grouping. There is no invented
    /// combined scalar level; component histories/errors retain their own types.
    pub group: Option<group::Status>,
}
pub(crate) struct Owner {
    queue: feedback::Owner,
    sampler: Option<sampler::Owner>,
    cpu: Option<cpu::Owner>,
    // These are mutually exclusive: start rejects a repeated start and
    // chooses exactly one branch. Only this implementation writes the slots.
    group: Option<group::Owner>,
    source: bindings::Admission,
    config: Config,
    // Disabled has no sampler slot, but it is still an initialized owner.
    started: bool,
}
impl Owner {
    pub(crate) fn new(source: bindings::Admission, config: Config) -> Result<Self, Error> {
        config.validate()?;
        let queue = feedback::Owner::with_indicators(
            config.policy.clone(),
            config.limits,
            config.feedback.clone(),
        )
        .map_err(Error::Feedback)?;
        Ok(Self {
            queue,
            sampler: None,
            cpu: None,
            group: None,
            source,
            config,
            started: false,
        })
    }
    pub(crate) fn handle(&self) -> feedback::Handle {
        self.queue.handle()
    }
    pub(crate) fn start(&mut self) -> Result<(), Error> {
        if self.started {
            return Err(Error::Started);
        }
        if self.queue.handle().status().closed {
            return Err(Error::Closed);
        }
        if self.config.sampling == Sampling::Disabled {
            self.started = true;
            return Ok(());
        }
        if self.config.sampling == Sampling::Cpu {
            let settings = self.config.cpu_settings()?;
            // As in the grouped path, no factory runs without an active driver.
            tokio::runtime::Handle::try_current()
                .map_err(|_| Error::Sampler(sampler::Error::Driver))?;
            let mut source =
                (self.config.cpu.as_ref().unwrap().factory)().map_err(Error::CpuFactory)?;
            self.cpu = Some(
                cpu::Owner::with_timing(
                    move || source.read(),
                    self.queue.handle(),
                    settings,
                    self.config.timing,
                )
                .map_err(Error::Cpu)?,
            );
            self.started = true;
            return Ok(());
        }
        if matches!(
            self.config.sampling,
            Sampling::Configured | Sampling::MempoolCpu | Sampling::CpuMempool
        ) && let Some(cpu) = &self.config.cpu
        {
            let settings = self.config.group_settings()?;
            let factory = cpu.factory.clone();
            self.group = Some(
                group::Owner::with_timing_and_order(
                    CurrentPool(self.source.clone()),
                    self.queue.handle(),
                    settings,
                    Some(Box::new(move || factory())),
                    self.config.timing,
                    if self.config.sampling == Sampling::CpuMempool {
                        group::Order::CpuMempool
                    } else {
                        group::Order::MempoolCpu
                    },
                )
                .map_err(Error::Group)?,
            );
            self.started = true;
            return Ok(());
        }
        self.sampler = Some(
            sampler::Owner::with_timing(
                CurrentPool(self.source.clone()),
                self.queue.handle(),
                self.config.sampler()?,
                self.config.timing,
            )
            .map_err(Error::Sampler)?,
        );
        self.started = true;
        Ok(())
    }
    pub(crate) fn status(&self) -> Status {
        Status {
            queue: self.queue.handle().status(),
            sampler: self.sampler.as_ref().map(|s| s.handle().status()),
            cpu: self.cpu.as_ref().map(|s| s.handle().status()),
            group: self.group.as_ref().map(|s| s.handle().status()),
        }
    }
    pub(crate) fn healthy(&self) -> Result<(), Error> {
        if let Some(s) = &self.sampler {
            let status = s.handle().status();
            if let Some(error) = status.failure {
                return Err(Error::Sampler(error));
            }
            if status.closed {
                return Err(Error::Closed);
            }
        }
        if let Some(cpu) = &self.cpu {
            let status = cpu.handle().status();
            if let Some(error) = status.failure {
                return Err(Error::Sampler(error));
            }
            if status.closed {
                return Err(Error::Closed);
            }
        }
        if let Some(group) = &self.group {
            let status = group.handle().status();
            if let Some(error) = status.failure {
                return Err(Error::Sampler(error));
            }
            if status.closed {
                return Err(Error::Closed);
            }
        }
        if self.queue.handle().status().closed {
            return Err(Error::Closed);
        }
        Ok(())
    }
    pub(crate) async fn stop_sampling(&self) -> Result<(), Error> {
        if let Some(sampler) = &self.sampler {
            sampler.finish().await.map_err(Error::Sampler)?;
        }
        if let Some(cpu) = &self.cpu {
            cpu.finish().await.map_err(Error::Sampler)?;
        }
        if let Some(group) = &self.group {
            group.finish().await.map_err(Error::Sampler)?;
        }
        Ok(())
    }
    pub(crate) fn close_queue(&self) {
        self.queue.close();
    }
    pub(crate) async fn finish(&self) -> Result<(), Error> {
        let sampled = self.stop_sampling().await;
        let queued = self.queue.finish().await.map_err(Error::Feedback);
        sampled.and(queued)
    }
}
#[cfg(test)]
mod tests;
