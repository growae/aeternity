//! Ordered local mempool + optional injected CPU collection, sharing one sampler
//! worker, ticker and event queue. No host probe or application owner is created.
use super::{Mempool, cpu, engine, engine::Callback};
use crate::{
    feedback,
    scalar::{self, Bounds, History, Indicator, Thresholds},
};
use num_bigint::BigInt;

/// Read order for the fixed built-in pair; report keys retain native term order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Order {
    #[default]
    MempoolCpu,
    CpuMempool,
}

pub struct Settings {
    pub mempool_thresholds: Thresholds,
    pub cpu_levels: Option<cpu::Levels>,
    /// Per-component retained values and combined report input allowance, not
    /// a physical heap bound. Each enabled component retains at most ten samples.
    pub bounds: Bounds,
    /// One shared local event queue; not one mailbox per callback.
    pub pending_events: usize,
}
/// Invoked exactly once, after pure validation, only when CPU is enabled. Source
/// allocations and synchronous initialization/read latency are caller-owned.
pub type CpuFactory =
    Box<dyn FnOnce() -> Result<Box<dyn cpu::Source>, cpu::ReadError> + Send + 'static>;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Mempool(super::Error),
    Cpu(cpu::Error),
    Report(scalar::Error),
    Factory(cpu::ReadError),
    Runtime(super::Error),
}
struct Prepared {
    thresholds: Thresholds,
    history: History,
    cpu: Option<cpu::Settings>,
    pending_events: usize,
}
fn prepare(settings: Settings) -> Result<Prepared, Error> {
    let maximum = Bounds::default();
    let bounds = settings.bounds;
    // Validate local allowances before copying any already-owned threshold list.
    if bounds.entries == 0
        || bounds.entries > maximum.entries
        || bounds.text_bytes > maximum.text_bytes
        || bounds.integer_bits == 0
        || bounds.integer_bits > maximum.integer_bits
    {
        return Err(Error::Report(scalar::Error::Limit));
    }
    let cpu_enabled = settings.cpu_levels.is_some();
    let pairs = if cpu_enabled { 2 } else { 1 };
    let text = super::KEY.len() + if cpu_enabled { 3 } else { 0 };
    if pairs > bounds.entries || text > bounds.text_bytes {
        return Err(Error::Report(scalar::Error::Limit));
    }
    // Both reducers validate every possible output level against integer_bits.
    // Reports only copy those levels (or zero), under these fixed two keys.
    let (thresholds, history, pending_events) = super::prepare(super::Settings {
        thresholds: settings.mempool_thresholds,
        bounds,
        pending_events: settings.pending_events,
    })
    .map_err(Error::Mempool)?;
    let cpu = settings
        .cpu_levels
        .map(|levels| {
            cpu::prepare(cpu::Settings {
                levels,
                bounds,
                pending_events,
            })
        })
        .transpose()
        .map_err(Error::Cpu)?;
    Ok(Prepared {
        thresholds,
        history,
        cpu,
        pending_events,
    })
}
/// Pure validation. No factory, source callback, clock or runtime is consulted.
pub fn validate(settings: Settings) -> Result<(), Error> {
    prepare(settings).map(|_| ())
}

#[derive(Clone, Debug, PartialEq)]
pub struct ComponentStatus<V, E> {
    pub samples: u64,
    pub successful: u64,
    pub sample_errors: u64,
    pub history_len: usize,
    pub latest: Option<V>,
    pub level: BigInt,
    pub last_sample_error: Option<E>,
}
impl<V, E> Default for ComponentStatus<V, E> {
    fn default() -> Self {
        Self {
            samples: 0,
            successful: 0,
            sample_errors: 0,
            history_len: 0,
            latest: None,
            level: 0.into(),
            last_sample_error: None,
        }
    }
}
impl<V: Clone, E: Copy> ComponentStatus<V, E> {
    fn sampled<C: Callback<Value = V, SampleError = E, Report = BigInt>>(
        &mut self,
        callback: &C,
        result: Result<(), E>,
    ) {
        self.samples = self.samples.saturating_add(1);
        match result {
            Ok(()) => {
                self.successful = self.successful.saturating_add(1);
                self.last_sample_error = None;
            }
            Err(error) => {
                self.sample_errors = self.sample_errors.saturating_add(1);
                self.last_sample_error = Some(error);
            }
        }
        self.history_len = callback.history_len();
        self.latest = callback.latest().cloned();
        self.level = callback.report();
    }
}
#[derive(Clone, Debug, Default, PartialEq)]
struct Components {
    mempool: ComponentStatus<BigInt, super::SampleError>,
    cpu: Option<ComponentStatus<cpu::Value, cpu::SampleError>>,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SampleErrors {
    pub mempool: Option<super::SampleError>,
    pub cpu: Option<cpu::SampleError>,
}
/// Component diagnostics remain distinct; there is no combined scalar level.
#[derive(Clone, Debug, PartialEq)]
pub struct Status {
    pub samples: u64,
    /// Passes where every enabled component succeeded.
    pub successful: u64,
    pub sample_errors: u64,
    pub reports: u64,
    pub redundant_reports: u64,
    pub mempool: ComponentStatus<BigInt, super::SampleError>,
    pub cpu: Option<ComponentStatus<cpu::Value, cpu::SampleError>>,
    /// Latest complete projection; empty until the first collection pass.
    pub report: Vec<(Indicator, BigInt)>,
    pub modified: bool,
    pub last_sample_error: Option<SampleErrors>,
    pub failure: Option<super::Error>,
    pub closed: bool,
    pub joined: bool,
}
struct BoxedCpu(Box<dyn cpu::Source>);
impl cpu::Source for BoxedCpu {
    fn read(&mut self) -> Result<cpu::Reading, cpu::ReadError> {
        self.0.read()
    }
}
struct Group<S> {
    order: Order,
    mempool: Mempool<S>,
    cpu: Option<cpu::Cpu<BoxedCpu>>,
    components: Components,
}
impl<S: super::Source> Group<S> {
    fn sample_mempool(&mut self) -> Option<super::SampleError> {
        let result = self.mempool.sample();
        self.components.mempool.sampled(&self.mempool, result);
        result.err()
    }
    fn sample_cpu(&mut self) -> Option<cpu::SampleError> {
        self.cpu.as_mut().and_then(|callback| {
            let result = callback.sample();
            self.components
                .cpu
                .as_mut()
                .unwrap()
                .sampled(callback, result);
            result.err()
        })
    }
}
impl<S: super::Source> Callback for Group<S> {
    type Value = Components;
    type SampleError = SampleErrors;
    type Report = Vec<(Indicator, BigInt)>;
    fn sample(&mut self) -> Result<(), SampleErrors> {
        // A failed read/reduction must not skip its sibling; each reducer
        // independently retains its successful history in declaration order.
        let (mempool, cpu) = match self.order {
            Order::MempoolCpu => {
                let mempool = self.sample_mempool();
                let cpu = self.sample_cpu();
                (mempool, cpu)
            }
            Order::CpuMempool => {
                let cpu = self.sample_cpu();
                let mempool = self.sample_mempool();
                (mempool, cpu)
            }
        };
        let errors = SampleErrors { mempool, cpu };
        if errors == SampleErrors::default() {
            Ok(())
        } else {
            Err(errors)
        }
    }
    fn latest(&self) -> Option<&Components> {
        Some(&self.components)
    }
    fn history_len(&self) -> usize {
        self.mempool.history_len() + self.cpu.as_ref().map_or(0, Callback::history_len)
    }
    fn report(&self) -> Self::Report {
        let mut report = Vec::with_capacity(if self.cpu.is_some() { 2 } else { 1 });
        // Native atom-before-binary order differs from callback collection order.
        if let Some(callback) = &self.cpu {
            report.push((Indicator::Cpu, callback.report()));
        }
        report.push((
            Indicator::Binary(super::KEY.to_vec()),
            self.mempool.report(),
        ));
        report
    }
    fn publish(
        &self,
        feedback: &feedback::Handle,
        report: &Self::Report,
    ) -> Result<(), feedback::Error> {
        feedback.set_indicators(report)
    }
}
#[derive(Clone)]
pub struct Handle {
    inner: engine::Handle<Components, SampleErrors, Vec<(Indicator, BigInt)>>,
    cpu_enabled: bool,
}
impl Handle {
    pub fn status(&self) -> Status {
        let s = self.inner.status();
        let components = s.latest.unwrap_or_else(|| Components {
            mempool: ComponentStatus::default(),
            cpu: self.cpu_enabled.then(ComponentStatus::default),
        });
        Status {
            samples: s.samples,
            successful: s.successful,
            sample_errors: s.sample_errors,
            reports: s.reports,
            redundant_reports: s.redundant_reports,
            mempool: components.mempool,
            cpu: components.cpu,
            report: s.report,
            modified: s.modified,
            last_sample_error: s.last_sample_error,
            failure: s.failure,
            closed: s.closed,
            joined: s.joined,
        }
    }
    /// Admission means queued, not sampled. Close may discard queued events.
    pub fn trigger(&self) -> Result<(), super::Error> {
        self.inner.trigger()
    }
    /// Subscribe to committed typed local reports; remote aggregation is absent.
    pub fn subscribe(&self) -> Result<super::Subscription<Vec<(Indicator, BigInt)>>, super::Error> {
        self.inner.subscribe()
    }
    pub fn close(&self) {
        self.inner.close();
    }
}
pub struct Owner {
    inner: engine::Owner<Components, SampleErrors, Vec<(Indicator, BigInt)>>,
    cpu_enabled: bool,
}
impl Owner {
    pub fn new(
        mempool: impl super::Source,
        feedback: feedback::Handle,
        settings: Settings,
        cpu_factory: Option<CpuFactory>,
    ) -> Result<Self, Error> {
        Self::with_timing(
            mempool,
            feedback,
            settings,
            cpu_factory,
            super::Timing::default(),
        )
    }
    /// One shared startup timing applies to all enabled components and reports.
    pub fn with_timing(
        mempool: impl super::Source,
        feedback: feedback::Handle,
        settings: Settings,
        cpu_factory: Option<CpuFactory>,
        timing: super::Timing,
    ) -> Result<Self, Error> {
        Self::with_timing_and_order(
            mempool,
            feedback,
            settings,
            cpu_factory,
            timing,
            Order::default(),
        )
    }
    /// Select collection order without changing report ordering or task budgets.
    /// Mempool initialization is pure; CPU still acquires/discards exactly once
    /// before the shared worker starts. A missing CPU leaves mempool-only work.
    pub fn with_timing_and_order(
        mempool: impl super::Source,
        feedback: feedback::Handle,
        settings: Settings,
        cpu_factory: Option<CpuFactory>,
        timing: super::Timing,
        order: Order,
    ) -> Result<Self, Error> {
        if settings.cpu_levels.is_some() != cpu_factory.is_some() {
            return Err(Error::Configuration);
        }
        let prepared = prepare(settings)?;
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| Error::Runtime(super::Error::Driver))?;
        let cpu = match (prepared.cpu, cpu_factory) {
            (Some(settings), Some(factory)) => {
                let source = factory().map_err(Error::Factory)?;
                Some(cpu::Cpu::initialize(BoxedCpu(source), settings).map_err(Error::Cpu)?)
            }
            (None, None) => None,
            _ => unreachable!("presence checked before pure preparation"),
        };
        let cpu_enabled = cpu.is_some();
        let callback = Group {
            order,
            mempool: Mempool {
                source: mempool,
                thresholds: prepared.thresholds,
                history: prepared.history,
            },
            cpu,
            components: Components {
                mempool: ComponentStatus::default(),
                cpu: cpu_enabled.then(ComponentStatus::default),
            },
        };
        Ok(Self {
            inner: engine::Owner::start(
                runtime,
                callback,
                feedback,
                prepared.pending_events,
                timing,
            )
            .map_err(Error::Runtime)?,
            cpu_enabled,
        })
    }
    pub fn handle(&self) -> Handle {
        Handle {
            inner: self.inner.handle(),
            cpu_enabled: self.cpu_enabled,
        }
    }
    pub fn close(&self) {
        self.inner.close();
    }
    /// Borrows the owner so cancellation retains both joins for a later finish.
    /// Synchronous callbacks must return; the caller's feedback owner stays live.
    pub async fn finish(&self) -> Result<(), super::Error> {
        self.inner.finish().await
    }
    pub async fn shutdown(self) -> Result<(), super::Error> {
        self.finish().await
    }
}
#[cfg(test)]
mod tests;
