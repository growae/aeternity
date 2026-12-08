//! Explicit direct-host source. No default sampler or OS service is started.
//! Shared native cpu_sup process recovery and its timeout remain outside this
//! per-source adapter. Only actual read calls acquire host state.

use super::{FiniteF64, Number, ReadError, Reading, Source, counters};

pub struct HostSource {
    limit: ae_cpu_host::Limit,
    reducer: counters::Reducer,
    last_error: Option<ae_cpu_host::Error>,
}
impl HostSource {
    /// Pure checked construction. Existing Cpu::initialize performs the first
    /// read and discards its value while the source retains that baseline.
    pub fn new(max_cpus: usize) -> Result<Self, ae_cpu_host::Error> {
        Ok(Self {
            limit: ae_cpu_host::Limit::new(max_cpus)?,
            reducer: counters::Reducer::new(
                if cfg!(target_os = "linux") {
                    counters::Platform::Linux
                } else {
                    counters::Platform::Darwin
                },
                max_cpus,
            )
            .map_err(|_| ae_cpu_host::Error::Limit)?,
            last_error: None,
        })
    }
    pub fn last_error(&self) -> Option<ae_cpu_host::Error> {
        self.last_error
    }
    fn apply_result(
        &mut self,
        result: Result<Vec<ae_cpu_host::Ticks>, ae_cpu_host::Error>,
    ) -> Result<Reading, ReadError> {
        let acquired = match result {
            Ok(rows) => rows,
            Err(error) => {
                self.last_error = Some(error);
                return match error {
                    // The corresponding native returned error/dummy tuple is
                    // non-list: jobs_sampler_cpu records undefined, not zero.
                    ae_cpu_host::Error::Acquisition(_) | ae_cpu_host::Error::HostUnavailable => {
                        // Reset this owner only. This is not shared cpu_sup
                        // server restart/monitor equivalence.
                        self.reducer.reset();
                        Ok(Reading::NonList)
                    }
                    ae_cpu_host::Error::Unsupported => Ok(Reading::NonList),
                    // Local bounds/shape and release failures are explicit
                    // local errors; preserve this source's prior baseline.
                    _ => Err(ReadError::Read),
                };
            }
        };
        let rows: Vec<_> = acquired
            .into_iter()
            .map(|row| counters::Counters {
                cpu: row.cpu,
                user: row.user,
                nice_user: row.nice,
                kernel: row.system,
                idle: row.idle,
                wait: row.wait,
                hard_irq: row.hard_irq,
                soft_irq: row.soft_irq,
                steal: row.steal,
            })
            .collect();
        let utilization = self.reducer.update(&rows).map_err(|_| ReadError::Read)?;
        let values = utilization
            .into_iter()
            .map(|row| {
                FiniteF64::new(row.busy)
                    .map(Number::Float)
                    .map_err(|_| ReadError::Read)
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.last_error = None;
        Ok(Reading::PerCpu(values))
    }
}
impl Source for HostSource {
    fn read(&mut self) -> Result<Reading, ReadError> {
        let acquired = ae_cpu_host::read(self.limit);
        self.apply_result(acquired)
    }
}

#[cfg(test)]
mod tests;
