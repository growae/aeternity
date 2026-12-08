//! Pure cpu_sup u32 counter projection, with one baseline per Reducer.
//! No OS reads, clocks, tasks, global state or implicit host acquisition.

use crate::scalar::Bounds;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Platform {
    Darwin,
    Linux,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub cpu: u32,
    pub user: u32,
    pub nice_user: u32,
    pub kernel: u32,
    pub idle: u32,
    pub wait: u32,
    pub hard_irq: u32,
    pub soft_irq: u32,
    pub steal: u32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Utilization {
    pub cpu: u32,
    pub busy: f64,
    pub non_busy: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Limit,
    CpuOrder,
}

pub struct Reducer {
    platform: Platform,
    limit: usize,
    baseline: Vec<Counters>,
}
impl Reducer {
    pub fn new(platform: Platform, limit: usize) -> Result<Self, Error> {
        if limit == 0 || limit > Bounds::default().entries {
            return Err(Error::Limit);
        }
        Ok(Self {
            platform,
            limit,
            baseline: Vec::new(),
        })
    }
    pub fn baseline(&self) -> &[Counters] {
        &self.baseline
    }
    pub fn reset(&mut self) {
        self.baseline.clear();
    }
    /// Failed local validation preserves the previous baseline. A successful
    /// empty result is still an original helper success and installs `new`.
    pub fn update(&mut self, new: &[Counters]) -> Result<Vec<Utilization>, Error> {
        if new.len() > self.limit {
            return Err(Error::Limit);
        }
        if new.windows(2).any(|pair| pair[0].cpu >= pair[1].cpu) {
            return Err(Error::CpuOrder);
        }
        let mut result = Vec::with_capacity(new.len());
        let mut old_index = 0;
        for row in new {
            let old = self.baseline.get(old_index);
            let zero = Counters::default();
            let previous = match old {
                Some(old) if old.cpu == row.cpu => {
                    old_index += 1;
                    old
                }
                Some(old) if old.cpu < row.cpu => {
                    // Exact cpu_util_diff NC > OC branch skips the NEW head.
                    // Deliberately do not replace it with a conventional merge.
                    continue;
                }
                _ => &zero,
            };
            let (busy, non_busy) = sums(self.platform, row, previous);
            let total = busy + non_busy;
            result.push(Utilization {
                cpu: row.cpu,
                // Keep native integer sum -> division -> multiplication order.
                busy: busy as f64 / total as f64 * 100.0,
                non_busy: non_busy as f64 / total as f64 * 100.0,
            });
        }
        // Copy only validated rows; never retain a caller Vec's excess capacity.
        self.baseline = new.to_vec();
        Ok(result)
    }
}

fn difference(platform: Platform, new: u32, old: u32) -> u64 {
    // cpu_sup handles the cyclic one-step-back pair (MAX_UINT32, 0) too.
    if platform == Platform::Linux && new == old.wrapping_sub(1) {
        0
    } else {
        u64::from(new.wrapping_sub(old))
    }
}

fn sums(platform: Platform, new: &Counters, old: &Counters) -> (u64, u64) {
    let diff = |new, old| difference(platform, new, old);
    let mut busy = diff(new.kernel, old.kernel)
        + diff(new.nice_user, old.nice_user)
        + diff(new.user, old.user);
    let mut non_busy = diff(new.idle, old.idle);
    if platform == Platform::Linux {
        busy += diff(new.soft_irq, old.soft_irq) + diff(new.hard_irq, old.hard_irq);
        non_busy += diff(new.steal, old.steal) + diff(new.wait, old.wait);
    }
    // At most eight u32 deltas, so sums are exact both in u64 and as f64.
    if busy == 0 && non_busy == 0 {
        busy = 1;
    }
    (busy, non_busy)
}

#[cfg(test)]
mod tests;
