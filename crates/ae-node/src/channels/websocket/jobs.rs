// sc_ws_handlers policy: aec_jobs_queues.erl at fa2a6d7; queue semantics from
// jobs 0.9.0 (jobs_server.erl and jobs_queue.erl, Ulf Wiger, Apache-2.0).
// This owns one frontend queue, not the native global jobs server/samplers.
use crate::configuration::{resolution::Resolved, schema_default};
use num_bigint::{BigInt, Sign};
use num_traits::{ToPrimitive, Zero};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy {
    pub counter: Option<BigInt>,
    pub rate: Option<BigInt>,
    pub max_size: Option<BigInt>,
    pub max_time_ms: Option<BigInt>,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            counter: Some(10.into()),
            rate: None,
            max_size: Some(5.into()),
            max_time_ms: None,
        }
    }
}
impl Policy {
    pub fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        Self::resolve_named(resolved, "sc_ws_handlers")
    }
    pub(crate) fn resolve_named(resolved: &Resolved<'_>, queue: &str) -> Result<Self, Error> {
        let parameter = |name| {
            let path = ["regulators", queue, name];
            // aec_jobs_queues:param ignores a field without a schema default.
            let Some(default) = schema_default(&path) else {
                return Ok(None);
            };
            let value = resolved
                .get(&path)
                .map_err(|_| Error::Configuration)?
                .unwrap_or(default);
            let integer: BigInt = value
                .as_number()
                .and_then(|n| n.to_string().parse().ok())
                .ok_or(Error::Configuration)?;
            Ok::<_, Error>((!integer.is_zero()).then_some(integer))
        };
        let counter = parameter("counter")?;
        let mut rate = parameter("rate")?;
        if counter.is_none() && rate.is_none() {
            rate = Some(10.into());
        }
        Ok(Self {
            counter,
            rate,
            max_size: parameter("max_size")?,
            max_time_ms: parameter("max_time")?,
        })
    }
}

// Local memory/concurrency bounds also apply to native unlimited policies.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub waiting: usize,
    pub active: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            waiting: 1024,
            active: 1024,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Rejected,
    Timeout,
    Capacity,
    Closed,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub waiting: usize,
    pub active: usize,
    pub closed: bool,
}

const WAITING: u8 = 0;
const ACTIVE: u8 = 1;
const EXPIRED: u8 = 2;
const CLOSED: u8 = 3;
struct Entry {
    state: AtomicU8,
    since: u64,
}
struct State {
    queue: VecDeque<Arc<Entry>>,
    active: usize,
    closed: bool,
    counter: usize,
    max_size: usize,
    interval_ms: Option<f64>,
    max_wait_us: Option<i64>,
    last_dispatch: Option<u64>,
}
fn bound(value: &Option<BigInt>) -> usize {
    match value {
        Some(n) if n.sign() == Sign::Minus => 0,
        Some(n) => n.to_usize().unwrap_or(usize::MAX),
        None => usize::MAX,
    }
}
// Preserve the dependency's floating division order, including its initial
// one-job dispatch and bursts after idle time. Credit is reset on dispatch.
fn rate_quota(interval_ms: f64, elapsed_us: Option<u64>) -> usize {
    if interval_ms <= 0.0 {
        0
    } else {
        elapsed_us.map_or(1, |elapsed| {
            (elapsed as f64 / (interval_ms * 1000.0)).trunc() as usize
        })
    }
}
fn expired(since: u64, now: u64, maximum: i64) -> bool {
    maximum < 0 || now.saturating_sub(since) > maximum as u64
}
impl State {
    fn expire(&mut self, now: u64) -> bool {
        let mut changed = false;
        while self.queue.front().is_some_and(|entry| {
            self.max_wait_us
                .is_some_and(|maximum| expired(entry.since, now, maximum))
        }) {
            self.queue
                .pop_front()
                .unwrap()
                .state
                .store(EXPIRED, Ordering::Relaxed);
            changed = true;
        }
        changed
    }
    fn pump(&mut self, now: u64, limits: Limits) -> bool {
        let mut changed = self.expire(now);
        if self.closed || self.queue.is_empty() {
            return changed;
        }
        let mut count = self.counter.min(limits.active).saturating_sub(self.active);
        if let Some(interval) = self.interval_ms {
            count = count.min(rate_quota(
                interval,
                self.last_dispatch.map(|last| now.saturating_sub(last)),
            ));
        }
        count = count.min(self.queue.len());
        if count > 0 {
            for entry in self.queue.drain(..count) {
                entry.state.store(ACTIVE, Ordering::Relaxed);
            }
            self.active += count;
            self.last_dispatch = Some(now);
            changed = true;
        }
        changed
    }
    fn wake_at(&self, now: u64, limits: Limits) -> Option<u64> {
        let first = self.queue.front()?;
        let expiration = self.max_wait_us.map(|maximum| {
            first
                .since
                .saturating_add(maximum.max(0) as u64)
                .saturating_add(1)
        });
        let rate = self
            .interval_ms
            .filter(|i| *i > 0.0 && self.active < self.counter.min(limits.active));
        let dispatch = rate.map(|interval| {
            // Native timers can repeatedly wake before a fractional interval
            // has elapsed. Sleep to its first eligible microsecond instead.
            let delta = (interval * 1000.0).ceil() as u64;
            self.last_dispatch
                .unwrap_or(now)
                .saturating_add(delta.max(1))
        });
        match (expiration, dispatch) {
            (Some(a), Some(b)) => Some(a.min(b).max(now.saturating_add(1))),
            (a, b) => a.or(b).map(|t| t.max(now.saturating_add(1))),
        }
    }
}
struct Shared {
    state: Mutex<State>,
    changes: watch::Sender<()>,
    epoch: Instant,
    limits: Limits,
}
impl Shared {
    fn now(&self) -> u64 {
        self.epoch.elapsed().as_micros().min(u64::MAX as u128) as u64
    }
    fn changed(&self) {
        self.changes.send_replace(());
    }
    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
        for entry in state.queue.drain(..) {
            entry.state.store(CLOSED, Ordering::Relaxed);
        }
        self.changed();
    }
}
pub struct Owner(Arc<Shared>);
#[derive(Clone)]
pub struct Handle(Arc<Shared>);
// The same guard covers a queued request, a granted but unpolled request, and
// an acknowledged lease. Cancellation in any of these states returns capacity.
pub struct Lease {
    shared: Arc<Shared>,
    entry: Arc<Entry>,
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        match self.entry.state.load(Ordering::Relaxed) {
            WAITING => state.queue.retain(|e| !Arc::ptr_eq(e, &self.entry)),
            ACTIVE => state.active -= 1,
            _ => (),
        }
        state.pump(self.shared.now(), self.shared.limits);
        self.shared.changed();
    }
}
impl Owner {
    pub fn new(policy: Policy, limits: Limits) -> Result<Self, Error> {
        if !(1..=65_536).contains(&limits.waiting) || !(1..=65_536).contains(&limits.active) {
            return Err(Error::Configuration);
        }
        let interval_ms = policy
            .rate
            .map(|rate| {
                let rate = rate.to_f64().ok_or(Error::Configuration)?;
                let interval = 1000.0 / rate;
                if !interval.is_finite() || interval == 0.0 {
                    return Err(Error::Configuration);
                }
                Ok(interval)
            })
            .transpose()?;
        let max_wait_us = policy
            .max_time_ms
            .map(|ms| {
                if ms.sign() == Sign::Minus {
                    return Ok(-1);
                }
                ms.to_i64()
                    .and_then(|ms| ms.checked_mul(1000))
                    .ok_or(Error::Configuration)
            })
            .transpose()?;
        let epoch = Instant::now();
        if max_wait_us.is_some_and(|d| {
            epoch
                .checked_add(Duration::from_micros(d.max(0) as u64 + 1))
                .is_none()
        }) {
            return Err(Error::Configuration);
        }
        Ok(Self(Arc::new(Shared {
            state: Mutex::new(State {
                queue: VecDeque::new(),
                active: 0,
                closed: false,
                counter: bound(&policy.counter),
                max_size: bound(&policy.max_size),
                interval_ms,
                max_wait_us,
                last_dispatch: None,
            }),
            changes: watch::channel(()).0,
            epoch,
            limits,
        })))
    }
    pub fn handle(&self) -> Handle {
        Handle(self.0.clone())
    }
    pub fn close(&self) {
        self.0.close();
    }
    pub async fn shutdown(self) {
        self.finish().await;
    }
    pub async fn finish(&self) {
        let mut changes = self.0.changes.subscribe();
        self.close();
        loop {
            if self.handle().status().active == 0 {
                break;
            }
            let _ = changes.changed().await;
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.close();
    }
}
impl Handle {
    pub fn status(&self) -> Status {
        let state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        Status {
            waiting: state.queue.len(),
            active: state.active,
            closed: state.closed,
        }
    }
    pub async fn ask(&self) -> Result<Lease, Error> {
        let mut changes = self.0.changes.subscribe();
        let lease = {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed {
                return Err(Error::Closed);
            }
            let now = self.0.now();
            // Check fullness before dispatch, as jobs_server:queue_job does.
            if state.expire(now) {
                self.0.changed();
            }
            if state.queue.len() >= state.max_size {
                return Err(Error::Rejected);
            }
            if state.queue.len() >= self.0.limits.waiting {
                return Err(Error::Capacity);
            }
            state.queue.try_reserve(1).map_err(|_| Error::Capacity)?;
            let entry = Arc::new(Entry {
                state: AtomicU8::new(WAITING),
                since: now,
            });
            state.queue.push_back(entry.clone());
            self.0.changed();
            Lease {
                shared: self.0.clone(),
                entry,
            }
        };
        loop {
            let wake = {
                let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
                let now = self.0.now();
                if state.pump(now, self.0.limits) {
                    self.0.changed();
                }
                if state.closed {
                    return Err(Error::Closed);
                }
                match lease.entry.state.load(Ordering::Relaxed) {
                    ACTIVE => return Ok(lease),
                    EXPIRED => return Err(Error::Timeout),
                    CLOSED => return Err(Error::Closed),
                    _ => state.wake_at(now, self.0.limits),
                }
            };
            match wake {
                Some(wake) => {
                    let deadline = self
                        .0
                        .epoch
                        .checked_add(Duration::from_micros(wake))
                        .ok_or(Error::Configuration)?;
                    tokio::select! {
                        _ = changes.changed() => (),
                        _ = tokio::time::sleep_until(deadline) => (),
                    }
                }
                None => {
                    let _ = changes.changed().await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
