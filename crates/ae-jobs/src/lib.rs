pub mod feedback;
pub mod sampler;
pub mod scalar;

// FIFO/rate/counter/expiry/lease engine from jobs 0.9.0 semantics.
// Configuration resolution and optional outcome producers belong to callers.
use num_bigint::{BigInt, Sign};
use num_traits::ToPrimitive;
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
struct QueueTimer {
    due: u64,
    enqueues: u8,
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
    timer: Option<QueueTimer>,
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
        if changed {
            self.timer = None;
        }
        changed
    }
    // A pending ask drives its own timer. Resolve earlier checks before a
    // later arrival, cancellation, release or poll can change their outcome.
    // A granted request owns its slot until its lease is returned or dropped.
    fn run_due(&mut self, now: u64, limits: Limits) -> bool {
        let waiting = self.queue.len();
        while let Some(due) = self.timer.as_ref().map(|t| t.due) {
            if due > now || self.queue.is_empty() {
                break;
            }
            if self.active >= self.counter.min(limits.active) {
                // No intervening grants are possible. Expire all due jobs
                // while the counter still reflects the occupied slots.
                self.pump(now, limits);
                break;
            }
            // Only repeat after a grant or expiry, never per idle interval.
            if !self.pump(due, limits) {
                break;
            }
        }
        self.queue.len() != waiting
    }
    fn pump(&mut self, now: u64, limits: Limits) -> bool {
        let mut changed = self.expire(now);
        if self.closed || self.queue.is_empty() {
            return changed;
        }
        // A release cannot revisit an armed queue. A timer check expires
        // old jobs before granting any remaining requests.
        if self.timer.as_ref().is_some_and(|timer| now < timer.due) {
            return changed;
        }
        self.timer = None;
        // jobs_server checks depletion before it dispatches this batch.
        let depleted = self.active >= self.counter;
        let mut count = self.counter.min(limits.active).saturating_sub(self.active);
        if let Some(interval) = self.interval_ms {
            count = count.min(rate_quota(
                interval,
                self.last_dispatch.map(|last| now.saturating_sub(last)),
            ));
        }
        // jobs_queue:out1 caps a single ETS fetch at 100 entries.
        count = count.min(self.queue.len()).min(100);
        if count > 0 {
            for entry in self.queue.drain(..count) {
                entry.state.store(ACTIVE, Ordering::Relaxed);
            }
            self.active += count;
            self.last_dispatch = Some(now);
            changed = true;
        }
        // A local capacity limit is independent of the native regulators.
        // Its release may wake waiters without waiting for a queue timer.
        if !self.queue.is_empty() && (self.active < limits.active || self.active >= self.counter) {
            self.arm(now, depleted);
        }
        changed
    }
    fn expiration(&self) -> Option<u64> {
        let first = self.queue.front()?;
        let maximum = self.max_wait_us?;
        Some(
            first
                .since
                .saturating_add(maximum.max(0) as u64)
                .saturating_add(1),
        )
    }
    fn arm(&mut self, now: u64, depleted: bool) {
        // With a depleted counter jobs_server:start_timer uses only the
        // oldest job's deadline. Otherwise the rate can wake the queue first.
        let rate = self
            .interval_ms
            .filter(|i| !depleted && *i > 0.0)
            .map(|interval| {
                let delta = (interval * 1000.0).ceil() as u64;
                self.last_dispatch
                    .unwrap_or(now)
                    .saturating_add(delta.max(1))
            });
        let due = self.expiration().into_iter().chain(rate).min();
        self.timer = due.map(|t| QueueTimer {
            due: t.max(now.saturating_add(1)),
            enqueues: 0,
        });
    }
    fn wake_at(&self) -> Option<u64> {
        self.timer
            .as_ref()
            .map(|t| t.due)
            .or_else(|| self.expiration())
    }
}
struct Shared {
    feedback: Option<Mutex<feedback::Mode>>,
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
        let now = self.shared.now();
        if self.shared.feedback.is_none() {
            state.run_due(now, self.shared.limits);
        }
        let was_active = self.entry.state.load(Ordering::Relaxed) == ACTIVE;
        match self.entry.state.load(Ordering::Relaxed) {
            WAITING => {
                if state
                    .queue
                    .front()
                    .is_some_and(|e| Arc::ptr_eq(e, &self.entry))
                {
                    state.timer = None;
                }
                state.queue.retain(|e| !Arc::ptr_eq(e, &self.entry));
            }
            ACTIVE => state.active -= 1,
            _ => (),
        }
        if let Some(mode) = &self.shared.feedback {
            if was_active && !state.closed {
                mode.lock().unwrap_or_else(|e| e.into_inner()).released();
            }
        } else {
            state.pump(now, self.shared.limits);
        }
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
            feedback: None,
            state: Mutex::new(State {
                queue: VecDeque::new(),
                active: 0,
                closed: false,
                counter: bound(&policy.counter),
                max_size: bound(&policy.max_size),
                interval_ms,
                max_wait_us,
                last_dispatch: None,
                timer: None,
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
            let moved = state.run_due(now, self.0.limits);
            // Check fullness before dispatching the new arrival.
            if state.expire(now) || moved {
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
            // jobs_server:job_queued/5 forces a check after ten further
            // accepted enqueues on the normal (non-overloaded) path.
            if let Some(timer) = &mut state.timer {
                timer.enqueues += 1;
                if timer.enqueues > 10 {
                    state.timer = None;
                }
            }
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
                let moved = state.run_due(now, self.0.limits);
                if state.pump(now, self.0.limits) || moved {
                    self.0.changed();
                }
                if state.closed {
                    return Err(Error::Closed);
                }
                match lease.entry.state.load(Ordering::Relaxed) {
                    ACTIVE => return Ok(lease),
                    EXPIRED => return Err(Error::Timeout),
                    CLOSED => return Err(Error::Closed),
                    _ => state.wake_at(),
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
