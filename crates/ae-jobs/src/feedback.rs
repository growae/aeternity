//! Opt-in local feedback scheduling. Static owners use the original engine.
//! Sampling, application ownership and producer admission are caller work.
use super::{
    ACTIVE, CLOSED, EXPIRED, Entry, Lease, Limits, Policy, Shared, State, Status, WAITING,
};
use crate::scalar::{
    self, Bounds, Dispatch, EffectiveRate, Indicator, IndicatorModifiers, ModifierKey,
};
use num_bigint::{BigInt, Sign};
use num_traits::ToPrimitive;
use std::{
    cmp::Ordering as Comparison,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Mutex as AsyncMutex, task::JoinHandle, time::Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Queue(crate::Error),
    Scalar(scalar::Error),
    UnsupportedRate,
    Clock,
    Driver,
}
impl From<crate::Error> for Error {
    fn from(value: crate::Error) -> Self {
        Self::Queue(value)
    }
}
impl From<scalar::Error> for Error {
    fn from(value: scalar::Error) -> Self {
        Self::Scalar(value)
    }
}

#[derive(Clone, Debug)]
pub struct KeyedSettings<K> {
    pub counter_modifiers: Vec<(K, BigInt)>,
    pub rate_modifiers: Vec<(K, BigInt)>,
    pub bounds: Bounds,
}
impl<K> Default for KeyedSettings<K> {
    fn default() -> Self {
        Self {
            counter_modifiers: Vec::new(),
            rate_modifiers: Vec::new(),
            bounds: Bounds::default(),
        }
    }
}
pub type Settings = KeyedSettings<Vec<u8>>;
pub type IndicatorSettings = KeyedSettings<Indicator>;
fn validate_bounds(bounds: Bounds) -> Result<(), Error> {
    let maximum = Bounds::default();
    if bounds.entries == 0
        || bounds.entries > maximum.entries
        || bounds.text_bytes == 0
        || bounds.text_bytes > maximum.text_bytes
        || bounds.integer_bits == 0
        || bounds.integer_bits > maximum.integer_bits
    {
        return Err(scalar::Error::Limit.into());
    }
    Ok(())
}
#[derive(Clone, Copy)]
enum Input<'a> {
    Binary(&'a [u8]),
    Indicator(&'a Indicator),
}
struct Record {
    modifiers: IndicatorModifiers,
    effective: EffectiveRate,
}
impl Record {
    fn new<K: ModifierKey + Into<Indicator>>(
        preset: BigInt,
        configured: Vec<(K, BigInt)>,
        bounds: Bounds,
    ) -> Result<Self, Error> {
        let modifiers = scalar::KeyedModifiers::new(preset, configured, Vec::new(), bounds)?;
        let effective = modifiers.effective()?;
        let modifiers = modifiers.into_indicators();
        Ok(Self {
            modifiers,
            effective,
        })
    }
    fn updated(&self, key: Input<'_>, level: &BigInt, bounds: Bounds) -> Result<Self, Error> {
        let mut modifiers = IndicatorModifiers::new(
            self.modifiers.preset().clone(),
            self.modifiers.configured().to_vec(),
            self.modifiers.active().to_vec(),
            bounds,
        )?;
        match key {
            Input::Binary(key) => modifiers.apply_binary(key, level)?,
            Input::Indicator(key) => modifiers.apply_indicator(key, level)?,
        }
        let effective = modifiers.effective()?;
        Ok(Self {
            modifiers,
            effective,
        })
    }
    fn updated_batch(
        &self,
        updates: &[(Indicator, BigInt)],
        bounds: Bounds,
    ) -> Result<Self, Error> {
        let mut modifiers = IndicatorModifiers::new(
            self.modifiers.preset().clone(),
            self.modifiers.configured().to_vec(),
            self.modifiers.active().to_vec(),
            bounds,
        )?;
        for (key, level) in updates {
            modifiers.apply_indicator(key, level)?;
        }
        // Native with_modifiers folds the whole list before calculating a limit.
        let effective = modifiers.effective()?;
        Ok(Self {
            modifiers,
            effective,
        })
    }
    fn cmp(&self, other: &Self) -> Comparison {
        // All other #rate fields are fixed for these local integer-weight records.
        // Equal limits can still increase the record's active-modifier list.
        self.effective
            .limit()
            .cmp(other.effective.limit())
            .then_with(|| self.modifiers.active().cmp(other.modifiers.active()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Timer {
    sequence: u64,
    deadline: u64,
}
pub(super) struct Mode {
    counter: Option<Record>,
    rate: Option<Record>,
    bounds: Bounds,
    origin: u64,
    check_interval_ms: Option<f64>,
    timer: Option<Timer>,
    sequence: u64,
    immediate: bool,
    revisit: bool,
    arrivals: usize,
    failure: Option<Error>,
}
fn record<K: ModifierKey + Into<Indicator>>(
    preset: Option<BigInt>,
    configured: Vec<(K, BigInt)>,
    bounds: Bounds,
) -> Result<Option<Record>, Error> {
    match preset {
        Some(preset) => Ok(Some(Record::new(preset, configured, bounds)?)),
        None if configured.is_empty() => Ok(None),
        None => Err(crate::Error::Configuration.into()),
    }
}
impl Mode {
    #[cfg(test)]
    fn new(policy: &Policy, settings: Settings, origin: u64) -> Result<Self, Error> {
        Self::new_keyed(policy, settings, origin)
    }
    fn new_keyed<K: ModifierKey + Into<Indicator>>(
        policy: &Policy,
        settings: KeyedSettings<K>,
        origin: u64,
    ) -> Result<Self, Error> {
        let bounds = settings.bounds;
        validate_bounds(bounds)?;
        let counter = record(policy.counter.clone(), settings.counter_modifiers, bounds)?;
        let rate = record(policy.rate.clone(), settings.rate_modifiers, bounds)?;
        // Negative live rates need the native process-fault contract. The pure
        // scalar API retains those outcomes; this ordinary owner does not.
        if rate
            .as_ref()
            .is_some_and(|r| r.effective.limit().sign() == Sign::Minus)
            || counter
                .as_ref()
                .is_some_and(|r| r.effective.limit().sign() == Sign::Minus)
        {
            return Err(Error::UnsupportedRate);
        }
        let check_interval_ms = [counter.as_ref(), rate.as_ref()]
            .into_iter()
            .flatten()
            .filter_map(|r| r.effective.interval_ms())
            .reduce(f64::min);
        Ok(Self {
            counter,
            rate,
            bounds,
            origin,
            check_interval_ms,
            timer: None,
            sequence: 0,
            immediate: false,
            revisit: false,
            arrivals: 0,
            failure: None,
        })
    }
    fn now(&self, shared: &Shared) -> Result<u64, Error> {
        let elapsed =
            u64::try_from(shared.epoch.elapsed().as_micros()).map_err(|_| Error::Clock)?;
        self.origin.checked_add(elapsed).ok_or(Error::Clock)
    }
    fn update(&mut self, key: &[u8], level: &BigInt) -> Result<(), Error> {
        self.update_input(Input::Binary(key), level)
    }
    fn update_indicator(&mut self, key: &Indicator, level: &BigInt) -> Result<(), Error> {
        self.update_input(Input::Indicator(key), level)
    }
    fn update_input(&mut self, key: Input<'_>, level: &BigInt) -> Result<(), Error> {
        let counter = self
            .counter
            .as_ref()
            .map(|r| r.updated(key, level, self.bounds))
            .transpose()?;
        let rate = self
            .rate
            .as_ref()
            .map(|r| r.updated(key, level, self.bounds))
            .transpose()?;
        if rate
            .as_ref()
            .is_some_and(|r| r.effective.limit().sign() == Sign::Minus)
        {
            return Err(Error::UnsupportedRate);
        }
        let increases = self
            .counter
            .as_ref()
            .zip(counter.as_ref())
            .is_some_and(|(old, new)| old.cmp(new).is_lt());
        self.counter = counter;
        self.rate = rate;
        if increases && self.timer.is_none() {
            self.revisit = true;
        }
        // Neither startup check_interval nor an existing timer is recalculated.
        Ok(())
    }
    fn update_indicators(&mut self, updates: &[(Indicator, BigInt)]) -> Result<(), Error> {
        // Bound borrowed input before copying either existing record. Unlike
        // the legacy single-key methods, this new API bounds the whole batch.
        self.bounds.pairs(updates)?;
        let counter = self
            .counter
            .as_ref()
            .map(|record| record.updated_batch(updates, self.bounds))
            .transpose()?;
        let rate = self
            .rate
            .as_ref()
            .map(|record| record.updated_batch(updates, self.bounds))
            .transpose()?;
        if rate
            .as_ref()
            .is_some_and(|record| record.effective.limit().sign() == Sign::Minus)
        {
            return Err(Error::UnsupportedRate);
        }
        let increases = self
            .counter
            .as_ref()
            .zip(counter.as_ref())
            .is_some_and(|(old, new)| old.cmp(new).is_lt());
        self.counter = counter;
        self.rate = rate;
        if increases && self.timer.is_none() {
            self.revisit = true;
        }
        Ok(())
    }
    pub(super) fn released(&mut self) {
        // Also returns local active-cap capacity when there is no counter.
        if self.timer.is_none() {
            self.revisit = true;
        }
    }
    fn fail(&mut self, state: &mut State, error: Error) {
        self.failure = Some(error);
        state.closed = true;
        self.timer = None;
        self.immediate = false;
        self.revisit = false;
        for entry in state.queue.drain(..) {
            entry.state.store(CLOSED, Ordering::Relaxed);
        }
    }
    fn arrived(
        &mut self,
        state: &mut State,
        previous: usize,
        now: u64,
        limits: Limits,
    ) -> Result<(), Error> {
        self.arrivals += 1;
        if self.arrivals > 10 || (previous == 0 && self.timer.is_none()) {
            self.check(state, now, limits)
        } else {
            // Native job_queued's non-check branch uses queue.depleted, whose
            // default false is not replaced by a previous q_check result.
            self.arm(state, now, false)
        }
    }
    fn check(&mut self, state: &mut State, now: u64, limits: Limits) -> Result<(), Error> {
        self.timer = None;
        self.arrivals = 0;
        state.expire(now);
        if state.queue.is_empty() {
            return Ok(());
        }
        let counter = self.counter.as_ref().map_or(usize::MAX, |r| {
            if r.effective.limit().sign() == Sign::Minus {
                0
            } else {
                r.effective.limit().to_usize().unwrap_or(usize::MAX)
            }
        });
        let available = counter.min(limits.active).saturating_sub(state.active);
        let rate = match scalar::dispatch(
            self.rate.as_ref().map(|r| &r.effective),
            &BigInt::from(now),
            &BigInt::from(state.last_dispatch.unwrap_or(0)),
            self.bounds,
        )? {
            Dispatch::Unrestricted => usize::MAX,
            Dispatch::Count(n) => n.to_usize().unwrap_or(usize::MAX),
        };
        // jobs_queue:out caps each actual batch at 100, even after idle credit.
        let count = available.min(rate).min(state.queue.len()).min(100);
        if count > 0 {
            for entry in state.queue.drain(..count) {
                entry.state.store(ACTIVE, Ordering::Relaxed);
            }
            state.active += count;
            state.last_dispatch = Some(now);
        }
        self.arm(state, now, available == 0)
    }
    fn arm(&mut self, state: &State, now: u64, depleted: bool) -> Result<(), Error> {
        let Some(oldest) = state.queue.front().map(|e| e.since) else {
            return Ok(());
        };
        if self.timer.is_some() {
            return Ok(());
        }
        let age_ms = now.checked_sub(oldest).ok_or(Error::Clock)? / 1000;
        let timeout = state.max_wait_us.map(|max| {
            if max < 0 {
                -1i128
            } else {
                i128::from(max / 1000) - i128::from(age_ms)
            }
        });
        let delay = if depleted {
            // No timer for counter depletion without a nonnegative max_time.
            state
                .max_wait_us
                .filter(|m| *m >= 0)
                .and(timeout)
                .map(|t| t.max(0))
        } else {
            let since_ms = now
                .checked_sub(state.last_dispatch.unwrap_or(0))
                .ok_or(Error::Clock)?
                / 1000;
            let interval = self
                .check_interval_ms
                .map(|i| (i - since_ms as f64).trunc().max(0.0));
            let interval = interval
                .map(|i| {
                    if !i.is_finite() || i >= i64::MAX as f64 {
                        Err(Error::Clock)
                    } else {
                        Ok(i as i128)
                    }
                })
                .transpose()?;
            match (timeout, interval) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            }
        };
        if let Some(delay) = delay {
            if delay <= 0 {
                // Native send-to-self, which has no armed timer reference.
                self.immediate = true;
            } else {
                let delta = u64::try_from(delay)
                    .ok()
                    .and_then(|d| d.checked_mul(1000))
                    .ok_or(Error::Clock)?;
                self.sequence = self.sequence.checked_add(1).ok_or(Error::Clock)?;
                self.timer = Some(Timer {
                    sequence: self.sequence,
                    deadline: now.checked_add(delta).ok_or(Error::Clock)?,
                });
            }
        }
        Ok(())
    }
}

struct Driver {
    task: JoinHandle<Result<(), Error>>,
    result: Option<Result<(), Error>>,
}
pub struct Owner {
    owner: super::Owner,
    driver: AsyncMutex<Driver>,
}
#[derive(Clone)]
pub struct Handle(Arc<Shared>);

fn clock_origin(wall: SystemTime) -> Result<u64, Error> {
    let unix = wall.duration_since(UNIX_EPOCH).map_err(|_| Error::Clock)?;
    // jobs_server:timestamp invents epoch {1258,0,0}, 2009-11-12.
    let native = unix
        .as_micros()
        .checked_sub(1_258_000_000_000_000)
        .ok_or(Error::Clock)?;
    let origin = u64::try_from(native).map_err(|_| Error::Clock)?;
    if origin == 0 {
        return Err(Error::Clock);
    }
    Ok(origin)
}
fn clock_sample() -> Result<(Instant, u64), Error> {
    let epoch = Instant::now();
    Ok((epoch, clock_origin(SystemTime::now())?))
}
// Shared task-free policy validation; runtime/clock acquisition belongs to start.
fn prepare(
    policy: Policy,
    limits: Limits,
    settings: Settings,
    origin: u64,
) -> Result<(super::Owner, Mode), Error> {
    prepare_keyed(policy, limits, settings, origin)
}
fn prepare_keyed<K: ModifierKey + Into<Indicator>>(
    policy: Policy,
    limits: Limits,
    settings: KeyedSettings<K>,
    origin: u64,
) -> Result<(super::Owner, Mode), Error> {
    let mode = Mode::new_keyed(&policy, settings, origin)?;
    let mut storage = policy;
    storage.rate = None;
    Ok((super::Owner::new(storage, limits)?, mode))
}
pub fn validate(policy: Policy, limits: Limits, settings: Settings) -> Result<(), Error> {
    // Nonzero sentinel skips the native wall-clock origin and spawning.
    prepare(policy, limits, settings, 1).map(|_| ())
}
pub fn validate_indicators(
    policy: Policy,
    limits: Limits,
    settings: IndicatorSettings,
) -> Result<(), Error> {
    prepare_keyed(policy, limits, settings, 1).map(|_| ())
}
impl Owner {
    pub fn new(policy: Policy, limits: Limits, settings: Settings) -> Result<Self, Error> {
        let (epoch, origin) = clock_sample()?;
        Self::with_clock(policy, limits, settings, epoch, origin)
    }
    pub fn with_indicators(
        policy: Policy,
        limits: Limits,
        settings: IndicatorSettings,
    ) -> Result<Self, Error> {
        let (epoch, origin) = clock_sample()?;
        Self::with_indicator_clock(policy, limits, settings, epoch, origin)
    }
    fn with_clock(
        policy: Policy,
        limits: Limits,
        settings: Settings,
        epoch: Instant,
        origin: u64,
    ) -> Result<Self, Error> {
        Self::start(policy, limits, epoch, origin, settings)
    }
    fn with_indicator_clock(
        policy: Policy,
        limits: Limits,
        settings: IndicatorSettings,
        epoch: Instant,
        origin: u64,
    ) -> Result<Self, Error> {
        Self::start(policy, limits, epoch, origin, settings)
    }
    fn start<K: ModifierKey + Into<Indicator>>(
        policy: Policy,
        limits: Limits,
        epoch: Instant,
        origin: u64,
        settings: KeyedSettings<K>,
    ) -> Result<Self, Error> {
        if origin == 0 {
            return Err(Error::Clock);
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Driver)?;
        let (mut owner, mode) = prepare_keyed(policy, limits, settings, origin)?;
        let shared = Arc::get_mut(&mut owner.0).ok_or(Error::Driver)?;
        shared.epoch = epoch;
        shared.feedback = Some(Mutex::new(mode));
        let task = runtime.spawn(drive(owner.0.clone()));
        Ok(Self {
            owner,
            driver: AsyncMutex::new(Driver { task, result: None }),
        })
    }
    pub fn handle(&self) -> Handle {
        Handle(self.owner.0.clone())
    }
    pub fn close(&self) {
        self.owner.close();
    }
    pub async fn finish(&self) -> Result<(), Error> {
        self.owner.finish().await;
        let mut driver = self.driver.lock().await;
        if let Some(result) = driver.result {
            return result;
        }
        let result = (&mut driver.task)
            .await
            .map_err(|_| Error::Driver)
            .and_then(|r| r);
        driver.result = Some(result);
        result
    }
    pub async fn shutdown(self) -> Result<(), Error> {
        self.finish().await
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.owner.close();
        self.driver.get_mut().task.abort();
    }
}
impl Handle {
    pub fn status(&self) -> Status {
        super::Handle(self.0.clone()).status()
    }
    pub fn set_local(&self, key: &[u8], level: &BigInt) -> Result<(), Error> {
        self.set(|mode| mode.update(key, level))
    }
    pub fn set_indicator(&self, key: &Indicator, level: &BigInt) -> Result<(), Error> {
        self.set(|mode| mode.update_indicator(key, level))
    }
    /// Applies one ordered local indicator batch without publishing intermediate
    /// limits. Omitted keys persist; zero removes a matching active modifier.
    /// Existing bounds cover batch entries/text/bits and each staged record.
    /// Remote/custom modifiers and negative live rates remain unsupported.
    pub fn set_indicators(&self, updates: &[(Indicator, BigInt)]) -> Result<(), Error> {
        self.set(|mode| mode.update_indicators(updates))
    }
    fn set(&self, update: impl FnOnce(&mut Mode) -> Result<(), Error>) -> Result<(), Error> {
        let state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut mode = self
            .0
            .feedback
            .as_ref()
            .unwrap()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(error) = mode.failure {
            return Err(error);
        }
        if state.closed {
            return Err(crate::Error::Closed.into());
        }
        update(&mut mode)?;
        self.0.changed();
        Ok(())
    }
    pub async fn ask(&self) -> Result<Lease, Error> {
        let mut changes = self.0.changes.subscribe();
        let lease = {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut mode = self
                .0
                .feedback
                .as_ref()
                .unwrap()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(error) = mode.failure {
                return Err(error);
            }
            if state.closed {
                return Err(crate::Error::Closed.into());
            }
            let now = mode.now(&self.0)?;
            let previous = state.queue.len();
            // Full native queues attempt expiry before deciding rejection.
            if previous >= state.max_size {
                let changed = state.expire(now);
                if !changed {
                    if let Err(error) = mode.arm(&state, now, false) {
                        mode.fail(&mut state, error);
                    }
                    self.0.changed();
                    return Err(mode.failure.unwrap_or(crate::Error::Rejected.into()));
                }
            }
            if state.queue.len() >= self.0.limits.waiting {
                return Err(crate::Error::Capacity.into());
            }
            state
                .queue
                .try_reserve(1)
                .map_err(|_| Error::Queue(crate::Error::Capacity))?;
            let entry = Arc::new(Entry {
                state: AtomicU8::new(WAITING),
                since: now,
            });
            state.queue.push_back(entry.clone());
            if let Err(error) = mode.arrived(&mut state, previous, now, self.0.limits) {
                mode.fail(&mut state, error);
            }
            self.0.changed();
            Lease {
                shared: self.0.clone(),
                entry,
            }
        };
        loop {
            {
                let state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
                let mode = self
                    .0
                    .feedback
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(error) = mode.failure {
                    return Err(error);
                }
                if state.closed {
                    return Err(crate::Error::Closed.into());
                }
                match lease.entry.state.load(Ordering::Relaxed) {
                    ACTIVE => return Ok(lease),
                    EXPIRED => return Err(crate::Error::Timeout.into()),
                    CLOSED => return Err(crate::Error::Closed.into()),
                    _ => (),
                }
            }
            // Observation never performs admission or cancels/rearms a timer.
            let _ = changes.changed().await;
        }
    }
}

async fn drive(shared: Arc<Shared>) -> Result<(), Error> {
    let mut changes = shared.changes.subscribe();
    loop {
        let (timer, immediate) = {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut mode = shared
                .feedback
                .as_ref()
                .unwrap()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(error) = mode.failure {
                return Err(error);
            }
            if state.closed {
                return Ok(());
            }
            let check = std::mem::take(&mut mode.immediate);
            let revisit = std::mem::take(&mut mode.revisit);
            let checked = check || (revisit && mode.timer.is_none());
            if checked {
                let result = mode
                    .now(&shared)
                    .and_then(|now| mode.check(&mut state, now, shared.limits));
                if let Err(error) = result {
                    mode.fail(&mut state, error);
                    shared.changed();
                    return Err(error);
                }
                shared.changed();
            }
            (mode.timer, mode.immediate)
        };
        if immediate {
            // Native zero-delay checks are mailbox messages, not recursion.
            tokio::task::yield_now().await;
            continue;
        }
        if let Some(timer) = timer {
            let origin = shared
                .feedback
                .as_ref()
                .unwrap()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .origin;
            let deadline = timer
                .deadline
                .checked_sub(origin)
                .and_then(|d| shared.epoch.checked_add(Duration::from_micros(d)));
            let Some(deadline) = deadline else {
                let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                shared
                    .feedback
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .fail(&mut state, Error::Clock);
                shared.changed();
                return Err(Error::Clock);
            };
            tokio::select! {
                _ = changes.changed() => (),
                _ = tokio::time::sleep_until(deadline) => {
                    let _state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    let mut mode = shared.feedback.as_ref().unwrap().lock().unwrap_or_else(|e| e.into_inner());
                    if mode.timer == Some(timer) { mode.timer = None; mode.immediate = true; }
                }
            }
        } else {
            let _ = changes.changed().await;
        }
    }
}

#[cfg(test)]
mod tests;
