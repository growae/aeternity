use super::*;
use crate::{bindings, observe::reporter};
use std::{
    collections::VecDeque,
    sync::{Condvar, Mutex, mpsc},
    thread::{self, JoinHandle},
    time::Instant,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    pub datapoints: Vec<Part>,
    /// None is native infinity. Zero remains an immediate timer; admission is
    /// still bounded, and a full callback queue does not consume a new token.
    pub interval_ms: Option<u32>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            datapoints: Probe::default_points(),
            interval_ms: Some(SAMPLE_INTERVAL.as_millis() as u32),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Info {
    pub running: bool,
    pub closing: bool,
    pub joined: bool,
    pub accepted: u64,
    pub completed: u64,
    pub applied: u64,
    pub failed: u64,
    pub stale: u64,
    pub rejected: u64,
    pub pending: usize,
    pub pending_bytes: usize,
    pub latest: Option<u64>,
    pub timer_pending: bool,
    pub last_error: Option<Error>,
}
struct Work {
    sample: Sample,
    bytes: usize,
}
struct State {
    probe: Probe,
    options: Options,
    queue: VecDeque<Work>,
    info: Info,
}
pub(in crate::observe) type Source = Arc<dyn Fn() -> Result<BigInt, Error> + Send + Sync>;
/// The metric is installed before application workers exist. Every callback
/// resolves the current binding; activation does not replace the probe owner.
#[derive(Clone, Default)]
pub struct Input(Arc<Mutex<Option<bindings::Admission>>>);
impl Input {
    pub fn bind(&self, admission: bindings::Admission) {
        *self.0.lock().unwrap_or_else(|error| error.into_inner()) = Some(admission);
    }
    fn sample(&self) -> Result<BigInt, Error> {
        let admission = self
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let Some(pool) = admission.and_then(|admission| admission.snapshot().value) else {
            return Ok(0.into());
        };
        let info = pool.client.info();
        if !info.running {
            return Ok(0.into());
        }
        Ok(BigInt::from(info.pool.active) + BigInt::from(info.pool.visited))
    }
}
struct Shared {
    state: Mutex<State>,
    wake: Condvar,
    limits: reporter::Limits,
    source: Source,
}
impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
    fn submit(&self, state: &mut State) -> Result<u64, Error> {
        if state.info.closing {
            return Err(Error::Closed);
        }
        // Reserve the captured points and the largest permitted result until
        // callback completion, including while a worker is executing it.
        let bytes = 128usize
            .saturating_add(points_bytes(state.probe.datapoints(), self.limits.report)?)
            .saturating_add(self.limits.report.bytes);
        if state.info.pending >= self.limits.requests
            || state.info.pending_bytes.saturating_add(bytes) > self.limits.pending_bytes
        {
            state.info.rejected = state.info.rejected.saturating_add(1);
            return Err(Error::Busy);
        }
        let sample = state.probe.begin()?;
        let sequence = sample.sequence();
        state.queue.push_back(Work { sample, bytes });
        state.info.pending += 1;
        state.info.pending_bytes += bytes;
        state.info.accepted = state.info.accepted.saturating_add(1);
        self.wake.notify_all();
        Ok(sequence)
    }
}
#[derive(Clone)]
pub struct Client(Arc<Shared>);
impl Client {
    pub fn info(&self) -> Info {
        let state = self.0.lock();
        let mut info = state.info.clone();
        info.latest = state.probe.latest();
        info
    }
    pub fn options(&self) -> Options {
        self.0.lock().options.clone()
    }
    pub fn sample(&self) -> Result<u64, Error> {
        self.0.submit(&mut self.0.lock())
    }
    pub fn get(&self, points: &Points) -> Result<Data, Error> {
        let mut state = self.0.lock();
        if state.info.closing {
            return Err(Error::Closed);
        }
        state.probe.read(points, || Err(Error::Source))
    }
    pub fn reset(&self) -> Result<(), Error> {
        let mut state = self.0.lock();
        if state.info.closing {
            return Err(Error::Closed);
        }
        state.probe.reset();
        Ok(())
    }
    pub fn configure(&self, options: &Options) -> Result<(), Error> {
        let mut state = self.0.lock();
        if state.info.closing {
            return Err(Error::Closed);
        }
        let bytes = 128usize
            .saturating_add(points_bytes(&options.datapoints, self.0.limits.report)?)
            .saturating_add(self.0.limits.report.bytes);
        if bytes > self.0.limits.pending_bytes {
            return Err(Error::Limit);
        }
        state.probe.set_datapoints(&options.datapoints)?;
        state.options = options.clone();
        // Direct callback configuration changes the next timer interval;
        // it does not cancel, replace or create a currently pending timer.
        // The native public exometer setopts path ignores its callback message;
        // the registry adapter must save those options for a fresh owner instead.
        self.0.wake.notify_all();
        Ok(())
    }
    pub fn shutdown(&self) {
        let mut state = self.0.lock();
        state.info.closing = true;
        self.0.wake.notify_all();
    }
}
pub struct Owner {
    client: Client,
    threads: Vec<JoinHandle<()>>,
}
impl Owner {
    pub fn spawn(
        admission: bindings::Admission,
        options: Options,
        limits: reporter::Limits,
    ) -> Result<Self, Error> {
        let input = Input::default();
        input.bind(admission);
        Self::with_input(input, options, limits)
    }
    pub fn with_input(
        input: Input,
        options: Options,
        limits: reporter::Limits,
    ) -> Result<Self, Error> {
        Self::with_source(Arc::new(move || input.sample()), options, limits)
    }
    fn with_source(
        source: Source,
        options: Options,
        limits: reporter::Limits,
    ) -> Result<Self, Error> {
        Self::with_datapoint("pending_txs", source, options, limits)
    }
    pub(in crate::observe) fn with_datapoint(
        datapoint: &'static str,
        source: Source,
        options: Options,
        limits: reporter::Limits,
    ) -> Result<Self, Error> {
        limits.validate().map_err(|_| Error::Limit)?;
        let probe = Probe::for_datapoint(datapoint, &options.datapoints, limits.report)?;
        let request = 128usize
            .saturating_add(points_bytes(&options.datapoints, limits.report)?)
            .saturating_add(limits.report.bytes);
        if request > limits.pending_bytes || limits.report.bytes > limits.retained_bytes {
            return Err(Error::Limit);
        }
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                probe,
                options,
                queue: VecDeque::new(),
                info: Info {
                    running: true,
                    ..Default::default()
                },
            }),
            wake: Condvar::new(),
            limits,
            source,
        });
        let mut owner = Self {
            client: Client(shared.clone()),
            threads: vec![],
        };
        for index in 0..2 {
            let shared = shared.clone();
            owner.threads.push(
                thread::Builder::new()
                    .name(format!("ae-pool-metric-sample-{index}"))
                    .spawn(move || samples(shared))
                    .map_err(|_| Error::Spawn)?,
            );
        }
        let (started, ready) = mpsc::channel();
        owner.threads.push(
            thread::Builder::new()
                .name("ae-pool-metric-timer".into())
                .spawn(move || timer(shared, started))
                .map_err(|_| Error::Spawn)?,
        );
        ready
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| Error::Spawn)?;
        Ok(owner)
    }
    pub fn client(&self) -> Client {
        self.client.clone()
    }
    pub fn finish(&mut self) {
        self.client.shutdown();
        let mut failed = false;
        for thread in self.threads.drain(..) {
            failed |= thread.join().is_err();
        }
        let mut state = self.client.0.lock();
        state.info.running = false;
        state.info.joined = true;
        state.info.timer_pending = false;
        if failed {
            state.info.last_error = Some(Error::Source);
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.finish();
    }
}
fn samples(shared: Arc<Shared>) {
    loop {
        let work = {
            let mut state = shared.lock();
            loop {
                if let Some(work) = state.queue.pop_front() {
                    break work;
                }
                if state.info.closing {
                    return;
                }
                state = shared.wake.wait(state).unwrap_or_else(|e| e.into_inner());
            }
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            work.sample.collect(|| (shared.source)())
        }))
        .unwrap_or(Err(Error::Source));
        let mut state = shared.lock();
        match state.probe.complete(&work.sample, result) {
            Ok(true) => state.info.applied = state.info.applied.saturating_add(1),
            Ok(false) => state.info.stale = state.info.stale.saturating_add(1),
            Err(error) => {
                state.info.failed = state.info.failed.saturating_add(1);
                state.info.last_error = Some(error);
            }
        }
        state.info.completed = state.info.completed.saturating_add(1);
        state.info.pending -= 1;
        state.info.pending_bytes -= work.bytes;
        shared.wake.notify_all();
    }
}
fn timer(shared: Arc<Shared>, started: mpsc::Sender<()>) {
    let mut state = shared.lock();
    // exometer_probe:init samples immediately for any finite interval.
    let mut next = state
        .options
        .interval_ms
        .map(|ms| Instant::now() + Duration::from_millis(ms.into()));
    if next.is_some()
        && let Err(error) = shared.submit(&mut state)
    {
        state.info.last_error = Some(error);
    }
    state.info.timer_pending = next.is_some();
    let _ = started.send(());
    loop {
        state.info.timer_pending = next.is_some();
        if state.info.closing {
            return;
        }
        if let Some(due) = next {
            let now = Instant::now();
            if due <= now {
                if let Err(error) = shared.submit(&mut state) {
                    state.info.last_error = Some(error);
                }
                next = state
                    .options
                    .interval_ms
                    .map(|ms| Instant::now() + Duration::from_millis(ms.into()));
                if state.options.interval_ms == Some(0) {
                    drop(state);
                    thread::yield_now();
                    state = shared.lock();
                }
                continue;
            }
            state = shared
                .wake
                .wait_timeout(state, due - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        } else {
            state = shared.wake.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }
}

#[cfg(test)]
mod tests;
