use super::*;
use std::{
    collections::BTreeSet,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::mpsc,
    thread::{self, JoinHandle},
};

pub(super) struct Engine {
    pub(super) probe: Probe,
    shared: Arc<Shared>,
    source: Arc<dyn Source>,
    output: Arc<dyn Output>,
    registration: Option<Box<dyn Registration>>,
    timers: BTreeSet<(Instant, u64)>,
    sequence: u64,
    source_reads: u64,
    refreshes: u64,
    emitted: u64,
    output_errors: u64,
    last_output_error: Option<OutputError>,
}
impl Engine {
    fn new(
        shared: Arc<Shared>,
        source: Arc<dyn Source>,
        output: Arc<dyn Output>,
    ) -> Result<Self, Error> {
        // The native send_after precedes initial statistics and gauge setup.
        let first = shared
            .clock
            .now()
            .monotonic
            .checked_add(FIRST_UPDATE)
            .ok_or(Error::Sequence)?;
        let statistics = catch_unwind(AssertUnwindSafe(|| source.statistics()))
            .map_err(|_| Error::Panicked)?
            .map_err(Error::Source)?;
        let probe = Probe::new(&statistics, shared.limits.report)?;
        for name in probe.gauges() {
            catch_unwind(AssertUnwindSafe(|| output.ensure(name)))
                .map_err(|_| Error::Panicked)?
                .map_err(Error::Output)?;
        }
        let registration = catch_unwind(AssertUnwindSafe(|| {
            source.register(Client(shared.clone()), &TRIGGERS)
        }))
        .map_err(|_| Error::Panicked)?
        .map_err(Error::Source)?;
        Ok(Self {
            probe,
            shared,
            source,
            output,
            registration: Some(registration),
            timers: BTreeSet::from([(first, 0)]),
            sequence: 0,
            source_reads: 1,
            refreshes: 0,
            emitted: 0,
            output_errors: 0,
            last_output_error: None,
        })
    }
    fn publish(&self) {
        let mut q = self.shared.lock();
        q.info.retained_bytes = self.probe.retained_bytes().expect("validated probe")
            + self.timers.len().saturating_mul(64);
        q.info.source_reads = self.source_reads;
        q.info.refreshes = self.refreshes;
        q.info.timers_pending = self.timers.len();
        q.info.emitted = self.emitted;
        q.info.output_errors = self.output_errors;
        q.info.last_output_error = self.last_output_error.clone();
    }
    fn statistics(&mut self) -> Result<Statistics, Error> {
        self.source_reads = self.source_reads.saturating_add(1);
        self.publish();
        catch_unwind(AssertUnwindSafe(|| self.source.statistics()))
            .map_err(|_| Error::Panicked)?
            .map_err(Error::Source)
    }
    fn schedule(&mut self) -> Result<(), Error> {
        if self.shared.lock().info.closing {
            return Ok(());
        }
        if self.timers.len() >= self.shared.limits.intervals {
            return Err(Error::Busy);
        }
        let sequence = self.sequence.checked_add(1).ok_or(Error::Sequence)?;
        let due = self
            .shared
            .clock
            .now()
            .monotonic
            .checked_add(UPDATE_INTERVAL)
            .ok_or(Error::Sequence)?;
        self.timers.insert((due, sequence));
        self.sequence = sequence;
        self.publish();
        Ok(())
    }
    pub(super) fn refresh(&mut self) -> Result<(), Error> {
        self.schedule()?;
        let statistics = self.statistics()?;
        let output = self.probe.refresh(&statistics)?;
        self.refreshes = self.refreshes.saturating_add(1);
        for (point, value) in output {
            self.emitted = self.emitted.saturating_add(1);
            let result = catch_unwind(AssertUnwindSafe(|| self.output.emit(&point, &value)))
                .unwrap_or(Err(OutputError::Panicked));
            if let Err(error) = result {
                self.output_errors = self.output_errors.saturating_add(1);
                self.last_output_error = Some(error);
            }
        }
        Ok(())
    }
    pub(super) fn reset(&mut self) -> Result<(), Error> {
        let statistics = self.statistics()?;
        self.probe.reset(&statistics).map_err(Into::into)
    }
    fn release(&mut self) -> bool {
        self.timers.clear();
        catch_unwind(AssertUnwindSafe(|| drop(self.registration.take()))).is_ok()
    }
}

pub struct Owner {
    client: Client,
    thread: Option<JoinHandle<()>>,
}
impl Owner {
    pub fn spawn(
        source: Arc<dyn Source>,
        output: Arc<dyn Output>,
        limits: reporter::Limits,
    ) -> Result<Self, Error> {
        Self::with_clock(source, output, limits, Arc::new(reporter::SystemClock))
    }
    pub fn with_clock(
        source: Arc<dyn Source>,
        output: Arc<dyn Output>,
        limits: reporter::Limits,
        clock: Arc<dyn reporter::Clock>,
    ) -> Result<Self, Error> {
        limits.validate().map_err(|_| Error::Limit)?;
        if 128usize.saturating_add(limits.report.bytes) > limits.pending_bytes
            || limits
                .report
                .bytes
                .saturating_add(limits.intervals.saturating_mul(64))
                > limits.retained_bytes
        {
            return Err(Error::Limit);
        }
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                commands: VecDeque::new(),
                info: Info {
                    running: true,
                    ..Default::default()
                },
            }),
            wake: Condvar::new(),
            limits,
            clock,
        });
        let (started, ready) = mpsc::channel();
        let callback = shared.clone();
        let thread = thread::Builder::new()
            .name("ae-runtime-metrics".into())
            .spawn(move || run(callback, source, output, started))
            .map_err(|_| Error::Spawn)?;
        let mut owner = Self {
            client: Client(shared),
            thread: Some(thread),
        };
        match ready.recv().unwrap_or(Err(Error::Panicked)) {
            Ok(()) => Ok(owner),
            Err(error) => {
                owner.finish();
                Err(error)
            }
        }
    }
    pub fn client(&self) -> Client {
        self.client.clone()
    }
    pub fn finish(&mut self) {
        self.client.shutdown();
        if let Some(thread) = self.thread.take() {
            let failed = thread.join().is_err();
            let mut q = self.client.0.lock();
            q.info.running = false;
            q.info.ready = false;
            q.info.joined = true;
            if failed {
                q.info.last_error = Some(Error::Panicked);
            }
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.finish();
    }
}

enum Work {
    Command(Command),
    Timer,
    Stop,
}
fn next(engine: &mut Engine) -> Work {
    let mut q = engine.shared.lock();
    loop {
        if q.info.closing {
            engine.timers.clear();
            q.info.timers_pending = 0;
            return q.commands.pop_front().map_or(Work::Stop, Work::Command);
        }
        let now = engine.shared.clock.now().monotonic;
        let timer = engine.timers.first().copied();
        if let Some((due, _)) = timer
            && due <= now
            && q.commands.front().is_none_or(|c| due <= c.admitted)
        {
            engine.timers.pop_first();
            q.info.timer_fires = q.info.timer_fires.saturating_add(1);
            q.info.timers_pending = engine.timers.len();
            return Work::Timer;
        }
        if let Some(command) = q.commands.pop_front() {
            return Work::Command(command);
        }
        q = if let Some((due, _)) = timer {
            engine
                .shared
                .wake
                .wait_timeout(q, due.saturating_duration_since(now))
                .unwrap_or_else(|error| error.into_inner())
                .0
        } else {
            engine
                .shared
                .wake
                .wait(q)
                .unwrap_or_else(|error| error.into_inner())
        };
    }
}
fn work(engine: &mut Engine) {
    loop {
        let (completion, error) = match next(engine) {
            Work::Stop => return,
            Work::Timer => (None, engine.refresh().err()),
            Work::Command(command) => {
                let (completion, error) = (command.action)(engine);
                // The reply data stays charged through delivery, including
                // when its caller already dropped the receiving ticket.
                let credit = command._credit;
                let completion: Completion = Box::new(move || {
                    completion();
                    drop(credit);
                });
                (Some(completion), error)
            }
        };
        engine.publish();
        let fatal = error.as_ref().is_some_and(|e| *e != Error::Busy);
        {
            let mut q = engine.shared.lock();
            if completion.is_some() {
                q.info.completed = q.info.completed.saturating_add(1);
            }
            if let Some(error) = error {
                q.info.last_error = Some(error);
            }
            if fatal {
                q.info.closing = true;
                q.info.ready = false;
                q.info.running = false;
            }
        }
        if let Some(completion) = completion {
            completion();
        }
        if fatal {
            return;
        }
    }
}
fn run(
    shared: Arc<Shared>,
    source: Arc<dyn Source>,
    output: Arc<dyn Output>,
    started: mpsc::Sender<Result<(), Error>>,
) {
    let initialized = catch_unwind(AssertUnwindSafe(|| {
        Engine::new(shared.clone(), source, output)
    }))
    .unwrap_or(Err(Error::Panicked));
    let error = match initialized {
        Ok(mut engine) => {
            engine.publish();
            let startup = {
                let mut q = shared.lock();
                q.info.ready = !q.info.closing;
                if q.info.closing {
                    Err(Error::Closed)
                } else {
                    Ok(())
                }
            };
            let _ = started.send(startup);
            let failed = catch_unwind(AssertUnwindSafe(|| work(&mut engine))).is_err();
            let released = engine.release();
            (failed || !released).then_some(Error::Panicked)
        }
        Err(error) => {
            let _ = started.send(Err(error.clone()));
            Some(error)
        }
    };
    let abandoned = {
        let mut q = shared.lock();
        q.info.closing = true;
        q.info.running = false;
        q.info.ready = false;
        q.info.retained_bytes = 0;
        q.info.timers_pending = 0;
        if let Some(error) = error {
            q.info.last_error = Some(error);
        }
        std::mem::take(&mut q.commands)
    };
    drop(abandoned);
}
