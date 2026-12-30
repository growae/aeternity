use super::*;
use std::collections::VecDeque;

#[derive(Clone, Copy)]
pub(super) enum Boundary {
    BeforePreparation,
    BeforeAdmission,
    BeforeReceipt,
    AfterReceipt,
    BeforeCompletion,
    SubmittingCore,
    ObservingCore,
}
#[derive(Clone, Copy)]
pub(super) enum Exit {
    Complete,
    Panicked,
}
pub(super) enum Recovery {
    Finished,
    ResumeReceipt,
    Fatal,
}
pub(super) struct Reply {
    pub sender: tokio::sync::oneshot::Sender<Result<Hash256, Error>>,
    pub credit: CommandCredit,
}
pub(super) struct Completion {
    pub result: Result<publish::Publication, Error>,
    pub reschedule: bool,
    pub reply: Option<Reply>,
    pub metric_errors: u64,
    pub confirmation: Option<publish::Confirmation>,
}
struct Active {
    job: Arc<publish::Job>,
    reschedule: bool,
    reply: Option<Reply>,
    child: Option<thread::JoinHandle<Exit>>,
    notification: mpsc::Receiver<()>,
    draining: bool,
}
// The coordinator owns this object for the complete lifetime of every child.
// Zero or one child exists; every exit is joined before takeover/next dispatch.
pub(super) struct Publisher {
    settings: Arc<Settings>,
    database: Arc<Database>,
    parent: runtime::Handle,
    state: Handle,
    active: Option<Active>,
}
impl Publisher {
    pub fn new(engine: &Engine) -> Self {
        Self {
            settings: engine.settings.clone(),
            database: engine.database.clone(),
            parent: engine.parent.clone(),
            state: engine.state.clone(),
            active: None,
        }
    }
    pub fn busy(&self) -> bool {
        self.active.is_some()
    }
    // Stop revokes this timer's right to set the next deadline, including
    // across receipt recovery. The owned job itself still runs to completion.
    pub fn cancel_reschedule(&mut self) {
        if let Some(active) = &mut self.active {
            active.reschedule = false;
        }
    }
    pub fn observation_job(&self) -> Option<Arc<publish::Job>> {
        self.active.as_ref().map(|active| active.job.clone())
    }
    fn child(
        &self,
        job: Arc<publish::Job>,
        drain: Option<Error>,
    ) -> Result<(thread::JoinHandle<Exit>, mpsc::Receiver<()>), Error> {
        let (notify, notification) = mpsc::sync_channel(1);
        let settings = self.settings.clone();
        let database = self.database.clone();
        let parent = self.parent.clone();
        let state = self.state.clone();
        let child = thread::Builder::new()
            .name("aemon-publisher".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if let Some(error) = drain {
                        job.drain_after_failure(error);
                        return Exit::Complete;
                    }
                    let mut context = publish::Context {
                        settings,
                        database,
                        metrics: metrics::Metrics::attach(
                            parent.metrics().and_then(|c| c.registry()),
                            parent.monitoring_log(),
                        ),
                        parent,
                        state,
                    };
                    let result = context.run(&job);
                    job.add_metric_errors(context.metrics.errors);
                    result
                }))
                .unwrap_or(Exit::Panicked);
                // There is one producer/one notification per child. Terminal state
                // remains in Job even if the notification receiver was dropped.
                let _ = notify.try_send(());
                result
            })
            .map_err(|_| Error::Unavailable)?;
        let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
        status.publisher_running = true;
        status.publisher_joined = false;
        Ok((child, notification))
    }
    pub fn start(
        &mut self,
        periodic: bool,
        reply: Option<Reply>,
        baselined: bool,
    ) -> Result<(), (Error, Option<Reply>)> {
        if self.busy() {
            return Err((Error::Busy, reply));
        }
        if let Err(error) = self.state.publication_active() {
            return Err((error, reply));
        }
        // Capture exactly once before the child can query nonce/balance or
        // construct a candidate. Custody/recovery retains this same job identity.
        let identity = match publish::publisher_identity(&self.parent, &self.settings) {
            Ok(identity) => identity,
            Err(error) => return Err((error, reply)),
        };
        if !baselined {
            // Preserve permit/configuration errors above and the existing
            // ready-parent missing-key result before refusing this new job.
            // No child, nonce read, signed candidate or pool receipt exists yet.
            let error = if self.state.closing.load(Ordering::Acquire) {
                Error::Closed
            } else if let Err(error) = self.state.publication_active() {
                error
            } else if self.parent.status().ready && identity.secret.is_none() {
                Error::NoSigningKey
            } else {
                Error::Unavailable
            };
            return Err((error, reply));
        }
        let job = Arc::new(publish::Job::new(periodic, identity));
        let (child, notification) = match self.child(job.clone(), None) {
            Ok(child) => child,
            Err(error) => return Err((error, reply)),
        };
        self.active = Some(Active {
            job,
            reschedule: periodic,
            reply,
            child: Some(child),
            notification,
            draining: false,
        });
        Ok(())
    }
    fn terminal(&self, error: Error) {
        self.state
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .failure = Some(error);
        self.parent.request_shutdown();
    }
    fn allowed_restart(&self, restarts: &mut RestartBudget) -> bool {
        if !restarts.allow(Instant::now()) {
            return false;
        }
        let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
        status.publisher_restarts = status.publisher_restarts.saturating_add(1);
        true
    }
    pub fn poll(&mut self, restarts: &mut RestartBudget) -> Option<Completion> {
        let active = self.active.as_mut()?;
        let _ = active.notification.try_recv();
        if !active.child.as_ref()?.is_finished() {
            return None;
        }
        let exit = active
            .child
            .take()
            .unwrap()
            .join()
            .unwrap_or(Exit::Panicked);
        {
            let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
            status.publisher_running = false;
            status.publisher_joined = true;
        }
        let mut active = self.active.take().unwrap();
        let drain = match exit {
            Exit::Complete => None,
            Exit::Panicked => match active.job.recover_after_join() {
                Recovery::Fatal => {
                    self.terminal(Error::WorkerPanicked);
                    Some(Error::WorkerPanicked)
                }
                Recovery::Finished | Recovery::ResumeReceipt
                    if self.state.closing.load(Ordering::Acquire) =>
                {
                    Some(Error::Closed)
                }
                recovery if self.allowed_restart(restarts) => match recovery {
                    Recovery::Finished => None,
                    Recovery::ResumeReceipt => match self.child(active.job.clone(), None) {
                        Ok((child, notification)) => {
                            active.child = Some(child);
                            active.notification = notification;
                            self.active = Some(active);
                            return None;
                        }
                        Err(error) => {
                            self.terminal(error.clone());
                            Some(error)
                        }
                    },
                    Recovery::Fatal => unreachable!(),
                },
                _ => {
                    self.terminal(Error::RestartExhausted);
                    Some(Error::RestartExhausted)
                }
            },
        };
        if let Some(error) = drain {
            // Unknown core failures are fatal, but an admitted receipt still
            // needs a terminal drain. There is never a retry in this child.
            if active.draining {
                // Do not recursively respawn a drainer that itself panicked.
                // This final terminal fallback has no publication callbacks.
                active.job.drain_after_failure(error);
            } else {
                match self.child(active.job.clone(), Some(error.clone())) {
                    Ok((child, notification)) => {
                        active.child = Some(child);
                        active.notification = notification;
                        active.draining = true;
                        self.active = Some(active);
                        return None;
                    }
                    Err(_) => {
                        // Thread creation failure is already fatal. This fallback
                        // retains ownership through shutdown even if it must block.
                        active.job.drain_after_failure(error);
                    }
                }
            }
        }
        let result = active.job.outcome().unwrap_or(Err(Error::WorkerPanicked));
        Some(Completion {
            result,
            reschedule: active.reschedule,
            reply: active.reply,
            metric_errors: active.job.metric_errors(),
            confirmation: active.job.confirmation(),
        })
    }
}
impl Drop for Publisher {
    fn drop(&mut self) {
        // This path is for a coordinator core unwind. Ordinary closing keeps
        // polling and applying completion before dropping an empty Publisher.
        if let Some(mut active) = self.active.take() {
            self.state.close();
            self.parent.request_shutdown();
            if let Some(child) = active.child.take() {
                let _ = child.join();
            }
            active.job.drain_after_failure(Error::WorkerPanicked);
            if let Some(reply) = active.reply.take() {
                let result = active
                    .job
                    .outcome()
                    .unwrap_or(Err(Error::WorkerPanicked))
                    .map(|p| p.hash);
                let _ = reply.sender.send(result);
            }
            let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
            status.publisher_running = false;
            status.publisher_joined = true;
        }
    }
}

// One stable process origin supplies the same second boundaries to every
// monitoring lifetime. It is local; it does not identify another OTP VM's epoch.
#[derive(Clone, Copy)]
struct RestartClock(Instant);
impl Default for RestartClock {
    fn default() -> Self {
        static ORIGIN: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        Self(*ORIGIN.get_or_init(Instant::now))
    }
}
impl RestartClock {
    fn second(self, now: Instant) -> i128 {
        match now.checked_duration_since(self.0) {
            Some(elapsed) => i128::from(elapsed.as_secs()),
            None => {
                // OTP convert_time_unit floors negative times too. Keeping the
                // sign avoids clamping a sample just before the origin to zero.
                let elapsed = self.0.duration_since(now);
                -i128::from(elapsed.as_secs()) - if elapsed.subsec_nanos() == 0 { 0 } else { 1 }
            }
        }
    }
}

// The logical monitoring lifetime owns this bounded allowance and its clock.
// Healthy joined replacement/rekey transfers both; a new Publisher never resets
// either. Quantize each timestamp before applying OTP's inclusive Now-10 window.
#[derive(Default)]
pub(super) struct RestartBudget(VecDeque<i128>, RestartClock);
impl RestartBudget {
    #[cfg(test)]
    pub(super) fn with_origin(origin: Instant) -> Self {
        Self(VecDeque::new(), RestartClock(origin))
    }
    pub(super) fn allow(&mut self, now: Instant) -> bool {
        let now = self.1.second(now);
        while self.0.front().is_some_and(|t| *t < now - 10) {
            self.0.pop_front();
        }
        if self.0.len() >= 5 {
            return false;
        }
        self.0.push_back(now);
        true
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn permanent_child_restart_budget_is_five_in_a_rolling_ten_seconds() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../ae-sync/tests/fixtures/erlang_connection_owner.json"
        )))
        .unwrap();
        assert_eq!(fixture["policy"]["intensity"], 5);
        assert_eq!(fixture["policy"]["period"], 10);
        let start = Instant::now();
        // Each original trace owns a fresh budget. In particular, refusal at
        // second ten is not followed by recovery of that terminal owner at eleven.
        for trace in fixture["budgets"].as_array().unwrap() {
            let mut budget = RestartBudget::default();
            let rows = trace.as_array().unwrap();
            for (index, row) in rows.iter().enumerate() {
                let allowed =
                    budget.allow(start + Duration::from_secs(row["now"].as_u64().unwrap()));
                assert_eq!(allowed, row["allowed"].as_bool().unwrap());
                assert!(budget.0.len() <= 5);
                if !allowed {
                    assert_eq!(index + 1, rows.len(), "denial ends the native owner trace");
                }
            }
        }
    }

    #[test]
    fn restart_clock_shares_one_origin_and_floors_signed_seconds() {
        let first = RestartBudget::default();
        let origin = Instant::now() + Duration::from_secs(2);
        let clock = RestartClock(origin);
        for (milliseconds, expected) in [
            (-1_500_i64, -2_i128),
            (-1_000, -1),
            (-1, -1),
            (0, 0),
            (999, 0),
            (1_000, 1),
        ] {
            let span = Duration::from_millis(milliseconds.unsigned_abs());
            let sample = if milliseconds < 0 {
                origin - span
            } else {
                origin + span
            };
            assert_eq!(clock.second(sample), expected);
        }
        let second = RestartBudget::default();
        assert_eq!(first.1.0, second.1.0);
        assert!(first.0.is_empty() && second.0.is_empty());
    }

    #[test]
    fn fractional_restart_window_quantizes_each_timestamp_before_comparison() {
        let origin = Instant::now() + Duration::from_secs(2);
        for (first_ms, last_ms, allowed) in [
            (-900_i64, 9_600_i64, false),
            (-100, 10_000, true),
            (100, 10_600, false),
            (900, 10_999, false),
            (900, 11_000, true),
            (100, 11_000, true),
        ] {
            let sample = |milliseconds: i64| {
                let span = Duration::from_millis(milliseconds.unsigned_abs());
                if milliseconds < 0 {
                    origin - span
                } else {
                    origin + span
                }
            };
            let mut budget = RestartBudget::with_origin(origin);
            for step in 0..5 {
                assert!(budget.allow(sample(first_ms + step * 1000)));
            }
            // Fresh owner per trace: a refusal is never followed by recovery.
            // 100ms->10600ms counts despite age10.5s;900ms->11000ms expires
            // despite truncating that age to only10 whole seconds.
            assert_eq!(
                budget.allow(sample(last_ms)),
                allowed,
                "{first_ms}->{last_ms}"
            );
            assert_eq!(budget.0.len(), 5);
        }
    }
}
