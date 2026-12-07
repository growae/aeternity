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
    pub periodic: bool,
    pub reply: Option<Reply>,
    pub metric_errors: u64,
    pub confirmation: Option<publish::Confirmation>,
}
struct Active {
    job: Arc<publish::Job>,
    periodic: bool,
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
                        metrics: metrics::Metrics::install(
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
            periodic,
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
            periodic: active.periodic,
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

// The logical monitoring lifetime owns this bounded allowance. Healthy joined
// runtime replacement transfers it; a new Publisher never replenishes it.
#[derive(Default)]
pub(super) struct RestartBudget(VecDeque<Instant>);
impl RestartBudget {
    pub(super) fn allow(&mut self, now: Instant) -> bool {
        while self
            .0
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(10))
        {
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
        let mut budget = RestartBudget::default();
        let start = Instant::now();
        for second in 0..5 {
            assert!(budget.allow(start + Duration::from_secs(second)));
        }
        assert!(!budget.allow(start + Duration::from_secs(9)));
        assert!(budget.allow(start + Duration::from_secs(10)));
        assert!(!budget.allow(start + Duration::from_secs(10)));
        assert!(budget.allow(start + Duration::from_secs(11)));
        assert!(budget.allow(start + Duration::from_secs(21)));
    }
}
