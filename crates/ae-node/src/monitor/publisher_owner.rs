use super::*;
use crate::configuration::monitor::PublisherIdentity;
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
    pub arrived: Instant,
    pub sender: tokio::sync::oneshot::Sender<Result<Hash256, Error>>,
    pub credit: CommandCredit,
}
// Bound live timer chains separately from the eight transient command credits.
// A Start holds one slot from admission until cancellation or interval failure.
// Stop and Single never need a timer slot.
pub(super) struct TimerSlot(Arc<AtomicUsize>);
impl TimerSlot {
    pub fn reserve(slots: &Arc<AtomicUsize>) -> Result<Self, Error> {
        slots
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < MAX_PUBLISHER_TIMERS).then_some(n + 1)
            })
            .map_err(|_| Error::Capacity)?;
        Ok(Self(slots.clone()))
    }
}
impl Drop for TimerSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

// aemon_publisher enqueues one immediate post for every Start. A periodic
// completion schedules only its own successor. Keep equal deadlines distinct.
#[derive(Default)]
pub(super) struct Timers {
    registration: Option<metrics::Registration>,
    starts: VecDeque<(Instant, TimerSlot)>,
    deadlines: std::collections::BTreeMap<Instant, VecDeque<TimerSlot>>,
    active: Option<TimerSlot>,
}
impl Timers {
    pub fn start(&mut self, arrived: Instant, slot: TimerSlot) {
        // An implicit Start can already be queued when we drain older
        // commands accepted during initialization. Insert by arrival time
        // so it cannot hide a manual Start ahead of a waiting Single.
        // Keep equal arrivals FIFO and never preempt a pending ensure.
        let position = self
            .starts
            .iter()
            .rposition(|(at, _)| *at <= arrived)
            .map_or(usize::from(self.registering()), |i| i + 1);
        self.starts.insert(position, (arrived, slot));
    }
    pub fn running(&self) -> bool {
        self.active.is_some() || !self.starts.is_empty() || !self.deadlines.is_empty()
    }
    pub fn next(&self) -> Option<Instant> {
        self.deadlines
            .first_key_value()
            .map(|(&deadline, _)| deadline)
    }
    // Each Start generates a self-post behind callers already waiting.
    // Even a zero-delay renewal enters the mailbox at completion, after
    // older Singles and before later arrivals. A tied Single goes first.
    pub fn precedes(&self, single: Option<Instant>) -> bool {
        self.next()
            .is_some_and(|due| single.is_none_or(|at| due < at))
    }
    // A Start behind an older post or Single must not generate its own
    // post yet. Callers arriving during that work still precede the post.
    fn start_ready(&self, single: Option<Instant>) -> bool {
        self.starts.front().is_some_and(|(arrived, _)| {
            self.next().is_none_or(|due| *arrived <= due) && single.is_none_or(|at| *arrived <= at)
        })
    }
    pub fn registering(&self) -> bool {
        self.registration.is_some()
    }
    // The front Start owns the publisher until its last ensure replies.
    // aemon_publisher sends post_tx to itself only then, behind callers
    // that arrived while metrics were being created.
    pub fn try_activate(
        &mut self,
        mut now: impl FnMut() -> Instant,
        single: Option<Instant>,
        mut register: impl FnMut(&mut metrics::Registration) -> std::task::Poll<Result<(), Error>>,
    ) -> Result<bool, (Error, TimerSlot)> {
        for _ in 0..8 {
            if !self.registering() && !self.start_ready(single) {
                return Ok(false);
            }
            let pending = self.registration.get_or_insert_with(Default::default);
            let std::task::Poll::Ready(result) = register(pending) else {
                return Ok(true);
            };
            self.registration = None;
            let (_, slot) = self.starts.pop_front().expect("ready Start");
            if let Err(error) = result {
                // This publisher's queued Starts and scheduled self-posts
                // belong to the failed process. Keep one credit until the
                // replacement has made its own autostart decision.
                self.stop();
                return Err((error, slot));
            }
            self.deadlines.entry(now()).or_default().push_back(slot);
        }
        Ok(self.start_ready(single))
    }
    #[cfg(test)]
    fn activate(
        &mut self,
        now: Instant,
        single: Option<Instant>,
        mut register: impl FnMut(),
    ) -> bool {
        self.try_activate(
            || now,
            single,
            |_| {
                register();
                std::task::Poll::Ready(Ok(()))
            },
        )
        .unwrap_or_else(|_| unreachable!())
    }
    pub fn became_due(&self, since: Instant, now: Instant) -> bool {
        self.next().is_some_and(|due| since <= due && due <= now)
    }
    pub fn take_due(&mut self, now: Instant) -> bool {
        if self.active.is_some() {
            return false;
        }
        let Some(mut entry) = self.deadlines.first_entry() else {
            return false;
        };
        if *entry.key() > now {
            return false;
        }
        self.active = entry.get_mut().pop_front();
        if entry.get().is_empty() {
            entry.remove();
        }
        true
    }
    // Only the active periodic post owns a renewal. Keep its existing slot
    // while the setting is unavailable. A Stop can still cancel the slot.
    pub fn poll_renewal(
        &mut self,
        deadline: impl FnOnce() -> std::task::Poll<Result<Instant, Error>>,
    ) -> std::task::Poll<Result<(), Error>> {
        if self.active.is_none() {
            return std::task::Poll::Ready(Ok(()));
        }
        let result = std::task::ready!(deadline());
        std::task::Poll::Ready(self.complete(|| result))
    }
    pub fn complete(
        &mut self,
        deadline: impl FnOnce() -> Result<Instant, Error>,
    ) -> Result<(), Error> {
        // Singles and stopped jobs do not read the live interval. Receipt
        // recovery retains the same slot until the coordinator joins its job.
        if let Some(slot) = self.active.take() {
            self.deadlines
                .entry(deadline()?)
                .or_default()
                .push_back(slot);
        }
        Ok(())
    }
    pub fn stop(&mut self) {
        // Discard pending and future timers. An in-flight job still owns its
        // receipt but can no longer overwrite the deadline of a later Start.
        self.registration = None;
        self.starts.clear();
        self.deadlines.clear();
        self.active = None;
    }
}

pub(super) struct Completion {
    pub result: Result<publish::Publication, Error>,
    pub reply: Option<Reply>,
    pub metric_errors: u64,
    pub confirmation: Option<publish::Confirmation>,
}
struct Active {
    job: Arc<publish::Job>,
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
    pub fn poll_identity(&self) -> std::task::Poll<Result<Arc<PublisherIdentity>, Error>> {
        self.state.publication_active()?;
        match &self.parent.information.configuration {
            Some(source) => source
                .poll_monitoring_identity()
                .map_err(Error::Configuration),
            None => std::task::Poll::Ready(Ok(Arc::new(self.settings.publisher_identity()))),
        }
    }
    pub fn start(
        &mut self,
        identity: Arc<PublisherIdentity>,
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
    pub(super) fn allowed_restart(&self, restarts: &mut RestartBudget) -> bool {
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
    fn startup_autostart_mailbox_keeps_registration_owner_and_ties() {
        let slots: Vec<_> = (0..4).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        let mut timers = Timers::default();
        let t = Instant::now();
        let later = t + Duration::from_nanos(1);
        timers.start(later, TimerSlot::reserve(&slots[0]).unwrap());
        assert!(matches!(
            timers.try_activate(|| later, None, |_| std::task::Poll::Pending),
            Ok(true)
        ));
        timers.start(later, TimerSlot::reserve(&slots[1]).unwrap());
        timers.start(t, TimerSlot::reserve(&slots[2]).unwrap());
        timers.start(t, TimerSlot::reserve(&slots[3]).unwrap());
        for ((_, slot), expected) in timers.starts.iter().zip([0, 2, 3, 1]) {
            assert!(Arc::ptr_eq(&slot.0, &slots[expected]));
        }
        assert_eq!(timers.starts.len(), 4);
        timers.stop();
        assert!(slots.iter().all(|count| count.load(Ordering::Acquire) == 0));
    }

    #[test]
    fn renewal_cache_wait_retains_only_the_active_slot_and_retires_it_once() {
        use std::task::Poll;
        let first = Arc::new(AtomicUsize::new(0));
        let second = Arc::new(AtomicUsize::new(0));
        let mut timers = Timers::default();
        let at = Instant::now();
        timers.start(at, TimerSlot::reserve(&first).unwrap());
        timers.start(at, TimerSlot::reserve(&second).unwrap());
        timers.activate(at, None, || ());
        assert!(timers.take_due(at));
        for _ in 0..4 {
            assert!(timers.poll_renewal(|| Poll::Pending).is_pending());
            assert_eq!(timers.next(), Some(at));
            assert!(!timers.take_due(at));
            assert_eq!(first.load(Ordering::Acquire), 1);
            assert_eq!(second.load(Ordering::Acquire), 1);
        }
        assert_eq!(
            timers.poll_renewal(|| Poll::Ready(Err(Error::Unavailable))),
            Poll::Ready(Err(Error::Unavailable))
        );
        assert_eq!(first.load(Ordering::Acquire), 0);
        assert!(timers.poll_renewal(|| panic!("expired slot")).is_ready());
        assert!(timers.take_due(at));
        assert!(timers.poll_renewal(|| Poll::Pending).is_pending());
        timers.stop();
        assert!(timers.poll_renewal(|| panic!("cancelled slot")).is_ready());
        assert_eq!(second.load(Ordering::Acquire), 0);
        assert!(!timers.running());
    }

    #[test]
    fn periodic_timers_preserve_coincident_starts_and_completion_relative_deadlines() {
        let slots = Arc::new(AtomicUsize::new(0));
        let mut timers = Timers::default();
        let start = Instant::now();
        for _ in 0..3 {
            timers.start(start, TimerSlot::reserve(&slots).unwrap());
        }
        let mut registrations = 0;
        timers.activate(start, None, || registrations += 1);
        assert_eq!(registrations, 3);
        for second in [50, 20, 20] {
            assert_eq!(timers.next(), Some(start));
            assert!(timers.take_due(start));
            assert!(!timers.take_due(start));
            timers
                .complete(|| Ok(start + Duration::from_secs(second)))
                .unwrap();
        }
        let early = start + Duration::from_secs(20);
        let late = start + Duration::from_secs(50);
        assert_eq!(timers.next(), Some(early));
        assert!(!timers.take_due(early - Duration::from_nanos(1)));
        assert!(timers.take_due(early));
        assert_eq!(
            timers.complete(|| Err(Error::Unavailable)),
            Err(Error::Unavailable)
        );
        assert_eq!(slots.load(Ordering::Acquire), 2);
        assert!(timers.take_due(early));
        timers.complete(|| Ok(late)).unwrap();
        assert_eq!(timers.next(), Some(late));
        assert!(!timers.take_due(late - Duration::from_nanos(1)));
        assert!(timers.take_due(late));
        assert_eq!(timers.next(), Some(late));
        timers.stop();
        assert_eq!(slots.load(Ordering::Acquire), 0);
        timers.start(late, TimerSlot::reserve(&slots).unwrap());
        timers
            .complete(|| panic!("stale completion must not read the interval"))
            .unwrap();
        timers.activate(late, None, || ());
        assert!(timers.take_due(late));
        drop(timers);
        assert_eq!(slots.load(Ordering::Acquire), 0);
    }

    #[test]
    fn periodic_timer_mailbox_order_keeps_older_single_and_prior_post_positions() {
        let slots = Arc::new(AtomicUsize::new(0));
        let mut timers = Timers::default();
        let at = Instant::now();
        let after = at + Duration::from_nanos(1);
        let before = at - Duration::from_nanos(1);
        timers.start(at, TimerSlot::reserve(&slots).unwrap());
        timers.activate(at, None, || ());
        assert!(!timers.precedes(Some(before)));
        assert!(!timers.precedes(Some(at)));
        assert!(timers.precedes(Some(after)));
        assert!(timers.take_due(at));
        timers.complete(|| Ok(after)).unwrap();
        assert!(!timers.precedes(Some(before)));
        assert!(!timers.precedes(Some(after)));
        assert!(!timers.take_due(at));
        assert!(timers.take_due(after));
        timers.complete(|| Ok(after)).unwrap();
        assert!(!timers.precedes(Some(before)));
    }

    #[test]
    fn periodic_timer_zero_renewal_cannot_pass_a_coincident_post_or_waiting_single() {
        let first = Arc::new(AtomicUsize::new(0));
        let second = Arc::new(AtomicUsize::new(0));
        let mut timers = Timers::default();
        let at = Instant::now();
        let later = at + Duration::from_nanos(1);
        timers.start(at, TimerSlot::reserve(&first).unwrap());
        timers.start(at, TimerSlot::reserve(&second).unwrap());
        assert!(!timers.activate(at, None, || ()));
        // Even at a fixed clock, each ready post gets one turn before a
        // same-deadline renewal. A failed renewal drops only that slot.
        assert!(timers.take_due(at));
        timers.complete(|| Ok(at)).unwrap();
        assert!(timers.take_due(at));
        assert_eq!(
            timers.complete(|| Err(Error::Unavailable)),
            Err(Error::Unavailable)
        );
        assert_eq!(first.load(Ordering::Acquire), 1);
        assert_eq!(second.load(Ordering::Acquire), 0);
        assert!(timers.precedes(Some(later)));
        assert!(timers.take_due(later));
        timers.complete(|| Ok(later)).unwrap();
        assert!(!timers.precedes(Some(later)));
        assert!(timers.precedes(Some(later + Duration::from_nanos(1))));
        timers.stop();
        assert_eq!(first.load(Ordering::Acquire), 0);
    }

    #[test]
    fn periodic_timer_only_newly_due_posts_can_wait_for_another_command_drain() {
        let slots = Arc::new(AtomicUsize::new(0));
        let mut timers = Timers::default();
        let at = Instant::now();
        let ns = Duration::from_nanos(1);
        timers.start(at, TimerSlot::reserve(&slots).unwrap());
        timers.activate(at, None, || ());
        assert!(timers.became_due(at, at));
        assert!(!timers.became_due(at + ns, at + ns));
        assert!(timers.take_due(at + ns));
        let due = at + Duration::from_secs(1);
        timers.complete(|| Ok(due)).unwrap();
        assert!(!timers.became_due(at, due - ns));
        assert!(timers.became_due(at, due));
        assert!(timers.became_due(due, due + ns));
        // New commands arriving on every poll cannot extend this deferral.
        assert!(!timers.became_due(due + ns, due + ns * 2));
        assert!(timers.take_due(due + ns * 2));
        assert!(!timers.became_due(at, due + ns * 3));
    }

    #[test]
    fn periodic_timer_capacity_includes_inflight_queued_and_unregistered_starts() {
        let slots = Arc::new(AtomicUsize::new(0));
        let mut timers = Timers::default();
        let now = Instant::now();
        for _ in 0..MAX_PUBLISHER_TIMERS {
            timers.start(now, TimerSlot::reserve(&slots).unwrap());
        }
        let mut registered = 0;
        assert!(timers.activate(now, None, || registered += 1));
        assert_eq!(registered, 8);
        assert!(timers.take_due(now));
        assert!(matches!(TimerSlot::reserve(&slots), Err(Error::Capacity)));
        timers.stop();
        assert!(!timers.running());
        assert_eq!(slots.load(Ordering::Acquire), 0);
        timers.start(now, TimerSlot::reserve(&slots).unwrap());
        timers.activate(now, None, || ());
        assert!(timers.take_due(now));
        timers.complete(|| Ok(now)).unwrap();
        assert!(timers.take_due(now));
        // Shutdown also releases all slots, including active and unregistered.
        timers.start(now, TimerSlot::reserve(&slots).unwrap());
        drop(timers);
        assert_eq!(slots.load(Ordering::Acquire), 0);
    }

    #[test]
    fn periodic_timer_serial_start_waits_for_prior_posts_and_older_singles() {
        let slots = Arc::new(AtomicUsize::new(0));
        let mut timers = Timers::default();
        let at = Instant::now();
        let ns = Duration::from_nanos(1);
        let mut registrations = 0;
        timers.start(at, TimerSlot::reserve(&slots).unwrap());
        timers.activate(at, None, || registrations += 1);
        timers.start(at + ns, TimerSlot::reserve(&slots).unwrap());
        timers.activate(at + ns, None, || registrations += 1);
        assert_eq!(registrations, 1);
        assert!(timers.take_due(at + ns));
        let single = at + ns * 2;
        let later = at + ns * 3;
        let renewal = at + Duration::from_secs(3600);
        timers.complete(|| Ok(renewal)).unwrap();
        timers.start(later, TimerSlot::reserve(&slots).unwrap());
        timers.activate(later, Some(single), || registrations += 1);
        assert_eq!(registrations, 2);
        assert_eq!(timers.next(), Some(later));
        assert!(!timers.precedes(Some(single)));
        assert!(timers.take_due(later));
        timers.complete(|| Ok(renewal)).unwrap();
        timers.activate(later + ns, None, || registrations += 1);
        assert_eq!(registrations, 3);
        assert_eq!(timers.next(), Some(later + ns));
        timers.stop();
        assert_eq!(slots.load(Ordering::Acquire), 0);
    }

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
