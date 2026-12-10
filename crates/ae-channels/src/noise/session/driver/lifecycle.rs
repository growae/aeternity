use super::*;

const CALL: Duration = Duration::from_secs(5);
const PORT_WAIT: Duration = Duration::from_secs(180);

#[derive(Clone, Copy)]
enum Callback {
    Handler,
    Terminate,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn port_wait_preserves_the_original_pending_count_across_poll_intervals() {
        let now = Instant::now();
        let mut unchanged = PortWait::new(now, 100);
        assert!(!unchanged.complete(now + Duration::from_secs(4), 100));
        assert!(unchanged.complete(now + CALL, 100));
        let mut progressed = PortWait::new(now, 100);
        assert!(!progressed.complete(now + CALL, 99));
        // This is deliberately not five seconds since the last byte moved.
        assert!(!progressed.complete(now + CALL * 2, 99));
        assert!(!progressed.complete(now + CALL * 3, 99));
        assert!(progressed.complete(now + PORT_WAIT, 99));
        assert!(PortWait::new(now, 100).complete(now, 0));
    }

    #[test]
    fn owner_close_preserves_the_second_call_window_after_partial_progress() {
        for progressed in [false, true] {
            let now = Instant::now();
            let mut lifecycle = Lifecycle::default();
            lifecycle.request(CloseKind::OwnerExited, now);
            assert!(lifecycle.tick(now, 100, false, true).exit.is_none());
            let pending = if progressed { 99 } else { 100 };
            let first = lifecycle.tick(now + CALL, pending, false, true);
            if progressed {
                assert!(first.exit.is_none());
                assert_eq!(lifecycle.deadline(), Some(now + CALL * 2));
                assert!(
                    lifecycle
                        .tick(now + CALL * 2 - Duration::from_millis(1), 99, false, true)
                        .exit
                        .is_none()
                );
                assert_eq!(
                    lifecycle.tick(now + CALL * 2, 99, false, true).exit,
                    Some(LogicalExit::OwnerExited)
                );
            } else {
                assert_eq!(first.exit, Some(LogicalExit::OwnerExited));
            }
        }
    }
}

struct PortWait {
    initial: usize,
    poll: Instant,
    end: Instant,
}
impl PortWait {
    fn new(now: Instant, pending: usize) -> Self {
        Self::with_duration(now, pending, PORT_WAIT)
    }
    fn with_duration(now: Instant, pending: usize, duration: Duration) -> Self {
        Self {
            initial: pending,
            poll: now + CALL,
            end: now + duration,
        }
    }
    fn complete(&mut self, now: Instant, pending: usize) -> bool {
        if pending == 0 || now >= self.end {
            return true;
        }
        if now >= self.poll {
            if pending == self.initial {
                return true;
            }
            // prim_inet recurses with its original N, not the sampled N1.
            self.poll = now + CALL;
        }
        false
    }
}

#[derive(Default)]
pub(super) struct Lifecycle {
    reason: Option<LogicalExit>,
    outer: Option<Instant>,
    send: Option<Instant>,
    call: Option<(Callback, Instant)>,
    port: Option<PortWait>,
    done: bool,
    close: crate::noise::socket::CloseOptions,
}

#[derive(Default)]
pub(super) struct Step {
    pub failure: Option<Error>,
    pub exit: Option<LogicalExit>,
}

impl Lifecycle {
    pub fn new(close: crate::noise::socket::CloseOptions) -> Self {
        Self {
            close,
            ..Default::default()
        }
    }
    pub fn request(&mut self, kind: CloseKind, started: Instant) {
        if self.done {
            return;
        }
        if self.reason.is_none() {
            self.reason = Some(match kind {
                CloseKind::Requested => LogicalExit::Requested,
                CloseKind::OwnerExited => LogicalExit::OwnerExited,
            });
        }
        if matches!(kind, CloseKind::Requested) {
            self.outer = Some(started + CALL);
        }
    }
    pub fn sent(&mut self, started: Instant, busy: bool) {
        self.send = busy.then_some(started + CALL);
    }
    pub fn fail(&mut self, error: Error, now: Instant) {
        self.reason = Some(LogicalExit::Failed(error));
        self.send = None;
        // A failed send enters aesc terminate before its separate close call.
        // The enoise call can still be queued behind that outstanding send.
        self.call = Some((Callback::Terminate, now + CALL));
    }
    pub fn deadline(&self) -> Option<Instant> {
        [
            self.outer,
            self.send,
            self.call.map(|(_, end)| end),
            self.port.as_ref().map(|p| p.poll.min(p.end)),
        ]
        .into_iter()
        .flatten()
        .min()
    }
    pub fn tick(&mut self, now: Instant, pending: usize, busy: bool, commands_done: bool) -> Step {
        let mut step = Step::default();
        if self.done {
            return step;
        }
        if !busy {
            self.send = None;
        }
        if self.outer.is_some_and(|end| now >= end) {
            step.exit = Some(self.finish());
            return step;
        }
        if self.send.is_some_and(|end| now >= end) {
            self.fail(Error::CallTimeout, now);
            step.failure = Some(Error::CallTimeout);
        }
        if self.reason.is_some() && self.call.is_none() && commands_done && !busy {
            self.call = Some((Callback::Handler, now + CALL));
        }
        if let Some((callback, end)) = self.call
            && now >= end
        {
            match callback {
                Callback::Handler => {
                    // Both the owning-FSM DOWN handler and the explicit close
                    // handler are followed by aesc's terminate close callback.
                    self.call = Some((Callback::Terminate, now + CALL));
                }
                Callback::Terminate => {
                    step.exit = Some(self.finish());
                    return step;
                }
            }
        }
        if self.call.is_some() && !busy && self.port.is_none() {
            // Linger/port waiting begins only when enoise reaches close,
            // never when the earlier application close request is queued.
            let linger = self.close.effective;
            self.port = Some(if linger.enabled {
                let Ok(seconds) = u64::try_from(linger.value) else {
                    // A negative effective timer is invalid, not a zero or
                    // an unsigned duration. Do not silently change its sign.
                    self.fail(Error::Configuration, now);
                    step.failure = Some(Error::Configuration);
                    step.exit = Some(self.finish());
                    return step;
                };
                PortWait::with_duration(now, pending, Duration::from_secs(seconds))
            } else {
                PortWait::new(now, pending)
            });
        }
        if self
            .port
            .as_mut()
            .is_some_and(|port| port.complete(now, pending))
        {
            // Once enoise has retired, any subsequent terminate close call
            // immediately observes that closed process.
            step.exit = Some(self.finish());
        }
        step
    }
    fn finish(&mut self) -> LogicalExit {
        self.done = true;
        self.outer = None;
        self.send = None;
        self.call = None;
        self.port = None;
        self.reason.expect("closing reason")
    }
}
