// aesc_sup: one_for_one, five restarts in ten seconds, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use std::{
    collections::VecDeque,
    sync::{Mutex, OnceLock},
};
use tokio::time::Instant;

#[derive(Default)]
struct State {
    faults: VecDeque<u64>,
    exhausted: bool,
}
pub(super) struct Restarts {
    epoch: Instant,
    state: Mutex<State>,
}
impl Default for Restarts {
    fn default() -> Self {
        // OTP's monotonic clock has a VM-wide, arbitrary origin. Keep a fixed
        // process origin across owners; creating an application must not move
        // the whole-second boundaries used by its restart budget.
        static EPOCH: OnceLock<std::time::Instant> = OnceLock::new();
        Self {
            epoch: (*EPOCH.get_or_init(std::time::Instant::now)).into(),
            state: Default::default(),
        }
    }
}
impl Restarts {
    pub fn admit(&self) -> bool {
        self.check(Instant::now)
    }
    #[cfg(test)]
    fn at(&self, now: Instant) -> bool {
        self.check(|| now)
    }
    fn check(&self, now: impl FnOnce() -> Instant) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.exhausted {
            return false;
        }
        // Sample after locking so concurrent worker failures cannot enqueue
        // timestamps out of order. supervisor:add_restart uses monotonic_time(1)
        // and retains entries equal to Now - Period, including all of that
        // boundary second rather than only ten precise elapsed seconds.
        let now = now().saturating_duration_since(self.epoch).as_secs();
        while state
            .faults
            .front()
            .is_some_and(|at| now.saturating_sub(*at) > 10)
        {
            state.faults.pop_front();
        }
        if state.faults.len() == 5 {
            state.exhausted = true;
            return false;
        }
        state.faults.push_back(now);
        true
    }
    pub fn exhausted(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .exhausted
    }
    #[cfg(all(test, feature = "test-support"))]
    pub fn retained_faults(&self) -> usize {
        self.state.lock().unwrap().faults.len()
    }
}

#[cfg(test)]
pub(super) mod tests;
