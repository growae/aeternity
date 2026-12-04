// aesc_sup: one_for_one, five restarts in ten seconds, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use std::{collections::VecDeque, sync::Mutex, time::Duration};
use tokio::time::Instant;

#[derive(Default)]
struct State {
    faults: VecDeque<Instant>,
    exhausted: bool,
}
#[derive(Default)]
pub(super) struct Restarts(Mutex<State>);
impl Restarts {
    pub fn admit(&self) -> bool {
        self.at(Instant::now())
    }
    fn at(&self, now: Instant) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.exhausted {
            return false;
        }
        while state
            .faults
            .front()
            .is_some_and(|at| now.duration_since(*at) > Duration::from_secs(10))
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
        self.0.lock().unwrap_or_else(|e| e.into_inner()).exhausted
    }
}

#[cfg(test)]
pub(super) mod tests;
