use super::{CLIENTS, Duration, Response, watch};
use crate::configuration::resolution::ApplicationMode;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

mod rollback;

pub use rollback::{MigrationRequest, RollbackRequest};

pub enum TransitionRequest {
    Switch(ModeChange),
    Rollback(RollbackRequest),
    Migrate(MigrationRequest),
}

// app_ctrl selects a mode before waiting for stability. A selection belongs
// to the application, not the connection which first requested it.
#[derive(Clone)]
pub(super) struct Modes(Arc<Inner>);
struct Inner {
    state: Mutex<State>,
    changed: Notify,
}
struct State {
    current: ApplicationMode,
    selected: ApplicationMode,
    pending: Option<watch::Sender<Option<bool>>>,
    claimed: bool,
    database: Option<rollback::Slot>,
    suspended: bool,
    closed: bool,
}
impl State {
    fn settle(&mut self, success: bool) {
        self.selected = self.current;
        self.claimed = false;
        if let Some(done) = self.pending.take() {
            done.send_replace(Some(success));
        }
    }
}
pub struct ModeChange {
    pub target: ApplicationMode,
    modes: Option<Modes>,
}
impl ModeChange {
    #[cfg(feature = "test-support")]
    pub fn waiting(&self) -> usize {
        self.modes
            .as_ref()
            .unwrap()
            .0
            .state
            .lock()
            .unwrap()
            .pending
            .as_ref()
            .map_or(0, watch::Sender::receiver_count)
    }
    // The owner serializes runtime replacement. If the selection changed
    // meanwhile, all outstanding callers wait for the latest selection.
    pub fn finish(mut self, current: ApplicationMode) -> Option<Self> {
        let modes = self.modes.take().unwrap();
        let mut state = modes.0.state.lock().unwrap();
        if state.closed {
            return None;
        }
        state.current = current;
        if current == state.selected {
            state.settle(true);
        } else if self.target == state.selected {
            // The old runtime recovered, or staging rejected this selection.
            state.settle(false);
        } else {
            return Some(Self {
                target: state.selected,
                modes: Some(modes.clone()),
            });
        }
        None
    }
}
impl Drop for ModeChange {
    fn drop(&mut self) {
        if let Some(modes) = self.modes.take() {
            modes.0.state.lock().unwrap().settle(false);
        }
    }
}
impl Modes {
    pub(super) fn new(current: ApplicationMode) -> Self {
        Self(Arc::new(Inner {
            state: Mutex::new(State {
                current,
                selected: current,
                pending: None,
                claimed: false,
                database: None,
                suspended: false,
                closed: false,
            }),
            changed: Notify::new(),
        }))
    }
    pub(super) fn selected(&self) -> ApplicationMode {
        let state = self.0.state.lock().unwrap();
        if state.suspended
            && state
                .database
                .as_ref()
                .is_some_and(rollback::Slot::rolling_back)
        {
            ApplicationMode::Maintenance
        } else {
            state.selected
        }
    }
    pub(super) fn close(&self) {
        let mut state = self.0.state.lock().unwrap();
        state.closed = true;
        state.retire_database(true);
        state.settle(false);
        self.0.changed.notify_one();
    }
    pub(super) async fn next(&self) -> Option<ModeChange> {
        loop {
            match self.next_transition().await? {
                TransitionRequest::Switch(change) => return Some(change),
                TransitionRequest::Migrate(ticket) => {
                    ticket.finish(Err("Migration owner unavailable".into()))
                }
                TransitionRequest::Rollback(ticket) => {
                    ticket.finish(Err("Rollback owner unavailable".into()))
                }
            }
        }
    }
    pub(super) async fn next_transition(&self) -> Option<TransitionRequest> {
        loop {
            {
                let mut state = self.0.state.lock().unwrap();
                if state.closed {
                    return None;
                }
                if let Some(ticket) = self.claim_database(&mut state) {
                    return Some(ticket);
                }
                if state.pending.is_some() && !state.claimed && state.selected != state.current {
                    state.claimed = true;
                    return Some(TransitionRequest::Switch(ModeChange {
                        target: state.selected,
                        modes: Some(self.clone()),
                    }));
                }
            }
            self.0.changed.notified().await;
        }
    }
    fn select(&self, target: ApplicationMode) -> Result<Option<watch::Receiver<Option<bool>>>, ()> {
        let mut state = self.0.state.lock().unwrap();
        // Leave capacity for a status query and a further control command.
        if state.closed
            || state.database.is_some()
            || state
                .pending
                .as_ref()
                .is_some_and(|s| s.receiver_count() >= CLIENTS - 2)
        {
            return Err(());
        }
        state.selected = target;
        if let Some(done) = &state.pending {
            if !state.claimed && target != state.current {
                self.0.changed.notify_one();
            }
            return Ok(Some(done.subscribe()));
        }
        if target == state.current {
            return Ok(None);
        }
        let (done, wait) = watch::channel(None);
        state.pending = Some(done);
        self.0.changed.notify_one();
        Ok(Some(wait))
    }
    pub(super) async fn request(&self, target: ApplicationMode, timeout: Duration) -> Response {
        let Ok(wait) = self.select(target) else {
            return failed();
        };
        if timeout.is_zero() {
            return timed_out();
        }
        if let Some(mut wait) = wait {
            match tokio::time::timeout(timeout, wait.changed()).await {
                Err(_) => {
                    let mut state = self.0.state.lock().unwrap();
                    let finished = *wait.borrow();
                    match finished {
                        Some(true) => (),
                        Some(false) => return failed(),
                        // A reversal with no role notification leaves app_ctrl's
                        // cached stability false until the first waiter expires.
                        None if !state.claimed && state.current == state.selected => {
                            state.settle(true)
                        }
                        None => return outstanding(state.current, state.selected),
                    }
                }
                Ok(Ok(())) if *wait.borrow() == Some(true) => (),
                _ => return failed(),
            }
        }
        Response::ok(String::new())
    }
}
pub(super) fn failed() -> Response {
    Response::error("Application mode change failed")
}
fn timed_out() -> Response {
    Response::error("Mode change wait timed out. Check mode status before retrying.")
}

// The application publishes a whole generation at once. Compute outstanding
// logical roles from the last published and currently selected generations.
fn outstanding(current: ApplicationMode, selected: ApplicationMode) -> Response {
    use ApplicationMode::*;
    fn roles(mode: ApplicationMode) -> &'static [&'static str] {
        match mode {
            Normal => &["aehttp", "aemon", "aestratum", "aesync"],
            Offline => &["aehttp", "aemon"],
            Maintenance => &[],
            Development => &["aedevmode", "aehttp"],
        }
    }
    let live = roles(current);
    let needed = roles(selected);
    let start: Vec<_> = needed
        .iter()
        .copied()
        .filter(|role| !live.contains(role))
        .collect();
    let stop: Vec<_> = ["aesync", "aehttp", "aemon", "aestratum", "aedevmode"]
        .into_iter()
        .filter(|role| live.contains(role) && !needed.contains(role))
        .collect();
    let mut groups = Vec::new();
    for (label, roles) in [("not_running", start), ("not_stopped", stop)] {
        if !roles.is_empty() {
            groups.push(format!("{{{label},[{}]}}", roles.join(",")));
        }
    }
    if groups.is_empty() {
        return timed_out();
    }
    // Erlang ~p wraps these two longest combinations at column 80.
    let separator = match (current, selected) {
        (Normal, Development) | (Development, Normal) => ",\n                      ",
        _ => ",",
    };
    Response::error(&format!(
        "TIMEOUT - Remaining: [{}]",
        groups.join(separator)
    ))
}

#[cfg(test)]
mod tests;
