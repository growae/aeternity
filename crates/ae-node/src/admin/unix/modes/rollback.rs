use super::{ApplicationMode, Modes, Response, State, TransitionRequest, watch};
use crate::admin::{RESPONSE_BYTES, RollbackArguments};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{net::unix::OwnedReadHalf, sync::oneshot, time::Instant};

// Unlike mode selections a database command has exactly one client. Its identity and
// liveness follow the request across the owner's intentional generation drain.
struct Call {
    migration: bool,
    client: OwnedReadHalf,
    lost: AtomicBool,
    deadline: Instant,
}
impl Call {
    fn connected(&self) -> bool {
        // A connection carries one frame. EOF, more input or an error cancels it.
        if !matches!(self.client.try_read(&mut [0]), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
        {
            self.lost.store(true, Ordering::Relaxed);
        }
        !self.lost.load(Ordering::Relaxed)
    }
    fn live(&self) -> bool {
        Instant::now() < self.deadline && self.connected()
    }
    async fn disconnected(&self) {
        while self.client.readable().await.is_ok() && self.connected() {}
    }
}
pub(super) struct Slot {
    call: Arc<Call>,
    reply: oneshot::Sender<Response>,
    command: Option<DatabaseCommand>,
}
impl Slot {
    pub(super) fn rolling_back(&self) -> bool {
        !self.call.migration && self.claimed()
    }

    pub(super) fn claimed(&self) -> bool {
        self.command.is_none()
    }
}
use crate::admin::DatabaseCommand;
pub type RollbackRequest = DatabaseRequest<RollbackArguments>;
pub type MigrationRequest = DatabaseRequest<bool>;
pub struct DatabaseRequest<T> {
    arguments: T,
    modes: Option<Modes>,
    call: Arc<Call>,
}
pub(in crate::admin::unix) struct Waiter {
    modes: Modes,
    call: Arc<Call>,
    reply: oneshot::Receiver<Response>,
}

fn uncertain(migration: bool) -> Response {
    if migration {
        return Response::error(
            "Migration outcome is unknown. Check the application mode before retrying.",
        );
    }
    Response::error("Rollback outcome is unknown. Check the chain before issuing another command.")
}
fn rejected(migration: bool) -> Response {
    if migration {
        return Response::error("Migration cancelled before the owner accepted it");
    }
    Response::error("Rollback cancelled before the owner accepted it")
}

impl State {
    fn matches_call(&self, call: &Arc<Call>) -> bool {
        self.database
            .as_ref()
            .is_some_and(|s| Arc::ptr_eq(&s.call, call))
    }
    pub(super) fn retire_database(&mut self, closing: bool) {
        if let Some(slot) = self.database.take_if(|s| closing || !s.claimed()) {
            let claimed = slot.claimed();
            let _ = slot.reply.send(if claimed {
                uncertain(slot.call.migration)
            } else {
                rejected(slot.call.migration)
            });
        }
    }
}

impl Modes {
    pub(in crate::admin::unix) fn suspend(&self) {
        let mut state = self.0.state.lock().unwrap();
        state.suspended = true;
        state.retire_database(false);
    }

    pub(in crate::admin::unix) fn resume(&self) {
        self.0.state.lock().unwrap().suspended = false;
    }

    pub(in crate::admin::unix) fn submit_database(
        &self,
        command: DatabaseCommand,
        retired: &watch::Receiver<bool>,
        client: OwnedReadHalf,
        deadline: Instant,
    ) -> Result<Waiter, Response> {
        let mut state = self.0.state.lock().unwrap();
        let migration = matches!(command, DatabaseCommand::Migrate { .. });
        // Suspend marks this state first and retires the old generation
        // before resume. Check both under the same lock as admission.
        if state.closed || state.suspended || *retired.borrow() {
            return Err(rejected(migration));
        }
        if state.database.is_some() || state.pending.is_some() || state.selected != state.current {
            return Err(Response::error(
                "An application transition is already pending",
            ));
        }
        let call = Arc::new(Call {
            migration,
            client,
            lost: AtomicBool::new(false),
            deadline,
        });
        if !call.live() {
            return Err(rejected(migration));
        }
        let (send, reply) = oneshot::channel();
        state.database = Some(Slot {
            call: call.clone(),
            reply: send,
            command: Some(command),
        });
        self.0.changed.notify_one();
        Ok(Waiter {
            modes: self.clone(),
            call,
            reply,
        })
    }

    pub(super) fn claim_database(&self, state: &mut State) -> Option<TransitionRequest> {
        let slot = state.database.as_mut()?;
        if slot.claimed() {
            return None;
        }
        if slot.reply.is_closed() || !slot.call.live() {
            state.retire_database(false);
            return None;
        }
        let modes = Some(self.clone());
        let call = slot.call.clone();
        Some(match slot.command.take()? {
            DatabaseCommand::Rollback(arguments) => TransitionRequest::Rollback(DatabaseRequest {
                modes,
                call,
                arguments,
            }),
            DatabaseCommand::Migrate { silent } => TransitionRequest::Migrate(DatabaseRequest {
                modes,
                call,
                arguments: silent,
            }),
        })
    }
}

impl MigrationRequest {
    pub fn silent(&self) -> bool {
        self.arguments
    }

    // Keep status and the next operator selection in step with the owner
    // throughout both transitions, including a failed restoration.
    pub fn mode(&self, current: ApplicationMode, selected: ApplicationMode) {
        let mut state = self.modes.as_ref().unwrap().0.state.lock().unwrap();
        if state.matches_call(&self.call) {
            state.current = current;
            state.selected = selected;
        }
    }
}
impl RollbackRequest {
    pub fn arguments(&self) -> &RollbackArguments {
        &self.arguments
    }
}
impl<T> DatabaseRequest<T> {
    /// Check again before commit. A lost reply after that check is ambiguous.
    pub fn is_open(&self) -> bool {
        let state = self.modes.as_ref().unwrap().0.state.lock().unwrap();
        state.database.as_ref().is_some_and(|slot| {
            Arc::ptr_eq(&slot.call, &self.call) && !slot.reply.is_closed() && self.call.live()
        })
    }

    pub fn finish(mut self, result: std::result::Result<String, String>) {
        let reply = match result {
            Ok(text) => Response::ok(text),
            Err(text) => Response::error(text.trim_end_matches('\n')),
        };
        self.complete(if reply.text.len() <= RESPONSE_BYTES {
            reply
        } else {
            uncertain(self.call.migration)
        });
    }

    fn complete(&mut self, reply: Response) {
        if let Some(modes) = self.modes.take() {
            let mut state = modes.0.state.lock().unwrap();
            if state.matches_call(&self.call) {
                state.selected = state.current;
                let _ = state.database.take().unwrap().reply.send(reply);
            }
        }
    }
}
impl<T> Drop for DatabaseRequest<T> {
    fn drop(&mut self) {
        if self.modes.is_some() {
            self.complete(uncertain(self.call.migration));
        }
    }
}

impl Waiter {
    pub(in crate::admin::unix) async fn wait(mut self) -> Response {
        tokio::select! {
            biased;
            result = &mut self.reply => return result.unwrap_or_else(|_| uncertain(self.call.migration)),
            _ = self.call.disconnected() => (),
            _ = tokio::time::sleep_until(self.call.deadline) => (),
        }
        let mut state = self.modes.0.state.lock().unwrap();
        // Completion may have won the lock after select. Keep its exact reply.
        if let Ok(reply) = self.reply.try_recv() {
            return reply;
        }
        self.reply.close();
        if state.matches_call(&self.call) && !state.database.as_ref().unwrap().claimed() {
            state.database = None;
            return rejected(self.call.migration);
        }
        // Only the owner can release a claimed slot, even after a timeout.
        uncertain(self.call.migration)
    }
}
impl Drop for Waiter {
    fn drop(&mut self) {
        let mut state = self.modes.0.state.lock().unwrap();
        self.reply.close();
        if state.matches_call(&self.call) {
            state.retire_database(false);
        }
    }
}

#[cfg(test)]
mod tests;
