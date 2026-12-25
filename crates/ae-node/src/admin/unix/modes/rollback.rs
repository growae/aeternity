use super::{Modes, Response, State, watch};
use crate::admin::{RESPONSE_BYTES, RollbackArguments};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{net::unix::OwnedReadHalf, sync::oneshot, time::Instant};

// Unlike mode selections a rollback has exactly one client. Its identity and
// liveness follow the request across the owner's intentional generation drain.
struct Call {
    arguments: RollbackArguments,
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
    pub(super) claimed: bool,
}
pub struct RollbackRequest {
    modes: Option<Modes>,
    call: Arc<Call>,
}
pub(in crate::admin::unix) struct Waiter {
    modes: Modes,
    call: Arc<Call>,
    reply: oneshot::Receiver<Response>,
}

fn uncertain() -> Response {
    Response::error("Rollback outcome is unknown. Check the chain before issuing another command.")
}
fn rejected() -> Response {
    Response::error("Rollback cancelled before the owner accepted it")
}

impl State {
    fn matches_call(&self, call: &Arc<Call>) -> bool {
        self.rollback
            .as_ref()
            .is_some_and(|s| Arc::ptr_eq(&s.call, call))
    }
    pub(super) fn retire_rollback(&mut self, closing: bool) {
        if let Some(slot) = self.rollback.take_if(|s| closing || !s.claimed) {
            let _ = slot.reply.send(if slot.claimed {
                uncertain()
            } else {
                rejected()
            });
        }
    }
}

impl Modes {
    pub(in crate::admin::unix) fn suspend(&self) {
        let mut state = self.0.state.lock().unwrap();
        state.suspended = true;
        state.retire_rollback(false);
    }

    pub(in crate::admin::unix) fn resume(&self) {
        self.0.state.lock().unwrap().suspended = false;
    }

    pub(in crate::admin::unix) fn submit_rollback(
        &self,
        arguments: RollbackArguments,
        retired: &watch::Receiver<bool>,
        client: OwnedReadHalf,
        deadline: Instant,
    ) -> Result<Waiter, Response> {
        let mut state = self.0.state.lock().unwrap();
        // Suspend marks this state first and retires the old generation
        // before resume. Check both under the same lock as admission.
        if state.closed || state.suspended || *retired.borrow() {
            return Err(rejected());
        }
        if state.rollback.is_some() || state.pending.is_some() || state.selected != state.current {
            return Err(Response::error(
                "An application transition is already pending",
            ));
        }
        let call = Arc::new(Call {
            arguments,
            client,
            lost: AtomicBool::new(false),
            deadline,
        });
        if !call.live() {
            return Err(rejected());
        }
        let (send, reply) = oneshot::channel();
        state.rollback = Some(Slot {
            call: call.clone(),
            reply: send,
            claimed: false,
        });
        self.0.changed.notify_one();
        Ok(Waiter {
            modes: self.clone(),
            call,
            reply,
        })
    }

    pub(super) fn claim_rollback(&self, state: &mut State) -> Option<RollbackRequest> {
        let slot = state.rollback.as_mut()?;
        if slot.claimed {
            return None;
        }
        if slot.reply.is_closed() || !slot.call.live() {
            state.retire_rollback(false);
            return None;
        }
        slot.claimed = true;
        Some(RollbackRequest {
            modes: Some(self.clone()),
            call: slot.call.clone(),
        })
    }
}

impl RollbackRequest {
    pub fn arguments(&self) -> &RollbackArguments {
        &self.call.arguments
    }

    /// Check again before commit. A lost reply after that check is ambiguous.
    pub fn is_open(&self) -> bool {
        let state = self.modes.as_ref().unwrap().0.state.lock().unwrap();
        state.rollback.as_ref().is_some_and(|slot| {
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
            uncertain()
        });
    }

    fn complete(&mut self, reply: Response) {
        if let Some(modes) = self.modes.take() {
            let mut state = modes.0.state.lock().unwrap();
            if state.matches_call(&self.call) {
                let _ = state.rollback.take().unwrap().reply.send(reply);
            }
        }
    }
}
impl Drop for RollbackRequest {
    fn drop(&mut self) {
        if self.modes.is_some() {
            self.complete(uncertain());
        }
    }
}

impl Waiter {
    pub(in crate::admin::unix) async fn wait(mut self) -> Response {
        tokio::select! {
            biased;
            result = &mut self.reply => return result.unwrap_or_else(|_| uncertain()),
            _ = self.call.disconnected() => (),
            _ = tokio::time::sleep_until(self.call.deadline) => (),
        }
        let mut state = self.modes.0.state.lock().unwrap();
        // Completion may have won the lock after select. Keep its exact reply.
        if let Ok(reply) = self.reply.try_recv() {
            return reply;
        }
        self.reply.close();
        if state.matches_call(&self.call) && !state.rollback.as_ref().unwrap().claimed {
            state.rollback = None;
            return rejected();
        }
        // Only the owner can release a claimed slot, even after a timeout.
        uncertain()
    }
}
impl Drop for Waiter {
    fn drop(&mut self) {
        let mut state = self.modes.0.state.lock().unwrap();
        self.reply.close();
        if state.matches_call(&self.call) {
            state.retire_rollback(false);
        }
    }
}

#[cfg(test)]
mod tests;
