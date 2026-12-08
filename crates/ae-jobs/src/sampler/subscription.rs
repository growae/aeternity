//! Local committed-report subscriptions. Remote node values are not supplied.
use super::Error;
use std::{
    collections::VecDeque,
    fmt,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

struct Entry {
    id: u64,
    ready: Arc<Notify>,
    terminal: Option<Error>,
}
struct Delivery<R> {
    id: u64,
    report: Arc<R>,
}
struct State<R> {
    closed: bool,
    next_id: u64,
    entries: Vec<Entry>,
    deliveries: VecDeque<Delivery<R>>,
}
pub(super) struct Registry<R> {
    limit: usize,
    state: Mutex<State<R>>,
}
impl<R> Registry<R> {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::new(State {
                closed: false,
                next_id: 0,
                entries: Vec::new(),
                deliveries: VecDeque::new(),
            }),
        }
    }
    pub(super) fn subscribe(self: &Arc<Self>) -> Result<Subscription<R>, Error> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(Error::Closed);
        }
        if state.entries.len() == self.limit {
            return Err(Error::Capacity);
        }
        let id = state.next_id.checked_add(1).ok_or(Error::Capacity)?;
        state.next_id = id;
        let ready = Arc::new(Notify::new());
        state.entries.push(Entry {
            id,
            ready: ready.clone(),
            terminal: None,
        });
        Ok(Subscription {
            registry: self.clone(),
            id: Some(id),
            ready,
            terminal: Error::Closed,
        })
    }
    pub(super) fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
        for entry in &mut state.entries {
            entry.terminal.get_or_insert(Error::Closed);
            entry.ready.notify_one();
        }
    }
}
impl<R: Clone> Registry<R> {
    /// Update first, then notify. Membership and close linearize with the same
    /// short critical section; update must never await or call this registry.
    pub(super) fn publish(
        &self,
        report: &R,
        update: impl FnOnce() -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Ok(());
        }
        update()?;
        let State {
            entries,
            deliveries,
            ..
        } = &mut *state;
        let mut shared_report = None;
        // Native subscriptions are prepended. This order only matters for the
        // explicit local delivery cap, not for independently polled receivers.
        for entry in entries.iter_mut().rev() {
            if entry.terminal.is_some() {
                continue;
            }
            if deliveries.len() == self.limit {
                entry.terminal = Some(Error::Capacity);
            } else {
                let report = shared_report.get_or_insert_with(|| Arc::new(report.clone()));
                deliveries.push_back(Delivery {
                    id: entry.id,
                    report: report.clone(),
                });
            }
            entry.ready.notify_one();
        }
        Ok(())
    }
}

/// An owned local report stream, with no initial replay. Mempool and CPU handles
/// deliver their fixed indicator's scalar level; group handles deliver the same
/// typed local list as `group::Status::report`. No remote values are implied.
///
/// Each sampler permits at most `pending_events` live subscription entries and
/// the same number of queued deliveries **in total**, separately from its event
/// allowance. A delivery-cap refusal terminates that subscriber with Capacity
/// after its queued prefix; the sampler and other consumers keep running. This
/// finite local limit is not a native Erlang mailbox limit. Received Arc values
/// become caller-owned and are outside the retained delivery allowance.
///
/// A subscription instance is the Rust consumer identity (not a process/PID).
/// It is not Clone. Ending is idempotent; dropping discards its unread prefix.
pub struct Subscription<R> {
    registry: Arc<Registry<R>>,
    id: Option<u64>,
    ready: Arc<Notify>,
    terminal: Error,
}
impl<R> fmt::Debug for Subscription<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("id", &self.id)
            .finish()
    }
}
impl<R> Subscription<R> {
    /// Stop future notifications. Already committed deliveries remain readable,
    /// then receive returns Closed (or an earlier Capacity disposition). Their
    /// entry and delivery credits stay retained until drained or dropped.
    pub fn end_subscription(&mut self) {
        let Some(id) = self.id else { return };
        let mut state = self
            .registry
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = state.entries.iter_mut().find(|entry| entry.id == id) {
            entry.terminal.get_or_insert(Error::Closed);
            entry.ready.notify_one();
        }
    }
    /// Non-waiting receive. None means still subscribed with no queued report.
    pub fn try_recv(&mut self) -> Result<Option<Arc<R>>, Error> {
        let Some(id) = self.id else {
            return Err(self.terminal);
        };
        let mut state = self
            .registry
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(index) = state.deliveries.iter().position(|item| item.id == id) {
            return Ok(Some(state.deliveries.remove(index).unwrap().report));
        }
        let index = state
            .entries
            .iter()
            .position(|entry| entry.id == id)
            .unwrap();
        if let Some(error) = state.entries[index].terminal {
            state.entries.remove(index);
            self.id = None;
            self.terminal = error;
            return Err(error);
        }
        Ok(None)
    }
    /// Cancellation before Ready retains the exact unread prefix. No receiver
    /// task is spawned, and no mutex guard survives the wait.
    pub async fn recv(&mut self) -> Result<Arc<R>, Error> {
        loop {
            let ready = self.ready.clone();
            let notification = ready.notified();
            if let Some(report) = self.try_recv()? {
                return Ok(report);
            }
            notification.await;
        }
    }
}
impl<R> Drop for Subscription<R> {
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        let mut state = self
            .registry
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.deliveries.retain(|item| item.id != id);
        state.entries.retain(|entry| entry.id != id);
    }
}

#[cfg(test)]
mod tests;
