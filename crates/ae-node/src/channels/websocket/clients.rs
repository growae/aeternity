use super::Error;
use crate::channels::client::ClientId;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};

#[derive(Default)]
struct State {
    closed: bool,
    clients: HashMap<ClientId, Weak<Entry>>,
    retired: VecDeque<ClientId>,
}
struct Entry {
    dispatched: AtomicBool,
    stop: watch::Sender<bool>,
    done: watch::Sender<bool>,
}
#[derive(Clone, Default)]
pub(crate) struct Registry(Arc<Mutex<State>>);
pub(super) struct Registration {
    registry: Registry,
    id: ClientId,
    entry: Arc<Entry>,
}
impl Registry {
    pub(super) fn register(&self, id: ClientId) -> Result<Registration, Error> {
        let mut state = self.0.lock().map_err(|_| Error::Startup)?;
        if state.closed {
            return Err(Error::Startup);
        }
        if state.clients.len() >= 1024 {
            return Err(Error::Capacity);
        }
        if state.clients.contains_key(&id) {
            return Err(Error::Startup);
        }
        state.clients.try_reserve(1).map_err(|_| Error::Capacity)?;
        let entry = Arc::new(Entry {
            dispatched: AtomicBool::new(false),
            stop: watch::channel(false).0,
            done: watch::channel(false).0,
        });
        state.clients.insert(id, Arc::downgrade(&entry));
        Ok(Registration {
            registry: self.clone(),
            id,
            entry,
        })
    }
    // Call only after the actor authenticates the token and returns this exact
    // old client identity. Native takeover additionally requires a dispatch timestamp.
    pub(super) async fn retire(&self, id: ClientId, deadline: Instant) -> Result<bool, Error> {
        let entry = {
            let state = self.0.lock().map_err(|_| Error::Startup)?;
            if state.retired.contains(&id) {
                return Ok(true);
            }
            state.clients.get(&id).and_then(Weak::upgrade)
        };
        let Some(entry) = entry else {
            return Ok(false);
        };
        if !entry.dispatched.load(Ordering::Acquire) {
            return Ok(false);
        }
        let mut done = entry.done.subscribe();
        entry.stop.send_replace(true);
        while !*done.borrow() {
            timeout_at(deadline, done.changed())
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(|_| Error::Startup)?;
        }
        Ok(true)
    }
    pub(crate) fn close(&self) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
        for entry in state.clients.values().filter_map(Weak::upgrade) {
            entry.stop.send_replace(true);
        }
    }
    pub(crate) fn count(&self) -> usize {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clients
            .len()
    }
}
impl Registration {
    pub fn dispatched(&self) {
        self.entry.dispatched.store(true, Ordering::Release);
    }
    pub async fn stopped(&self) {
        let mut stop = self.entry.stop.subscribe();
        if !*stop.borrow() {
            let _ = stop.changed().await;
        }
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        let mut state = self.registry.0.lock().unwrap_or_else(|e| e.into_inner());
        state.clients.remove(&self.id);
        // Bounded completion identities bridge transport termination and the
        // FSM's observation of its closed receiver. They authorize no new stop.
        if state.retired.len() == 1024 {
            state.retired.pop_front();
        }
        state.retired.push_back(self.id);
        self.entry.done.send_replace(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channels::client::Attachment;
    use std::time::Duration;
    #[tokio::test]
    async fn authenticated_takeover_requires_dispatch_and_waits_for_actual_owner_drop() {
        let registry = Registry::default();
        let (attachment, receiver) = Attachment::new().unwrap();
        let registration = registry.register(attachment.id()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        assert!(!registry.retire(attachment.id(), deadline).await.unwrap());
        registration.dispatched();
        let copy = registry.clone();
        let task = tokio::spawn(async move { copy.retire(attachment.id(), deadline).await });
        registration.stopped().await;
        assert!(!task.is_finished());
        drop(receiver);
        drop(registration);
        assert!(task.await.unwrap().unwrap());
        assert_eq!(registry.count(), 0);
    }
    #[tokio::test]
    async fn node_close_fences_new_clients_and_retires_undispatched_sockets() {
        let registry = Registry::default();
        let (attachment, receiver) = Attachment::new().unwrap();
        let registration = registry.register(attachment.id()).unwrap();
        registry.close();
        registration.stopped().await;
        let (next, _) = Attachment::new().unwrap();
        assert!(registry.register(next.id()).is_err());
        assert_eq!(registry.count(), 1);
        drop(receiver);
        drop(registration);
        assert_eq!(registry.count(), 0);
        assert!(
            registry
                .retire(attachment.id(), Instant::now())
                .await
                .unwrap()
        );
    }
}
