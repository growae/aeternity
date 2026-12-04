// aesc_limits, aeternity fa2a6d7. Copyright (c) 2017, aeternity developers.
// ISC notice: LICENSE.
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[cfg(feature = "test-support")]
pub mod test_support;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    ChannelCountLimitExceeded,
    Exists,
    ResourceLimit,
    Closed,
}

struct State {
    limit: usize,
    capacity: usize,
    next: u64,
    members: HashSet<u64>,
    closed: bool,
}
struct Shared {
    state: Mutex<State>,
    changes: watch::Sender<()>,
}
impl Shared {
    fn lock(&self) -> std::sync::LockResult<crate::observed_guard::Guard<'_, State>> {
        crate::observed_guard::Guard::observe(self.state.lock(), &self.changes)
    }
}
#[derive(Clone)]
pub struct Admission(Arc<Shared>);

impl Admission {
    pub fn new(new_channel_limit: usize, capacity: usize) -> Self {
        Self(Arc::new(Shared {
            state: Mutex::new(State {
                limit: new_channel_limit,
                capacity,
                next: 0,
                members: HashSet::new(),
                closed: false,
            }),
            changes: watch::channel(()).0,
        }))
    }
    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.0.changes.subscribe()
    }
    pub fn check(&self) -> Result<(), Error> {
        let state = self.0.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }
    // Only inspect retained registrations for cleanup. This never reopens a
    // poisoned owner or treats its state as usable for admission.
    pub fn joined(&self) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.closed && state.members.is_empty()
    }
    pub fn owner(&self) -> Result<Owner, Error> {
        let mut s = self.0.lock().map_err(|_| Error::Closed)?;
        if s.closed {
            return Err(Error::Closed);
        }
        let id = s.next;
        s.next = s.next.checked_add(1).ok_or(Error::ResourceLimit)?;
        Ok(Owner {
            admission: self.clone(),
            id,
        })
    }
    pub fn admit_new(&self) -> Result<New, Error> {
        let owner = self.owner()?;
        owner.allow_new()?;
        Ok(New(owner))
    }
    pub fn admit_new_with_limit(&self, limit: usize) -> Result<New, Error> {
        let owner = self.owner()?;
        owner.register(false, Some(limit))?;
        Ok(New(owner))
    }
    pub fn admit_returning(&self) -> Result<Returning, Error> {
        let owner = self.owner()?;
        owner.register_returning()?;
        Ok(Returning(owner))
    }
    pub fn set_new_channel_limit(&self, limit: usize) -> Result<(), Error> {
        let mut s = self.0.lock().map_err(|_| Error::Closed)?;
        if s.closed {
            return Err(Error::Closed);
        }
        s.limit = limit;
        Ok(())
    }
    // This counts admission registrations, including initialization. It is not
    // the separate active-FSM counter exposed by GetChannelsFsmCount.
    pub fn admitted(&self) -> Result<usize, Error> {
        Ok(self.0.lock().map_err(|_| Error::Closed)?.members.len())
    }
    pub fn close(&self) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let changed = !state.closed;
        state.closed = true;
        drop(state);
        if changed {
            self.0.changes.send_replace(());
        }
    }
}

// The owning actor retains this non-cloneable guard; its drop releases admission.
pub struct Owner {
    admission: Admission,
    id: u64,
}
// Proof that new-channel admission already succeeded. Normalization and
// connection setup can transfer this permit without registering a second time.
pub struct New(Owner);
pub struct Returning(Owner);
impl Returning {
    pub(crate) fn into_owner(self) -> Owner {
        self.0
    }
}
impl New {
    pub(crate) fn into_owner(self) -> Owner {
        self.0
    }
}
impl Owner {
    pub fn allow_new(&self) -> Result<(), Error> {
        self.register(false, None)
    }
    pub fn register_returning(&self) -> Result<(), Error> {
        self.register(true, None)
    }
    fn register(&self, returning: bool, limit: Option<usize>) -> Result<(), Error> {
        let mut s = self.admission.0.lock().map_err(|_| Error::Closed)?;
        if s.closed {
            return Err(Error::Closed);
        }
        // Preserve original precedence: a new request at capacity reports the
        // channel policy limit even if this same owner already registered.
        if !returning && s.members.len() >= limit.unwrap_or(s.limit) {
            return Err(Error::ChannelCountLimitExceeded);
        }
        if s.members.contains(&self.id) {
            return Err(Error::Exists);
        }
        if s.members.len() >= s.capacity {
            return Err(Error::ResourceLimit);
        }
        s.members.try_reserve(1).map_err(|_| Error::ResourceLimit)?;
        s.members.insert(self.id);
        Ok(())
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        // A poisoned registry stays closed to callers, but owned entries still retire.
        let mut state = self.admission.0.lock().unwrap_or_else(|e| e.into_inner());
        let removed = state.members.remove(&self.id);
        let closed = state.closed;
        drop(state);
        if removed && closed {
            self.admission.0.changes.send_replace(());
        }
    }
}

#[cfg(test)]
mod tests;
