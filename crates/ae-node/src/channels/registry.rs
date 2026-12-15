// aesc_fsm gproc_name_by_role/gproc_name_by_pubkey and process ownership.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{client, service, update_service::Commands};
use crate::runtime;
use ae_channels::noise::Role;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};
mod resident;
pub(in crate::channels) mod retirement;
pub use resident::{Resident, Status};
const OWNERS: usize = 128;
static NEXT: AtomicU64 = AtomicU64::new(1);
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Id(u64);
impl Id {
    pub(super) fn trace_id(self) -> u64 {
        self.0
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Closed,
    Capacity,
    Duplicate,
    Binding,
    AlreadyRetained,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Role([u8; 32], bool),
    Account([u8; 32], [u8; 32]),
}
fn keys(channel: [u8; 32], role: Role, account: [u8; 32]) -> [Key; 2] {
    [
        Key::Role(channel, role == Role::Initiator),
        Key::Account(channel, account),
    ]
}
#[derive(Clone)]
pub struct Found {
    pub id: Id,
    pub role: Role,
    pub account: [u8; 32],
    pub commands: Commands,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Visibility {
    Public,
    ReconnectOnly,
}
struct Entry {
    visibility: Visibility,
    role: Role,
    account: Option<[u8; 32]>,
    aliases: Vec<[u8; 32]>,
    commands: Commands,
}
#[derive(Default)]
struct State {
    closed: bool,
    entries: BTreeMap<Id, Entry>,
    names: BTreeMap<Key, Id>,
    tasks: BTreeMap<Id, resident::Task>,
}
#[derive(Default)]
pub(crate) struct Hub(
    Mutex<State>,
    pub(in crate::channels) Arc<retirement::Registry>,
);
impl Hub {
    pub(crate) fn active(&self) -> Result<usize, Error> {
        let state = self.0.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        // Original gproc counts one registration per FSM. A restarted
        // initiator only registers a watcher, even after validating its peer.
        Ok(state
            .entries
            .values()
            .filter(|entry| entry.account.is_some() && entry.visibility == Visibility::Public)
            .count())
    }
    pub(super) fn resident(&self, id: Id) -> Result<Option<Resident>, Error> {
        let state = self.0.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        Ok(state.tasks.get(&id).map(|task| task.resident.clone()))
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn retained_residents(&self) -> Result<Vec<Resident>, Error> {
        let state = self.0.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        Ok(state
            .tasks
            .values()
            .map(|task| task.resident.clone())
            .collect())
    }
    pub(super) fn is_open(&self) -> bool {
        !self.0.lock().unwrap_or_else(|e| e.into_inner()).closed
    }
    pub(super) fn reserve(
        self: &Arc<Self>,
        role: Role,
        commands: Commands,
    ) -> Result<Registration, Error> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.tasks.retain(|_, task| !task.join.is_finished());
        if state.closed {
            return Err(Error::Closed);
        }
        // Completed sessions parked for handoff still own their registration.
        if state.entries.len()
            + state
                .tasks
                .keys()
                .filter(|id| !state.entries.contains_key(id))
                .count()
            >= OWNERS
        {
            return Err(Error::Capacity);
        }
        let id = Id(NEXT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::Capacity)?);
        state.entries.insert(
            id,
            Entry {
                role,
                account: None,
                visibility: Visibility::Public,
                aliases: Vec::with_capacity(2),
                commands,
            },
        );
        Ok(Registration {
            hub: Arc::downgrade(self),
            id,
        })
    }
    fn find(&self, key: Key) -> Result<Option<Found>, Error> {
        self.lookup(key, false)
    }
    fn owner(&self, key: Key) -> Result<Option<Found>, Error> {
        self.lookup(key, true)
    }
    fn lookup(&self, key: Key, include_private: bool) -> Result<Option<Found>, Error> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(Error::Closed);
        }
        Ok(state.names.get(&key).and_then(|id| {
            state
                .entries
                .get(id)
                .filter(|entry| include_private || entry.visibility == Visibility::Public)
                .map(|entry| Found {
                    id: *id,
                    role: entry.role,
                    account: entry.account.expect("registered identity"),
                    commands: entry.commands.clone(),
                })
        }))
    }
    pub(crate) fn close(&self) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
        for task in state.tasks.values() {
            task.resident.stop();
        }
    }
    pub(crate) async fn finish(&self) {
        self.close();
        loop {
            let done = {
                let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
                state.tasks.retain(|_, task| !task.join.is_finished());
                state.tasks.is_empty()
            };
            if done {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        self.1.finish().await;
    }
}
pub(crate) struct Owner(pub Arc<Hub>);
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.close();
    }
}
pub(super) struct Registration {
    hub: Weak<Hub>,
    id: Id,
}
impl Registration {
    pub(super) fn commands(&self, commands: Commands) -> Result<(), Error> {
        let hub = self.hub.upgrade().ok_or(Error::Closed)?;
        let mut state = hub.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(Error::Closed);
        }
        state
            .entries
            .get_mut(&self.id)
            .ok_or(Error::Closed)?
            .commands = commands;
        Ok(())
    }
    pub(super) fn id(&self) -> Id {
        self.id
    }
    fn register(&self, channel: [u8; 32], account: [u8; 32]) -> Result<(), Error> {
        self.bind(channel, account, Visibility::Public)
    }
    fn bind(
        &self,
        channel: [u8; 32],
        account: [u8; 32],
        visibility: Visibility,
    ) -> Result<(), Error> {
        let hub = self.hub.upgrade().ok_or(Error::Closed)?;
        let mut state = hub.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(Error::Closed);
        }
        let entry = state.entries.get(&self.id).ok_or(Error::Closed)?;
        if (visibility == Visibility::ReconnectOnly && entry.role != Role::Initiator)
            || entry
                .account
                .is_some_and(|old| old != account || entry.visibility != visibility)
        {
            return Err(Error::Binding);
        }
        let names = keys(channel, entry.role, account);
        if names.iter().any(|key| state.names.contains_key(key)) {
            return Err(Error::Duplicate);
        }
        if entry.aliases.len() == 2 {
            return Err(Error::Capacity);
        }
        // A failed second name must not leave a routable half-registration.
        for key in names {
            state.names.insert(key, self.id);
        }
        let entry = state.entries.get_mut(&self.id).expect("owned entry");
        entry.visibility = visibility;
        entry.account = Some(account);
        entry.aliases.push(channel);
        Ok(())
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(hub) = self.hub.upgrade() {
            let mut state = hub.0.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = state.entries.remove(&self.id) {
                for channel in entry.aliases {
                    for key in keys(channel, entry.role, entry.account.expect("alias identity")) {
                        if state.names.get(&key) == Some(&self.id) {
                            state.names.remove(&key);
                        }
                    }
                }
            }
        }
    }
}
impl client::Session {
    // Keep the same owner and collision checks for client replacement without
    // publishing a cached initiator under either of the original gproc names.
    pub(super) fn bind_returning_initiator(
        &self,
        channel: [u8; 32],
        account: [u8; 32],
    ) -> Result<(), Error> {
        self.registration.as_ref().map_or(Ok(()), |r| {
            r.bind(channel, account, Visibility::ReconnectOnly)
        })
    }
    pub(super) fn register_channel(
        &self,
        channel: [u8; 32],
        account: [u8; 32],
    ) -> Result<(), Error> {
        self.registration
            .as_ref()
            .map_or(Ok(()), |r| r.register(channel, account))
    }
}
impl runtime::Handle {
    pub(super) fn channel_owner_by_role(
        &self,
        channel: [u8; 32],
        role: Role,
    ) -> Result<Option<Found>, Error> {
        self.information
            .channel_registry
            .owner(Key::Role(channel, role == Role::Initiator))
    }
    #[cfg(test)]
    pub(super) fn channel_owner_by_account(
        &self,
        channel: [u8; 32],
        account: [u8; 32],
    ) -> Result<Option<Found>, Error> {
        self.information
            .channel_registry
            .owner(Key::Account(channel, account))
    }
    pub fn channel_by_role(&self, channel: [u8; 32], role: Role) -> Result<Option<Found>, Error> {
        self.information
            .channel_registry
            .find(Key::Role(channel, role == Role::Initiator))
    }
    pub fn channel_by_account(
        &self,
        channel: [u8; 32],
        account: [u8; 32],
    ) -> Result<Option<Found>, Error> {
        self.information
            .channel_registry
            .find(Key::Account(channel, account))
    }
    // Failure preserves the caller's Running. Success transfers its task into
    // runtime ownership; dropping the returned Resident does not stop it.
    pub fn retain_channel_service(
        &self,
        running: &mut Option<service::Running>,
    ) -> Result<Resident, Error> {
        self.information.channel_registry.retain(running)
    }
}
#[cfg(test)]
mod tests;
