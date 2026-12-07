use super::{Budget, Completion, Config as ListenerConfig, Intake, Listener, Router};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

#[cfg(feature = "test-support")]
pub mod test_support;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Closed,
    ListenerCapacity,
    OwnerCapacity,
    Retiring,
    ResponderPortNotAllowed,
    NotFound,
    Unavailable,
    RecoveryDenied,
    Listener(super::Error),
}
impl From<super::Error> for Error {
    fn from(e: super::Error) -> Self {
        Self::Listener(e)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub listeners: usize,
    pub owners: usize,
    pub ad_hoc_listen_ports: bool,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            listeners: 64,
            owners: 1024,
            ad_hoc_listen_ports: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Listening,
    Retiring,
    Unavailable,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Binding {
    pub address: SocketAddr,
    pub acceptors: usize,
    pub owners: usize,
    pub preconfigured: bool,
    pub status: Status,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub bindings: Vec<Binding>,
    // Includes leases for a retired generation until their actual owners drop.
    pub owned_leases: usize,
    pub ad_hoc_listen_ports: bool,
    pub closed: bool,
}

struct Entry {
    acceptors: usize,
    pending: Option<super::Prepared>,
    generation: Arc<()>,
    listener: Option<Listener>,
    owners: usize,
    preconfigured: bool,
}
struct Registry {
    entries: HashMap<SocketAddr, Entry>,
    aliases: HashMap<SocketAddr, SocketAddr>,
    ad_hoc: bool,
    closed: bool,
    supervised: bool,
}
impl Registry {
    fn reap(&mut self) {
        let closed = self.closed;
        self.entries.retain(|_, entry| {
            if entry
                .listener
                .as_ref()
                .is_some_and(|l| l.status().is_some())
            {
                entry.listener = None;
            }
            entry.listener.is_some() || entry.pending.is_some() || (entry.preconfigured && !closed)
        });
        let entries = &self.entries;
        self.aliases
            .retain(|_, address| entries.contains_key(address));
    }
}
struct Shared {
    registry: Mutex<Registry>,
    router: Router,
    budget: Budget,
    intake: Intake,
    listener_config: ListenerConfig,
    limits: Config,
    owners: Arc<Semaphore>,
    changes: watch::Sender<()>,
}
impl Shared {
    fn lock(&self) -> std::sync::LockResult<crate::observed_guard::Guard<'_, Registry>> {
        crate::observed_guard::Guard::observe(self.registry.lock(), &self.changes)
    }
    fn close(&self) {
        let mut state = self.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
        for entry in state.entries.values_mut() {
            entry.pending = None;
            if let Some(listener) = &entry.listener {
                listener.close();
            }
        }
        state.reap();
        self.changes.send_replace(());
    }
    fn ensure(
        &self,
        state: &mut Registry,
        requested: SocketAddr,
        pin: bool,
    ) -> Result<SocketAddr, Error> {
        if let Some(entry) = state.entries.get_mut(&requested) {
            if entry.pending.is_some() {
                return Err(Error::Retiring);
            }
            if let Some(listener) = &entry.listener {
                if !listener.is_running() {
                    return Err(Error::Retiring);
                }
                entry.preconfigured |= pin;
                return Ok(requested);
            }
            // Once the owner supervises configured sockets, a client cannot
            // bypass its restart budget by recreating a failed generation.
            if entry.preconfigured && state.supervised {
                return Err(Error::Retiring);
            }
        } else {
            if state.entries.len() >= self.limits.listeners {
                return Err(Error::ListenerCapacity);
            }
            state
                .entries
                .try_reserve(1)
                .map_err(|_| Error::ListenerCapacity)?;
        }
        let mut config = self.listener_config.clone();
        if let Some(entry) = state.entries.get(&requested) {
            config.acceptors = entry.acceptors;
        }
        let acceptors = config.acceptors;
        let prepared = Listener::prepare_observed(
            requested,
            self.router.clone(),
            self.budget.clone(),
            self.intake.clone(),
            config,
            Some(self.changes.clone()),
        )?;
        let address = prepared.local_addr();
        // Port zero asks for a new ephemeral binding. Never overwrite a reserved
        // preconfigured address that happens to receive the same OS port.
        if address != requested && state.entries.contains_key(&address) {
            return Err(Error::Listener(super::Error::Io(
                std::io::ErrorKind::AddrInUse,
            )));
        }
        let preconfigured = pin || state.entries.get(&address).is_some_and(|e| e.preconfigured);
        let listener = prepared.start();
        state.entries.insert(
            address,
            Entry {
                acceptors,
                pending: None,
                generation: Arc::new(()),
                listener: Some(listener),
                owners: 0,
                preconfigured,
            },
        );
        Ok(address)
    }
    fn snapshot(&self) -> Result<Snapshot, Error> {
        let mut state = self.lock().map_err(|_| Error::Closed)?;
        state.reap();
        let mut bindings: Vec<_> = state
            .entries
            .iter()
            .map(|(&address, entry)| Binding {
                address,
                acceptors: entry.acceptors,
                owners: entry.owners,
                preconfigured: entry.preconfigured,
                status: match &entry.listener {
                    Some(l) if l.is_running() => Status::Listening,
                    Some(_) => Status::Retiring,
                    None => Status::Unavailable,
                },
            })
            .collect();
        bindings.sort_unstable_by_key(|b| b.address);
        Ok(Snapshot {
            bindings,
            owned_leases: self.limits.owners - self.owners.available_permits(),
            ad_hoc_listen_ports: state.ad_hoc,
            closed: state.closed,
        })
    }
}

// One application owner controls pinning, policy changes and shutdown. Actor
// handles cannot keep the manager open after that owner is dropped.
pub struct Manager {
    shared: Arc<Shared>,
}
#[derive(Clone)]
pub struct Handle {
    shared: Arc<Shared>,
}
pub struct Lease {
    shared: Arc<Shared>,
    address: SocketAddr,
    generation: Arc<()>,
    completion: Completion,
    _owner: OwnedSemaphorePermit,
}
impl Manager {
    pub fn new(
        router: Router,
        budget: Budget,
        intake: Intake,
        listener_config: ListenerConfig,
        config: Config,
    ) -> Result<Self, Error> {
        if !(1..=4096).contains(&config.listeners) || !(1..=65_536).contains(&config.owners) {
            return Err(Error::Configuration);
        }
        listener_config
            .validate()
            .map_err(|_| Error::Configuration)?;
        Ok(Self {
            shared: Arc::new(Shared {
                registry: Mutex::new(Registry {
                    entries: HashMap::new(),
                    aliases: HashMap::new(),
                    ad_hoc: config.ad_hoc_listen_ports,
                    closed: false,
                    supervised: false,
                }),
                router,
                budget,
                intake,
                listener_config,
                limits: config,
                owners: Arc::new(Semaphore::new(config.owners)),
                changes: watch::channel(()).0,
            }),
        })
    }
    pub fn handle(&self) -> Handle {
        Handle {
            shared: self.shared.clone(),
        }
    }
    // The application owner supplies its shared restart policy. Configured
    // sockets remain reserved while retiring; temporary owners are not replayed.
    pub fn supervise(&self) -> Result<(), Error> {
        let mut state = self.shared.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        state.supervised = true;
        Ok(())
    }
    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.shared.changes.subscribe()
    }
    // The policy callback runs under the registry lock and must not call back
    // into this manager. Each bind attempt, successful or not, consumes policy.
    pub fn recover(&self, mut allow: impl FnMut() -> bool) -> Result<usize, Error> {
        let mut state = self.shared.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        state.reap();
        let mut recovered = 0;
        for (&address, entry) in &mut state.entries {
            if !entry.preconfigured || entry.pending.is_some() || entry.listener.is_some() {
                continue;
            }
            if !allow() {
                return Err(Error::RecoveryDenied);
            }
            let mut config = self.shared.listener_config.clone();
            config.acceptors = entry.acceptors;
            let listener = Listener::prepare_observed(
                address,
                self.shared.router.clone(),
                self.shared.budget.clone(),
                self.shared.intake.clone(),
                config,
                Some(self.shared.changes.clone()),
            )?;
            entry.generation = Arc::new(());
            entry.owners = 0;
            entry.listener = Some(listener.start());
            recovered += 1;
        }
        if recovered != 0 {
            self.shared.changes.send_replace(());
        }
        Ok(recovered)
    }
    // All sockets are prepared before any accept loop is started. Failure
    // closes the tentative sockets synchronously, leaving this manager empty.
    pub fn pin_initial(&self, bindings: &[(SocketAddr, usize)]) -> Result<Vec<SocketAddr>, Error> {
        let addresses = self.prepare_initial(bindings)?;
        self.activate()?;
        self.shared.changes.send_replace(());
        Ok(addresses)
    }
    pub fn activate(&self) -> Result<(), Error> {
        let mut state = self.shared.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        for entry in state.entries.values_mut() {
            if let Some(pending) = entry.pending.take() {
                entry.listener = Some(pending.start());
            }
        }
        self.shared.changes.send_replace(());
        Ok(())
    }
    // Keep prepared sockets outside spawned tasks until the enclosing runtime
    // has launched successfully. Closing this manager drops them synchronously.
    pub fn prepare_initial(
        &self,
        bindings: &[(SocketAddr, usize)],
    ) -> Result<Vec<SocketAddr>, Error> {
        let mut state = self.shared.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        if !state.entries.is_empty() || bindings.len() > self.shared.limits.listeners {
            return Err(Error::Configuration);
        }
        let mut prepared = Vec::new();
        prepared
            .try_reserve_exact(bindings.len())
            .map_err(|_| Error::ListenerCapacity)?;
        state
            .entries
            .try_reserve(bindings.len())
            .map_err(|_| Error::ListenerCapacity)?;
        state
            .aliases
            .try_reserve(bindings.len())
            .map_err(|_| Error::ListenerCapacity)?;
        for (index, &(address, acceptors)) in bindings.iter().enumerate() {
            if bindings[..index].iter().any(|(old, _)| *old == address) {
                return Err(Error::Configuration);
            }
            let mut config = self.shared.listener_config.clone();
            config.acceptors = acceptors;
            let listener = Listener::prepare_observed(
                address,
                self.shared.router.clone(),
                self.shared.budget.clone(),
                self.shared.intake.clone(),
                config,
                Some(self.shared.changes.clone()),
            )?;
            if prepared
                .iter()
                .any(|(_, old, _): &(SocketAddr, super::Prepared, usize)| {
                    old.local_addr() == listener.local_addr()
                })
            {
                return Err(Error::Configuration);
            }
            prepared.push((address, listener, acceptors));
        }
        let mut addresses = Vec::with_capacity(prepared.len());
        for (requested, listener, acceptors) in prepared {
            let address = listener.local_addr();
            if requested != address {
                state.aliases.insert(requested, address);
            }
            addresses.push(address);
            state.entries.insert(
                address,
                Entry {
                    acceptors,
                    pending: Some(listener),
                    generation: Arc::new(()),
                    listener: None,
                    owners: 0,
                    preconfigured: true,
                },
            );
        }
        Ok(addresses)
    }
    pub fn pin(&self, address: SocketAddr) -> Result<SocketAddr, Error> {
        let mut state = self.shared.lock().map_err(|_| Error::Closed)?;
        state.reap();
        if state.closed {
            return Err(Error::Closed);
        }
        self.shared.ensure(&mut state, address, true)
    }
    pub fn unpin(&self, address: SocketAddr) -> Result<(), Error> {
        let mut state = self.shared.lock().map_err(|_| Error::Closed)?;
        state.reap();
        if state.closed {
            return Err(Error::Closed);
        }
        let address = state.aliases.get(&address).copied().unwrap_or(address);
        state.aliases.retain(|_, actual| *actual != address);
        let entry = state.entries.get_mut(&address).ok_or(Error::NotFound)?;
        entry.preconfigured = false;
        if entry.owners == 0
            && let Some(listener) = &entry.listener
        {
            listener.close();
        }
        state.reap();
        self.shared.changes.send_replace(());
        Ok(())
    }
    pub fn set_ad_hoc_listen_ports(&self, allowed: bool) -> Result<(), Error> {
        let mut state = self.shared.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        state.ad_hoc = allowed;
        Ok(())
    }
    pub fn snapshot(&self) -> Result<Snapshot, Error> {
        self.shared.snapshot()
    }
    pub fn close(&self) {
        self.shared.close();
    }
    // Closure and released resources remain observable after a registry panic;
    // operational methods continue to reject the poisoned state.
    pub fn joined(&self) -> bool {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        state.reap();
        state.closed
            && state.entries.is_empty()
            && self.shared.owners.available_permits() == self.shared.limits.owners
    }
    pub async fn shutdown(self) {
        self.finish().await;
    }
    pub async fn finish(&self) {
        self.close();
        let completions: Vec<_> = {
            let state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            state
                .entries
                .values()
                .filter_map(|entry| entry.listener.as_ref().map(Listener::completion))
                .collect()
        };
        for completion in completions {
            completion.wait().await;
        }
        self.shared.lock().unwrap_or_else(|e| e.into_inner()).reap();
    }
}
impl Drop for Manager {
    fn drop(&mut self) {
        self.close();
    }
}
impl Handle {
    pub fn acquire(&self, address: SocketAddr) -> Result<Lease, Error> {
        let mut state = self.shared.lock().map_err(|_| Error::Closed)?;
        state.reap();
        if state.closed {
            return Err(Error::Closed);
        }
        let address = state.aliases.get(&address).copied().unwrap_or(address);
        if !state.ad_hoc && !state.entries.get(&address).is_some_and(|e| e.preconfigured) {
            return Err(Error::ResponderPortNotAllowed);
        }
        let permit = self
            .shared
            .owners
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::OwnerCapacity)?;
        let address = self.shared.ensure(&mut state, address, false)?;
        let entry = state.entries.get_mut(&address).expect("bound listener");
        entry.owners += 1;
        Ok(Lease {
            shared: self.shared.clone(),
            address,
            generation: entry.generation.clone(),
            completion: entry.listener.as_ref().expect("live listener").completion(),
            _owner: permit,
        })
    }
    pub fn snapshot(&self) -> Result<Snapshot, Error> {
        self.shared.snapshot()
    }
}
impl Lease {
    pub(crate) fn router(&self) -> &Router {
        &self.shared.router
    }
    pub(crate) fn prologue(&self) -> &[u8] {
        &self.shared.listener_config.prologue
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }
    pub fn is_live(&self) -> bool {
        let Ok(state) = self.shared.lock() else {
            return false;
        };
        !state.closed
            && state.entries.get(&self.address).is_some_and(|e| {
                Arc::ptr_eq(&e.generation, &self.generation)
                    && e.listener.as_ref().is_some_and(Listener::is_running)
            })
    }
    pub async fn closed(&self) -> super::Error {
        self.completion.clone().wait().await
    }
    pub fn completion(&self) -> Completion {
        self.completion.clone()
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = state.entries.get_mut(&self.address)
            && Arc::ptr_eq(&entry.generation, &self.generation)
        {
            entry.owners -= 1;
            if entry.owners == 0
                && !entry.preconfigured
                && let Some(listener) = &entry.listener
            {
                listener.close();
            }
        }
        state.reap();
    }
}

#[cfg(test)]
mod tests;
