// aesc_state_cache.erl, aeternity fa2a6d7.
// Copyright (c) 2018-19, Aeternity Anstalt. ISC: repository LICENSE.
use ae_execution::channels::state::{self, State};
use ae_state::transport;
use ae_tx::TransactionLimits;
use ae_types::AccountPublicKey;
use std::{collections::BTreeMap, sync::Arc};
use zeroize::Zeroizing;

pub mod token;
pub use token::Token;
mod record;
pub use record::Error as RecordError;

// The enclosing options codec owns the value encoding. Cache operations keep
// values opaque, just as the native cache merges arbitrary option maps.
pub type Options = BTreeMap<String, Vec<u8>>;
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Id {
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Monitor(u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    StartCloseWatch {
        channel: [u8; 32],
        minimum_depth: u64,
    },
    StopCloseWatch {
        channel: [u8; 32],
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Persisted {
    pub nonce: [u8; 24],
    pub ciphertext: Vec<u8>,
    pub options: Options,
}

pub trait Store {
    type Error;
    // Implementations must enforce limits before copying a stored record.
    fn load(&self, id: Id, limits: Limits) -> Result<Option<Persisted>, Self::Error>;
    fn write(&mut self, id: Id, value: &Persisted, limits: Limits) -> Result<(), Self::Error>;
    fn remove(&mut self, id: Id) -> Result<(), Self::Error>;
    fn delete_channel(&mut self, channel: [u8; 32]) -> Result<(), Self::Error>;
    fn accounts(
        &self,
        channel: [u8; 32],
        maximum: usize,
    ) -> Result<Vec<AccountPublicKey>, Self::Error>;
}
#[derive(Debug)]
pub enum Error<E> {
    Exists,
    MissingStateTrees,
    InvalidFsmId,
    Capacity,
    Token(token::Error),
    State(Box<state::Error>),
    Storage(E),
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub entries: usize,
    pub bytes: usize,
    pub monitors: usize,
    pub option_entries: usize,
    pub option_bytes: usize,
    pub state: transport::Limits,
    pub transaction: TransactionLimits,
}
impl Default for Limits {
    fn default() -> Self {
        let mut transaction = TransactionLimits::default();
        transaction.rlp.max_input_bytes = 1 << 20;
        transaction.rlp.max_items = 8192;
        transaction.rlp.max_depth = 64;
        transaction.max_layers = 64;
        transaction.max_total_bytes = 16 << 20;
        Self {
            entries: 128,
            bytes: 64 << 20,
            monitors: 512,
            option_entries: 128,
            option_bytes: 64 << 10,
            state: transport::Limits {
                max_input_bytes: 1 << 20,
                max_items: 8192,
                max_depth: 64,
                max_entries: 8192,
                max_key_bytes: 256,
                max_work_bytes: 8 << 20,
            },
            transaction,
        }
    }
}
impl Limits {
    pub fn record_bytes(self) -> Option<usize> {
        self.state
            .max_input_bytes
            .checked_add(self.option_bytes)?
            .checked_add(128)
    }
    fn options(self, value: &Options) -> Option<usize> {
        if value.len() > self.option_entries {
            return None;
        }
        value
            .iter()
            .try_fold(0usize, |n, (k, v)| {
                n.checked_add(k.len())?
                    .checked_add(v.len())?
                    .checked_add(32)
            })
            .filter(|n| *n <= self.option_bytes)
    }
}
struct Entry {
    state: Arc<State>,
    options: Options,
    dynamic: Options,
    token: Token,
    bytes: usize,
}
impl Entry {
    fn options(&self) -> Options {
        let mut options = self.options.clone();
        options.extend(self.dynamic.clone());
        options
    }
}
pub struct Restored {
    pub monitor: Monitor,
    pub state: Arc<State>,
    pub options: Options,
    pub effect: Effect,
}
pub struct Fetched {
    pub state: Arc<State>,
    pub options: Options,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Status {
    pub in_ram: Vec<AccountPublicKey>,
    pub on_disk: Vec<AccountPublicKey>,
}

// One owner serializes cache operations. Process monitoring and close-watcher
// lifetimes are driven by the surrounding service using the returned effects.
pub struct Cache<S> {
    store: S,
    limits: Limits,
    ram: BTreeMap<Id, Entry>,
    restoring: BTreeMap<Id, Entry>,
    monitors: BTreeMap<Monitor, Id>,
    latest: BTreeMap<Id, Monitor>,
    next: u64,
    bytes: usize,
}
impl<S: Store> Cache<S> {
    pub fn new(store: S, limits: Limits) -> Self {
        Self {
            store,
            limits,
            ram: BTreeMap::new(),
            restoring: BTreeMap::new(),
            monitors: BTreeMap::new(),
            latest: BTreeMap::new(),
            next: 0,
            bytes: 0,
        }
    }
    pub fn store(&self) -> &S {
        &self.store
    }
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn monitor_count(&self) -> usize {
        self.monitors.len()
    }
    fn room(
        &self,
        previous: usize,
        replacement: usize,
        adding: bool,
    ) -> Result<usize, Error<S::Error>> {
        if adding && self.ram.len().saturating_add(self.restoring.len()) >= self.limits.entries {
            return Err(Error::Capacity);
        }
        self.bytes
            .checked_sub(previous)
            .and_then(|n| n.checked_add(replacement))
            .filter(|n| *n <= self.limits.bytes)
            .ok_or(Error::Capacity)
    }
    fn next_monitor(&self) -> Result<Monitor, Error<S::Error>> {
        if self.monitors.len() >= self.limits.monitors {
            return Err(Error::Capacity);
        }
        self.next.checked_add(1).map(Monitor).ok_or(Error::Capacity)
    }
    fn monitor(&mut self, id: Id, monitor: Monitor) {
        self.next = monitor.0;
        self.monitors.insert(monitor, id);
        self.latest.insert(id, monitor);
    }
    fn state_bytes(&self, state: &State) -> Result<usize, Error<S::Error>> {
        Ok(Zeroizing::new(
            state
                .serialize(self.limits.state)
                .map_err(|e| Error::State(Box::new(e)))?,
        )
        .len())
    }
    pub fn insert(
        &mut self,
        id: Id,
        state: Arc<State>,
        options: Options,
        token: Token,
    ) -> Result<Monitor, Error<S::Error>> {
        if self.ram.contains_key(&id) || self.restoring.contains_key(&id) {
            return Err(Error::Exists);
        }
        let monitor = self.next_monitor()?;
        let bytes = self
            .state_bytes(&state)?
            .checked_add(self.limits.options(&options).ok_or(Error::Capacity)?)
            .ok_or(Error::Capacity)?;
        let total = self.room(0, bytes, true)?;
        self.ram.insert(
            id,
            Entry {
                state,
                options,
                dynamic: Options::new(),
                token,
                bytes,
            },
        );
        self.bytes = total;
        self.monitor(id, monitor);
        Ok(monitor)
    }
    pub fn authenticate(&self, id: Id, token: &Token) -> bool {
        self.ram.get(&id).is_some_and(|e| e.token.matches(token))
    }
    pub fn change_token(&mut self, id: Id, token: Token) -> Result<(), Error<S::Error>> {
        self.ram.get_mut(&id).ok_or(Error::MissingStateTrees)?.token = token;
        Ok(())
    }
    pub fn fetch(&self, id: Id) -> Option<Fetched> {
        self.ram.get(&id).map(|e| Fetched {
            state: e.state.clone(),
            options: e.options(),
        })
    }
    pub fn update(
        &mut self,
        id: Id,
        state: Arc<State>,
        dynamic: Options,
    ) -> Result<bool, Error<S::Error>> {
        let Some(previous) = self.ram.get(&id) else {
            return Ok(false);
        };
        self.limits.options(&dynamic).ok_or(Error::Capacity)?;
        let mut merged = previous.options.clone();
        merged.extend(dynamic.clone());
        self.limits.options(&merged).ok_or(Error::Capacity)?;
        let bytes = self
            .state_bytes(&state)?
            .checked_add(
                self.limits
                    .options(&previous.options)
                    .ok_or(Error::Capacity)?,
            )
            .and_then(|n| n.checked_add(self.limits.options(&dynamic)?))
            .ok_or(Error::Capacity)?;
        let total = self.room(previous.bytes, bytes, false)?;
        let entry = self.ram.get_mut(&id).expect("entry checked");
        entry.state = state;
        entry.dynamic = dynamic;
        entry.bytes = bytes;
        self.bytes = total;
        Ok(true)
    }
    pub fn reestablish(&mut self, id: Id, token: Token) -> Result<Restored, Error<S::Error>> {
        let monitor = self.next_monitor()?;
        if !self.ram.contains_key(&id) {
            if !self.restoring.contains_key(&id) {
                let stored = self
                    .store
                    .load(id, self.limits)
                    .map_err(Error::Storage)?
                    .ok_or(Error::MissingStateTrees)?;
                stored.validate(self.limits).map_err(|_| Error::Capacity)?;
                let plaintext = token
                    .open(&stored.ciphertext, &stored.nonce)
                    .map_err(|_| Error::InvalidFsmId)?;
                let state = Arc::new(
                    State::deserialize(
                        &plaintext,
                        transport::Config {
                            limits: self.limits.state,
                            ..Default::default()
                        },
                        self.limits.transaction,
                    )
                    .map_err(|e| Error::State(Box::new(e)))?,
                );
                let bytes = plaintext
                    .len()
                    .checked_add(
                        self.limits
                            .options(&stored.options)
                            .ok_or(Error::Capacity)?,
                    )
                    .ok_or(Error::Capacity)?;
                let total = self.room(0, bytes, true)?;
                self.restoring.insert(
                    id,
                    Entry {
                        state,
                        options: stored.options,
                        dynamic: Options::new(),
                        token: token.clone(),
                        bytes,
                    },
                );
                self.bytes = total;
            }
            // A failed durable delete may have committed. Retain the prepared
            // state privately until retry succeeds; never lose the only copy.
            if !self.restoring[&id].token.matches(&token) {
                return Err(Error::InvalidFsmId);
            }
            self.store.remove(id).map_err(Error::Storage)?;
            self.ram.insert(
                id,
                self.restoring.remove(&id).expect("prepared restoration"),
            );
        }
        // The native RAM branch neither authenticates nor rotates the token.
        // Reconnect authentication is a separate enclosing-FSM operation.
        self.monitor(id, monitor);
        let fetched = self.fetch(id).expect("restored state");
        Ok(Restored {
            monitor,
            state: fetched.state,
            options: fetched.options,
            effect: Effect::StopCloseWatch {
                channel: id.channel,
            },
        })
    }
    pub fn down(
        &mut self,
        monitor: Monitor,
        watcher_alive: bool,
    ) -> Result<Option<Effect>, Error<S::Error>> {
        let Some(id) = self.monitors.get(&monitor).copied() else {
            return Ok(None);
        };
        if let Some(entry) = self.ram.get(&id) {
            let plaintext = Zeroizing::new(
                entry
                    .state
                    .serialize(self.limits.state)
                    .map_err(|e| Error::State(Box::new(e)))?,
            );
            let (nonce, ciphertext) = entry.token.seal(&plaintext).map_err(Error::Token)?;
            let value = Persisted {
                nonce,
                ciphertext,
                options: entry.options(),
            };
            self.store
                .write(id, &value, self.limits)
                .map_err(Error::Storage)?;
            self.bytes -= self.ram.remove(&id).expect("persisted entry").bytes;
        }
        self.monitors.remove(&monitor);
        self.latest.remove(&id);
        Ok((!watcher_alive).then_some(Effect::StartCloseWatch {
            channel: id.channel,
            minimum_depth: 4,
        }))
    }
    pub fn delete_channel(&mut self, channel: [u8; 32]) -> Result<Effect, Error<S::Error>> {
        self.store.delete_channel(channel).map_err(Error::Storage)?;
        self.ram.retain(|id, e| {
            if id.channel == channel {
                self.bytes -= e.bytes;
                false
            } else {
                true
            }
        });
        self.restoring.retain(|id, e| {
            if id.channel == channel {
                self.bytes -= e.bytes;
                false
            } else {
                true
            }
        });
        self.latest.retain(|id, monitor| {
            if id.channel == channel {
                self.monitors.remove(monitor);
                false
            } else {
                true
            }
        });
        Ok(Effect::StopCloseWatch { channel })
    }
    pub fn status(&self, channel: [u8; 32]) -> Result<Status, Error<S::Error>> {
        Ok(Status {
            in_ram: self
                .ram
                .keys()
                .filter(|id| id.channel == channel)
                .map(|id| id.account)
                .collect(),
            on_disk: self
                .store
                .accounts(channel, self.limits.entries)
                .map_err(Error::Storage)?,
        })
    }
    // Graceful owner shutdown also preserves restorations whose earlier
    // durable delete had an uncertain outcome. On error the unflushed entries
    // remain owned here, with their tokens, for an explicit retry.
    pub fn flush(&mut self) -> Result<(), Error<S::Error>> {
        while let Some((id, entry)) = self
            .ram
            .iter()
            .next()
            .or_else(|| self.restoring.iter().next())
        {
            let id = *id;
            let plaintext = Zeroizing::new(
                entry
                    .state
                    .serialize(self.limits.state)
                    .map_err(|e| Error::State(Box::new(e)))?,
            );
            let (nonce, ciphertext) = entry.token.seal(&plaintext).map_err(Error::Token)?;
            self.store
                .write(
                    id,
                    &Persisted {
                        nonce,
                        ciphertext,
                        options: entry.options(),
                    },
                    self.limits,
                )
                .map_err(Error::Storage)?;
            let entry = self
                .ram
                .remove(&id)
                .or_else(|| self.restoring.remove(&id))
                .expect("flushed entry");
            self.bytes -= entry.bytes;
        }
        self.monitors.clear();
        self.latest.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
