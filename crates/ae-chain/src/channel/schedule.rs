// aesc_chain_watcher request/height tables, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{closing, confirmation};
use ae_types::{Hash256, Unsigned};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Watch,
    Close {
        minimum_depth: Unsigned,
    },
    Unlock,
    Transaction {
        transaction: Hash256,
        minimum_depth: Unsigned,
        tag: String,
    },
}
// Native atoms sort before tuple keys; atom order is close, unlock, watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Mode {
    Close,
    Unlock,
    Watch,
    Transaction(Hash256),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub channel: [u8; 32],
    pub mode: Mode,
    pub client: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Capacity,
}
impl Request {
    pub fn mode(&self) -> Mode {
        match self {
            Self::Watch => Mode::Watch,
            Self::Close { .. } => Mode::Close,
            Self::Unlock => Mode::Unlock,
            Self::Transaction { transaction, .. } => Mode::Transaction(*transaction),
        }
    }
    pub fn normalized(self) -> Result<Self, Error> {
        let integer = |n: Unsigned| {
            if n.as_bytes().len() > 4096 {
                return Err(Error::Configuration);
            }
            Unsigned::from_field_bytes(n.as_bytes()).map_err(|_| Error::Configuration)
        };
        Ok(match self {
            Self::Close { minimum_depth } => Self::Close {
                minimum_depth: integer(minimum_depth)?,
            },
            Self::Transaction {
                transaction,
                minimum_depth,
                tag,
            } => {
                if tag.len() > 1024 {
                    return Err(Error::Configuration);
                }
                Self::Transaction {
                    transaction,
                    minimum_depth: integer(minimum_depth)?,
                    tag: tag.into_boxed_str().into(),
                }
            }
            value => value,
        })
    }
    pub fn credit(&self) -> usize {
        1024 + match self {
            Self::Close { minimum_depth } => minimum_depth.as_bytes().len() * 2,
            Self::Transaction {
                minimum_depth, tag, ..
            } => minimum_depth.as_bytes().len() + tag.capacity(),
            _ => 0,
        }
    }
}
#[derive(Debug, Clone)]
pub struct Pending {
    pub request: Arc<Request>,
    pub check_at: Option<Unsigned>,
    pub closing: Option<closing::Request>,
}
impl Pending {
    fn new(request: Request) -> Self {
        let closing = match &request {
            Request::Close { minimum_depth } => Some(closing::Request::new(closing::Mode::Close {
                minimum_depth: minimum_depth.clone(),
            })),
            Request::Unlock => Some(closing::Request::new(closing::Mode::Unlock)),
            _ => None,
        };
        Self {
            request: Arc::new(request),
            check_at: Some(0.into()),
            closing,
        }
    }
    pub fn needs_state(&self) -> bool {
        match self.request.as_ref() {
            Request::Close { .. } => self
                .closing
                .as_ref()
                .is_none_or(|c| c.locked_until().is_none()),
            Request::Unlock | Request::Watch => true,
            Request::Transaction { .. } => false,
        }
    }
    pub fn close_check(
        &mut self,
        height: &Unsigned,
        status: &closing::Status,
    ) -> Result<closing::Progress, closing::Error> {
        let result = self
            .closing
            .as_mut()
            .expect("close/unlock request")
            .check(height, status)?;
        if let closing::Progress::Waiting { check_at } = &result {
            self.check_at = Some(check_at.clone());
        }
        Ok(result)
    }
    pub fn depth_check(
        &mut self,
        height: &Unsigned,
        included: Option<&Unsigned>,
    ) -> confirmation::Progress {
        let Request::Transaction { minimum_depth, .. } = self.request.as_ref() else {
            panic!("transaction request")
        };
        let result = confirmation::progress(height, included, minimum_depth);
        if let confirmation::Progress::Waiting { check_at } = &result {
            self.check_at = Some(check_at.clone());
        }
        result
    }
}
#[derive(Debug, Clone)]
pub struct Selected {
    pub key: Key,
    pub pending: Arc<Pending>,
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub requests: usize,
    pub rows: usize,
    pub bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            requests: 4096,
            rows: 8192,
            bytes: 8 << 20,
        }
    }
}
#[derive(Clone)]
pub struct Table {
    requests: BTreeMap<Key, Arc<Pending>>,
    rows: BTreeSet<(Unsigned, Key)>,
    bytes: usize,
    limits: Limits,
}
impl Default for Table {
    fn default() -> Self {
        Self::new(Default::default())
    }
}
impl Table {
    pub fn new(limits: Limits) -> Self {
        Self {
            requests: BTreeMap::new(),
            rows: BTreeSet::new(),
            bytes: 0,
            limits,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }
    pub fn len(&self) -> usize {
        self.requests.len()
    }
    pub fn retained_bytes(&self) -> usize {
        self.bytes
    }
    pub fn entries(&self) -> impl Iterator<Item = (&Key, &Arc<Pending>)> {
        self.requests.iter()
    }
    pub fn rows(&self) -> impl Iterator<Item = &(Unsigned, Key)> {
        self.rows.iter()
    }
    pub fn contains_channel(&self, channel: [u8; 32]) -> bool {
        self.requests.keys().any(|k| k.channel == channel)
    }
    pub fn store(&mut self, channel: [u8; 32], client: u64, request: Request) -> Result<(), Error> {
        let request = request.normalized()?;
        let key = Key {
            channel,
            client,
            mode: request.mode(),
        };
        self.write(key, Pending::new(request))
    }
    pub fn store_many(
        &mut self,
        channel: [u8; 32],
        client: u64,
        requests: Vec<Request>,
    ) -> Result<(), Error> {
        if requests.len() > self.limits.requests {
            return Err(Error::Capacity);
        }
        let mut next = self.clone();
        for request in requests {
            next.store(channel, client, request)?;
        }
        *self = next;
        Ok(())
    }
    fn entry_credit(p: &Pending) -> usize {
        p.request.credit()
            + p.check_at.as_ref().map_or(0, |n| n.as_bytes().len())
            + p.closing
                .as_ref()
                .and_then(|c| c.check_at())
                .map_or(0, |n| n.as_bytes().len())
            + p.closing
                .as_ref()
                .and_then(|c| c.locked_until())
                .map_or(0, |n| n.as_bytes().len())
    }
    fn row_credit(height: &Unsigned) -> usize {
        256 + height.as_bytes().len()
    }
    pub fn write(&mut self, key: Key, pending: Pending) -> Result<(), Error> {
        if pending.request.mode() != key.mode {
            return Err(Error::Configuration);
        }
        let old = self.requests.get(&key).map_or(0, |p| Self::entry_credit(p));
        let row = pending.check_at.as_ref().map(|h| (h.clone(), key));
        let add = row.as_ref().is_some_and(|r| !self.rows.contains(r));
        let bytes = self
            .bytes
            .checked_sub(old)
            .and_then(|n| n.checked_add(Self::entry_credit(&pending)))
            .and_then(|n| {
                n.checked_add(if add {
                    Self::row_credit(&row.as_ref().expect("new row").0)
                } else {
                    0
                })
            })
            .filter(|n| *n <= self.limits.bytes)
            .ok_or(Error::Capacity)?;
        if (old == 0 && self.requests.len() >= self.limits.requests)
            || (add && self.rows.len() >= self.limits.rows)
        {
            return Err(Error::Capacity);
        }
        // Replacing a request does not remove its earlier height row. Native
        // reqs_at_height may consequently return duplicate snapshot copies.
        if let Some(row) = row {
            self.rows.insert(row);
        }
        self.requests.insert(key, Arc::new(pending));
        self.bytes = bytes;
        Ok(())
    }
    pub fn due(&self, height: &Unsigned) -> Vec<Selected> {
        self.rows
            .iter()
            .take_while(|(at, _)| at <= height)
            .filter_map(|(_, key)| {
                self.requests.get(key).map(|pending| Selected {
                    key: *key,
                    pending: pending.clone(),
                })
            })
            .collect()
    }
    pub fn channels(&self, channels: &[[u8; 32]]) -> Vec<Selected> {
        channels
            .iter()
            .flat_map(|channel| {
                self.requests
                    .iter()
                    .filter(move |(k, _)| &k.channel == channel)
                    .map(|(key, pending)| Selected {
                        key: *key,
                        pending: pending.clone(),
                    })
            })
            .collect()
    }
    fn clear_row(&mut self, key: Key, height: &Unsigned) {
        if self.rows.remove(&(height.clone(), key)) {
            self.bytes -= Self::row_credit(height);
        }
    }
    pub fn begin(
        &mut self,
        selected: &Selected,
        height: &Unsigned,
        direct_fork: bool,
    ) -> Option<Pending> {
        let mut pending = selected.pending.as_ref().clone();
        if direct_fork {
            if let Some(at) = pending.check_at.take() {
                self.clear_row(selected.key, &at);
            }
            if let Some(closing) = &mut pending.closing {
                closing.reset_for_fork().expect("pending request");
            }
        }
        if pending.check_at.as_ref().is_some_and(|at| at > height) {
            return None;
        }
        if let Some(at) = pending.check_at.take() {
            self.clear_row(selected.key, &at);
        }
        Some(pending)
    }
    pub fn done(&mut self, key: Key, pending: &Pending) {
        if let Some(p) = self.requests.remove(&key) {
            self.bytes -= Self::entry_credit(&p);
        }
        if let Some(at) = &pending.check_at {
            self.clear_row(key, at);
        }
    }
    pub fn remove_registration(&mut self, channel: [u8; 32], client: u64) {
        self.requests.retain(|key, pending| {
            if key.channel == channel && key.client == client {
                self.bytes -= Self::entry_credit(pending);
                false
            } else {
                true
            }
        });
        // A disconnected client id is never reused. Its orphaned rows cannot
        // select a future request and may be reclaimed without changing reports.
        self.rows.retain(|(height, key)| {
            if key.channel == channel && key.client == client {
                self.bytes -= Self::row_credit(height);
                false
            } else {
                true
            }
        });
    }
}

#[derive(Default)]
pub struct Cache<T> {
    initialized_at: Option<Unsigned>,
    values: BTreeMap<Hash256, T>,
}
impl<T> Cache<T> {
    pub fn initialized_at(&self) -> Option<&Unsigned> {
        self.initialized_at.as_ref()
    }
    pub fn begin(&mut self, height: &Unsigned, fork: bool) -> bool {
        if fork
            || self
                .initialized_at
                .as_ref()
                .is_none_or(|at| height > &at.add(&30.into()))
        {
            self.values.clear();
            self.initialized_at = Some(height.clone());
            true
        } else {
            false
        }
    }
    pub fn get(&self, hash: Hash256) -> Option<&T> {
        self.values.get(&hash)
    }
    pub fn invalidate(&mut self, hash: Hash256) {
        self.values.remove(&hash);
    }
    pub fn insert(&mut self, hash: Hash256, value: T) -> Result<(), Error> {
        if self.values.len() >= 65536 && !self.values.contains_key(&hash) {
            return Err(Error::Capacity);
        }
        self.values.insert(hash, value);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
