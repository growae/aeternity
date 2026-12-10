// aesc_chain_watcher status/callbacks and aesc_window, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::Channel;
use ae_tx::{SignedTransaction, Transaction, TransactionKind};
use ae_types::{Hash256, Unsigned};
use std::sync::Arc;

mod closure;
pub mod observation;
pub mod replay;

pub type Signed = SignedTransaction<Transaction>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    pub round: Unsigned,
    pub solo_round: Unsigned,
    pub active: bool,
    pub locked_until: Unsigned,
    pub state_hash: Vec<u8>,
}
impl Version {
    pub fn of(channel: &Channel) -> Self {
        Self {
            round: channel.round.clone(),
            solo_round: channel.solo_round.clone(),
            active: channel.is_active(),
            locked_until: channel.locked_until.clone(),
            state_hash: channel.state_hash.clone(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Previous {
    Unknown,
    Version(Version),
    // Native previous state is normally a map, not the version tuple itself.
    // Its direct term comparison marks even an unchanged tuple as changed.
    Stored,
}
#[derive(Debug, Clone)]
pub struct Latest {
    pub block: Hash256,
    pub transaction: Arc<Signed>,
}
#[derive(Debug, Clone)]
pub struct Status {
    pub channel: Arc<Channel>,
    pub version: Version,
    pub changed: bool,
    pub latest: Option<Latest>,
}
impl Status {
    pub fn basic(channel: Arc<Channel>, previous: &Previous) -> Self {
        let version = Version::of(&channel);
        let changed = !matches!(previous, Previous::Version(old) if old == &version);
        Self {
            channel,
            version,
            changed,
            latest: None,
        }
    }
    pub fn locked_until(&self) -> Option<&Unsigned> {
        (!self.version.active).then_some(&self.channel.locked_until)
    }
    pub fn change(&self, channel_id: [u8; 32]) -> Result<Option<Change>, MissingLatest> {
        if !self.changed {
            return Ok(None);
        }
        Ok(Some(Change {
            kind: if self.version.active {
                ChangeKind::Changed
            } else {
                ChangeKind::Closing
            },
            channel_id,
            channel: self.channel.clone(),
            latest: self.latest.clone().ok_or(MissingLatest)?,
        }))
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissingLatest;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    Changed,
    Closing,
}
#[derive(Debug, Clone)]
pub struct Change {
    pub kind: ChangeKind,
    pub channel_id: [u8; 32],
    pub channel: Arc<Channel>,
    pub latest: Latest,
}
impl Change {
    pub fn transaction_hash(&self) -> Hash256 {
        self.latest.transaction.hash()
    }
}
#[derive(Debug, Clone)]
pub struct Unlocked {
    pub channel_id: [u8; 32],
    // Native channel_unlocked embeds the full status map in its channel field,
    // rather than the raw channel record used by change/closing callbacks.
    pub status: Status,
    pub block: Hash256,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosedAt {
    pub block: Hash256,
    pub height: Unsigned,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosedFields {
    pub transaction_type: TransactionKind,
    pub transaction_hash: Hash256,
    pub block: Hash256,
    pub height: Unsigned,
}
#[derive(Debug, Clone)]
pub struct CloseInfo<X> {
    // Caller-owned extra request fields. Standard event fields below override
    // their previous values when a closed callback is constructed.
    pub extra: Option<X>,
    pub fields: Option<ClosedFields>,
    pub closed_at: Option<ClosedAt>,
}
#[derive(Debug, Clone)]
pub struct Closed<X> {
    pub extra: Option<X>,
    pub fields: ClosedFields,
    pub closed_at: Option<ClosedAt>,
    pub transaction: Arc<Signed>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Key<C> {
    pub channel: [u8; 32],
    pub client: C,
}
struct Entry<C> {
    key: Key<C>,
    transaction: Hash256,
}

// The native watcher shares one log across all clients/channels. The two
// generations rotate at ten entries each; this is not a per-client LRU.
pub struct Log<C> {
    current: Vec<Entry<C>>,
    previous: Vec<Entry<C>>,
}
impl<C> Default for Log<C> {
    fn default() -> Self {
        Self {
            current: Vec::new(),
            previous: Vec::new(),
        }
    }
}
impl<C: Eq> Log<C> {
    pub fn len(&self) -> usize {
        self.current.len() + self.previous.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn deliver<E>(
        &mut self,
        key: Key<C>,
        transaction: Hash256,
        send: impl FnOnce() -> Result<(), E>,
    ) -> Result<bool, E> {
        if self
            .current
            .iter()
            .rev()
            .chain(self.previous.iter().rev())
            .find(|entry| entry.key == key)
            .is_some_and(|entry| entry.transaction == transaction)
        {
            return Ok(false);
        }
        // Failed delivery must not suppress a later successful attempt.
        send()?;
        if self.current.len() >= 10 {
            self.previous = std::mem::take(&mut self.current);
        }
        self.current.push(Entry { key, transaction });
        Ok(true)
    }
    pub fn closed<X: Clone, E>(
        &mut self,
        key: Key<C>,
        request: &mut CloseInfo<X>,
        fields: ClosedFields,
        transaction: Arc<Signed>,
        send: impl FnOnce(Closed<X>) -> Result<(), E>,
    ) -> Result<bool, E> {
        let report = Closed {
            extra: request.extra.clone(),
            closed_at: request.closed_at.clone(),
            fields: fields.clone(),
            transaction,
        };
        let sent = self.deliver(key, fields.transaction_hash, || send(report))?;
        // Native closed handling updates request metadata even when suppressed.
        // It replaces extra request fields and stamps closed_at after reporting.
        *request = CloseInfo {
            extra: None,
            closed_at: Some(ClosedAt {
                block: fields.block,
                height: fields.height.clone(),
            }),
            fields: Some(fields),
        };
        Ok(sent)
    }
}

#[cfg(test)]
mod tests;
