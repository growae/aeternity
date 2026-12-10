// aesc_chain_watcher TX_HISTORY ordered_set, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::Entry;
use ae_types::{Hash256, Unsigned};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Latest {
    pub height: Unsigned,
    pub entry: Entry,
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub entries: usize,
    pub bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            entries: 4096,
            bytes: 2 << 20,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    ResourceLimit,
    EmptyEntry,
}
type History = BTreeMap<(Unsigned, Hash256), Option<Hash256>>;
#[derive(Clone)]
pub struct Index {
    channels: BTreeMap<[u8; 32], History>,
    entries: usize,
    bytes: usize,
    limits: Limits,
}
// Per-entry accounting credit includes keys, value and tree overhead; it is not
// allocator RSS. Only the last transaction is needed by native readers.
fn credit(height: &Unsigned) -> Option<usize> {
    512usize.checked_add(height.as_bytes().len())
}
impl Default for Index {
    fn default() -> Self {
        Self::new(Default::default())
    }
}
impl Index {
    pub fn new(limits: Limits) -> Self {
        Self {
            channels: BTreeMap::new(),
            entries: 0,
            bytes: 0,
            limits,
        }
    }
    pub fn len(&self) -> usize {
        self.entries
    }
    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }
    pub fn retained_bytes(&self) -> usize {
        self.bytes
    }
    // Input transactions are chronological. Replacing a block overwrites its
    // history, including an empty value (which native latest lookup rejects).
    pub fn record(
        &mut self,
        channel: [u8; 32],
        height: Unsigned,
        block: Hash256,
        transactions: &[Hash256],
    ) -> Result<(), Error> {
        let key = (height, block);
        if let Some(value) = self
            .channels
            .get_mut(&channel)
            .and_then(|map| map.get_mut(&key))
        {
            *value = transactions.last().copied();
            return Ok(());
        }
        let bytes = credit(&key.0)
            .and_then(|size| self.bytes.checked_add(size))
            .filter(|n| *n <= self.limits.bytes)
            .ok_or(Error::ResourceLimit)?;
        let entries = self
            .entries
            .checked_add(1)
            .filter(|n| *n <= self.limits.entries)
            .ok_or(Error::ResourceLimit)?;
        // Retain canonical bytes without the caller's spare integer capacity.
        let height = Unsigned::from_field_bytes(key.0.as_bytes()).expect("canonical height");
        self.channels
            .entry(channel)
            .or_default()
            .insert((height, key.1), transactions.last().copied());
        self.entries = entries;
        self.bytes = bytes;
        Ok(())
    }
    pub fn latest(&self, channel: [u8; 32]) -> Result<Option<Latest>, Error> {
        let Some(((height, block), transaction)) = self
            .channels
            .get(&channel)
            .and_then(|map| map.last_key_value())
        else {
            return Ok(None);
        };
        Ok(Some(Latest {
            height: height.clone(),
            entry: Entry {
                block: *block,
                transaction: transaction.ok_or(Error::EmptyEntry)?,
            },
        }))
    }
    pub fn at_block(
        &self,
        channel: [u8; 32],
        height: &Unsigned,
        block: Hash256,
    ) -> Result<Option<Entry>, Error> {
        self.channels
            .get(&channel)
            .and_then(|entries| entries.get(&(height.clone(), block)))
            .map(|transaction| {
                Ok(Entry {
                    block,
                    transaction: transaction.ok_or(Error::EmptyEntry)?,
                })
            })
            .transpose()
    }
    // Native fork adjustment removes strictly higher entries only, and only
    // for channels selected by the caller's fork audit. Equal-height entries
    // remain even if their block is not on the newly selected branch.
    pub fn trim_after(&mut self, channels: &[[u8; 32]], height: &Unsigned) {
        for channel in channels {
            if let Some(map) = self.channels.get_mut(channel) {
                map.retain(|(at, _), _| {
                    if at <= height {
                        true
                    } else {
                        self.entries -= 1;
                        self.bytes -= credit(at).expect("admitted credit");
                        false
                    }
                });
                if map.is_empty() {
                    self.channels.remove(channel);
                }
            }
        }
    }
    pub fn remove_channel(&mut self, channel: [u8; 32]) {
        if let Some(map) = self.channels.remove(&channel) {
            self.entries -= map.len();
            self.bytes -= map
                .keys()
                .map(|(height, _)| credit(height).expect("admitted credit"))
                .sum::<usize>();
        }
    }
}

#[cfg(test)]
mod tests;
