// aesc_chain_watcher:log_tx_ and aesc_window:new(30), aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use ae_tx::TransactionKind;
use ae_types::Hash256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event {
    pub channel: [u8; 32],
    pub transaction: Hash256,
    pub kind: TransactionKind,
}
struct Block {
    hash: Hash256,
    events: Vec<Event>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceLimit;
pub struct Log {
    current: Vec<Block>,
    previous: Vec<Block>,
    events: usize,
    limit: usize,
}
impl Default for Log {
    fn default() -> Self {
        Self::new(65_536)
    }
}
impl Log {
    pub fn new(event_limit: usize) -> Self {
        Self {
            current: vec![],
            previous: vec![],
            events: 0,
            limit: event_limit,
        }
    }
    pub fn events(&self) -> usize {
        self.events
    }
    pub fn blocks(&self) -> usize {
        self.current.len() + self.previous.len()
    }
    pub fn for_block(&self, hash: Hash256) -> Option<&[Event]> {
        self.current
            .iter()
            .rev()
            .chain(self.previous.iter().rev())
            .find(|block| block.hash == hash)
            .map(|block| block.events.as_slice())
    }
    pub fn record(&mut self, hash: Hash256, event: Event) -> Result<(), ResourceLimit> {
        if let Some(block) = self
            .current
            .iter_mut()
            .rev()
            .chain(self.previous.iter_mut().rev())
            .find(|block| block.hash == hash)
        {
            // Native de-duplicates by transaction hash for the entire block,
            // even if a duplicate names another channel or transaction kind.
            if block
                .events
                .iter()
                .any(|e| e.transaction == event.transaction)
            {
                return Ok(());
            }
            if self.events >= self.limit {
                return Err(ResourceLimit);
            }
            block.events.push(event);
            self.events += 1;
            return Ok(());
        }
        let rotate = self.current.len() >= 30;
        let evicted = if rotate {
            self.previous.iter().map(|block| block.events.len()).sum()
        } else {
            0
        };
        let count = (self.events - evicted)
            .checked_add(1)
            .filter(|n| *n <= self.limit)
            .ok_or(ResourceLimit)?;
        if rotate {
            self.previous = std::mem::take(&mut self.current);
        }
        self.current.push(Block {
            hash,
            events: vec![event],
        });
        self.events = count;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
