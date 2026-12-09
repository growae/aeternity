// aec_tx_gossip_cache, aeternity fa2a6d7. Copyright (c) 2018,
// Aeternity Anstalt. ISC: repository LICENSE.
use ae_types::{Hash256, Unsigned};
use num_bigint::BigInt;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

mod capacity;
pub use capacity::{Capacity, CapacityReadError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapacityUnavailable;
pub trait CapacitySource: Send + Sync {
    fn capacity(&self) -> Result<Arc<BigInt>, CapacityUnavailable>;
    // Existing integer sources keep their exact callback and allocation custody.
    // Typed sources override this reader; managed checks invoke it before hits.
    fn threshold(&self) -> Result<Arc<Capacity>, CapacityReadError> {
        self.capacity()
            .map(|value| Arc::new(Capacity::integer(value)))
            .map_err(|_| CapacityReadError::Unavailable)
    }
}
impl<F> CapacitySource for F
where
    F: Fn() -> Result<Arc<BigInt>, CapacityUnavailable> + Send + Sync,
{
    fn capacity(&self) -> Result<Arc<BigInt>, CapacityUnavailable> {
        self()
    }
}
pub fn fixed_capacity(value: BigInt) -> Arc<dyn CapacitySource> {
    let value = Arc::new(value);
    Arc::new(move || Ok(value.clone()))
}

pub type Transaction<'a> = Box<dyn FnOnce(&mut dyn FnMut(Hash256) -> bool) -> bool + 'a>;
// Service boundary for a callback whose local effects may roll back. Execute
// the operation exactly once; true commits all checks, false discards them.
// Unavailable caches supply a checker that always misses. Implementations
// must exclude concurrent cache mutations while staging/committing a view.
pub trait Transactional: Send + Sync {
    fn transact(&self, operation: Transaction<'_>);
    // Managed vote admission commits exactly one native cache check before
    // waiting for the shared queue. No checker/guard escapes this call.
    // An unavailable cache still supplies its ordinary miss fallback.
    fn check_once(&self, hash: Hash256) -> bool {
        let mut hit = false;
        self.transact(Box::new(|check| {
            hit = check(hash);
            true
        }));
        hit
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stats {
    pub hit: Unsigned,
    pub miss: Unsigned,
}
impl Default for Stats {
    fn default() -> Self {
        Self {
            hit: 0.into(),
            miss: 0.into(),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidCapacity,
    ResourceLimit,
    EmptyEviction,
    SourceBound,
}
#[derive(Debug, Clone)]
pub struct Cache {
    capacity: usize,
    limit: usize,
    queue: VecDeque<Hash256>,
    members: BTreeSet<Hash256>,
    stats: Stats,
}
impl Default for Cache {
    fn default() -> Self {
        Self::new(200, 100_000).expect("valid default cache bounds")
    }
}
impl Cache {
    pub fn new(capacity: usize, limit: usize) -> Result<Self, Error> {
        if capacity == 0 {
            return Err(Error::InvalidCapacity);
        }
        if capacity > limit {
            return Err(Error::ResourceLimit);
        }
        Ok(Self {
            capacity,
            limit,
            queue: Default::default(),
            members: Default::default(),
            stats: Default::default(),
        })
    }
    pub fn check(&mut self, hash: Hash256) -> bool {
        self.check_with_capacity(hash, &BigInt::from(self.capacity))
            .expect("validated fixed capacity")
    }
    pub fn check_with_capacity(&mut self, hash: Hash256, capacity: &BigInt) -> Result<bool, Error> {
        self.check_at(hash, |count| BigInt::from(count) >= *capacity)
    }
    pub fn check_with_threshold(
        &mut self,
        hash: Hash256,
        capacity: &Capacity,
    ) -> Result<bool, Error> {
        self.check_at(hash, |count| capacity.reached(count))
    }
    fn check_at(
        &mut self,
        hash: Hash256,
        reached: impl FnOnce(usize) -> bool,
    ) -> Result<bool, Error> {
        if self.members.contains(&hash) {
            self.stats.hit = self.stats.hit.add(&1.into());
            return Ok(true);
        }
        // Changing the configured size does not trim existing entries. On a
        // miss the original evicts just one and keeps its previous size.
        if reached(self.queue.len()) {
            let old = self.queue.pop_front().ok_or(Error::EmptyEviction)?;
            self.members.remove(&old);
        } else if self.queue.len() >= self.limit {
            return Err(Error::ResourceLimit);
        }
        self.members.insert(hash);
        self.queue.push_back(hash);
        self.stats.miss = self.stats.miss.add(&1.into());
        Ok(false)
    }
    pub fn reconfigure(&mut self, capacity: usize) -> Result<(), Error> {
        if capacity == 0 {
            return Err(Error::InvalidCapacity);
        }
        if capacity > self.limit {
            return Err(Error::ResourceLimit);
        }
        self.capacity = capacity;
        Ok(())
    }
    pub fn reset(&mut self) {
        self.queue.clear();
        self.members.clear();
        self.stats = Default::default();
    }
    pub fn stats(&self) -> &Stats {
        &self.stats
    }
    pub fn len(&self) -> usize {
        self.queue.len()
    }
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
    pub fn capacity(&self) -> usize {
        self.capacity
    }
    pub fn entries(&self) -> impl Iterator<Item = Hash256> + '_ {
        self.queue.iter().copied()
    }
}
#[cfg(test)]
mod tests;
