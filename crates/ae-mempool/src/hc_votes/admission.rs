// One native cache operation before managed Created/Received vote admission.
// This module performs no selected-state read, queue work or publication.
use super::*;
use std::sync::Arc;

pub enum Prepared {
    Cached,
    Miss(Miss),
}

// Deliberately not Clone. Only prepare() can construct a completed miss;
// consuming it after queue admission never consults a newer cache incarnation.
pub struct Miss {
    hash: Hash256,
    signed: Arc<SignedTransaction<Transaction>>,
    event: Event,
    encoded_bytes: usize,
}
impl Miss {
    pub fn hash(&self) -> Hash256 {
        self.hash
    }
    pub fn signed(&self) -> &Arc<SignedTransaction<Transaction>> {
        &self.signed
    }
    pub fn event(&self) -> Event {
        self.event
    }
    pub fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }
    pub fn validate(self, admission: &Admission<'_>) -> Result<Validated, Error> {
        // Encoding was bounded before the cache check with the captured local
        // caller limits. Actual vote validation occurs only after grant.
        if self.encoded_bytes > admission.limits.maximum_encoded_bytes {
            return Err(Error::ResourceLimit);
        }
        validate_vote(&self.signed, admission)?;
        Ok(Validated {
            miss: self,
            network: admission.network.clone(),
        })
    }
    pub fn into_signed(self) -> (Arc<SignedTransaction<Transaction>>, Event) {
        (self.signed, self.event)
    }
}

pub fn prepare(
    signed: Arc<SignedTransaction<Transaction>>,
    event: Event,
    limits: Limits,
    cache: &dyn crate::gossip::Transactional,
) -> Result<Prepared, Error> {
    let (hash, encoded_bytes) = encoded(&signed, limits)?;
    if cache.check_once(hash) {
        Ok(Prepared::Cached)
    } else {
        Ok(Prepared::Miss(Miss {
            hash,
            signed,
            event,
            encoded_bytes,
        }))
    }
}

// No public constructor and no Clone. A callback cannot reuse this proof for
// another publication after accepted or unknown completion.
pub struct Validated {
    miss: Miss,
    network: NetworkProfile,
}
impl Validated {
    pub fn network(&self) -> &NetworkProfile {
        &self.network
    }
    pub fn signed(&self) -> &Arc<SignedTransaction<Transaction>> {
        &self.miss.signed
    }
    pub fn event(&self) -> Event {
        self.miss.event
    }
    pub fn encoded_bytes(&self) -> usize {
        self.miss.encoded_bytes
    }
    pub(super) fn into_parts(self) -> (Arc<SignedTransaction<Transaction>>, Hash256, usize, Event) {
        (
            self.miss.signed,
            self.miss.hash,
            self.miss.encoded_bytes,
            self.miss.event,
        )
    }
}
