// aec_next_nonce and aec_tx_pool account-index queries, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Strategy {
    Max,
    Continuity,
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub items: usize,
    pub bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            items: 100_000,
            bytes: 8 << 20,
        }
    }
}

// The first missing successor is unchanged by duplicate or stale nonces.
// Consume sorted index keys, preserving arbitrary-precision arithmetic.
fn continuity<'a>(state: &Unsigned, nonces: impl IntoIterator<Item = &'a Unsigned>) -> Unsigned {
    let mut next = state.add(&1.into());
    for nonce in nonces {
        match nonce.cmp(&next) {
            std::cmp::Ordering::Less => (),
            std::cmp::Ordering::Equal => next = next.add(&1.into()),
            std::cmp::Ordering::Greater => break,
        }
    }
    next
}
impl Pool {
    // Native peek(infinity) merges both ordered tables, retaining duplicates
    // after forced re-entry. Preflight the complete reply before cloning it;
    // a service limit must never silently turn this into a partial listing.
    pub fn pending(&self, limits: Limits) -> Result<Vec<Arc<Signed>>, Error> {
        self.pending_snapshot(None, limits, |_| Ok(()))
    }
    // Both views preflight the exact retained weight against one immutable
    // pool state. Give the caller a chance to reserve it before any Arc clone.
    pub fn pending_snapshot(
        &self,
        owner: Option<AccountPublicKey>,
        limits: Limits,
        reserve: impl FnOnce(usize) -> Result<(), Error>,
    ) -> Result<Vec<Arc<Signed>>, Error> {
        if owner.is_some() {
            return self.pending_prefix(owner, None, limits, reserve);
        }
        if self.len() > limits.items {
            return Err(Error::ResourceLimit);
        }
        let mut bytes = 0usize;
        for entry in self.active.values().chain(self.visited.values()) {
            bytes = bytes
                .checked_add(entry.bytes)
                .and_then(|n| n.checked_add(std::mem::size_of::<Arc<Signed>>()))
                .ok_or(Error::ResourceLimit)?;
            if bytes > limits.bytes {
                return Err(Error::ResourceLimit);
            }
        }
        reserve(bytes)?;
        Ok(self.peek(self.len(), None, None))
    }
    pub fn pending_account(
        &self,
        owner: AccountPublicKey,
        limits: Limits,
    ) -> Result<Vec<Arc<Signed>>, Error> {
        self.pending_prefix(Some(owner), None, limits, |_| Ok(()))
    }
    pub fn pending_before(
        &self,
        owner: Option<AccountPublicKey>,
        nonce: &Unsigned,
        limits: Limits,
    ) -> Result<Vec<Arc<Signed>>, Error> {
        self.pending_prefix(owner, Some(nonce), limits, |_| Ok(()))
    }
    fn pending_prefix(
        &self,
        owner: Option<AccountPublicKey>,
        before: Option<&Unsigned>,
        limits: Limits,
        reserve: impl FnOnce(usize) -> Result<(), Error>,
    ) -> Result<Vec<Arc<Signed>>, Error> {
        let entries = self
            .nonces
            .get(&owner)
            .into_iter()
            .flat_map(|nonces| nonces.iter())
            .take_while(|(nonce, _)| before.is_none_or(|bound| *nonce < bound))
            .flat_map(|(_, keys)| keys)
            .filter_map(|key| self.entry(key).map(|(_, entry)| entry));
        let mut bytes = 0usize;
        let mut count = 0;
        for entry in entries.clone() {
            bytes = bytes
                .checked_add(entry.bytes)
                .and_then(|n| n.checked_add(std::mem::size_of::<Arc<Signed>>()))
                .ok_or(Error::ResourceLimit)?;
            if count == limits.items || bytes > limits.bytes {
                return Err(Error::ResourceLimit);
            }
            count += 1;
        }
        reserve(bytes)?;
        let mut result = Vec::with_capacity(count);
        for entry in entries {
            result.push(entry.tx.clone());
        }
        Ok(result)
    }
    pub fn account_nonce(
        &self,
        owner: AccountPublicKey,
        state: &Unsigned,
        strategy: Strategy,
        limits: Limits,
    ) -> Result<Unsigned, Error> {
        let check = |value: Unsigned| {
            if value.as_bytes().len() > limits.bytes {
                Err(Error::ResourceLimit)
            } else {
                Ok(value)
            }
        };
        if state.as_bytes().len() >= limits.bytes {
            return Err(Error::ResourceLimit);
        }
        if strategy == Strategy::Max {
            let maximum = self.max_nonce(owner).unwrap_or(state).max(state);
            if maximum.as_bytes().len() >= limits.bytes {
                return Err(Error::ResourceLimit);
            }
            return check(maximum.add(&1.into()));
        }
        let nonces = self.nonces.get(&Some(owner));
        // The native list includes every transaction. Enforce the complete
        // list's item/nonce-byte budget, even when its first gap appears early.
        let mut count = 0usize;
        let mut bytes = state.as_bytes().len();
        if let Some(nonces) = nonces {
            for (nonce, keys) in nonces {
                count = count.checked_add(keys.len()).ok_or(Error::ResourceLimit)?;
                bytes = nonce
                    .as_bytes()
                    .len()
                    .checked_add(std::mem::size_of::<Unsigned>())
                    .and_then(|n| n.checked_mul(keys.len()))
                    .and_then(|n| n.checked_add(bytes))
                    .ok_or(Error::ResourceLimit)?;
                if count > limits.items || bytes > limits.bytes {
                    return Err(Error::ResourceLimit);
                }
            }
        }
        check(continuity(state, nonces.into_iter().flat_map(|n| n.keys())))
    }
}
