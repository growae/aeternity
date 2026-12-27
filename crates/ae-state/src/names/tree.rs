// Aeternity fa2a6d7, aens_state_tree. Both main and expiry-index roots matter
// for persistence; only the main root enters the six-tree state commitment.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice in repository LICENSE.
use super::{
    Auction, Commitment, Error, Name, NamePointerResolver, NameResolver,
    cache::{self, Kind},
};
use ae_protocol::{Protocol, names as rules};
use ae_trie::{MemoryStore, Nibbles, NodeReader, NodeWriter, Trie, Value};
use ae_types::{AccountPublicKey, Hash256, IdTag, Unsigned};

#[derive(Debug, Clone)]
pub struct Names<S = MemoryStore, C = MemoryStore> {
    tree: Trie<S>,
    cache: Trie<C>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockedFee {
    pub amount: Unsigned,
}
impl Default for Names {
    fn default() -> Self {
        Self::new(MemoryStore::default(), MemoryStore::default())
    }
}
impl<S: NodeReader, C: NodeReader> Names<S, C> {
    pub fn new(store: S, cache_store: C) -> Self {
        Self {
            tree: Trie::new(store),
            cache: Trie::new(cache_store),
        }
    }
    pub fn from_roots(
        root: Option<Hash256>,
        cache_root: Option<Hash256>,
        store: S,
        cache_store: C,
    ) -> Result<Self, Error> {
        Ok(Self {
            tree: Trie::from_root(root, store)?,
            cache: Trie::from_root(cache_root, cache_store)?,
        })
    }
    pub fn root_hash(&self) -> Option<Hash256> {
        self.tree.root_hash()
    }
    pub(crate) fn from_roots_lazy(
        root: Option<Hash256>,
        cache: Option<Hash256>,
        store: S,
        cache_store: C,
    ) -> Self {
        Self {
            tree: Trie::from_root_lazy(root, store),
            cache: Trie::from_root_lazy(cache, cache_store),
        }
    }
    pub fn cache_root_hash(&self) -> Option<Hash256> {
        self.cache.root_hash()
    }
    pub fn tree(&self) -> &Trie<S> {
        &self.tree
    }
    pub fn cache(&self) -> &Trie<C> {
        &self.cache
    }
    pub fn name(&self, hash: [u8; 32]) -> Result<Option<Name>, Error> {
        bytes(&self.tree, &hash)?
            .map(|b| Name::deserialize(hash, &b))
            .transpose()
    }
    pub fn commitment(&self, hash: [u8; 32]) -> Result<Option<Commitment>, Error> {
        bytes(&self.tree, &hash)?
            .map(|b| Commitment::deserialize(hash, &b))
            .transpose()
    }
    pub fn auction(&self, hash: [u8; 33]) -> Result<Option<Auction>, Error> {
        bytes(&self.tree, &hash)?
            .map(|b| Auction::deserialize(hash, &b))
            .transpose()
    }
    pub fn auctions(&self) -> impl Iterator<Item = Result<Auction, Error>> + '_ {
        self.tree.iter().filter_map(|item| match item {
            Err(e) => Some(Err(e.into())),
            Ok((key, value)) if key.as_slice().len() > 64 => Some((|| {
                let hash = byte_key(&key)?
                    .try_into()
                    .map_err(|_| Error::InvalidValue)?;
                let Value::Bytes(encoded) = value else {
                    return Err(Error::InvalidValue);
                };
                Auction::deserialize(hash, &encoded)
            })()),
            Ok(_) => None,
        })
    }
}
impl<S: NodeReader, C: NodeReader> NameResolver for Names<S, C> {
    fn resolve_account(&self, hash: [u8; 32]) -> Result<AccountPublicKey, Error> {
        self.tree.resolve_account(hash)
    }
}
impl<S: NodeReader, C: NodeReader> NamePointerResolver for Names<S, C> {
    fn resolve_id(&self, hash: [u8; 32], pointer: &[u8]) -> Result<ae_types::Id, Error> {
        self.tree.resolve_id(hash, pointer)
    }
}
impl<S: NodeWriter, C: NodeWriter> Names<S, C> {
    pub(crate) fn from_transport(
        tree: Trie<S>,
        cache_store: C,
        config: crate::transport::Config<'_>,
        budget: &crate::transport::Budget,
    ) -> Result<Self, crate::transport::Error> {
        use crate::transport::Error as E;
        use ae_codec::object::ObjectTag;
        let mut cache_tree = Trie::new(crate::transport::WriteBudget {
            store: cache_store,
            budget,
        });
        for row in tree.iter() {
            let (key, value) = row?;
            let key = crate::transport::byte_key(&key)?;
            budget.entry(&key)?;
            // Import reads TTL only; the original ID constructor accepts arbitrary binary keys.
            let hash = [0; 32];
            let Value::Bytes(bytes) = value else {
                return Err(E::InvalidValue);
            };
            let (ttl, kind) = match budget.envelope(&bytes)?.tag {
                ObjectTag::Name => {
                    let n = Name::deserialize(hash, &bytes).map_err(E::from)?;
                    if std::str::from_utf8(&n.status).map_or(true, |s| s.chars().count() > 255) {
                        return Err(E::InvalidExistingAtom(n.status));
                    }
                    if !matches!(n.status.as_slice(), b"claimed" | b"revoked") {
                        let atoms = config
                            .existing_name_status_atoms
                            .ok_or_else(|| E::MissingAtomProfile(n.status.clone()))?;
                        if !atoms.contains(&n.status) {
                            return Err(E::InvalidExistingAtom(n.status));
                        }
                    }
                    (n.expires_by, Kind::Name)
                }
                ObjectTag::NameCommitment => (
                    Commitment::deserialize(hash, &bytes)
                        .map_err(E::from)?
                        .expires_by,
                    Kind::Commitment,
                ),
                // The original import does not recognize name_auction.
                _ => return Err(E::InvalidValue),
            };
            let index = cache::encode(&ttl, &key, kind);
            budget.entry(&index)?;
            budget.charge(index.len())?;
            cache_tree.put(&Nibbles::from_bytes(&index), Value::Bytes(vec![0]))?;
        }
        Ok(Self {
            tree,
            cache: crate::transport::finish_import(cache_tree)?,
        })
    }
    // Compose with the account transaction when applying auction fee locks.
    // Failed operations retain old roots; unreachable writes can later be GC'd.
    pub fn transaction<T, E>(
        &mut self,
        action: impl FnOnce(&mut Self) -> Result<T, E>,
    ) -> Result<T, E> {
        let (main, cache) = (self.tree.savepoint(), self.cache.savepoint());
        let result = action(self);
        if result.is_err() {
            self.tree.rollback(main);
            self.cache.rollback(cache);
        }
        result
    }
    fn enter(
        &mut self,
        hash: &[u8],
        encoded: Vec<u8>,
        ttl: &Unsigned,
        kind: Kind,
    ) -> Result<(), Error> {
        self.transaction(|state| {
            state.cache.put(
                &Nibbles::from_bytes(&cache::encode(ttl, hash, kind)),
                Value::Bytes(vec![0]),
            )?;
            state
                .tree
                .put(&Nibbles::from_bytes(hash), Value::Bytes(encoded))?;
            Ok(())
        })
    }
    pub fn enter_name(&mut self, name: &Name) -> Result<(), Error> {
        self.enter(&name.hash, name.serialize()?, &name.expires_by, Kind::Name)
    }
    pub fn insert_commitment(&mut self, commitment: &Commitment) -> Result<(), Error> {
        if self
            .tree
            .get(&Nibbles::from_bytes(&commitment.hash))?
            .is_some()
        {
            return Err(Error::AlreadyPresent);
        }
        self.write_commitment(commitment)
    }
    // A preclaim must decode an existing object before reporting a duplicate.
    // Keep this separate from raw insertion, which rejects any occupied key.
    pub fn try_preclaim(&mut self, commitment: &Commitment) -> Result<bool, Error> {
        if self.commitment(commitment.hash)?.is_some() {
            return Ok(false);
        }
        self.write_commitment(commitment)?;
        Ok(true)
    }
    fn write_commitment(&mut self, commitment: &Commitment) -> Result<(), Error> {
        self.enter(
            &commitment.hash,
            commitment.serialize()?,
            &commitment.expires_by,
            Kind::Commitment,
        )
    }
    pub fn enter_auction(&mut self, auction: &Auction) -> Result<(), Error> {
        self.enter(
            &auction.hash(),
            auction.serialize()?,
            &auction.expires_by,
            Kind::Auction,
        )
    }
    // Deletions deliberately leave old expiry-index entries, as in Erlang.
    pub fn delete_name(&mut self, hash: [u8; 32]) -> Result<(), Error> {
        self.delete(&hash)
    }
    pub fn delete_commitment(&mut self, hash: [u8; 32]) -> Result<(), Error> {
        self.delete(&hash)
    }
    pub fn delete_auction(&mut self, hash: [u8; 33]) -> Result<(), Error> {
        self.delete(&hash)
    }
    fn delete(&mut self, hash: &[u8]) -> Result<(), Error> {
        self.tree.delete(&Nibbles::from_bytes(hash))?;
        Ok(())
    }
    pub fn prune(&mut self, next_height: u64, protocol: Protocol) -> Result<Vec<LockedFee>, Error> {
        let Some(previous) = next_height.checked_sub(1) else {
            return Ok(Vec::new());
        };
        let previous: Unsigned = previous.into();
        self.transaction(|state| {
            let mut expired = Vec::new();
            // Capture all values before applying actions. Re-reading updated
            // values while pruning would change the original stale-entry rules.
            for item in state.cache.iter() {
                let (key, value) = item?;
                if value != Value::Bytes(vec![0]) {
                    return Err(Error::InvalidCache);
                }
                let (height, hash, kind) = cache::decode(&byte_key(&key)?)?;
                if height > previous {
                    break;
                }
                expired.push((key, hash.clone(), kind, bytes(&state.tree, &hash)?));
            }
            for (key, _, _, _) in &expired {
                state.cache.delete(key)?;
            }
            let mut locks = Vec::new();
            for (_, hash, kind, encoded) in expired {
                let Some(encoded) = encoded else {
                    continue;
                };
                match kind {
                    Kind::Commitment => {
                        let hash = hash.try_into().map_err(|_| Error::InvalidValue)?;
                        Commitment::deserialize(hash, &encoded)?;
                        state.delete_commitment(hash)?;
                    }
                    Kind::Name => {
                        let hash = hash.try_into().map_err(|_| Error::InvalidValue)?;
                        let expired = Name::deserialize(hash, &encoded)?;
                        if expired.expires_by != previous {
                            continue;
                        }
                        match expired.status.as_slice() {
                            b"claimed" => {
                                let mut current = state.name(hash)?.ok_or(Error::NameNotFound)?;
                                current.status = b"revoked".to_vec();
                                current.expires_by = previous.add(&rules::PROTECTION_PERIOD.into());
                                state.enter_name(&current)?;
                            }
                            b"revoked" => state.delete_name(hash)?,
                            _ => return Err(Error::InvalidValue),
                        }
                    }
                    Kind::Auction => {
                        let hash = hash.try_into().map_err(|_| Error::InvalidValue)?;
                        let auction = Auction::deserialize(hash, &encoded)?;
                        if auction.expires_by != previous {
                            continue;
                        }
                        if auction.bidder.tag != IdTag::Account {
                            return Err(Error::InvalidValue);
                        }
                        let name = Name::new(
                            auction.name_hash,
                            AccountPublicKey(auction.bidder.value),
                            previous.add(&rules::max_expiration(protocol).into()),
                        );
                        state.delete_auction(hash)?;
                        state.enter_name(&name)?;
                        locks.push(LockedFee {
                            amount: auction.bid,
                        });
                    }
                }
            }
            Ok(locks)
        })
    }
}
fn bytes<S: NodeReader>(tree: &Trie<S>, hash: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    match tree.get(&Nibbles::from_bytes(hash))? {
        None => Ok(None),
        Some(Value::Bytes(b)) => Ok(Some(b)),
        Some(_) => Err(Error::InvalidValue),
    }
}
pub(super) fn byte_key(key: &Nibbles) -> Result<Vec<u8>, Error> {
    if !key.as_slice().len().is_multiple_of(2) {
        return Err(Error::InvalidValue);
    }
    Ok(key
        .as_slice()
        .chunks_exact(2)
        .map(|p| (p[0] << 4) | p[1])
        .collect())
}
