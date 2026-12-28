use super::*;
use crate::{
    Trees, accounts::Accounts, calls::Calls, channels::Channels, contracts::Contracts,
    names::Names, oracles::Oracles,
};

impl<A: NodeReader, S: NodeReader> Trees<A, S> {
    pub fn serialize_to_client(&self, limits: Limits) -> Result<String, Error> {
        Ok(ae_codec::api::encode(
            ae_codec::api::ApiType::StateTrees,
            &self.serialize_to_binary(limits)?,
        ))
    }
    pub fn serialize_to_binary(&self, limits: Limits) -> Result<Vec<u8>, Error> {
        let b = Budget::new(limits);
        let fields = vec![
            (
                "contracts",
                FieldType::Binary,
                Value::Binary(mtree::serialize(
                    self.contracts.tree(),
                    ObjectTag::ContractsMtree,
                    "contracts",
                    &b,
                )?),
            ),
            (
                "calls",
                FieldType::Binary,
                Value::Binary(mtree::serialize(
                    self.calls.tree(),
                    ObjectTag::CallsMtree,
                    "calls",
                    &b,
                )?),
            ),
            (
                "channels",
                FieldType::Binary,
                Value::Binary(mtree::serialize(
                    self.channels.tree(),
                    ObjectTag::ChannelsMtree,
                    "channels",
                    &b,
                )?),
            ),
            (
                "ns",
                FieldType::Binary,
                Value::Binary(mtree::serialize(
                    self.names.tree(),
                    ObjectTag::NameserviceMtree,
                    "mtree",
                    &b,
                )?),
            ),
            (
                "oracles",
                FieldType::Binary,
                Value::Binary(mtree::serialize(
                    self.oracles.tree(),
                    ObjectTag::OraclesMtree,
                    "otree",
                    &b,
                )?),
            ),
            (
                "accounts",
                FieldType::Binary,
                Value::Binary(mtree::serialize(
                    self.accounts.tree(),
                    ObjectTag::AccountsMtree,
                    "accounts",
                    &b,
                )?),
            ),
        ];
        let out = encode(ObjectTag::StateTrees, fields)?;
        b.charge(out.len())?;
        Ok(out)
    }
}
// StateTrees v0 omits both expiry tries. A deadline can outlive the
// corresponding object, so the current objects cannot recover these indexes.
#[derive(Debug, Clone, Copy)]
pub struct ExpiryKeys<'a> {
    pub root: Option<ae_types::Hash256>,
    // Raw encoded keys in strictly increasing order. Every value is <<0>>.
    pub keys: &'a [Vec<u8>],
}

impl ExpiryKeys<'_> {
    fn restore<S: NodeWriter>(self, store: S, b: &Budget) -> Result<Trie<S>, Error> {
        let mut index = ExpiryIndex::default();
        let mut previous: &[u8] = &[];
        for key in self.keys {
            if key.as_slice() <= previous {
                return Err(Error::InvalidValue);
            }
            index.add(key, b)?;
            previous = key;
        }
        let tree = index.finish(store, b)?;
        if tree.root_hash() != self.root {
            return Err(Error::WrongRootHash);
        }
        Ok(tree)
    }
}

#[derive(Clone, Copy)]
enum Indexes<'a> {
    Rebuild(Config<'a>),
    Exact {
        names: ExpiryKeys<'a>,
        oracles: ExpiryKeys<'a>,
    },
}

impl Trees {
    // Restore an in-memory snapshot using independently trusted roots for
    // all eight tries. The block commitment covers only the six main roots.
    // Keep object bytes opaque, including auctions and stale deadlines.
    pub fn deserialize_with_expiry_indexes(
        bytes: &[u8],
        expected: &crate::StateRoots,
        names: ExpiryKeys<'_>,
        oracles: ExpiryKeys<'_>,
        limits: Limits,
    ) -> Result<Self, Error> {
        if names.keys.len().saturating_add(oracles.keys.len()) > limits.max_entries {
            return Err(Error::ResourceLimit);
        }
        let mut remaining = limits
            .max_input_bytes
            .checked_sub(bytes.len())
            .ok_or(Error::ResourceLimit)?;
        for key in names.keys.iter().chain(oracles.keys) {
            remaining = remaining
                .checked_sub(key.len())
                .ok_or(Error::ResourceLimit)?;
        }
        let trees = Self::deserialize_with_budget(
            bytes,
            Default::default(),
            Default::default(),
            Indexes::Exact { names, oracles },
            Budget::new(limits),
        )?;
        if trees.roots() != *expected {
            return Err(Error::WrongRootHash);
        }
        Ok(trees)
    }

    // Native force-progress errors print the in-memory node maps, including
    // superseded roots. Restrict that extra work to diagnostic reconstruction.
    pub fn deserialize_for_diagnostics(bytes: &[u8], config: Config<'_>) -> Result<Self, Error> {
        let budget = Budget {
            preserve_cache_history: true,
            ..Budget::new(config.limits)
        };
        Self::deserialize_with_budget(
            bytes,
            Default::default(),
            Default::default(),
            Indexes::Rebuild(config),
            budget,
        )
    }
}

impl<A: NodeWriter, S: NodeWriter + Clone> Trees<A, S> {
    pub fn deserialize_from_binary(
        bytes: &[u8],
        accounts_store: A,
        state_store: S,
        config: Config<'_>,
    ) -> Result<Self, Error> {
        Self::deserialize_with_budget(
            bytes,
            accounts_store,
            state_store,
            Indexes::Rebuild(config),
            Budget::new(config.limits),
        )
    }

    fn deserialize_with_budget(
        bytes: &[u8],
        accounts_store: A,
        state_store: S,
        indexes: Indexes<'_>,
        b: Budget,
    ) -> Result<Self, Error> {
        let fields = b.decode(
            bytes,
            ObjectTag::StateTrees,
            &[
                FieldType::Binary,
                FieldType::Binary,
                FieldType::Binary,
                FieldType::Binary,
                FieldType::Binary,
                FieldType::Binary,
            ],
        )?;
        let mut fields = fields.into_iter();
        let mut next = || match fields.next() {
            Some(Value::Binary(bytes)) => Ok(bytes),
            _ => Err(Error::InvalidValue),
        };
        let c = mtree::deserialize(&next()?, ObjectTag::ContractsMtree, state_store.clone(), &b)?;
        let calls = mtree::deserialize(&next()?, ObjectTag::CallsMtree, state_store.clone(), &b)?;
        let channels = Channels::from(mtree::deserialize(
            &next()?,
            ObjectTag::ChannelsMtree,
            state_store.clone(),
            &b,
        )?);
        let n = mtree::deserialize(
            &next()?,
            ObjectTag::NameserviceMtree,
            state_store.clone(),
            &b,
        )?;
        let names = match indexes {
            Indexes::Rebuild(config) => Names::from_transport(n, state_store.clone(), config, &b)?,
            Indexes::Exact { names, .. } => {
                let cache = names.restore(state_store.clone(), &b)?;
                Names::from_roots(
                    n.root_hash(),
                    cache.root_hash(),
                    n.into_store(),
                    cache.into_store(),
                )?
            }
        };
        let o = mtree::deserialize(&next()?, ObjectTag::OraclesMtree, state_store.clone(), &b)?;
        let oracles = match indexes {
            Indexes::Rebuild(_) => Oracles::from_transport(o, state_store, &b)?,
            Indexes::Exact { oracles, .. } => {
                let cache = oracles.restore(state_store, &b)?;
                Oracles::from_roots(
                    o.root_hash(),
                    cache.root_hash(),
                    o.into_store(),
                    cache.into_store(),
                )?
            }
        };
        let a = mtree::deserialize(&next()?, ObjectTag::AccountsMtree, accounts_store, &b)?;
        Ok(Self {
            accounts: Accounts::from_root(a.root_hash(), a.into_store()).map_err(Error::from)?,
            calls: Calls::from_root(calls.root_hash(), calls.into_store()).map_err(Error::from)?,
            channels,
            contracts: Contracts::from_root(c.root_hash(), c.into_store()).map_err(Error::from)?,
            names,
            oracles,
        })
    }
}
