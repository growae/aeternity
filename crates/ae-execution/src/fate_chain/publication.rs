// aefa_chain_api:final_trees / aeprimop_state:cache_write_through, fa2a6d7.
// Copyright (c) 2019, Aeternity Anstalt. ISC notice in repository LICENSE.
use super::{Error, remote::State};
use ae_state::{Trees, calls::Calls, channels::Channels, names::Names, oracles::Oracles};
use ae_trie::{NodeReader, NodeWriter};
use ae_types::Hash256;
use ae_vm_fate::{
    Limits,
    machine::{Exception, program::remote::HostFailure},
};
use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
};

type Roots = (Option<Hash256>, Option<Hash256>);
pub(super) trait Indexed {
    fn indexed_roots(&self) -> Roots;
}
impl<S: NodeReader, C: NodeReader> Indexed for Names<S, C> {
    fn indexed_roots(&self) -> Roots {
        (self.root_hash(), self.cache_root_hash())
    }
}
impl<S: NodeReader, C: NodeReader> Indexed for Oracles<S, C> {
    fn indexed_roots(&self) -> Roots {
        (self.root_hash(), self.cache_root_hash())
    }
}

// A projection belongs to both the invocation's original tree and its
// working copy. The expiry index can change independently of the records.
#[derive(Debug, PartialEq, Eq)]
struct Projection {
    base: Roots,
    working: Roots,
}
impl Projection {
    fn new<I: Indexed>(base: &I, working: &I) -> Self {
        Self {
            base: base.indexed_roots(),
            working: working.indexed_roots(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Cache<T> {
    records: T,
    projected: Option<Arc<Projection>>,
}
impl<T> Deref for Cache<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.records
    }
}
impl<T> DerefMut for Cache<T> {
    fn deref_mut(&mut self) -> &mut T {
        // A read miss can add a normalized record. Invalidate on
        // mutable access, including edits that leave the map sizes unchanged.
        self.projected = None;
        &mut self.records
    }
}
impl<T> Cache<T> {
    pub(super) fn matches<I: Indexed>(&self, base: &I, working: &I) -> bool {
        self.projected.as_deref() == Some(&Projection::new(base, working))
    }
    pub(super) fn mark_projected<I: Indexed>(&mut self, base: &I, working: &I) {
        self.projected = Some(Arc::new(Projection::new(base, working)));
    }
}

impl<A: NodeWriter + Clone, C: NodeWriter + Clone> State<A, C> {
    // Project the local invocation cache without mutating it. Call/channel
    // trees are carried through unchanged; on-chain fallback caches are not
    // part of an off-chain invocation's output. This is not a durable commit
    // or transaction acceptance: the caller must select success/rollback.
    pub fn final_trees(
        &self,
        calls: &Calls<C>,
        channels: &Channels<C>,
        limits: Limits,
    ) -> Result<(Trees<A, C>, Limits), HostFailure<Error>> {
        let remaining = self.contract_cache.budget(limits)?;
        let remaining = self.name_cache.budget(remaining)?;
        let remaining = self.oracle_reads.budget(remaining)?;
        let contracts = self.contract_cache.materialize(&self.contracts, limits)?;
        // A host operation can already have published its entire cache.
        // Reads and restored snapshots can invalidate either projection.
        let names = match self.name_base.as_ref() {
            Some(base) if self.name_cache.matches(base, &self.names) => self.names.clone(),
            base => {
                let mut names = base.unwrap_or(&self.names).clone();
                self.name_cache
                    .flush(&mut names)
                    .map_err(|error| match error {
                        HostFailure::Backend(Error::Names(
                            ae_state::names::Error::AlreadyPresent,
                        )) => HostFailure::Exception(Exception::Native("already_present")),
                        error => error,
                    })?;
                names
            }
        };
        let oracles = match self.oracle_base.as_ref() {
            Some(base) if self.oracle_reads.matches(base, &self.oracles) => self.oracles.clone(),
            base => {
                let mut tree = base.unwrap_or(&self.oracles).clone();
                self.oracle_reads.flush(&mut tree)?;
                tree
            }
        };
        Ok((
            Trees {
                accounts: self.accounts.clone(),
                calls: calls.clone(),
                channels: channels.clone(),
                contracts,
                names,
                oracles,
            },
            remaining,
        ))
    }
}
