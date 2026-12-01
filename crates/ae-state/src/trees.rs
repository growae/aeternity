use crate::{
    StateRoots, accounts::Accounts, calls::Calls, channels::Channels, contracts::Contracts,
    names::Names, oracles::Oracles,
};
use ae_trie::{MemoryStore, NodeReader};

// A complete logical state includes the auxiliary expiry tries, even though
// they are excluded from the consensus commitment. Durable publication must
// retain all of these roots together.
#[derive(Debug, Clone)]
pub struct Trees<A = MemoryStore, S = MemoryStore> {
    pub accounts: Accounts<A>,
    pub calls: Calls<S>,
    pub channels: Channels<S>,
    pub contracts: Contracts<S>,
    pub names: Names<S, S>,
    pub oracles: Oracles<S, S>,
}
impl<A: NodeReader, S: NodeReader> Trees<A, S> {
    pub fn roots(&self) -> StateRoots {
        StateRoots {
            accounts: self.accounts.root_hash(),
            calls: self.calls.root_hash(),
            channels: self.channels.root_hash(),
            contracts: self.contracts.root_hash(),
            names: self.names.root_hash(),
            oracles: self.oracles.root_hash(),
        }
    }
}
impl<S: NodeReader + Clone> Trees<S, S> {
    // Preserve native read order and permit unrelated trees/caches to be
    // unavailable. This constructs a view, not proof that its roots exist.
    // Callers must authenticate the supplied state commitment separately.
    pub fn from_roots_lazy(
        roots: &StateRoots,
        names_cache: Option<ae_types::Hash256>,
        oracles_cache: Option<ae_types::Hash256>,
        store: S,
    ) -> Self {
        Self {
            accounts: Accounts::from_root_lazy(roots.accounts, store.clone()),
            calls: Calls::from_root_lazy(roots.calls, store.clone()),
            channels: ae_trie::Trie::from_root_lazy(roots.channels, store.clone()).into(),
            contracts: Contracts::from_root_lazy(roots.contracts, store.clone()),
            names: Names::from_roots_lazy(roots.names, names_cache, store.clone(), store.clone()),
            oracles: Oracles::from_roots_lazy(roots.oracles, oracles_cache, store.clone(), store),
        }
    }
}
