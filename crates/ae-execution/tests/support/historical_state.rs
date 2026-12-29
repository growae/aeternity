use super::{J, Trees, bytes, key};
use ae_state::StateRoots;
use ae_trie::{MemoryStore, NodeWriter};
use ae_types::Hash256;

pub(super) fn roots(state: &Trees) -> (StateRoots, Option<Hash256>, Option<Hash256>) {
    (
        state.roots(),
        state.names.cache_root_hash(),
        state.oracles.cache_root_hash(),
    )
}

// The nodes cover reads made by these transactions. Unrelated subtrees
// retain their committed hashes without requiring a full database.
pub(super) fn open(witness: &J, commitment: [u8; 32]) -> Trees {
    open_with_nodes(&witness["roots"], commitment, nodes(witness))
}

pub(super) fn nodes(witness: &J) -> MemoryStore {
    let mut db = MemoryStore::default();
    for encoded in witness["nodes"].as_array().unwrap() {
        let node = bytes(encoded);
        db.put_node(ae_crypto::blake2b_256(&node), node).unwrap();
    }
    db
}

pub(super) fn open_with_nodes(roots: &J, commitment: [u8; 32], db: MemoryStore) -> Trees {
    let root = |name: &str| {
        let v = &roots[name];
        (!v.is_null()).then(|| Hash256(key(v)))
    };
    let r = StateRoots {
        accounts: root("accounts"),
        calls: root("calls"),
        channels: root("channels"),
        contracts: root("contracts"),
        names: root("names"),
        oracles: root("oracles"),
    };
    assert_eq!(r.hash().0, commitment);
    Trees::from_roots_lazy(&r, root("name_expiry"), root("oracle_expiry"), db)
}
