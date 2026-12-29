use ae_execution::{
    Context,
    transactions::{self, batch},
};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{StateRoots, Trees};
use ae_trie::{MemoryStore, Nibbles, NodeWriter, Value};
use ae_tx::{SignedTransaction, Transaction};
use ae_types::{Hash256, Unsigned};
use serde_json::Value as Json;

fn bytes(v: &Json) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}

fn hash(v: &Json) -> Hash256 {
    Hash256(bytes(v).try_into().unwrap())
}

fn opening(case: &Json, store: MemoryStore) -> Trees {
    let root = |i: usize| {
        let v = &case["input"][i];
        (v != "").then(|| hash(v))
    };
    let roots = StateRoots {
        accounts: root(0),
        calls: root(1),
        channels: root(2),
        contracts: root(3),
        names: root(4),
        oracles: root(5),
    };
    assert_eq!(roots.hash(), hash(&case["opening"]));
    Trees::from_roots_lazy(&roots, root(6), root(7), store)
}

fn commitments(case: &Json, trees: &Trees, after: bool) {
    let (record, index) = if after {
        ("after", "cache_after")
    } else {
        ("before", "cache_before")
    };
    for target in case["commitments"].as_array().unwrap() {
        let actual = trees.names.commitment(hash(&target["id"]).0).unwrap();
        let expected = target[record].as_u64().map(Unsigned::from);
        assert_eq!(actual.map(|c| c.expires_by), expected);
        let key = Nibbles::from_bytes(&bytes(&target["cache"]));
        assert_eq!(
            trees.names.cache().get(&key).unwrap(),
            target[index]
                .as_bool()
                .unwrap()
                .then(|| Value::Bytes(vec![0]))
        );
    }
}

// Each witness starts at the actual parent of a selected mainnet block.
// At a key boundary only the naming pruner runs. A microblock executes all
// its signed transactions and checks the full state commitment as well.
#[test]
fn older_deadlines_remove_replacements_and_claimed_entries_leave_stale_indexes() {
    let input: Json =
        serde_json::from_slice(include_bytes!("fixtures/roma_expiring_preclaims.json")).unwrap();
    let mut store = MemoryStore::default();
    for node in input["nodes"].as_array().unwrap() {
        let raw = bytes(node);
        store.put_node(ae_crypto::blake2b_256(&raw), raw).unwrap();
    }
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let mut removed_early = Vec::new();
    let mut stale = Vec::new();
    let mut signed_blocks = Vec::new();
    for case in input["cases"].as_array().unwrap() {
        let height = case["height"].as_u64().unwrap();
        let mut trees = opening(case, store.clone());
        commitments(case, &trees, false);
        if let Some(wires) = case["signed"].as_array() {
            let body: Vec<_> = wires
                .iter()
                .map(|v| {
                    let raw = bytes(v);
                    let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
                    assert_eq!(signed.encode(), raw);
                    signed
                })
                .collect();
            let ctx = Context::transaction(height, Protocol::Roma);
            let receipt =
                batch::apply_micro(&body, &mut trees, &ctx, &config, 6_000_000.into(), 0.into())
                    .unwrap();
            assert!(receipt.transactions.rejected.is_empty());
            assert_eq!(receipt.transactions.accepted.len(), body.len());
            assert_eq!(trees.roots().hash(), hash(&case["state"]));
            signed_blocks.push((height, body.len()));
        } else {
            let old = trees.roots();
            let expiry = trees.names.cache_root_hash();
            assert!(
                trees
                    .names
                    .prune(height, Protocol::Roma)
                    .unwrap()
                    .is_empty()
            );
            assert_ne!(expiry, trees.names.cache_root_hash());
            if trees.roots() == old {
                stale.push(height);
            } else {
                for target in case["commitments"].as_array().unwrap() {
                    if target["before"] == 25_001 {
                        assert!(target["after"].is_null());
                        assert_eq!(target["cache_after"], true);
                        removed_early.push(height);
                    }
                }
            }
        }
        commitments(case, &trees, true);
        assert_eq!(trees.names.root_hash(), Some(hash(&case["names"])));
        assert_eq!(trees.names.cache_root_hash(), Some(hash(&case["cache"])));
    }
    assert_eq!(removed_early, [24_992, 24_996, 24_997, 24_997]);
    assert_eq!(stale, [25_002, 25_125]);
    assert_eq!(signed_blocks, [(25_024, 5), (25_071, 4), (25_088, 1)]);
}
