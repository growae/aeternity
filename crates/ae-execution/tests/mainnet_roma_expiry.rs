use ae_execution::{
    Context,
    transactions::{self, batch},
};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{StateRoots, Trees};
use ae_trie::{MemoryStore, Nibbles, NodeWriter, Value};
use ae_tx::{SignedTransaction, Transaction};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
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

fn witness(bytes_json: &[u8]) -> (Json, MemoryStore) {
    let input: Json = serde_json::from_slice(bytes_json).unwrap();
    let mut store = MemoryStore::default();
    for node in input["nodes"].as_array().unwrap() {
        let raw = bytes(node);
        store.put_node(ae_crypto::blake2b_256(&raw), raw).unwrap();
    }
    (input, store)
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
    let (input, store) = witness(include_bytes!("fixtures/roma_expiring_preclaims.json"));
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

// The two pairs of signed updates have identical fields apart from the nonce.
// The TTL is relative to the key height, even when the pointer is unchanged.
#[test]
fn repeated_updates_charge_the_owner_and_only_extend_expiry_at_a_new_height() {
    let (input, store) = witness(include_bytes!("fixtures/roma_update_expiry_roots.json"));
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let mut results = Vec::new();
    for case in input["cases"].as_array().unwrap() {
        let height = case["height"].as_u64().unwrap();
        let owner = AccountPublicKey(hash(&case["owner"]).0);
        let name = hash(&case["name"]).0;
        let mut trees = opening(case, store.clone());
        let sender = trees.accounts.lookup(owner).unwrap().unwrap();
        let before = trees.names.name(name).unwrap().unwrap();
        let wire = bytes(&case["signed"]);
        let signed = SignedTransaction::<Transaction>::decode(&wire).unwrap();
        assert_eq!(signed.encode(), wire);
        let ctx = Context::transaction(height, Protocol::Roma);
        let start = trees.roots();
        let index = trees.names.cache_root_hash();
        let failed = batch::apply_micro(
            &[signed.clone(), signed.clone()],
            &mut trees,
            &ctx,
            &config,
            6_000_000.into(),
            0.into(),
        )
        .unwrap_err();
        assert_eq!(failed.index, 1);
        let batch::Failure::Transaction(error) = failed.failure else {
            panic!("expected a duplicate nonce")
        };
        assert_eq!(
            transactions::reasons::transaction(&error).unwrap().tag,
            "tx_nonce_already_used_for_account"
        );
        assert_eq!(trees.roots(), start);
        assert_eq!(trees.names.cache_root_hash(), index);

        let out = batch::apply_micro(
            &[signed],
            &mut trees,
            &ctx,
            &config,
            6_000_000.into(),
            0.into(),
        )
        .unwrap();
        assert_eq!(out.transactions.accepted.len(), 1);
        assert_eq!(out.fees, 20_000.into());
        let charged = trees.accounts.lookup(owner).unwrap().unwrap();
        assert_eq!(charged.nonce(), &sender.nonce().add(&1.into()));
        assert_eq!(charged.nonce(), &case["nonce"].as_u64().unwrap().into());
        assert_eq!(sender.balance(), &charged.balance().add(&20_000.into()));
        assert_eq!(trees.roots().accounts, Some(hash(&case["accounts"])));
        assert_eq!(trees.roots().hash(), hash(&case["state"]));
        assert_eq!(trees.names.root_hash(), Some(hash(&case["names"])));
        assert_eq!(trees.names.cache_root_hash(), Some(hash(&case["cache"])));
        let after = trees.names.name(name).unwrap().unwrap();
        assert_eq!(after.expires_by, (height + 50_000).into());
        assert_eq!(after.client_ttl, 36_000.into());
        let unchanged = before == after;
        assert_eq!(unchanged, start.names == trees.names.root_hash());
        assert_eq!(unchanged, index == trees.names.cache_root_hash());
        results.push((height, unchanged));
    }
    assert_eq!(
        results,
        [
            (25_129, false),
            (25_130, false),
            (25_264, false),
            (25_264, true)
        ]
    );
}
