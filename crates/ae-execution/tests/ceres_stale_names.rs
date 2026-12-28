use ae_protocol::Protocol;
use ae_state::{
    Trees,
    accounts::Accounts,
    calls::Calls,
    contracts::Contracts,
    names::{Name, Names, hashing},
    oracles::Oracles,
};
use ae_trie::{Nibbles, Trie, Value};
use ae_types::{AccountPublicKey, Unsigned};
use serde_json::Value as Json;

#[path = "ceres_stale_names/settlement.rs"]
mod settlement;
#[path = "ceres_stale_names/sponsored.rs"]
mod sponsored;

fn bytes(v: &Json) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}

fn hash(v: &Json) -> [u8; 32] {
    bytes(v).try_into().unwrap()
}

fn amount(v: &Json) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}

fn leaves(rows: &Json) -> impl Iterator<Item = (Nibbles, Value)> + '_ {
    rows.as_array().unwrap().iter().map(|row| {
        (
            Nibbles::from_bytes(&bytes(&row["key"])),
            Value::Bytes(bytes(&row["value"])),
        )
    })
}

fn check_account(trees: &Trees, row: &Json) {
    let account = trees
        .accounts
        .lookup(AccountPublicKey(hash(&row["public"])))
        .unwrap()
        .unwrap();
    assert_eq!(account.balance(), &amount(&row["balance"]));
    assert_eq!(
        account.nonce().to_u64().unwrap(),
        row["nonce"].as_u64().unwrap()
    );
    assert_eq!(account.serialize().unwrap(), bytes(&row["encoded"]));
}

fn check_roots(trees: &Trees, roots: &Json, root: &Json) {
    let state = trees.roots();
    let actual = [
        state.accounts,
        state.calls,
        state.channels,
        state.contracts,
        state.names,
        state.oracles,
        trees.names.cache_root_hash(),
        trees.oracles.cache_root_hash(),
    ]
    .map(|r| r.map(|h| hex::encode(h.0)).unwrap_or_default());
    assert_eq!(roots, &serde_json::json!(actual));
    assert_eq!(state.hash().0, hash(root));
}

fn check_step(trees: &Trees, step: &Json) {
    check_roots(trees, &step["roots"], &step["root"]);
    for (key, trie) in [
        ("names", trees.names.tree()),
        ("name_expiry", trees.names.cache()),
    ] {
        assert_eq!(
            trie.iter().collect::<Result<Vec<_>, _>>().unwrap(),
            leaves(&step[key]).collect::<Vec<_>>(),
            "{key} at {}",
            step["height"]
        );
    }
}

fn source() -> (Trees, Json) {
    let expected: Json =
        serde_json::from_str(include_str!("fixtures/erlang_ceres_stale_names.json")).unwrap();
    assert_eq!(expected["schema"], 1);
    // Reuse the original on-demand checkpoint without embedding its entire history.
    let raw = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-node/tests/fixtures/ceres_auction_canonical_tail.json"
    ))
    .unwrap();
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(&raw).0),
        "7f90eb1054f45d2613222aeef9d871e0dd55e54bcf521bb689c4bb20fc0e0108"
    );
    let history: Json = serde_json::from_slice(&raw).unwrap();
    let key = history["blocks"].as_array().unwrap().last().unwrap();
    assert_eq!(key["kind"], "key");
    assert_eq!(key["height"], 2861);
    assert_eq!(key["protocol"], Protocol::Ceres as u32);
    assert_eq!(key["height"], expected["source_height"]);
    assert_eq!(key["hash"], expected["source_hash"]);
    assert_eq!(key["state"], expected["source_root"]);
    let snapshot = &key["snapshot"];
    assert_eq!(snapshot["root"], expected["source_root"]);
    assert_eq!(snapshot["roots"], expected["source_roots"]);
    let raw = &snapshot["collections"];
    assert_eq!(raw["name_expiry"], expected["source_name_expiry"]);
    // Reconstruct the captured cache independently of the empty names trie.
    let [
        accounts,
        calls,
        channels,
        contracts,
        names,
        oracles,
        expiry,
        oracle_expiry,
    ] = [
        ("accounts", 1290),
        ("calls", 0),
        ("channels", 0),
        ("contracts", 36),
        ("names", 0),
        ("oracles", 0),
        ("name_expiry", 2),
        ("oracle_expiry", 0),
    ]
    .map(|(k, count)| {
        assert_eq!(raw[k].as_array().unwrap().len(), count);
        let mut trie = Trie::default();
        trie.apply_batch(leaves(&raw[k])).unwrap();
        trie
    });
    let trees = Trees {
        accounts: Accounts::from_root(accounts.root_hash(), accounts.into_store()).unwrap(),
        calls: Calls::from_root(calls.root_hash(), calls.into_store()).unwrap(),
        channels: channels.into(),
        contracts: Contracts::from_root(contracts.root_hash(), contracts.into_store()).unwrap(),
        names: Names::from_roots(
            names.root_hash(),
            expiry.root_hash(),
            names.into_store(),
            expiry.into_store(),
        )
        .unwrap(),
        oracles: Oracles::from_roots(
            oracles.root_hash(),
            oracle_expiry.root_hash(),
            oracles.into_store(),
            oracle_expiry.into_store(),
        )
        .unwrap(),
    };
    check_roots(&trees, &snapshot["roots"], &snapshot["root"]);
    let last = history["metadata"]["auction"]["steps"]
        .as_array()
        .unwrap()
        .last()
        .unwrap();
    for k in ["owner", "miner", "lock"] {
        assert_eq!(expected[k], last[k]);
        check_account(&trees, &expected[k]);
    }
    (trees, expected)
}

#[test]
fn ceres_stale_indexes_clear_once_without_locking_or_expiring_reused_names() {
    let (mut trees, expected) = source();
    let initial = trees.names.clone();
    let old = hashing::name_hash(b"canonical-named-contract-lifecycle.chain").0;
    let auctioned = hashing::name_hash(b"auctionentry.chain").0;
    let cases = expected["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 2);
    for label in ["stale_missing", "reused_names"] {
        let case = cases.iter().find(|c| c["label"] == label).unwrap();
        trees.names = initial.clone();
        let mut names = Vec::new();
        for row in case["insertions"].as_array().unwrap() {
            let ttl = row["ttl"].as_u64().unwrap();
            let name = Name::new(
                hash(&row["name_hash"]),
                AccountPublicKey(hash(&row["owner"])),
                ttl.into(),
            );
            trees.names.enter_name(&name).unwrap();
            names.push((ttl, name));
        }
        if label == "stale_missing" {
            assert!(names.is_empty());
        } else {
            assert_eq!(names.len(), 2);
            for (ttl, key, owner) in [(180_203, old, "owner"), (180_842, auctioned, "miner")] {
                let expected_owner = hash(&expected[owner]["public"]);
                assert!(names.iter().any(|(n, name)| *n == ttl
                    && name.hash == key
                    && name.owner.value == expected_owner));
            }
        }
        let steps = case["steps"].as_array().unwrap();
        let heights: Vec<_> = steps
            .iter()
            .map(|s| s["height"].as_u64().unwrap())
            .collect();
        assert!(heights.windows(2).all(|pair| pair[0] < pair[1]));
        for h in [180_200, 180_201, 180_202, 180_839, 180_840, 180_841] {
            assert!(heights.contains(&h), "{label} missing {h}");
        }
        for &(ttl, _) in &names {
            let protected = ttl + 2_016;
            for h in [ttl, ttl + 1, protected - 1, protected, protected + 1] {
                assert!(heights.contains(&h), "{label} missing {h}");
            }
        }
        for (step, height) in steps.iter().zip(heights) {
            // A second pass must not repeat a transition or return a lock.
            for _ in 0..2 {
                assert!(
                    trees
                        .names
                        .prune(height, Protocol::Ceres)
                        .unwrap()
                        .is_empty()
                );
                check_step(&trees, step);
                for k in ["owner", "miner", "lock"] {
                    check_account(&trees, &expected[k]);
                }
            }
            for (ttl, original) in &names {
                let mut wanted = original.clone();
                if height > *ttl {
                    wanted.status = b"revoked".to_vec();
                    wanted.expires_by = (*ttl + 2_016).into();
                }
                assert_eq!(
                    trees.names.name(original.hash).unwrap(),
                    (height <= *ttl + 2_016).then_some(wanted)
                );
            }
            assert!(
                trees
                    .names
                    .auction(hashing::auction_hash(auctioned))
                    .unwrap()
                    .is_none()
            );
        }
        assert!(trees.names.root_hash().is_none());
        assert!(trees.names.cache_root_hash().is_none());
        assert_eq!(trees.roots().hash().0, hash(&expected["source_root"]));
    }
}
