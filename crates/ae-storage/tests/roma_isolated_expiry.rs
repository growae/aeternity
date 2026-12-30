use ae_execution::names;
use ae_protocol::Protocol;
use ae_state::{Trees, names::Commitment};
use ae_trie::{Nibbles, Value};
use ae_types::Hash256;
use serde_json::Value as Json;

fn root(hash: Option<Hash256>) -> String {
    hash.map_or_else(String::new, |h| hex::encode(h.0))
}

fn check(trees: &Trees, row: &Json) {
    assert_eq!(root(trees.names.root_hash()), row["names"]);
    assert_eq!(root(trees.names.cache_root_hash()), row["cache"]);
    assert_eq!(hex::encode(trees.roots().hash().0), row["state"]);
    assert!(trees.accounts.root_hash().is_none());
}

// Original OTP pruned an isolated subset of the 30168 expiry index with
// no intervening transactions. These hashes belong only to that subset.
#[test]
fn roma_expiry_distinguishes_consumed_and_outstanding_commitments() {
    let data: Json =
        serde_json::from_str(include_str!("fixtures/roma_isolated_expiry.json")).unwrap();
    let mut trees: Trees = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let mut entries = Vec::new();
    for (index, row) in data["commitments"].as_array().unwrap().iter().enumerate() {
        let hash = hex::decode(row["key"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let raw = hex::decode(row["value"].as_str().unwrap()).unwrap();
        let item = Commitment::deserialize(hash, &raw).unwrap();
        assert_eq!(item.serialize().unwrap(), raw);
        let due = item.expires_by.to_u64().unwrap() + 1;
        assert_eq!(due, row["prune"]);
        assert_eq!(due, [30204, 30218, 30254, 30280, 30348][index]);
        let key = Nibbles::from_bytes(&hex::decode(row["expiry_key"].as_str().unwrap()).unwrap());
        let live = row["live"].as_bool().unwrap();
        assert_eq!(live, index >= 3);
        trees.names.insert_commitment(&item).unwrap();
        if !live {
            let cached = trees.names.cache_root_hash();
            trees.names.delete_commitment(hash).unwrap();
            assert_eq!(cached, trees.names.cache_root_hash());
        }
        entries.push((key, item, due, live));
    }
    assert_eq!(entries.len(), 5);
    let snapshots = data["snapshots"].as_array().unwrap();
    let mut current = 0;
    check(&trees, &snapshots[current]);
    for height in 30169..=30348 {
        let aggregate = trees.roots().hash();
        let cached = trees.names.cache_root_hash();
        let expiry = entries.iter().find(|e| e.2 == height);
        for _ in 0..2 {
            assert!(
                names::prune(
                    &mut trees.accounts,
                    &mut trees.names,
                    height,
                    Protocol::Roma
                )
                .unwrap()
                .is_empty()
            );
            assert_eq!(trees.names.cache_root_hash() != cached, expiry.is_some());
            assert_eq!(
                trees.roots().hash() != aggregate,
                expiry.is_some_and(|e| e.3)
            );
            check(&trees, &snapshots[current + usize::from(expiry.is_some())]);
        }
        if expiry.is_some() {
            current += 1;
            assert_eq!(snapshots[current]["height"], height);
        }
        for (index, item, due, live) in &entries {
            assert_eq!(
                trees.names.cache().get(index).unwrap(),
                (height < *due).then(|| Value::Bytes(vec![0]))
            );
            assert_eq!(
                trees.names.commitment(item.hash).unwrap().as_ref(),
                (*live && height < *due).then_some(item)
            );
        }
    }
    assert_eq!(current, 5);
    assert_eq!(trees.names.root_hash(), None);
    assert_eq!(trees.names.cache_root_hash(), None);
}
