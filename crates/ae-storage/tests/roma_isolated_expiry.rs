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

// Reduced original name trees. The same commitment IDs expire and are
// preclaimed again. A successful claim removes only the new live record.
#[test]
fn roma_reissued_commitments_keep_their_own_deadline_after_a_claim() {
    for second_claim in [true, false] {
        check_renewals(second_claim);
    }
}

// In the observed run both new records are claimed before pruning.
// The control leaves the second one active until expiry.
fn check_renewals(second_claim: bool) {
    let data: Json =
        serde_json::from_str(include_str!("fixtures/roma_renewed_commitments.json")).unwrap();
    let mut trees: Trees = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let entries = data["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    let decode = |v: &Json| hex::decode(v.as_str().unwrap()).unwrap();
    let snapshots = data["snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 5);
    let mut current = 0;
    for height in 31_111..=31_415 {
        for _ in 0..2 {
            let events = names::prune(
                &mut trees.accounts,
                &mut trees.names,
                height,
                Protocol::Roma,
            )
            .unwrap();
            assert!(events.is_empty());
        }
        for (i, entry) in entries.iter().enumerate() {
            let key = decode(&entry["key"]).try_into().unwrap();
            let claimed = entry["claimed"].as_bool().unwrap();
            assert_eq!(claimed, i == 1);
            let old = Nibbles::from_bytes(&decode(&entry["old_index"]));
            let fresh = Nibbles::from_bytes(&decode(&entry["new_index"]));
            assert_ne!(old, fresh);
            let renewed = height >= 31_113;
            let value = decode(&entry[if renewed { "renewed" } else { "old" }]);
            let record = Commitment::deserialize(key, &value).unwrap();
            assert_eq!(record.serialize().unwrap(), value);
            let last = if renewed { 31_413 } else { 31_111 };
            assert_eq!(record.expires_by.to_u64().unwrap(), last);
            if matches!(height, 31_111 | 31_113) {
                assert_eq!(trees.names.commitment(key).unwrap(), None);
                trees.names.insert_commitment(&record).unwrap();
            }
            let consumed = if claimed {
                Some(31_116)
            } else {
                second_claim.then_some(31_313)
            };
            if consumed == Some(height) {
                let before = trees.names.cache_root_hash();
                trees.names.delete_commitment(key).unwrap();
                assert_eq!(trees.names.cache_root_hash(), before);
            }
            let live = height <= last && consumed.is_none_or(|at| height < at);
            assert_eq!(trees.names.commitment(key).unwrap(), live.then_some(record));
            assert_eq!(
                trees.names.cache().get(&old).unwrap(),
                (height == 31_111).then(|| Value::Bytes(vec![0]))
            );
            assert_eq!(
                trees.names.cache().get(&fresh).unwrap(),
                (renewed && height <= last).then(|| Value::Bytes(vec![0]))
            );
        }
        if matches!(height, 31_112 | 31_113 | 31_116 | 31_414) {
            current += 1;
            assert_eq!(snapshots[current]["height"], height);
        }
        if second_claim && (31_313..31_414).contains(&height) {
            check(&trees, &data["second_claim"]);
            assert_eq!(data["second_claim"]["cache"], snapshots[current]["cache"]);
            assert_ne!(data["second_claim"]["names"], snapshots[current]["names"]);
        } else {
            check(&trees, &snapshots[current]);
        }
    }
    assert_eq!(trees.names.root_hash(), None);
    assert_eq!(trees.names.cache_root_hash(), None);
}

// The serialized nodes are the paths read from the Roma 32,148 names
// trie and expiry index. The only transactions through 32,328 are spends.
// Pruning affects the auxiliary root even where the committed roots stand still.
#[test]
fn roma_consumed_preclaims_clear_the_expiry_index_without_changing_names() {
    use ae_state::StateRoots;
    use ae_trie::{MemoryStore, NodeWriter};
    let data: Json =
        serde_json::from_str(include_str!("fixtures/roma_stale_indexes.json")).unwrap();
    let decode = |v: &Json| hex::decode(v.as_str().unwrap()).unwrap();
    let hash = |v: &Json| Hash256(decode(v).try_into().unwrap());
    let input = |i: usize| (&data["roots"][i] != "").then(|| hash(&data["roots"][i]));
    let roots = StateRoots {
        accounts: input(0),
        calls: input(1),
        channels: input(2),
        contracts: input(3),
        names: input(4),
        oracles: input(5),
    };
    assert_eq!(roots.hash(), hash(&data["state"]));
    let mut raw = include_bytes!("fixtures/roma_stale_nodes.bin").as_slice();
    let mut store = MemoryStore::default();
    while !raw.is_empty() {
        let length = usize::from(u16::from_be_bytes(raw[..2].try_into().unwrap()));
        let node = &raw[2..2 + length];
        store
            .put_node(ae_crypto::blake2b_256(node), node.to_vec())
            .unwrap();
        raw = &raw[2 + length..];
    }
    let mut trees = Trees::from_roots_lazy(&roots, input(6), input(7), store);
    let mut scheduled = data["transitions"].as_array().unwrap().iter().peekable();
    let mut expected = input(6);
    let mut removed = 0;
    let mut reissued = Vec::new();
    for height in 32_149..=32_328 {
        let due = scheduled.next_if(|row| row["height"] == height);
        if let Some(row) = due {
            let entries = row["entries"].as_array().unwrap();
            for entry in entries {
                let key = Nibbles::from_bytes(&decode(&entry["index"]));
                assert_eq!(
                    trees.names.cache().get(&key).unwrap(),
                    Some(Value::Bytes(vec![0]))
                );
                if entry["reissued"] == true {
                    assert!(
                        trees
                            .names
                            .commitment(hash(&entry["id"]).0)
                            .unwrap()
                            .is_none()
                    );
                    reissued.push(height);
                }
            }
            removed += entries.len();
            let next = Some(hash(&row["cache"]));
            assert_ne!(expected, next);
            expected = next;
        }
        for _ in 0..2 {
            assert!(
                trees
                    .names
                    .prune(height, Protocol::Roma)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(trees.names.cache_root_hash(), expected);
            assert_eq!(trees.roots(), roots);
        }
    }
    assert_eq!(scheduled.next(), None);
    assert_eq!(removed, 219);
    assert_eq!(reissued, [32_262, 32_267]);
}
