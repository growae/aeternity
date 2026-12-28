use super::*;
use ae_state::{
    StateRoots, Trees,
    names::{Commitment, Name},
    transport::{Config, ExpiryKeys, Limits},
};
use ae_trie::MemoryStore;

fn prune(trees: &mut Trees, height: u64) {
    let events = names::prune(
        &mut trees.accounts,
        &mut trees.names,
        height,
        Protocol::Roma,
    )
    .unwrap();
    assert!(events.is_empty());
    assert!(trees.accounts.root_hash().is_none());
}

#[test]
fn roma_20265_binary_round_trip_omits_prior_commitment_deadlines() {
    // Isolate the 26 reused commitment keys and their 26 claimed names at 20,184.
    // These are projected OTP state roots, not full mainnet block roots.
    let case: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_name_deadlines_20265.json"))
            .unwrap();
    let mut live =
        Trees::from_roots_lazy(&StateRoots::default(), None, None, MemoryStore::default());
    let mut records = Vec::new();
    for row in case["records"].as_array().unwrap() {
        let label = row[0].as_str().unwrap().as_bytes();
        let owner = AccountPublicKey(bytes(&row[1]).try_into().unwrap());
        let claimed = row[2].as_u64().unwrap();
        let replaced = row[3].as_u64().unwrap();
        let id = hashing::commitment_hash(label, &520.into()).unwrap().0;
        // Claiming removed the first preclaim but left its deadline behind.
        let first = Commitment::new(id, owner, 300.into(), 19_964.into());
        live.names.insert_commitment(&first).unwrap();
        live.names.delete_commitment(id).unwrap();
        let name = Name::new(
            hashing::name_hash(label).0,
            owner,
            (claimed + 50_000).into(),
        );
        live.names.enter_name(&name).unwrap();
        let next = Commitment::new(id, owner, 300.into(), replaced.into());
        live.names.insert_commitment(&next).unwrap();
        records.push((name, next));
    }
    assert_eq!(records.len(), 26);
    let wire = live.serialize_to_binary(Limits::default()).unwrap();
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(&wire).0),
        case["export_hash"]
    );
    let mut bare = Trees::deserialize_from_binary(
        &wire,
        MemoryStore::default(),
        MemoryStore::default(),
        Config::default(),
    )
    .unwrap();
    assert_eq!(bare.serialize_to_binary(Limits::default()).unwrap(), wire);
    assert_eq!(live.roots(), bare.roots());
    assert_ne!(live.names.cache_root_hash(), bare.names.cache_root_hash());
    // Save the actual expiry keys, including the 26 deleted preclaims.
    let keys: Vec<Vec<u8>> = live
        .names
        .cache()
        .iter()
        .map(|entry| {
            let (key, marker) = entry.unwrap();
            assert_eq!(marker, ae_trie::Value::Bytes(vec![0]));
            let (pairs, tail) = key.as_slice().as_chunks::<2>();
            assert!(tail.is_empty());
            pairs.iter().map(|[hi, lo]| (hi << 4) | lo).collect()
        })
        .collect();
    assert_eq!(keys.len(), 3 * records.len());
    let mut restored = Trees::deserialize_with_expiry_indexes(
        &wire,
        &live.roots(),
        ExpiryKeys {
            root: live.names.cache_root_hash(),
            keys: &keys,
        },
        ExpiryKeys {
            root: None,
            keys: &[],
        },
        Limits::default(),
    )
    .unwrap();
    let rebuilt = bare.names.cache_root_hash();
    let checks = case["checkpoints"].as_array().unwrap();
    assert_eq!(
        checks
            .iter()
            .map(|row| row["height"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [20_184, 20_265, 20_378, 20_401, 20_403, 20_411]
    );
    assert_eq!(hex::encode(rebuilt.unwrap().0), checks[1]["cache"]);
    let mut next = checks.iter().peekable();
    let mut current = next.next().unwrap();
    assert_eq!(current["height"], 20_184);
    for height in 20_184..=20_411 {
        if height > 20_184 {
            prune(&mut live, height);
            prune(&mut bare, height);
            prune(&mut restored, height);
        }
        if next.peek().is_some_and(|row| row["height"] == height) {
            current = next.next().unwrap();
        }
        // The original binary decoder rebuilds the cache from only current records.
        // After the old deadline fires both caches agree, despite the different records.
        assert_eq!(
            hex::encode(live.roots().hash().0),
            current["live"],
            "live at {height}"
        );
        assert_eq!(
            hex::encode(bare.roots().hash().0),
            current["bare"],
            "bare at {height}"
        );
        assert_eq!(
            hex::encode(live.names.cache_root_hash().unwrap().0),
            current["cache"],
            "cache at {height}"
        );
        assert_eq!(
            bare.names.cache_root_hash(),
            if height < 20_265 {
                rebuilt
            } else {
                live.names.cache_root_hash()
            }
        );
        assert_eq!(restored.roots(), live.roots(), "restored at {height}");
        assert_eq!(
            restored.names.cache_root_hash(),
            live.names.cache_root_hash(),
            "restored cache at {height}"
        );
        if current["height"] != height {
            continue;
        }
        for (name, replacement) in &records {
            for state in [&live, &restored, &bare] {
                assert_eq!(state.names.name(name.hash).unwrap().as_ref(), Some(name));
            }
            let id = replacement.hash;
            for state in [&live, &restored] {
                assert_eq!(
                    state.names.commitment(id).unwrap().as_ref(),
                    (height < 20_265).then_some(replacement)
                );
            }
            assert_eq!(
                bare.names.commitment(id).unwrap().as_ref(),
                (height <= replacement.expires_by.to_u64().unwrap()).then_some(replacement)
            );
        }
    }
    assert!(next.next().is_none());
    assert_eq!(
        live.serialize_to_binary(Limits::default()).unwrap(),
        bare.serialize_to_binary(Limits::default()).unwrap()
    );
}
