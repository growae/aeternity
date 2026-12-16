// The original chain diverges at the VM3 creation micro, after 185 identical blocks.
use super::*;
use ae_state::contracts::{Nonce, contract_id};

fn fixture() -> J {
    let base = include_bytes!("../fixtures/fortuna_lima_canonical.json").as_slice();
    let delta = include_bytes!("../fixtures/minerva_mutable_canonical_delta.json").as_slice();
    let digest = |data: &[u8]| hex::encode(ae_crypto::blake2b_256(data).0);
    assert_eq!(
        digest(base),
        "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204"
    );
    assert_eq!(delta.len(), 201_689);
    assert_eq!(
        digest(delta),
        "0f6e5fb460ffab07809c4964ec31434f56b0854ab24a863ea90a7b3ca331b5a9"
    );
    let mut data: J = serde_json::from_slice(base).unwrap();
    let changes: Vec<(String, J)> = serde_json::from_slice(delta).unwrap();
    assert_eq!(changes.len(), 554);
    assert!(changes.windows(2).all(|pair| pair[0].0 < pair[1].0));
    for (path, value) in changes {
        assert!(path.len() <= 80);
        let fields: Vec<_> = path.strip_prefix('/').unwrap().split('/').collect();
        assert!((3..=8).contains(&fields.len()));
        let index = fields[1].parse::<usize>().unwrap();
        match fields[0] {
            "blocks" => assert!((185..=214).contains(&index)),
            "additional_negatives" => assert!(index < 6),
            "fate_profiles" => {
                assert!(index < 2);
                assert_eq!(fields.len(), 5);
                assert_eq!(fields[2], "atoms");
                assert!(fields[3].parse::<usize>().unwrap() < 22);
                assert_eq!(fields[4], "1");
            }
            _ => panic!("unexpected field {path}"),
        }
        let slot = data.pointer_mut(&path).unwrap();
        assert!(
            (slot.is_string() && value.as_str().is_some_and(|s| s.len() <= 3072))
                || (slot.is_u64() && value.is_u64())
        );
        assert_ne!(*slot, value);
        *slot = value;
    }
    // Pin the complete native fixture, including negative cases and both FATE profiles.
    let mut full = serde_json::to_vec(&data).unwrap();
    full.push(b'\n');
    assert_eq!(
        digest(&full),
        "4646be3acff4d5e72c0bd69832d9d3f82efa9718e2fc7ce45da8e5e3c4bbc782"
    );
    data
}

pub async fn replay(profile_index: usize) {
    replay_checked(fixture(), Protocol::Lima, profile_index, Some(reopened)).await;
}

#[path = "canonical_mutable_gas.rs"]
mod gas;

pub async fn replay_gas(profile_index: usize) {
    replay_checked(
        fixture(),
        Protocol::Lima,
        profile_index,
        Some(gas::reopened),
    )
    .await;
}

fn reopened(db: &ae_storage::Database, _: &transactions::owned::Owned, fixture: &J, last: usize) {
    let view = db.view().unwrap();
    let rows = fixture["blocks"].as_array().unwrap();
    assert_eq!(view.status().tip, Some(hash(&rows[last]["hash"])));
    let owner = hash(&fixture["owner"]).0;
    let key = contract_id(AccountPublicKey(owner), Nonce::Number(&4.into())).0;
    let creation = &rows[185]["receipts"][0]["contract"];
    assert_eq!(key, hash(&creation["pubkey"]).0);
    if last == 182 {
        let before = view
            .trees(hash(&rows[last]["hash"]), Default::default())
            .unwrap();
        assert!(!before.contracts.is_contract(key).unwrap());
        return;
    }

    // Read every retained state, including the fork keys and intervening unrelated calls.
    let mut word = [0u8; 32];
    word[31] = 42;
    let mut typerep = [0u8; 64];
    typerep[31] = 32;
    for (index, row) in rows[..=last].iter().enumerate().skip(185) {
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let record = trees.contracts.record(key).unwrap().unwrap();
        assert_eq!((record.version.vm, record.version.abi), (3, 1));
        assert_eq!(record.serialize().unwrap(), bytes(&creation["encoded"]));
        let site: Option<(u64, u64)> = match index {
            185 => Some((181, 4)),
            187 => Some((182, 5)),
            190 => Some((184, 6)),
            193 => Some((185, 8)),
            198 => Some((186, 12)),
            204 => Some((189, 15)),
            _ => None,
        };
        if let Some((height, nonce)) = site {
            assert_eq!(row["height"], height);
            assert_eq!(row["owner"]["nonce"], nonce);
            let id = call_id(owner, &nonce.into(), key);
            let call = trees.calls.lookup(&key, id.0).unwrap().unwrap();
            assert_eq!(call.return_type, ReturnType::Ok);
            assert_eq!(
                call.serialize().unwrap(),
                bytes(&row["receipts"][0]["encoded"])
            );
            if nonce == 4 {
                assert_eq!(call.gas_used, 74.into());
                assert!(call.return_value.is_empty());
            } else {
                word[31] += 1;
                assert_eq!(call.gas_used, 61.into());
                assert_eq!(call.return_value, word);
            }
        }
        let store = trees.contracts.read_store(key).unwrap();
        assert_eq!(store.contents().unwrap().len(), 2);
        assert_eq!(store.get(&[0]).unwrap(), word, "state at block {index}");
        assert_eq!(store.get(&[1]).unwrap(), typerep, "type at block {index}");
    }
    let expected = match last {
        185 => 42,
        190 => 44,
        195 => 45,
        201 => 46,
        208 | 214 => 47,
        _ => unreachable!(),
    };
    assert_eq!(word[31], expected);
}
