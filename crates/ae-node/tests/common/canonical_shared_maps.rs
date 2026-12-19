// Original shared-map transactions, absolute state roots and delayed fees.
#[path = "canonical_ceres_rollback.rs"]
mod rollback;
#[path = "canonical_ceres_sibling.rs"]
mod sibling;
use super::*;
use ae_vm_fate::value::Value;
use std::collections::BTreeMap;

pub(super) fn fixture(fixtures: [(&str, &str); 2]) -> J {
    let [(base, base_digest), (tail, _)] = fixtures;
    for (text, digest) in fixtures {
        assert_eq!(
            hex::encode(ae_crypto::blake2b_256(text.as_bytes()).0),
            digest
        );
    }
    let mut result: J = serde_json::from_str(base).unwrap();
    let tail: J = serde_json::from_str(tail).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["base_digest"], base_digest);
    let rows = result["blocks"].as_array_mut().unwrap();
    assert_eq!(rows.len(), 249);
    assert_eq!(tail["base_last_hash"], rows.last().unwrap()["hash"]);
    let extra = tail["blocks"].as_array().unwrap();
    assert_eq!(extra.len(), 190);
    rows.extend(extra.iter().cloned());
    assert_eq!(tail["metadata"].as_object().unwrap().len(), 3);
    for key in ["closing_height", "shared_map", "fate_profiles"] {
        result[key] = tail["metadata"][key].clone();
    }
    assert_eq!(result["closing_height"], 383);
    result
}

fn decode(raw: &[u8]) -> Value {
    ae_vm_fate::encoding::decode(raw, Default::default()).unwrap()
}
fn board(phase: usize) -> Value {
    Value::Map(
        (1..=5)
            .map(|x| {
                let source = if phase >= 3 && x == 2 {
                    3
                } else if phase >= 1 && x == 1 {
                    2
                } else {
                    x
                };
                (
                    Value::Integer(x.into()),
                    Value::Map(
                        (1..=5)
                            .map(|y| {
                                (
                                    Value::Integer(y.into()),
                                    Value::Map(
                                        (1..=5)
                                            .map(|z| {
                                                let value = if phase >= 2 && (x, y, z) == (1, 1, 1)
                                                {
                                                    7777
                                                } else {
                                                    100 * source + 10 * y + z
                                                };
                                                (
                                                    Value::Integer(z.into()),
                                                    Value::Integer(value.into()),
                                                )
                                            })
                                            .collect(),
                                    ),
                                )
                            })
                            .collect(),
                    ),
                )
            })
            .collect(),
    )
}
fn materialize(
    value: Value,
    metadata: &BTreeMap<Value, Value>,
    store: &BTreeMap<Vec<u8>, Vec<u8>>,
    depth: usize,
) -> Value {
    assert!(depth <= 4);
    let pairs = match value {
        Value::StoreMap { id, cache } => {
            assert!(cache.is_empty());
            let Value::Tuple(fields) = &metadata[&Value::Integer(id)] else {
                panic!("map metadata")
            };
            let Value::Integer(raw) = &fields[0] else {
                panic!("raw map id")
            };
            let raw = u32::try_from(raw).unwrap();
            let mut prefix = vec![1];
            prefix.extend(raw.to_be_bytes());
            assert_eq!(store[&prefix], [0]);
            store
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix) && k.len() > prefix.len())
                .map(|(k, v)| (decode(&k[prefix.len()..]), decode(v)))
                .collect()
        }
        Value::Map(pairs) => pairs,
        value => return value,
    };
    Value::Map(
        pairs
            .into_iter()
            .map(|(k, v)| (k, materialize(v, metadata, store, depth + 1)))
            .collect(),
    )
}
fn child(observation: &J, x: u64) -> &J {
    observation["persistent_children"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["aliases"].as_array().unwrap().contains(&json!(x)))
        .unwrap()
}

pub(super) fn verify(db: &ae_storage::Database, fixture: &J) {
    let view = db.view().unwrap();
    let rows = fixture["blocks"].as_array().unwrap();
    let observed = &fixture["shared_map"];
    let contract = hash(&observed["contract"]).0;
    let owner = hash(&fixture["owner"]).0;
    let steps = observed["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 6);
    let mut stores = Vec::new();
    let mut charges = Vec::new();
    for (phase, step) in steps.iter().enumerate() {
        let nonce = 50 + phase as u64;
        assert_eq!(step["nonce"], nonce);
        let row = rows.iter().find(|r| r["hash"] == step["hash"]).unwrap();
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let (loaded, _) = trees
            .contracts
            .lookup_with_code(contract, Default::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            (loaded.contract.version.vm, loaded.contract.version.abi),
            (8, 3)
        );
        let store = loaded.store.unwrap().contents().unwrap();
        let observation = &step["observation"];
        assert_eq!(observation["contract"], observed["contract"]);
        assert_eq!(observation["dimensions"], json!([5, 5, 5]));
        for (index, value) in observation["register_bytes"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
        {
            let key = vec![0, u8::try_from(index + 1).unwrap()];
            assert_eq!(store[&key], bytes(value));
            if index < 3 {
                assert_eq!(decode(&store[&key]), Value::Integer(5.into()));
            }
        }
        assert_eq!(store[&vec![0, 0]], bytes(&observation["metadata_bytes"]));
        let Value::Map(metadata) = decode(&store[&vec![0, 0]]) else {
            panic!("map metadata")
        };
        let children = observation["persistent_children"].as_array().unwrap();
        let descriptors: Vec<_> = std::iter::once(&observation["parent"])
            .chain(children.iter())
            .collect();
        assert_eq!(metadata.len(), descriptors.len());
        let mut raw_rows = BTreeMap::new();
        for descriptor in descriptors {
            let integer = |key: &str| Value::Integer(descriptor[key].as_u64().unwrap().into());
            assert_eq!(
                metadata[&integer("logical_id")],
                Value::Tuple(vec![
                    integer("raw_id"),
                    integer("refcount"),
                    integer("size")
                ])
            );
            let prefix = bytes(&descriptor["prefix"]);
            assert!(
                raw_rows
                    .insert(prefix.clone(), bytes(&descriptor["marker"]))
                    .is_none()
            );
            for entry in descriptor["entries"].as_array().unwrap() {
                let mut key = prefix.clone();
                key.extend(bytes(&entry["key"]));
                assert!(raw_rows.insert(key, bytes(&entry["value"])).is_none());
            }
        }
        assert_eq!(
            store
                .iter()
                .filter(|(k, _)| k.first() == Some(&1))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<BTreeMap<_, _>>(),
            raw_rows
        );
        assert_eq!(
            materialize(decode(&store[&vec![0, 4]]), &metadata, &store, 0),
            board(phase)
        );
        if phase >= 1 {
            for x in [4, 5] {
                assert_eq!(child(observation, x), child(&steps[0]["observation"], x));
            }
        }
        match phase {
            1 => {
                assert_eq!(child(observation, 1), child(observation, 2));
                assert_eq!(child(observation, 1)["refcount"], 2);
            }
            2 => {
                assert_ne!(
                    child(observation, 1)["logical_id"],
                    child(observation, 2)["logical_id"]
                );
                assert_ne!(
                    child(observation, 1)["raw_id"],
                    child(observation, 2)["raw_id"]
                );
                assert_eq!(child(observation, 1)["refcount"], 1);
                assert_eq!(child(observation, 2)["refcount"], 1);
            }
            3 => {
                let removed = &step["action_result"]["deleted_child"];
                assert!(!metadata.contains_key(&Value::Integer(
                    removed["logical_id"].as_u64().unwrap().into()
                )));
                let prefix = bytes(&removed["prefix"]);
                assert!(!store.keys().any(|k| k.starts_with(&prefix)));
                assert_eq!(child(observation, 2), child(observation, 3));
                assert_eq!(child(observation, 3)["refcount"], 2);
                assert_eq!(child(observation, 1), child(&steps[2]["observation"], 1));
            }
            _ => {}
        }
        let call = trees
            .calls
            .lookup(&contract, call_id(owner, &nonce.into(), contract).0)
            .unwrap()
            .unwrap();
        assert_eq!(
            call.gas_used,
            [49783, 7235, 18029, 7235, 609235, 609235][phase].into()
        );
        if phase >= 4 {
            assert_eq!(
                decode(&call.return_value),
                Value::Tuple(vec![
                    Value::Integer(5.into()),
                    Value::Integer(5.into()),
                    Value::Integer(5.into()),
                    board(phase)
                ])
            );
            assert_eq!(store, stores[3]);
        }
        let charge = number(&step["charge"]);
        assert_eq!(
            charge,
            number(&row["receipts"][0]["gas_price"])
                .mul_u64(row["receipts"][0]["gas_used"].as_u64().unwrap())
                .add(&1_000_000_000_000_000u64.into())
        );
        charges.push(charge);
        stores.push(store);
    }
    for (closing, range) in observed["closing"]
        .as_array()
        .unwrap()
        .iter()
        .zip([0..5, 5..6])
    {
        let sum = range.fold(0.into(), |v: Unsigned, i| v.add(&charges[i]));
        let row = rows.iter().find(|r| &r["hash"] == closing).unwrap();
        assert_eq!(number(&row["fees"]), sum);
        assert!(
            row["snapshot"]["collections"]["calls"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    for reward in observed["rewards"].as_array().unwrap() {
        let before = view
            .trees(hash(&reward["before_hash"]), Default::default())
            .unwrap();
        let after = view
            .trees(hash(&reward["after_hash"]), Default::default())
            .unwrap();
        for delta in reward["deltas"].as_array().unwrap() {
            let key = AccountPublicKey(hash(&delta["public"]).0);
            let old = before.accounts.lookup(key).unwrap().unwrap();
            let new = after.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(old.balance(), &number(&delta["before"]));
            assert_eq!(new.balance(), &number(&delta["after"]));
            assert_eq!(new.balance(), &old.balance().add(&number(&delta["amount"])));
        }
    }
}
