// Mutable AEVM Sophia4 authorization through original canonical Iris and Ceres transitions.
use super::*;
use ae_codec::sophia::SophiaCode;
use ae_state::calls::ga_call_id;
use ae_tx::{TransactionLeaf, Wrapper};
use ae_vm_aevm::heap::{self, Value};

pub(super) fn fixture(fixtures: [(&str, &str); 2]) -> J {
    let [(base, base_digest), (tail, _)] = fixtures;
    for (text, digest) in fixtures {
        assert_eq!(
            hex::encode(ae_crypto::blake2b_256(text.as_bytes()).0),
            digest
        );
    }
    let mut value: J = serde_json::from_str(base).unwrap();
    let tail: J = serde_json::from_str(tail).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["base_digest"], base_digest);
    let rows = value["blocks"].as_array_mut().unwrap();
    assert_eq!(rows.len(), 215);
    assert_eq!(tail["base_last_hash"], rows.last().unwrap()["hash"]);
    let added = tail["blocks"].as_array().unwrap();
    assert_eq!(added.len(), 202);
    rows.extend(added.iter().cloned());
    assert_eq!(tail["metadata"].as_object().unwrap().len(), 5);
    for key in [
        "closing_height",
        "iris_height",
        "ceres_height",
        "ga_aevm",
        "fate_profiles",
    ] {
        value[key] = tail["metadata"][key].clone();
    }
    assert_eq!(value["closing_height"], 382);
    value
}

pub(super) fn boundaries(fixture: &J) -> Vec<usize> {
    let rows = fixture["blocks"].as_array().unwrap();
    let mut ends: Vec<_> = fixture["ga_aevm"]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| rows.iter().position(|r| r["hash"] == step["hash"]).unwrap())
        .collect();
    for height in [
        191, 193, 194, 196, 197, 198, 200, 202, 372, 373, 374, 376, 377, 378, 379, 380, 381, 382,
    ] {
        ends.push(
            rows.iter()
                .position(|r| r["kind"] == "key" && r["height"] == height)
                .unwrap(),
        );
    }
    ends.sort_unstable();
    ends.dedup();
    assert_eq!(ends.len(), 28);
    ends
}
fn int(value: &Unsigned) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, value.as_bytes())
}
fn expected(value: &J) -> BigInt {
    int(&number(value))
}

pub(super) fn verify(db: &ae_storage::Database, fixture: &J) {
    let view = db.view().unwrap();
    let rows = fixture["blocks"].as_array().unwrap();
    let data = &fixture["ga_aevm"];
    let owner = AccountPublicKey(hash(&data["owner"]).0);
    let sponsor = AccountPublicKey(hash(&data["sponsor"]).0);
    let contract = hash(&data["contract"]).0;
    let steps = data["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 10);
    assert_eq!(
        rows.iter().filter(|r| r.get("snapshot").is_some()).count(),
        73
    );
    let mut owner_balance = BigInt::from(1_000_000_000_000_000_000u64);
    let mut sponsor_balance = owner_balance.clone();
    let mut charges = Vec::new();
    let network = fixture["network_id"].as_str().unwrap().as_bytes();
    for (index, step) in steps.iter().enumerate() {
        let row = rows.iter().find(|r| r["hash"] == step["hash"]).unwrap();
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let Block::Micro(micro) = block(row) else {
            panic!("GA micro")
        };
        assert_eq!(micro.transactions.len(), 1);
        let signed = &micro.transactions[0];
        let tx = signed.transaction();
        let sponsored = matches!(index, 4 | 7);
        let metas: Vec<_> = tx
            .layers()
            .iter()
            .filter_map(|l| match l.wrapper() {
                Wrapper::GaMeta(m) => Some(m),
                _ => None,
            })
            .collect();
        assert_eq!(metas.len(), usize::from(index >= 2));
        assert_eq!(
            tx.layers().len(),
            usize::from(index >= 2) + usize::from(sponsored)
        );
        assert_eq!(
            signed.signatures().len(),
            usize::from(index < 2 || sponsored)
        );
        if sponsored {
            let Wrapper::PayingFor(payer) = tx.view().layer().unwrap().wrapper() else {
                panic!("sponsor")
            };
            assert_eq!(payer.payer, sponsor);
            assert_eq!(payer.nonce, (if index == 4 { 1 } else { 2 }).into());
        }
        let account = trees.accounts.lookup(owner).unwrap().unwrap();
        let payer = trees.accounts.lookup(sponsor).unwrap().unwrap();
        for (actual, key) in [(&account, "owner"), (&payer, "sponsor")] {
            assert_eq!(actual.serialize().unwrap(), bytes(&step[key]["encoded"]));
            assert_eq!(actual.balance(), &number(&step[key]["balance"]));
            assert_eq!(actual.nonce(), &number(&step[key]["nonce"]));
        }
        assert_eq!(account.nonce(), &u64::from(index > 0).into());
        assert_eq!(payer.nonce(), &[0, 0, 0, 0, 1, 1, 1, 2, 2, 2][index].into());
        if index == 0 {
            assert!(account.authorization().is_none());
        } else {
            let auth = account.authorization().unwrap();
            assert_eq!(auth.contract.value, contract);
            assert_eq!(auth.function, bytes(&data["auth_fun"]));
            assert_eq!(step["authorization"]["contract"]["vm_version"], 6);
            assert_eq!(
                step["authorization"]["contract"]["code"],
                steps[1]["authorization"]["contract"]["code"]
            );
            verify_contract(&trees, contract, &step["authorization"]["contract"]);
            let loaded = trees
                .contracts
                .lookup_with_code(contract, Default::default())
                .unwrap()
                .unwrap()
                .0;
            let store = loaded.store.unwrap().contents().unwrap();
            assert_eq!(loaded.contract.version.vm, 6);
            assert_eq!(loaded.contract.version.abi, 1);
            assert_eq!(step["authorization"]["argument"], index - 1);
            assert_eq!(
                store[&vec![0]],
                bytes(&step["authorization"]["stored_word"])
            );
            if index == 1 {
                let mut initial = vec![0; 32];
                initial[31] = 7;
                assert_eq!(store[&vec![0]], initial);
            }
            if index >= 2 {
                let meta = metas[0];
                assert_eq!(meta.account, owner);
                assert_eq!(meta.abi_version, 1.into());
                assert_eq!(meta.gas, 50_000.into());
                assert_eq!(meta.ttl, (index == 2).then(|| 0.into()));
                let mut wire = network.to_vec();
                let inner = tx.view().inner().unwrap();
                let inner = if sponsored {
                    inner.inner().unwrap()
                } else {
                    inner
                };
                wire.extend(inner.encode());
                let old_hash = ae_crypto::blake2b_256(&wire);
                let auth_hash = if row["protocol"].as_u64().unwrap() < 6 {
                    old_hash
                } else {
                    let hash = ae_crypto::blake2b_256(&meta.serialize_auth_data(&wire));
                    assert_ne!(hash, old_hash);
                    hash
                };
                assert_eq!(auth_hash, hash(&step["auth_hash"]));
                assert_eq!(store[&vec![0]], auth_hash.0);
                let calldata = Value::Tuple(vec![
                    Value::Integer(BigInt::from_bytes_be(Sign::Plus, &auth.function)),
                    Value::Tuple(vec![Value::Integer((index - 1).into())]),
                ]);
                assert_eq!(
                    meta.auth_data,
                    heap::encode(&calldata, Default::default()).unwrap()
                );
                let TransactionLeaf::Spend(spend) = tx.leaf() else {
                    panic!("GA Spend")
                };
                assert_eq!(spend.sender(), owner);
                assert_eq!(spend.nonce(), &0.into());
                assert_eq!(spend.recipient().value, sponsor.0);
            }
        }
        let calls = step["calls"].as_array().unwrap();
        assert_eq!(calls.len(), usize::from(index > 0));
        let mut gas_fee = BigInt::ZERO;
        for receipt in calls {
            let prefix = hash(&receipt["tree_prefix"]).0;
            let id = hash(&receipt["id"]);
            assert_eq!(prefix, if index == 1 { contract } else { owner.0 });
            let call = trees.calls.lookup(&prefix, id.0).unwrap().unwrap();
            assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
            assert_eq!(call.contract, contract);
            assert_eq!(call.caller.value, owner.0);
            assert_eq!(call.height, number(&row["height"]));
            assert_eq!(call.nonce, u64::from(index == 1).into());
            assert_eq!(call.gas_used, number(&receipt["public"]["gas_used"]));
            assert_eq!(call.gas_used, (if index == 1 { 74u64 } else { 845 }).into());
            assert_eq!(call.gas_price, number(&receipt["public"]["gas_price"]));
            assert_eq!(
                call.return_type,
                if index == 8 {
                    ReturnType::Error
                } else {
                    ReturnType::Ok
                }
            );
            assert!(call.log.is_empty());
            if index == 1 {
                let TransactionLeaf::GaAttach(attach) = tx.leaf() else {
                    panic!("attachment")
                };
                assert_eq!(attach.version().vm, 6);
                assert_eq!(attach.version().abi, 1);
                assert_eq!(attach.nonce(), &1.into());
                assert_eq!(attach.gas(), &100_000.into());
                assert_eq!(id, call_id(owner.0, attach.nonce(), contract));
                let input = SophiaCode::decode(attach.code()).unwrap();
                let mut stripped = input.clone();
                assert_eq!(stripped.type_info.len(), 2);
                assert_eq!(
                    stripped
                        .type_info
                        .iter()
                        .filter(|f| f.name == b"init")
                        .count(),
                    1
                );
                stripped.type_info.retain(|f| f.name != b"init");
                assert_eq!(row["protocol"], 4);
                assert_eq!(
                    input.compiler_version.as_deref(),
                    Some(b"ga-meta-vectors".as_slice())
                );
                // Lima historically rewrites this field when storing the code.
                stripped.compiler_version = Some(b"unknown".to_vec());
                assert_eq!(stripped.type_info.len(), 1);
                assert_eq!(stripped.type_info[0].hash, attach.auth_fun());
                assert_eq!(stripped.byte_code, input.byte_code);
                assert_eq!(
                    stripped.encode().unwrap(),
                    bytes(&step["authorization"]["contract"]["code"])
                );
            } else {
                assert_eq!(id, ga_call_id(metas[0].auth_id().0, contract));
                assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
            }
            if index == 8 {
                assert_eq!(call.return_value, b"inner_transaction_failed");
            } else if index > 1 {
                assert_eq!(
                    heap::decode(&heap::Type::Word, &call.return_value, Default::default())
                        .unwrap(),
                    Value::Integer(1.into())
                );
            }
            gas_fee += int(&call.gas_used) * int(&call.gas_price);
        }
        let deep_fee = transactions::accounting::deep_fee(tx.view(), &trees).unwrap();
        assert_eq!(deep_fee, expected(&step["deep_fee"]));
        assert_eq!(gas_fee, expected(&step["gas_fee"]));
        if index == 8 {
            assert_eq!(deep_fee, BigInt::from(1_000_000_000_000u64));
        }
        let charge = deep_fee + gas_fee;
        assert_eq!(charge, expected(&step["charge"]));
        if index > 0 {
            if sponsored {
                sponsor_balance -= &charge;
            } else {
                owner_balance -= &charge;
            }
            let amount = [0, 0, 17, 19, 23, 29, 31, 37, 0, 41][index];
            owner_balance -= amount;
            sponsor_balance += amount;
        }
        assert_eq!(int(account.balance()), owner_balance);
        assert_eq!(int(payer.balance()), sponsor_balance);
        charges.push(charge);
    }
    let groups = [0..3, 3..5, 5..6, 6..8, 8..9, 9..10];
    for (index, closing) in data["closing"].as_array().unwrap().iter().enumerate() {
        let row = rows.iter().find(|r| &r["hash"] == closing).unwrap();
        let fees = charges[groups[index].clone()].iter().sum::<BigInt>()
            + if index == 0 {
                expected(&data["funding_fee"])
            } else {
                BigInt::ZERO
            };
        assert_eq!(expected(&row["fees"]), fees);
        assert!(
            row["snapshot"]["collections"]["calls"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    for reward in data["rewards"].as_array().unwrap() {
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
            assert_eq!(
                int(new.balance()) - int(old.balance()),
                expected(&delta["amount"])
            );
        }
    }
}
