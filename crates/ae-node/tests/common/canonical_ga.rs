// Generalized accounts and sponsorship through the ordinary canonical pipeline.
use super::*;
use ae_state::calls::ga_call_id;
use ae_tx::{TransactionLeaf, Wrapper};
use ae_vm_fate::value::Value;

pub(super) fn fixture(fixtures: [(&str, &str); 3]) -> J {
    let [base, shared, (tail, digest)] = fixtures;
    let mut result = shared_maps::fixture([base, shared]);
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(tail.as_bytes()).0),
        digest
    );
    let tail: J = serde_json::from_str(tail).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["ancestor_digest"], base.1);
    assert_eq!(tail["base_digest"], shared.1);
    let rows = result["blocks"].as_array_mut().unwrap();
    assert_eq!(rows.len(), 439);
    assert_eq!(tail["base_last_hash"], rows.last().unwrap()["hash"]);
    let extra = tail["blocks"].as_array().unwrap();
    assert_eq!(extra.len(), 193);
    rows.extend(extra.iter().cloned());
    assert_eq!(tail["metadata"].as_object().unwrap().len(), 3);
    for key in ["closing_height", "generalized", "fate_profiles"] {
        result[key] = tail["metadata"][key].clone();
    }
    assert_eq!(result["closing_height"], 567);
    result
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
    let ga = &fixture["generalized"];
    let owner = AccountPublicKey(hash(&ga["owner"]).0);
    let sponsor = AccountPublicKey(hash(&ga["sponsor"]).0);
    let contract = hash(&ga["contract"]).0;
    let shared = hash(&fixture["shared_map"]["contract"]).0;
    let steps = ga["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 8);
    let mut owner_balance = BigInt::from(1_000_000_000_000_000_000u64);
    let mut sponsor_balance = owner_balance.clone();
    let mut charges = Vec::new();
    for (index, step) in steps.iter().enumerate() {
        let row = rows.iter().find(|r| r["hash"] == step["hash"]).unwrap();
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let Block::Micro(micro) = block(row) else {
            panic!("GA micro")
        };
        let signed = &micro.transactions[0];
        let tx = signed.transaction();
        let metas: Vec<_> = tx
            .layers()
            .iter()
            .filter_map(|layer| match layer.wrapper() {
                Wrapper::GaMeta(meta) => Some(meta),
                _ => None,
            })
            .collect();
        assert_eq!(metas.len(), usize::from(matches!(index, 2 | 3 | 4 | 6 | 7)));
        let sponsored = matches!(index, 1 | 3 | 7);
        assert_eq!(
            tx.layers()
                .iter()
                .filter(|layer| matches!(layer.wrapper(), Wrapper::PayingFor(_)))
                .count(),
            usize::from(sponsored)
        );
        if sponsored {
            let Wrapper::PayingFor(payer) = tx.view().layer().unwrap().wrapper() else {
                panic!("outer sponsor")
            };
            assert_eq!(payer.payer, sponsor);
            assert_eq!(payer.nonce, [0, 1, 0, 2, 0, 0, 0, 4][index].into());
            assert_eq!(signed.signatures().len(), 1);
        }
        let account = trees.accounts.lookup(owner).unwrap().unwrap();
        let payer = trees.accounts.lookup(sponsor).unwrap().unwrap();
        for (actual, field) in [(&account, "owner"), (&payer, "sponsor")] {
            assert_eq!(actual.serialize().unwrap(), bytes(&step[field]["encoded"]));
            assert_eq!(actual.nonce(), &number(&step[field]["nonce"]));
            assert_eq!(actual.balance(), &number(&step[field]["balance"]));
        }
        assert_eq!(account.nonce(), &u64::from(index > 0).into());
        assert_eq!(payer.nonce(), &[0, 1, 1, 2, 2, 3, 3, 4][index].into());
        if index == 0 {
            assert!(account.authorization().is_none());
        } else {
            let authorization = account.authorization().unwrap();
            assert_eq!(authorization.contract.value, contract);
            assert_eq!(authorization.function, bytes(&ga["auth_fun"]));
            verify_contract(&trees, contract, &step["authorization"]["contract"]);
            let loaded = trees
                .contracts
                .lookup_with_code(contract, Default::default())
                .unwrap()
                .unwrap()
                .0;
            let store = loaded.store.unwrap().contents().unwrap();
            assert_eq!(
                ae_vm_fate::encoding::decode(&store[&vec![0, 1]], Default::default()).unwrap(),
                Value::Integer([0, 0, 1, 2, 3, 3, 4, 5][index].into())
            );
        }
        verify_contract(&trees, shared, &step["shared_contract"]);
        assert_eq!(
            step["shared_contract"], steps[0]["shared_contract"],
            "authorized reads leave all map storage unchanged"
        );
        let calls = step["calls"].as_array().unwrap();
        assert_eq!(calls.len(), [0, 1, 1, 2, 1, 0, 1, 2][index]);
        let mut gas_fee = BigInt::ZERO;
        for (ordinal, receipt) in calls.iter().enumerate() {
            let prefix = hash(&receipt["tree_prefix"]).0;
            let id = hash(&receipt["id"]);
            let call = trees.calls.lookup(&prefix, id.0).unwrap().unwrap();
            assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
            assert_eq!(call.contract, hash(&receipt["contract"]).0);
            assert_eq!(call.height, number(&row["height"]));
            assert_eq!(call.gas_used, number(&receipt["public"]["gas_used"]));
            assert_eq!(call.gas_price, number(&receipt["public"]["gas_price"]));
            assert!(call.log.is_empty());
            assert_eq!(
                call.return_type,
                if index == 4 {
                    ReturnType::Error
                } else {
                    ReturnType::Ok
                }
            );
            gas_fee += int(&call.gas_used) * int(&call.gas_price);
            if index == 1 {
                let TransactionLeaf::GaAttach(attach) = tx.leaf() else {
                    panic!("GA attachment")
                };
                assert_eq!(attach.owner(), owner);
                assert_eq!(attach.nonce(), &1.into());
                assert_eq!(prefix, contract);
                assert_eq!(id, call_id(owner.0, attach.nonce(), contract));
                assert_eq!(tx.view().layer().unwrap().inner_signatures().len(), 1);
            } else {
                let meta = metas[0];
                assert_eq!(meta.account, owner);
                assert_eq!(meta.gas, 50_000.into());
                assert_eq!(meta.abi_version, 3.into());
                assert!(meta.ttl.is_none());
                assert_eq!(id, ga_call_id(meta.auth_id().0, call.contract));
                assert_eq!(prefix, if ordinal == 0 { owner.0 } else { shared });
                if ordinal == 0 {
                    assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
                }
                assert_eq!(call.caller.value, owner.0);
                assert_eq!(call.nonce, 0.into());
                if index == 4 {
                    assert_eq!(call.return_value, b"inner_transaction_failed");
                }
            }
        }
        let deep_fee = transactions::accounting::deep_fee(tx.view(), &trees).unwrap();
        assert_eq!(deep_fee, expected(&step["deep_fee"]));
        assert_eq!(gas_fee, expected(&step["gas_fee"]));
        let charge = deep_fee + gas_fee;
        assert_eq!(charge, expected(&step["charge"]));
        if index == 4 {
            assert_eq!(
                expected(&step["deep_fee"]),
                BigInt::from(1_000_000_000_000u64)
            );
        }
        match index {
            0 => {}
            1 | 3 | 7 => sponsor_balance -= &charge,
            2 => {
                owner_balance -= &charge + 17;
                sponsor_balance += 17;
            }
            4 => owner_balance -= &charge,
            5 => {
                owner_balance += 11;
                sponsor_balance -= &charge + 11;
            }
            6 => {
                owner_balance -= &charge + 19;
                sponsor_balance += 19;
            }
            _ => unreachable!(),
        }
        assert_eq!(int(account.balance()), owner_balance);
        assert_eq!(int(payer.balance()), sponsor_balance);
        charges.push(charge);
    }
    for (index, closing) in ga["closing"].as_array().unwrap().iter().enumerate() {
        let row = rows.iter().find(|r| &r["hash"] == closing).unwrap();
        let subset = if index == 0 {
            &charges[..5]
        } else {
            &charges[5..]
        };
        let fees = subset.iter().sum::<BigInt>()
            + if index == 0 {
                expected(&ga["funding_fee"])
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
    for reward in ga["rewards"].as_array().unwrap() {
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
