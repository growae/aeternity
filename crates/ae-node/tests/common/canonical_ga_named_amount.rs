// A direct transfer to A, a sponsored out-of-gas call to B through the
// retargeted name, then a sponsored retry through that same name.
use super::*;
use ae_chain::transaction_info::{Error, Lookup, repository::Reader};
use ae_state::names::NamePointerResolver;
use ae_types::{Id, IdTag};

#[tokio::test]
async fn ceres_ga_named_amount_error_and_recovery_profile_0() {
    replay_amount(0).await;
}

#[tokio::test]
async fn ceres_ga_named_amount_error_and_recovery_profile_1() {
    replay_amount(1).await;
}

async fn replay_amount(profile: usize) {
    let raw = include_bytes!("../fixtures/ga_named_amount_tail.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw).0),
        "5234cb7c2404319f1d00d90848063d6367c86eaf5ff590ec83259eb1b8fd2aaa"
    );
    let mut tail: J = serde_json::from_slice(raw).unwrap();
    let control = include_bytes!("../fixtures/ga_named_canonical_tail.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(control).0),
        tail["control_digest"].as_str().unwrap()
    );
    let mut prefix: J = serde_json::from_slice(control).unwrap();
    assert_eq!(prefix["base_digest"], crate::GA_CREATE[2].1);
    let mut input = fixture(crate::GA_CREATE);
    let mut data = prefix["metadata"]["ga_named"].take();
    // Both branches share all blocks through the first pointer. The two
    // collections below have fixed keys, with only a few changed values.
    let blocks = data["blocks"].as_array_mut().unwrap();
    blocks.truncate(5);
    for mut row in tail["blocks"].as_array_mut().unwrap().drain(..) {
        let previous = blocks.last().unwrap();
        assert_eq!(row["previous"], previous["hash"]);
        let snapshot = row["snapshot"].as_object_mut().unwrap();
        for (tree, changes) in [
            ("accounts", "accounts_changes"),
            ("contracts", "contracts_changes"),
        ] {
            let mut collection = previous["snapshot"]["collections"][tree].clone();
            for change in snapshot.remove(changes).unwrap().as_array().unwrap() {
                let i = usize::try_from(change[0].as_u64().unwrap()).unwrap();
                collection[i]["value"] = change[1].clone();
            }
            snapshot.get_mut("collections").unwrap()[tree] = collection;
        }
        blocks.push(row);
    }
    let steps = data["steps"].as_array_mut().unwrap();
    steps.truncate(3);
    steps.append(tail["steps"].as_array_mut().unwrap());
    data["reopen"] = tail["reopen"].take();
    input["ga_named_amount"] = data;
    input["fate_profiles"] = tail["fate_profiles"].take();
    replay_value(input, Protocol::Ceres, profile).await;
}

pub(super) fn observations(db: &ae_storage::Database, fixture: &J) {
    let data = &fixture["ga_named_amount"];
    let rows = data["blocks"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    let name = hash(&data["hash"]).0;
    let view = db.view().unwrap();
    let mut reader = Reader::new(&view, Default::default()).unwrap();
    let reopen = &data["reopen"];
    assert_eq!(reopen["before_roots"], reopen["after_roots"]);
    assert_eq!(reopen["reread_included"], 7);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(reopen["after_roots"][i]["hash"], row["hash"]);
        assert_eq!(reopen["after_roots"][i]["root"], row["state"]);
    }

    for (i, label, counter) in [
        (5, "direct_named", 16),
        (7, "low_named", 17),
        (8, "recovery_named", 18),
    ] {
        let step = &steps[i - 2];
        assert_eq!(step["label"], label);
        assert_eq!(step["counter"], counter);
        assert_eq!(step["owner"]["nonce"], 1);
        let sponsored = i != 5;
        let failed = i == 7;
        let target = hash(&data["contracts"][usize::from(sponsored)]).0;
        let row = &rows[i];
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        assert_eq!(step["hash"], row["hash"]);
        assert_eq!(
            trees.names.resolve_id(name, b"contract_pubkey").unwrap(),
            Id::new(IdTag::Contract, target)
        );
        let Block::Micro(micro) = block(row) else {
            panic!("expected a call microblock")
        };
        let [signed] = micro.transactions.as_slice() else {
            panic!("expected one transaction")
        };
        let tx = signed.transaction();
        let mut inner = tx.view();
        if sponsored {
            let Wrapper::PayingFor(payer) = inner.layer().unwrap().wrapper() else {
                panic!("missing sponsor")
            };
            assert_eq!(payer.nonce, number(&step["sponsor"]["nonce"]));
            inner = inner.inner().unwrap();
        }
        let Wrapper::GaMeta(meta) = inner.layer().unwrap().wrapper() else {
            panic!("missing GA")
        };
        let TransactionLeaf::Contract(ct) = tx.leaf() else {
            panic!("missing contract call")
        };
        assert_eq!(ct.amount(), &7.into());
        let limit = if failed { 2000u64 } else { 100_000 };
        assert_eq!(ct.gas(), &Unsigned::from(limit));
        let ContractOperation::Call { contract, .. } = ct.operation() else {
            panic!("expected a named call")
        };
        assert_eq!(*contract, Id::new(IdTag::Name, name));
        let auth =
            ga_nested::historical_call(db, rows, row, meta, &step["layers"][0]["call"]).unwrap();
        assert_eq!(auth.return_type, ReturnType::Ok);
        assert_eq!(auth.gas_used, 2326.into());
        let id = ga_call_id(meta.auth_id().0, name);
        let leaf = reader.contract(name, id, hash(&row["hash"])).unwrap();
        assert_eq!(leaf.serialize().unwrap(), bytes(&step["leaf"]["encoded"]));
        assert_eq!(leaf.contract, target);
        assert_eq!(leaf.target(), name);
        assert!(trees.calls.lookup(&target, id.0).unwrap().is_none());
        for (j, r) in rows.iter().enumerate() {
            let at = reader.contract(name, id, hash(&r["hash"]));
            if (i..9).contains(&j) {
                assert_eq!(at.as_ref().unwrap(), &leaf);
            } else {
                assert_eq!(at, Err(Error::CallNotFound));
            }
        }

        // The GA succeeds even when the leaf consumes its whole gas allowance.
        // Only the successful calls transfer the amount and increment storage.
        account(&trees, &step["target_account"]);
        verify_contract(&trees, target, &step["created"]);
        let base = &fixture["ga_create"]["steps"][3 + usize::from(sponsored)];
        let value = if failed { 0u64 } else { 7 };
        if failed {
            assert_eq!(leaf.return_type, ReturnType::Error);
            assert!(leaf.return_value.is_empty());
            assert_eq!(step["target_account"], base["target_account"]);
            assert_eq!(step["created"], base["created"]);
        } else {
            assert_eq!(leaf.return_type, ReturnType::Ok);
            assert_eq!(state_value(&trees, target, 1), Value::Integer(44.into()));
        }
        assert_eq!(
            integer(&step["target_account"]["balance"])
                - integer(&base["target_account"]["balance"]),
            BigInt::from(value)
        );
        let gas = if failed { 2000 } else { 2062 };
        assert_eq!(leaf.gas_used, gas.into());
        let fees = if sponsored { 3 } else { 2 };
        let charge = BigInt::from(fees * FEE + (2326 + gas) * PRICE);
        assert_eq!(integer(&step["charge"]), charge);
        let paid =
            |who: &str| integer(&step["before"][who]["balance"]) - integer(&step[who]["balance"]);
        assert_eq!(paid("funder"), BigInt::ZERO);
        if sponsored {
            assert_eq!(paid("owner"), BigInt::from(value));
            assert_eq!(paid("sponsor"), charge);
        } else {
            assert_eq!(paid("owner"), charge + value);
            assert_eq!(paid("sponsor"), BigInt::ZERO);
        }
        assert_eq!(
            transactions::accounting::used_gas(tx.view(), &570.into(), Protocol::Ceres, &trees)
                .unwrap(),
            integer(&step["used_gas"])
        );
    }
    assert_eq!(
        integer(&rows[9]["fees"]),
        steps[1..]
            .iter()
            .map(|s| integer(&s["charge"]))
            .sum::<BigInt>()
    );
}
