// Roll back deployments and mutations separately. The same mutable FATE1
// authorization contract controls all three FATE3 contracts.
use super::*;
use ae_storage::Database;

fn input() -> J {
    let mut input = fixture(crate::GA_CREATE);
    let raw = include_bytes!("../fixtures/ga_create_insertion_events.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw).0),
        "79da1e5b8c16e7ea2545b0410c53c3fc39d47094ecaf935c751243e14cb4fe42"
    );
    let mut events = serde_json::from_slice::<Vec<J>>(raw).unwrap().into_iter();
    for row in input["ga_create"]["blocks"].as_array_mut().unwrap() {
        if row["kind"] == "micro" {
            let expected = events.next().unwrap();
            assert_eq!(row["hash"], expected["block"]);
            assert_eq!(
                row["transaction_observations"][0]["transaction_hash"],
                expected["transaction_hash"]
            );
            row["ga_insertion"] = expected;
        }
    }
    assert!(events.next().is_none());
    input
}

fn check(db: &Database, fixture: &J, last: usize) {
    let data = &fixture["ga_create"];
    let rows = data["blocks"].as_array().unwrap();
    // The recovery history includes the key immediately before the tail.
    let tip = &rows[last - 1];
    let stage = data["stages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["hash"] == tip["hash"])
        .unwrap();
    ga_nested::stage(db, fixture, stage);
    let view = db.view().unwrap();
    let trees = view.trees(hash(&tip["hash"]), Default::default()).unwrap();
    let steps = data["steps"].as_array().unwrap();
    let retained = rows[..last].iter().filter(|r| r["kind"] == "micro").count();

    // Rolling back a bump restores the initial store. Rolling back the
    // corresponding creation also removes the contract account and deposit.
    for (i, created) in steps[..3].iter().enumerate() {
        let target = hash(&created["target"]).0;
        if i >= retained {
            assert!(!trees.contracts.is_contract(target).unwrap());
            assert!(
                trees
                    .accounts
                    .lookup(AccountPublicKey(target))
                    .unwrap()
                    .is_none()
            );
        } else {
            let latest = if i + 3 < retained {
                &steps[i + 3]
            } else {
                created
            };
            verify_contract(&trees, target, &latest["created"]);
            account(&trees, &latest["target_account"]);
            assert_eq!(
                state_value(&trees, target, 1),
                Value::Integer(integer(&latest["value"]))
            );
        }
    }

    // Mined queries use the transaction's own block. Only this generation's
    // receipts remain in the tip tree, including both layers of nested_create.
    for (index, step) in steps.iter().enumerate() {
        let id = hash(&step["transaction_hash"]);
        let read = |request| queries::read(db.view().unwrap(), request).unwrap();
        if index < retained {
            assert_eq!(
                ga_nested::signed_lookup(read(Request::Hash(id))),
                step["lookup"]
            );
            info_after_reopen(db, step, index);
        } else {
            assert_eq!(read(Request::Hash(id)), queries::Reply::MissingTransaction);
            assert_eq!(read(Request::Info(id)), queries::Reply::MissingTransaction);
        }
        for call in step["layers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|layer| &layer["call"])
            .chain(std::iter::once(&step["leaf"]))
        {
            let prefix = hash(&call["tree_prefix"]).0;
            let key = hash(&call["id"]).0;
            let actual = trees.calls.lookup(&prefix, key).unwrap();
            let live = index < retained && call["public"]["height"] == tip["height"];
            assert_eq!(
                actual.map(|c| c.serialize().unwrap()),
                live.then(|| bytes(&call["encoded"])),
                "receipt at {} for {}",
                stage["label"],
                step["label"]
            );
        }
    }
    if last == rows.len() {
        // Verify all historical stores, auth IDs, gas, deposits, receipts
        // and delayed rewards again after restoring the original suffix.
        observations(db, fixture);
    }
}

async fn recover(profile: usize) {
    let chain = Box::pin(replay_phases(
        input(),
        Protocol::Ceres,
        profile,
        None,
        false,
    ))
    .await;
    let data = &chain.2["ga_create"];
    let mut rows = vec![chain.2["blocks"][416].clone()];
    rows.extend(data["blocks"].as_array().unwrap().iter().cloned());
    let stages = data["stages"].as_array().unwrap();
    for (label, height, counter, payer_nonce) in [
        ("second_reward", 566, 15, 4),
        ("first_reward", 564, 15, 4),
        ("sponsored_bump", 387, 14, 4),
        ("direct_bump", 385, 13, 3),
        ("nested_create", 385, 12, 3),
        ("first_close", 384, 10, 3),
        ("sponsored_create", 383, 10, 3),
        ("direct_create", 383, 9, 2),
        ("anchor", 383, 8, 2),
    ] {
        let stage = stages.iter().find(|s| s["label"] == label).unwrap();
        let cut = rows
            .iter()
            .position(|r| r["hash"] == stage["hash"])
            .unwrap();
        assert_eq!(rows[cut]["height"], height);
        assert_eq!(stage["counter"], counter);
        assert_eq!(stage["sponsor"]["nonce"], payer_nonce);
        Box::pin(minerva_rollback::replay_rows(
            &chain,
            Protocol::Ceres,
            &rows,
            cut,
            0,
            check,
        ))
        .await;
    }
}

#[tokio::test]
async fn ceres_ga_create_recovery_profile_0() {
    recover(0).await;
}

#[tokio::test]
async fn ceres_ga_create_recovery_profile_1() {
    recover(1).await;
}
