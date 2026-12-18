// Reuse the original GA creation chain through its last payout at 568.
// The same FATE call by name is authorized twice across a pointer update.
use super::*;
use ae_chain::transaction_info::{Error, Info, Lookup, repository::Reader};
use ae_state::names::{NamePointerResolver, PointerValue, hashing};
use ae_tx::NameOperation;
use ae_types::{Id, IdTag};

#[tokio::test]
async fn ceres_ga_calls_retarget_name_and_reopen_profile_0() {
    replay_named(0).await;
}

#[tokio::test]
async fn ceres_ga_calls_retarget_name_and_reopen_profile_1() {
    replay_named(1).await;
}

async fn replay_named(profile: usize) {
    let raw = include_bytes!("../fixtures/ga_named_canonical_tail.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw).0),
        "68be613819b8af8b2614e1967cfd66870fc440ca8e344ecc702d8f985fb402fa"
    );
    let mut tail: J = serde_json::from_slice(raw).unwrap();
    let mut input = fixture(crate::GA_CREATE);
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["ancestor_digest"], crate::GA_CREATE[0].1);
    assert_eq!(tail["fork_digest"], crate::GA_CREATE[1].1);
    assert_eq!(tail["base_digest"], crate::GA_CREATE[2].1);
    assert_eq!(
        tail["base_last_hash"],
        input["ga_create"]["blocks"][191]["hash"]
    );
    let data = &tail["metadata"]["ga_named"];
    assert_eq!(data["blocks"][0]["previous"], tail["base_last_hash"]);
    assert_eq!(data["closing_height"], 571);
    assert_eq!(
        data["reopen"]["before_roots"],
        data["reopen"]["after_roots"]
    );
    assert_eq!(data["reopen"]["reread_included"], 6);
    assert_eq!(data["reopen"]["new_supervisor"], true);
    assert_eq!(data["reopen"]["after_roots"].as_array().unwrap().len(), 9);
    for i in 0..2 {
        assert_eq!(data["contracts"][i], input["ga_create"]["contracts"][i]);
    }
    input["ga_named"] = tail["metadata"]["ga_named"].take();
    input["fate_profiles"] = tail["metadata"]["fate_profiles"].take();
    replay_value(input, Protocol::Ceres, profile).await;
}

fn check_state<S: NodeReader>(trees: &Trees<S, S>, fixture: &J, expected: &J, index: usize) {
    let data = &fixture["ga_named"];
    let name = hash(&data["hash"]).0;
    let funder = hash(&fixture["owner"]).0;
    let contract = hash(&fixture["ga_forks"]["contract"]).0;
    for role in ["funder", "owner", "sponsor"] {
        account(trees, &expected[role]);
    }
    assert_eq!(hash(&expected["funder"]["public"]).0, funder);
    assert_eq!(expected["owner"]["public"], fixture["ga_forks"]["owner"]);
    assert_eq!(
        expected["sponsor"]["public"],
        fixture["ga_forks"]["sponsor"]
    );
    assert_eq!(expected["owner"]["nonce"], 1);
    assert_eq!(expected["sponsor"]["nonce"], if index >= 7 { 5 } else { 4 });
    assert_eq!(
        expected["counter"],
        [15, 15, 15, 15, 15, 16, 16, 17, 17][index]
    );
    assert_eq!(
        state_value(trees, contract, 1),
        Value::Integer(integer(&expected["counter"]))
    );
    verify_contract(trees, contract, &expected["contract"]);
    // Both counters start at 43. Only the resolved target changes at each call.
    for (i, at) in [5usize, 7].into_iter().enumerate() {
        let key = hash(&data["contracts"][i]).0;
        let (deployment, value) = if index >= at {
            (&data["steps"][at - 2], 44)
        } else {
            (&fixture["ga_create"]["steps"][i + 3], 43)
        };
        assert_eq!(expected["values"][i], value);
        assert_eq!(state_value(trees, key, 1), Value::Integer(value.into()));
        assert_eq!(hash(&deployment["target"]).0, key);
        verify_contract(trees, key, &deployment["created"]);
        account(trees, &deployment["target_account"]);
    }
    let commitment = trees.names.commitment(hash(&data["commitment"]).0).unwrap();
    if matches!(index, 1 | 2) {
        let c = commitment.unwrap();
        assert_eq!(c.owner, Id::new(IdTag::Account, funder));
        assert_eq!(c.created, 569.into());
    } else {
        assert!(commitment.is_none());
    }
    let stored = trees.names.name(name).unwrap();
    let observed = &expected["name"];
    if index < 3 {
        assert_eq!(observed["status"], "absent");
        assert!(stored.is_none());
        return;
    }
    let stored = stored.unwrap();
    assert_eq!(stored.serialize().unwrap(), bytes(&observed["encoded"]));
    assert_eq!(stored.owner, Id::new(IdTag::Account, funder));
    assert_eq!(stored.status, b"claimed");
    assert_eq!(stored.expires_by, number(&observed["ttl"]));
    assert_eq!(stored.client_ttl, number(&observed["client_ttl"]));
    if index == 3 {
        assert!(stored.pointers.is_empty());
    } else {
        let target = hash(&data["contracts"][usize::from(index >= 6)]);
        assert_eq!(stored.pointers.len(), 2);
        assert_eq!(
            trees.names.resolve_id(name, b"contract_pubkey").unwrap(),
            Id::new(IdTag::Contract, target.0)
        );
        assert_eq!(
            stored.resolve(b"metadata").unwrap(),
            &PointerValue::Data(b"canonical-name-owner".to_vec())
        );
        assert_eq!(stored.expires_by, 1070.into());
        assert_eq!(stored.client_ttl, 60.into());
    }
}

fn name_operation(step: &J, data: &J, tx: &Transaction) {
    let TransactionLeaf::Name(n) = tx.leaf() else {
        panic!("name operation")
    };
    assert!(tx.layers().is_empty());
    assert_eq!(n.account().0, hash(&step["funder"]["public"]).0);
    assert_eq!(n.nonce(), &number(&step["funder"]["nonce"]));
    assert_eq!(n.fee(), &FEE.into());
    assert_eq!(step["owner"], step["before"]["owner"]);
    assert_eq!(step["sponsor"], step["before"]["sponsor"]);
    let mut debit = BigInt::from(FEE);
    match (step["label"].as_str().unwrap(), n.operation()) {
        ("preclaim", NameOperation::Preclaim { commitment }) => {
            assert_eq!(*commitment, hash(&data["commitment"]).0);
        }
        (
            "claim",
            NameOperation::Claim {
                name,
                salt,
                name_fee: Some(fee),
            },
        ) => {
            assert_eq!(name.as_slice(), data["name"].as_str().unwrap().as_bytes());
            assert_eq!(salt, &number(&data["salt"]));
            assert_eq!(hashing::name_hash(name), hash(&data["hash"]));
            assert_eq!(
                hashing::commitment_hash(name, salt).unwrap(),
                hash(&data["commitment"])
            );
            assert_eq!(fee, &number(&data["name_fee"]));
            debit += integer(&data["name_fee"]);
        }
        (
            "first_pointer" | "retarget",
            NameOperation::Update {
                name,
                name_ttl,
                client_ttl,
                pointers,
            },
        ) => {
            assert_eq!(*name, hash(&data["hash"]).0);
            assert_eq!(name_ttl, &500.into());
            assert_eq!(client_ttl, &60.into());
            assert_eq!(pointers.len(), 2);
            assert_eq!(
                step["lookup"]["body"]["tx"]["pointers"],
                step["name"]["pointers"]
            );
        }
        _ => panic!("unexpected name operation"),
    }
    assert_eq!(
        integer(&step["before"]["funder"]["balance"]) - integer(&step["funder"]["balance"]),
        debit
    );
}

fn named_call(
    db: &ae_storage::Database,
    fixture: &J,
    row: &J,
    step: &J,
    signed: &SignedTransaction<Transaction>,
    sponsored: bool,
) -> Vec<u8> {
    let data = &fixture["ga_named"];
    let rows = data["blocks"].as_array().unwrap();
    let view = db.view().unwrap();
    let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
    let owner = AccountPublicKey(hash(&fixture["ga_forks"]["owner"]).0);
    let auth_contract = hash(&fixture["ga_forks"]["contract"]).0;
    let name = hash(&data["hash"]).0;
    let target = hash(&data["contracts"][usize::from(sponsored)]).0;
    let height = number(&row["height"]);
    assert_eq!(height, 570.into());
    assert_eq!(step["funder"], step["before"]["funder"]);
    assert_eq!(step["name"], step["before"]["name"]);
    let tx = signed.transaction();
    assert_eq!(tx.layers().len(), 1 + usize::from(sponsored));
    assert_eq!(signed.signatures().len(), usize::from(sponsored));
    assert!(tx.layers().iter().all(|l| l.inner_signatures().is_empty()));
    let mut current = tx.view();
    if sponsored {
        let Wrapper::PayingFor(p) = current.layer().unwrap().wrapper() else {
            panic!("sponsor")
        };
        assert_eq!(p.payer.0, hash(&fixture["ga_forks"]["sponsor"]).0);
        assert_eq!(p.nonce, 5.into());
        assert_eq!(p.fee, FEE.into());
        current = current.inner().unwrap();
    }
    let Wrapper::GaMeta(meta) = current.layer().unwrap().wrapper() else {
        panic!("GA")
    };
    assert_eq!(meta.account, owner);
    assert_eq!(meta.fee, FEE.into());
    assert_eq!(meta.abi_version, 3.into());
    assert_eq!(meta.gas, 50_000.into());
    assert!(meta.ttl.is_none());
    assert_eq!(meta.gas_price, PRICE.into());
    let layer = &step["layers"][0];
    let auth = meta.auth_id();
    assert_eq!(auth, hash(&layer["auth_id"]));
    assert_eq!(meta.auth_data, bytes(&layer["auth_data"]));
    assert_eq!(
        meta.auth_data,
        ae_vm_fate::abi::create_calldata(
            b"authorize",
            vec![Value::Integer(integer(&step["counter"]))],
            Default::default()
        )
        .unwrap()
    );
    let inner = current.inner().unwrap();
    let TransactionLeaf::Contract(ct) = inner.leaf() else {
        panic!("contract call")
    };
    assert_eq!(ct.signer(), owner);
    assert!(ct.valid_at_protocol(Protocol::Ceres));
    assert!(!ct.valid_at_protocol(Protocol::Iris));
    assert_eq!(ct.gas(), &100_000.into());
    assert_eq!(ct.gas_price(), &PRICE.into());
    assert_eq!(ct.nonce(), &0.into());
    assert_eq!(ct.amount(), &0.into());
    assert_eq!(ct.fee(), &FEE.into());
    let ContractOperation::Call {
        contract,
        abi_version,
        call_data,
    } = ct.operation()
    else {
        panic!("named target")
    };
    assert_eq!(*contract, Id::new(IdTag::Name, name));
    assert_eq!(abi_version, &3.into());
    assert_eq!(
        *call_data,
        ae_vm_fate::abi::create_calldata(b"bump", vec![], Default::default()).unwrap()
    );
    let mut network = fixture["network_id"].as_str().unwrap().as_bytes().to_vec();
    let payload = inner.encode();
    network.extend_from_slice(&payload);
    let digest = ae_crypto::blake2b_256(&meta.serialize_auth_data(&network));
    assert_eq!(digest, hash(&layer["auth_hash"]));
    assert_eq!(
        state_value(&trees, auth_contract, 2),
        Value::Variant {
            arities: vec![0.into(), 1.into()],
            tag: 1,
            values: vec![Value::Bytes(digest.0.to_vec())]
        }
    );
    let aid = ga_call_id(auth.0, auth_contract);
    let id = ga_call_id(auth.0, name);
    let auth_call = receipt(&trees, &layer["call"], owner.0, aid, owner, &height);
    assert_eq!(aid, hash(&layer["call_id"]));
    assert_eq!(auth_call.contract, auth_contract);
    assert_eq!(
        ae_vm_fate::encoding::decode(&auth_call.return_value, Default::default()).unwrap(),
        Value::Boolean(true)
    );
    assert_eq!(auth_call.gas_used, 2326.into());
    let leaf = receipt(&trees, &step["leaf"], name, id, owner, &height);
    assert_eq!(leaf.contract, target);
    assert_eq!(leaf.target(), name);
    assert_eq!(leaf.call_target.as_deref(), Some(name.as_slice()));
    assert_eq!(leaf.gas_used, 2062.into());
    assert_eq!(
        ae_vm_fate::encoding::decode(&leaf.return_value, Default::default()).unwrap(),
        Value::Integer(44.into())
    );
    let gas = auth_call.gas_used.to_u64().unwrap() + leaf.gas_used.to_u64().unwrap();
    let total = charge(&trees, step, tx, &height, gas, false, sponsored);
    let fees = if sponsored { 3 } else { 2 };
    assert_eq!(total, BigInt::from(fees * FEE + gas * PRICE));

    // Retargeting cannot move an existing receipt. Both are cleared by key 571.
    let mut reader = Reader::new(&view, Default::default()).unwrap();
    let start = if sponsored { 7 } else { 5 };
    for (i, r) in rows.iter().enumerate() {
        let result = reader.contract(name, id, hash(&r["hash"]));
        if (start..8).contains(&i) {
            assert_eq!(result.as_ref().unwrap(), &leaf);
        } else {
            assert_eq!(result, Err(Error::CallNotFound));
        }
    }
    for (prefix, wrong) in [
        (name, call_id(owner.0, ct.nonce(), name)),
        (target, id),
        (target, ga_call_id(auth.0, target)),
    ] {
        assert!(trees.calls.lookup(&prefix, wrong.0).unwrap().is_none());
    }
    let call = ga_nested::historical_call(db, rows, row, meta, &layer["call"]).unwrap();
    // The original selector sees the outer payer and emits only the inner type.
    let inner = if sponsored {
        Info::Type(TransactionKind::ContractCall)
    } else {
        Info::Call(Box::new(leaf))
    };
    ga_nested::mined_info(
        db,
        signed,
        Ok(Info::Ga {
            call,
            inner: Box::new(inner),
        }),
    );
    let reply = queries::read(db.view().unwrap(), Request::Info(signed.hash())).unwrap();
    assert_eq!(ga_nested::ga_info(reply), step["info"]);
    payload
}

pub(super) fn observations(db: &ae_storage::Database, fixture: &J) {
    let data = &fixture["ga_named"];
    let rows = data["blocks"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    let labels = [
        "preclaim",
        "claim",
        "first_pointer",
        "direct_named",
        "retarget",
        "sponsored_named",
    ];
    assert_eq!(
        steps[3]["layers"][0]["auth_hash"],
        steps[5]["layers"][0]["auth_hash"]
    );
    assert_ne!(
        steps[3]["layers"][0]["auth_id"],
        steps[5]["layers"][0]["auth_id"]
    );
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, Some(hash(&rows[8]["hash"])));
    let mut payloads = Vec::new();
    let mut current = &steps[0]["before"];
    let mut step_index = 0;
    for (i, row) in rows.iter().enumerate() {
        let original = &data["reopen"]["after_roots"][i];
        assert_eq!(row["hash"], original["hash"]);
        assert_eq!(row["state"], original["root"]);
        assert_eq!(row["protocol"], 6);
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        if let Block::Micro(m) = block(row) {
            let step = &steps[step_index];
            assert_eq!(step["label"], labels[step_index]);
            assert_eq!(step["hash"], row["hash"]);
            assert_eq!(step["previous"], row["previous"]);
            for (k, v) in step["before"].as_object().unwrap() {
                assert_eq!(&current[k.as_str()], v);
            }
            let [signed] = m.transactions.as_slice() else {
                panic!("one transaction per micro")
            };
            assert_eq!(signed.encode(), bytes(&step["signed"]));
            assert_eq!(signed.hash(), hash(&step["transaction_hash"]));
            let reply = queries::read(db.view().unwrap(), Request::Hash(signed.hash())).unwrap();
            assert_eq!(ga_nested::signed_lookup(reply), step["lookup"]);
            let tx = signed.transaction();
            if matches!(step_index, 3 | 5) {
                payloads.push(named_call(db, fixture, row, step, signed, step_index == 5));
            } else {
                name_operation(step, data, tx);
                assert_eq!(
                    transactions::accounting::used_gas(
                        tx.view(),
                        &number(&row["height"]),
                        Protocol::Ceres,
                        &trees
                    )
                    .unwrap(),
                    integer(&step["used_gas"])
                );
                assert_eq!(integer(&step["charge"]), BigInt::from(FEE));
            }
            current = step;
            step_index += 1;
        }
        check_state(&trees, fixture, current, i);
        assert_eq!(
            entries(trees.calls.tree()).len(),
            [0, 0, 0, 0, 0, 2, 2, 4, 0][i]
        );
    }
    assert_eq!(step_index, 6);
    assert_eq!(payloads.len(), 2);
    assert_eq!(payloads[0], payloads[1]);
    assert_eq!(integer(&rows[2]["fees"]), integer(&steps[0]["charge"]));
    assert_eq!(
        integer(&rows[8]["fees"]),
        steps[1..]
            .iter()
            .map(|s| integer(&s["charge"]))
            .sum::<BigInt>()
    );
}
