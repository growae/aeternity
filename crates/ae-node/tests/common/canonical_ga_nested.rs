// Original nested mutable GA authorization, sponsorship and inner-result accounting.
use super::*;
use ae_chain::transaction_info::{Error, Ga, Info, Lookup, repository::Reader};
use ae_state::calls::{Call, ga_call_id};
use ae_sync::chain::query::transactions::{self as queries, Reply, Request};
use ae_tx::{TransactionLeaf, Wrapper};
use ae_vm_fate::value::Value;

pub(super) fn fixture(fixtures: [(&str, &str); 3]) -> J {
    tail_fixture(fixtures, "ga_nested", 191)
}
pub(super) fn tail_fixture(fixtures: [(&str, &str); 3], name: &str, blocks: usize) -> J {
    let [base, forks, (text, digest)] = fixtures;
    let mut result = ga_forks::fixture([base, forks]);
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(text.as_bytes()).0),
        digest
    );
    let tail: J = serde_json::from_str(text).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["ancestor_digest"], base.1);
    assert_eq!(tail["base_digest"], forks.1);
    assert_eq!(tail["base_last_hash"], result["blocks"][416]["hash"]);
    assert_eq!(tail["metadata"].as_object().unwrap().len(), 2);
    for key in [name, "fate_profiles"] {
        result[key] = tail["metadata"][key].clone();
    }
    assert_eq!(result[name]["blocks"].as_array().unwrap().len(), blocks);
    assert_eq!(result[name]["closing_height"], 568);
    result
}
pub(super) fn integer(value: &J) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, number(value).as_bytes())
}
pub(super) fn account<S: NodeReader>(trees: &Trees<S, S>, expected: &J) {
    let actual = trees
        .accounts
        .lookup(AccountPublicKey(hash(&expected["public"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(actual.serialize().unwrap(), bytes(&expected["encoded"]));
    assert_eq!(actual.nonce(), &number(&expected["nonce"]));
    assert_eq!(actual.balance(), &number(&expected["balance"]));
}
pub(super) fn stage(db: &ae_storage::Database, fixture: &J, step: &J) {
    let view = db.view().unwrap();
    let trees = view.trees(hash(&step["hash"]), Default::default()).unwrap();
    account(&trees, &step["owner"]);
    account(&trees, &step["sponsor"]);
    let ga = &fixture["ga_forks"];
    let owner = trees
        .accounts
        .lookup(AccountPublicKey(hash(&ga["owner"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(owner.nonce(), &1.into());
    let auth = owner.authorization().unwrap();
    let key = hash(&ga["contract"]).0;
    assert_eq!(auth.contract.value, key);
    assert_eq!(auth.function, bytes(&ga["auth_fun"]));
    assert_eq!(step["contract"]["vm_version"], 5);
    assert_eq!(
        step["contract"]["code"],
        ga["steps"][1]["authorization"]["contract"]["code"]
    );
    verify_contract(&trees, key, &step["contract"]);
    let loaded = trees
        .contracts
        .lookup_with_code(key, Default::default())
        .unwrap()
        .unwrap()
        .0;
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(
        ae_vm_fate::encoding::decode(&store[&vec![0, 1]], Default::default()).unwrap(),
        Value::Integer(integer(&step["counter"]))
    );
}
// After the final reopen, read each layer by owner and auth ID against the
// historical block. Calls accumulate within a generation and clear at its key.
pub(super) fn historical_call(
    db: &ae_storage::Database,
    rows: &[J],
    row: &J,
    meta: &ae_tx::GaMeta,
    native: &J,
) -> Result<Ga, Error> {
    let view = db.view().unwrap();
    let mut reader = Reader::new(&view, Default::default()).unwrap();
    let mut read = |block: &J| reader.ga(meta.account, meta.auth_id(), hash(block));
    assert_eq!(read(&row["previous"]), Err(Error::CallNotFound));
    let expected = if native.is_null() {
        Err(Error::CallNotFound)
    } else {
        // aec_chain:get_ga_call projects the stored call and uses its ID.
        let id = hash(&native["id"]);
        let call = Call::deserialize(id.0, &bytes(&native["encoded"])).unwrap();
        assert_eq!(
            ae_node::http::transaction::calls::call(&call, Default::default()).unwrap(),
            native["public"]
        );
        Ok(Ga {
            caller: call.caller,
            call_id: id,
            height: call.height,
            gas_price: call.gas_price,
            gas_used: call.gas_used,
            return_type: call.return_type,
            return_value: call.return_value,
        })
    };
    let start = rows.iter().position(|r| r["hash"] == row["hash"]).unwrap();
    for block in &rows[start..] {
        let actual = read(&block["hash"]);
        if block["kind"] == "key" {
            assert_eq!(actual, Err(Error::CallNotFound));
            return expected;
        }
        assert_eq!(actual, expected, "block {}", block["hash"]);
    }
    panic!("missing closing key for {}", row["hash"]);
}

pub(super) fn mined_info(
    db: &ae_storage::Database,
    signed: &SignedTransaction<Transaction>,
    expected: Result<Info, Error>,
) {
    let request = Request::Info(signed.hash());
    let reply = queries::read(db.view().unwrap(), request).unwrap();
    let Reply::Info { kind, info } = reply else {
        panic!("expected mined transaction info: {reply:?}");
    };
    assert_eq!(kind, signed.transaction().view().kind());
    assert_eq!(info, expected, "transaction {:?}", signed.hash());
}

fn observations(db: &ae_storage::Database, fixture: &J) {
    let view = db.view().unwrap();
    let data = &fixture["ga_nested"];
    let rows = data["blocks"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 5);
    assert_eq!(data["stages"].as_array().unwrap().len(), 12);
    let owner = AccountPublicKey(hash(&fixture["ga_forks"]["owner"]).0);
    let sponsor = AccountPublicKey(hash(&fixture["ga_forks"]["sponsor"]).0);
    let key = hash(&fixture["ga_forks"]["contract"]).0;
    let mut charges = Vec::new();
    let mut calls_checked = 0;
    for (index, step) in steps.iter().enumerate() {
        let row = rows.iter().find(|r| r["hash"] == step["hash"]).unwrap();
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let before = view
            .trees(hash(&row["previous"]), Default::default())
            .unwrap();
        assert_eq!(step["previous"], row["previous"]);
        for who in ["owner", "sponsor"] {
            account(&before, &step["before"][who]);
        }
        verify_contract(&before, key, &step["before"]["contract"]);
        assert_eq!(step["counter"], [10, 12, 14, 15, 17][index]);
        assert_eq!(step["sponsor"]["nonce"], [2, 3, 3, 3, 4][index]);
        let signed = SignedTransaction::<Transaction>::decode(&bytes(&step["signed"])).unwrap();
        assert_eq!(signed.hash(), hash(&step["transaction_hash"]));
        let tx = signed.transaction();
        let sponsored = matches!(index, 1 | 4);
        assert_eq!(signed.signatures().len(), usize::from(sponsored));
        assert_eq!(tx.layers().len(), 2 + usize::from(sponsored));
        let mut current = tx.view();
        if sponsored {
            let Wrapper::PayingFor(p) = current.layer().unwrap().wrapper() else {
                panic!("payer")
            };
            assert_eq!(p.payer, sponsor);
            assert_eq!(p.nonce, number(&step["sponsor"]["nonce"]));
            assert_eq!(p.fee, 1_000_000_000_000u64.into());
            assert!(current.layer().unwrap().inner_signatures().is_empty());
            current = current.inner().unwrap();
        }
        let expected_layers = step["layers"].as_array().unwrap();
        assert_eq!(expected_layers.len(), 2);
        let mut auth_hashes = Vec::new();
        let mut ids = Vec::new();
        let mut receipts = Vec::new();
        let mut gas_fee = BigInt::ZERO;
        for (depth, expected) in expected_layers.iter().enumerate() {
            let layer = current.layer().unwrap();
            let Wrapper::GaMeta(meta) = layer.wrapper() else {
                panic!("GA layer")
            };
            assert!(layer.inner_signatures().is_empty());
            assert_eq!(meta.account, owner);
            assert_eq!(meta.abi_version, 3.into());
            assert_eq!(meta.gas, 50_000.into());
            assert_eq!(meta.fee, 1_000_000_000_000u64.into());
            assert_eq!(meta.ttl, None);
            let argument = [[9, 10], [11, 12], [13, 14], [15, 99], [16, 17]][index][depth];
            let calldata = ae_vm_fate::abi::create_calldata(
                b"authorize",
                vec![Value::Integer(argument.into())],
                Default::default(),
            )
            .unwrap();
            assert_eq!(meta.auth_data, calldata);
            assert_eq!(meta.auth_data, bytes(&expected["auth_data"]));
            assert_eq!(meta.auth_id(), hash(&expected["auth_id"]));
            let inner = current.inner().unwrap();
            let mut wire = fixture["network_id"].as_str().unwrap().as_bytes().to_vec();
            wire.extend(inner.encode());
            let auth_hash = ae_crypto::blake2b_256(&meta.serialize_auth_data(&wire));
            assert_eq!(auth_hash, hash(&expected["auth_hash"]));
            auth_hashes.push(auth_hash);
            let id = ga_call_id(meta.auth_id().0, key);
            assert_eq!(id, hash(&expected["call_id"]));
            ids.push(id);
            let call = trees.calls.lookup(&owner.0, id.0).unwrap();
            let historical = historical_call(db, rows, row, meta, &expected["call"]);
            if index == 3 && depth == 1 {
                assert_eq!(historical, Err(Error::CallNotFound));
                assert!(expected["call"].is_null());
                assert!(call.is_none());
            } else {
                let call = call.unwrap();
                receipts.push(historical.unwrap());
                let native = &expected["call"];
                assert_eq!(hash(&native["tree_prefix"]).0, owner.0);
                assert_eq!(hash(&native["id"]), id);
                assert_eq!(call.serialize().unwrap(), bytes(&native["encoded"]));
                assert_eq!(call.caller.value, owner.0);
                assert_eq!(call.contract, key);
                assert_eq!(call.nonce, 0.into());
                assert_eq!(call.height, number(&row["height"]));
                assert_eq!(call.gas_used, 2326.into());
                assert_eq!(call.gas_price, 1_000_000.into());
                let failed = (index == 2 && depth == 1) || (index == 3 && depth == 0);
                assert_eq!(
                    call.return_type,
                    if failed {
                        ReturnType::Error
                    } else {
                        ReturnType::Ok
                    }
                );
                if failed {
                    assert_eq!(call.return_value, b"inner_transaction_failed");
                } else {
                    assert_eq!(
                        ae_vm_fate::encoding::decode(&call.return_value, Default::default())
                            .unwrap(),
                        Value::Boolean(true)
                    );
                }
                assert!(call.log.is_empty());
                assert!(trees.calls.lookup(&key, id.0).unwrap().is_none());
                gas_fee += BigInt::from(2_326_000_000u64);
                calls_checked += 1;
            }
            current = inner;
        }
        // A failed spend still has both receipts. A failed inner authorization
        // leaves only the outer receipt, whose inner type is GA meta.
        let mut info = Info::Type(if index == 3 {
            TransactionKind::GaMeta
        } else {
            TransactionKind::Spend
        });
        for call in receipts.into_iter().rev() {
            info = Info::Ga {
                call,
                inner: Box::new(info),
            };
        }
        mined_info(db, &signed, Ok(info));
        assert_ne!(ids[0], ids[1]);
        assert_ne!(auth_hashes[0], auth_hashes[1]);
        assert!(current.layers().is_empty());
        let TransactionLeaf::Spend(spend) = current.leaf() else {
            panic!("Spend")
        };
        assert_eq!(spend.sender(), owner);
        assert_eq!(spend.recipient().value, sponsor.0);
        assert_eq!(spend.nonce(), &0.into());
        let loaded = trees
            .contracts
            .lookup_with_code(key, Default::default())
            .unwrap()
            .unwrap()
            .0;
        let store = loaded.store.unwrap().contents().unwrap();
        let expected_hash = auth_hashes[usize::from(index != 3)];
        assert_eq!(
            ae_vm_fate::encoding::decode(&store[&vec![0, 2]], Default::default()).unwrap(),
            Value::Variant {
                arities: vec![0.into(), 1.into()],
                tag: 1,
                values: vec![Value::Bytes(expected_hash.0.to_vec())]
            }
        );
        let deep = transactions::accounting::deep_fee(tx.view(), &trees).unwrap();
        assert_eq!(
            deep,
            BigInt::from([3u64, 4, 2, 1, 4][index]) * BigInt::from(1_000_000_000_000u64)
        );
        assert_eq!(deep, integer(&step["deep_fee"]));
        assert_eq!(gas_fee, integer(&step["gas_fee"]));
        let charge = deep + gas_fee;
        assert_eq!(charge, integer(&step["charge"]));
        let amount = BigInt::from([43, 47, 0, 0, 53][index]);
        let expected_owner = -&amount
            - if sponsored {
                BigInt::ZERO
            } else {
                charge.clone()
            };
        let expected_sponsor = amount
            - if sponsored {
                charge.clone()
            } else {
                BigInt::ZERO
            };
        assert_eq!(
            integer(&step["owner"]["balance"]) - integer(&step["before"]["owner"]["balance"]),
            expected_owner
        );
        assert_eq!(
            integer(&step["sponsor"]["balance"]) - integer(&step["before"]["sponsor"]["balance"]),
            expected_sponsor
        );
        charges.push(charge);
    }
    assert_eq!(calls_checked, 9);
    for step in data["stages"].as_array().unwrap() {
        stage(db, fixture, step);
    }
    for (closing, range) in data["closing"]
        .as_array()
        .unwrap()
        .iter()
        .zip([0..2, 2..4, 4..5])
    {
        let row = rows.iter().find(|r| &r["hash"] == closing).unwrap();
        assert_eq!(integer(&row["fees"]), charges[range].iter().sum::<BigInt>());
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
            let a = before.accounts.lookup(key).unwrap().unwrap();
            let b = after.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(a.balance(), &number(&delta["before"]));
            assert_eq!(b.balance(), &number(&delta["after"]));
            assert_eq!(b.balance(), &a.balance().add(&number(&delta["amount"])));
        }
    }
}

pub(super) fn ga_info(reply: Reply) -> J {
    let Reply::Info {
        info: Ok(Info::Ga { call, inner }),
        ..
    } = reply
    else {
        panic!("expected a mined GA info object: {reply:?}")
    };
    ae_node::http::transaction::calls::ga(&call, &inner, Default::default()).unwrap()
}
pub(super) fn signed_lookup(reply: Reply) -> J {
    use ae_node::http::transaction::{self, Location as ClientLocation};
    let Reply::Transaction {
        transaction,
        header: Some(header),
    } = reply
    else {
        panic!("included GA transaction: {reply:?}")
    };
    let location = ClientLocation::Mined {
        height: header.common().height,
        block: header.hash().unwrap(),
    };
    let body = transaction::signed(&transaction, location, Default::default()).unwrap();
    json!({"status": 200, "body": body})
}
async fn transaction_lookup(handle: &node::Handle, step: &J) {
    let ticket = handle
        .importer()
        .unwrap()
        .transaction_query(8 << 20)
        .unwrap()
        .submit(
            Request::Hash(hash(&step["transaction_hash"])),
            signed_lookup,
        )
        .unwrap();
    assert_eq!(within(ticket.wait()).await.unwrap(), step["lookup"]);
    if let Some(info) = step.get("info") {
        let query = handle
            .importer()
            .unwrap()
            .transaction_query(8 << 20)
            .unwrap()
            .submit(Request::Info(hash(&step["transaction_hash"])), ga_info)
            .unwrap();
        assert_eq!(&within(query.wait()).await.unwrap(), info);
    }
}
pub(super) async fn replay(lab: &Lab, specification: &Specification, fixture: &J) {
    replay_tail(
        lab,
        specification,
        fixture,
        &fixture["ga_nested"],
        [191, 12, 5],
        observations,
    )
    .await;
}
pub(super) async fn replay_tail(
    lab: &Lab,
    specification: &Specification,
    fixture: &J,
    data: &J,
    [block_count, stage_count, step_count]: [usize; 3],
    observe: fn(&ae_storage::Database, &J),
) {
    let rows = data["blocks"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    // Reopen at the three reward boundaries, or at every key and micro
    // in the short continuation after those payouts.
    let (prior, stages, reopen_keys) = match data["closing_height"].as_u64() {
        Some(568) => (
            &fixture["blocks"],
            data["stages"].as_array().unwrap(),
            [563, 565, 567],
        ),
        Some(571) => (&fixture["ga_create"]["blocks"], steps, [569, 570, 571]),
        other => panic!("unexpected GA continuation end {other:?}"),
    };
    let prior = prior.as_array().unwrap();
    assert_eq!(rows[0]["previous"], prior.last().unwrap()["hash"]);
    assert_eq!(rows.len(), block_count);
    assert_eq!(stages.len(), stage_count);
    assert_eq!(steps.len(), step_count);
    let mut ends: Vec<_> = stages
        .iter()
        .map(|step| rows.iter().position(|r| r["hash"] == step["hash"]).unwrap())
        .collect();
    for height in reopen_keys {
        ends.push(
            rows.iter()
                .position(|r| r["kind"] == "key" && r["height"] == height)
                .unwrap(),
        );
    }
    ends.sort_unstable();
    ends.dedup();
    assert_eq!(ends.len(), stage_count + 3);
    let mut start = 0;
    let mut changes = Vec::new();
    let mut status = None;
    let mut checked = 0;
    let mut transactions_checked = 0;
    // The named-call captures cover transaction helpers without a listener.
    let check_http = fixture.get("ga_create").is_some()
        && fixture.get("ga_named").is_none()
        && fixture.get("ga_named_amount").is_none();
    let mut lookups = 0;
    let mut old_events: Option<(ae_storage::events::Reader, ae_storage::events::Cursor)> = None;
    for end in ends {
        let (prepared, settings) = prepared(lab, Protocol::Ceres, specification);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        if let Some(status) = status {
            assert_eq!(db.view().unwrap().status(), status);
        }
        if let Some((reader, cursor)) = &old_events {
            assert!(reader.info().closed);
            assert!(matches!(
                db.events().after(cursor, 1),
                Err(ae_storage::events::Error::WrongSource)
            ));
        }
        assert_eq!(db.events().info().records, 0);
        db.view().unwrap().verify_tip().unwrap();
        for row in prior.iter().chain(rows[..start].iter()) {
            verify(&db, row);
        }
        for (revision, change) in &changes {
            assert_eq!(
                db.view().unwrap().event(*revision).unwrap().as_ref(),
                Some(change)
            );
        }
        let mut running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let mut http = None;
        let before_lookups = lookups;
        let outcome = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            let revisit = end + 1 == rows.len();
            if check_http && (revisit || steps.iter().any(|step| step["hash"] == rows[end]["hash"]))
            {
                http = Some(
                    within(running.listen_http(ae_node::http::Config {
                        listen: ([127, 0, 0, 1], 0).into(),
                        groups: ["transaction".into()].into(),
                        timeout: Duration::from_secs(5),
                        ..Default::default()
                    }))
                    .await
                    .unwrap(),
                );
            }
            let pool = handle
                .pow()
                .unwrap()
                .workers()
                .unwrap()
                .bindings()
                .admission
                .current()
                .unwrap()
                .client;
            assert!(
                within(pool.peek(4, None, None).unwrap())
                    .await
                    .unwrap()
                    .is_empty()
            );
            if start > 0
                && let Some(step) = stages.iter().find(|s| s["hash"] == rows[start - 1]["hash"])
            {
                stage(&db, fixture, step);
            }
            for row in &rows[start..=end] {
                if let Block::Micro(micro) = block(row) {
                    let [tx] = micro.transactions.as_slice() else {
                        panic!("expected one transaction per GA microblock");
                    };
                    let id = tx.hash();
                    let pending = pool
                        .push(
                            Arc::new(tx.clone()),
                            ae_mempool::pool::Event::Created,
                            false,
                        )
                        .unwrap();
                    let pushed = within(pending).await.unwrap();
                    assert!(matches!(
                        pushed.outcome,
                        PushOutcome::Accepted { hash, inserted: true, .. } if hash == id
                    ));
                    assert_eq!(
                        db.pool_view().unwrap().location(id).unwrap(),
                        Location::Pool
                    );
                }
                let change = import(&handle, &db, row).await;
                assert!(change.detached.is_empty() && change.requeue.is_empty());
                changes.push((db.view().unwrap().status().revision, change));
                within(async {
                    while !pool.peek(4, None, None).unwrap().await.unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                })
                .await;
                for step in stages.iter().filter(|s| s["hash"] == row["hash"]) {
                    stage(&db, fixture, step);
                    checked += 1;
                }
                for step in steps.iter().filter(|s| s["hash"] == row["hash"]) {
                    transaction_lookup(&handle, step).await;
                    if check_http {
                        ga_create::transaction_info(http.as_ref().unwrap(), step).await;
                        lookups += 1;
                    }
                    transactions_checked += 1;
                }
            }
            assert!(db.pool_view().unwrap().members(4).unwrap().is_empty());
            if check_http && revisit {
                for step in steps {
                    ga_create::transaction_info(http.as_ref().unwrap(), step).await;
                    lookups += 1;
                }
            }
            // The response can reach EOF before the listener joins its task.
            if let Some(listener) = &mut http {
                let expected = u64::try_from((lookups - before_lookups) * 2).unwrap();
                within(async {
                    while listener.status().completed < expected {
                        let state = listener.status();
                        assert!(state.running && state.failure.is_none(), "{state:?}");
                        listener.changed().await.unwrap();
                    }
                })
                .await;
                assert_eq!(listener.status().accepted, expected);
            }
            status = Some(db.view().unwrap().status());
        })
        .catch_unwind()
        .await;
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        if let Some(listener) = http
            && outcome.is_ok()
        {
            let state = listener.status();
            assert!(
                state.joined && !state.running && state.failure.is_none(),
                "{state:?}"
            );
            assert_eq!((state.active, state.cancelled), (0, 0));
            assert_eq!(state.completed, state.accepted);
        }
        let events = db.events();
        let cursor = events.cursor();
        drop((handle, exit, db));
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        assert!(weak.upgrade().is_none());
        assert!(events.info().closed);
        old_events = Some((events, cursor));
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
        start = end + 1;
    }
    assert_eq!(checked, stage_count);
    assert_eq!(transactions_checked, step_count);
    assert_eq!(lookups, if check_http { 2 * step_count } else { 0 });
    assert_eq!(changes.len(), block_count);
    let (opened, _) = prepared(lab, Protocol::Ceres, specification);
    let db = opened.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), status.unwrap());
    for row in prior.iter().chain(rows) {
        verify(db, row);
    }
    for (revision, change) in changes {
        assert_eq!(db.view().unwrap().event(revision).unwrap(), Some(change));
    }
    observe(db, fixture);
}
