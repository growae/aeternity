// Original sponsored FATE1 GA rollback, automatic requeue and reinclusion.
use super::*;
use ae_state::calls::ga_call_id;
use ae_tx::{TransactionLeaf, Wrapper};
use ae_vm_fate::value::Value;

pub(super) fn fixture(fixtures: [(&str, &str); 3]) -> J {
    let [base, forks, (text, digest)] = fixtures;
    let mut value = ga_forks::fixture([base, forks]);
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(text.as_bytes()).0),
        digest
    );
    let tail: J = serde_json::from_str(text).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["ancestor_digest"], base.1);
    assert_eq!(tail["base_digest"], forks.1);
    assert_eq!(tail["base_last_hash"], value["blocks"][416]["hash"]);
    assert_eq!(tail["metadata"].as_object().unwrap().len(), 2);
    for key in ["ga_reorg", "fate_profiles"] {
        value[key] = tail["metadata"][key].clone();
    }
    let rows = value["ga_reorg"]["blocks"].as_array_mut().unwrap();
    assert_eq!(rows.len(), 188);
    // The orphan and its reinclusion have the same transaction hash. Bind
    // native insertion events to each block before importing either branch.
    let raw = include_str!("../fixtures/ga_reorg_insertion_events.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw.as_bytes()).0),
        "5f2cec7526b5499b2abc86cb73d4eb16bfd77e7bbf45c0abb26806cb3d4f9251"
    );
    let events: Vec<J> = serde_json::from_str(raw).unwrap();
    assert_eq!(events.len(), 3);
    let mut entries = events.into_iter();
    for row in rows.iter_mut().filter(|row| row["kind"] == "micro") {
        let entry = entries.next().unwrap();
        assert_eq!(row["hash"], entry["block"]);
        let [tx] = row["transaction_observations"]
            .as_array()
            .unwrap()
            .as_slice()
        else {
            panic!("expected one authorization");
        };
        assert_eq!(tx["transaction_hash"], entry["transaction_hash"]);
        row["ga_insertion"] = entry;
    }
    assert!(entries.next().is_none());
    assert_eq!(value["ga_reorg"]["closing_height"], 566);
    value
}
fn integer(value: &J) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, number(value).as_bytes())
}
fn stage(db: &ae_storage::Database, fixture: &J, step: &J) {
    let view = db.view().unwrap();
    let tip = hash(&step["top"]);
    assert_eq!(view.status().tip, Some(tip));
    view.verify_tip().unwrap();
    let trees = view.trees(tip, Default::default()).unwrap();
    for name in ["owner", "sponsor"] {
        let expected = &step[name];
        let account = trees
            .accounts
            .lookup(AccountPublicKey(hash(&expected["public"]).0))
            .unwrap()
            .unwrap();
        assert_eq!(account.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(account.nonce(), &number(&expected["nonce"]));
        assert_eq!(account.balance(), &number(&expected["balance"]));
    }
    let ga = &fixture["ga_forks"];
    let owner = trees
        .accounts
        .lookup(AccountPublicKey(hash(&ga["owner"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(owner.nonce(), &1.into());
    let auth = owner.authorization().unwrap();
    let contract = hash(&ga["contract"]).0;
    assert_eq!(auth.contract.value, contract);
    assert_eq!(auth.function, bytes(&ga["auth_fun"]));
    assert_eq!(step["contract"]["vm_version"], 5);
    assert_eq!(
        step["contract"]["code"],
        ga["steps"][1]["authorization"]["contract"]["code"]
    );
    verify_contract(&trees, contract, &step["contract"]);
    let loaded = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap()
        .0;
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(
        ae_vm_fate::encoding::decode(&store[&vec![0, 1]], Default::default()).unwrap(),
        Value::Integer(integer(&step["counter"]))
    );
    let members: Vec<_> = step["pool"].as_array().unwrap().iter().map(hash).collect();
    assert_eq!(db.pool_view().unwrap().members(4).unwrap(), members);
    for (tx, expected) in fixture["ga_reorg"]["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .zip(step["transactions"].as_array().unwrap())
    {
        let id = hash(&tx["hash"]);
        assert_eq!(id, hash(&expected["hash"]));
        let lookup = &expected["lookup"];
        let mined = if members.contains(&id) || lookup["status"] == 404 {
            None
        } else {
            Some(Hash256(
                api::decode_as(
                    ApiType::MicroBlockHash,
                    lookup["body"]["block_hash"].as_str().unwrap(),
                )
                .unwrap()
                .try_into()
                .unwrap(),
            ))
        };
        assert_eq!(view.location(id).unwrap(), mined);
        assert_eq!(
            db.pool_view().unwrap().location(id).unwrap(),
            if members.contains(&id) {
                Location::Pool
            } else {
                mined.map_or(Location::Unknown, Location::Block)
            }
        );
        if members.contains(&id) {
            assert_eq!(
                db.pool_view()
                    .unwrap()
                    .transaction(id)
                    .unwrap()
                    .unwrap()
                    .encode(),
                bytes(&tx["signed"])
            );
        }
    }
    let rows = fixture["ga_reorg"]["blocks"].as_array().unwrap();
    for (row, expected) in rows.iter().zip(step["records"].as_array().unwrap()) {
        assert_eq!(row["hash"], expected["hash"]);
        verify_record(db, row);
        let id = hash(&expected["hash"]);
        assert_eq!(
            view.is_canonical(id).unwrap(),
            expected["canonical"].as_bool().unwrap()
        );
        for key in ["state", "fork_id", "cumulative_work", "fees", "fraud"] {
            assert_eq!(row[key], expected[key], "retained {key}");
        }
    }
}
async fn client_locations(handle: &node::Handle, step: &J) {
    use ae_node::http::transaction::{self, Location as ClientLocation};
    use ae_sync::chain::query::transactions::{Reply, Request};
    for expected in step["transactions"].as_array().unwrap() {
        let ticket = handle.importer().unwrap().transaction_query(8 << 20).unwrap().submit(Request::Hash(hash(&expected["hash"])), |reply| match reply {
            Reply::MissingTransaction => json!({"status":404}),
            Reply::Transaction { transaction: tx, header } => {
                let location = header.map_or(ClientLocation::Pending, |h| ClientLocation::Mined { height:h.common().height, block:h.hash().unwrap() });
                json!({"status":200,"body":transaction::signed(&tx,location,Default::default()).unwrap()})
            }
            other => panic!("unexpected transaction reply: {other:?}"),
        }).unwrap();
        assert_eq!(within(ticket.wait()).await.unwrap(), expected["lookup"]);
    }
}
fn observations(db: &ae_storage::Database, fixture: &J) {
    use ae_chain::transaction_info::{Error as LookupError, Ga, Lookup, repository::Reader};

    let view = db.view().unwrap();
    let data = &fixture["ga_reorg"];
    let steps = data["stages"].as_array().unwrap();
    let observed = data["observations"].as_array().unwrap();
    assert_eq!(observed.len(), 3);
    let owner = hash(&fixture["ga_forks"]["owner"]).0;
    let contract = hash(&fixture["ga_forks"]["contract"]).0;
    for (i, observation) in observed.iter().enumerate() {
        let row = data["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["hash"] == observation["hash"])
            .unwrap();
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let Block::Micro(micro) = block(row) else {
            panic!("GA micro")
        };
        let tx = micro.transactions[0].transaction();
        let metas: Vec<_> = tx
            .layers()
            .iter()
            .filter_map(|l| match l.wrapper() {
                Wrapper::GaMeta(m) => Some(m),
                _ => None,
            })
            .collect();
        assert_eq!(metas.len(), 1);
        let meta = metas[0];
        assert_eq!(meta.account.0, owner);
        assert_eq!(meta.gas, 50_000.into());
        assert_eq!(meta.ttl, None);
        assert_eq!(tx.layers().len(), if i < 2 { 2 } else { 1 });
        let mut inner = tx.view().inner().unwrap();
        if i < 2 {
            let Wrapper::PayingFor(payer) = tx.view().layer().unwrap().wrapper() else {
                panic!("sponsor")
            };
            assert_eq!(payer.nonce, 3.into());
            assert_eq!(payer.payer.0, hash(&fixture["ga_forks"]["sponsor"]).0);
            inner = inner.inner().unwrap();
        }
        let TransactionLeaf::Spend(spend) = tx.leaf() else {
            panic!("spend")
        };
        assert_eq!(spend.nonce(), &0.into());
        assert_eq!(spend.amount(), &(if i < 2 { 43 } else { 47 }).into());
        let mut wire = fixture["network_id"].as_str().unwrap().as_bytes().to_vec();
        wire.extend(inner.encode());
        let auth_hash = ae_crypto::blake2b_256(&meta.serialize_auth_data(&wire));
        assert_eq!(auth_hash, hash(&observation["auth_hash"]));
        let loaded = trees
            .contracts
            .lookup_with_code(contract, Default::default())
            .unwrap()
            .unwrap()
            .0;
        let store = loaded.store.unwrap().contents().unwrap();
        assert_eq!(
            ae_vm_fate::encoding::decode(&store[&vec![0, 2]], Default::default()).unwrap(),
            Value::Variant {
                arities: vec![0.into(), 1.into()],
                tag: 1,
                values: vec![Value::Bytes(auth_hash.0.to_vec())]
            }
        );
        let calls = observation["calls"].as_array().unwrap();
        assert_eq!(calls.len(), 1);
        let expected = &calls[0];
        assert_eq!(hash(&expected["tree_prefix"]).0, owner);
        let id = ga_call_id(meta.auth_id().0, contract);
        assert_eq!(id, hash(&expected["id"]));
        let call = trees.calls.lookup(&owner, id.0).unwrap().unwrap();
        assert_eq!(view.is_canonical(hash(&row["hash"])).unwrap(), i != 0);
        generalized::historical_receipt(db, row, expected, &call, Some(meta));

        // The second micro at height 385 retains the first receipt, while
        // the competing 384 keys and the closing key have empty call trees.
        let mut reader = Reader::new(&view, Default::default()).unwrap();
        let lookup = |index: usize| hash(&data["blocks"][index]["hash"]);
        if i == 1 {
            assert_eq!(
                reader.ga(meta.account, meta.auth_id(), lookup(6)).unwrap(),
                Ga::from_call(call.clone()).unwrap()
            );
        } else {
            let absent: &[usize] = if i == 0 {
                &[0, 2, 3, 4, 7, 187]
            } else {
                &[1, 5, 7, 187]
            };
            for &index in absent {
                assert_eq!(
                    reader.ga(meta.account, meta.auth_id(), lookup(index)),
                    Err(LookupError::CallNotFound)
                );
            }
        }
        assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
        assert_eq!(call.height, (if i == 0 { 383 } else { 385 }).into());
        assert_eq!(call.return_type, ReturnType::Ok);
        assert_eq!(call.gas_used, 2326.into());
        let fee = transactions::accounting::deep_fee(tx.view(), &trees).unwrap();
        assert_eq!(fee, integer(&observation["deep_fee"]));
        let gas = BigInt::from_bytes_be(Sign::Plus, call.gas_used.as_bytes())
            * BigInt::from_bytes_be(Sign::Plus, call.gas_price.as_bytes());
        assert_eq!(gas, integer(&observation["gas_fee"]));
        assert_eq!(fee + gas, integer(&observation["charge"]));
    }
    assert_eq!(observed[0]["calls"][0]["id"], observed[1]["calls"][0]["id"]);
    assert_ne!(
        observed[0]["calls"][0]["encoded"],
        observed[1]["calls"][0]["encoded"]
    );
    for field in ["owner", "sponsor", "contract"] {
        assert_eq!(steps[0][field], steps[5][field], "restored {field}");
    }
    for field in ["owner", "sponsor"] {
        assert_eq!(steps[2][field], steps[6][field]);
    }
    assert_eq!(
        integer(&steps[0]["owner"]["balance"]) - integer(&steps[2]["owner"]["balance"]),
        43.into()
    );
    assert_eq!(
        integer(&steps[0]["sponsor"]["balance"]) - integer(&steps[2]["sponsor"]["balance"]),
        integer(&observed[0]["charge"]) - 43
    );
    assert_eq!(
        integer(&steps[6]["owner"]["balance"]) - integer(&steps[7]["owner"]["balance"]),
        integer(&observed[2]["charge"]) + 47
    );
    assert_eq!(
        integer(&steps[7]["sponsor"]["balance"]) - integer(&steps[6]["sponsor"]["balance"]),
        47.into()
    );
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
            assert_eq!(new.balance(), &old.balance().add(&number(&delta["amount"])));
        }
    }
    assert_eq!(data["rewards"][0]["generation_fees"], "0");
    assert_eq!(
        integer(&data["rewards"][1]["generation_fees"]),
        integer(&observed[1]["charge"]) + integer(&observed[2]["charge"])
    );
}

pub(super) async fn replay(lab: &Lab, specification: &Specification, fixture: &J) {
    let data = &fixture["ga_reorg"];
    let rows = data["blocks"].as_array().unwrap();
    let stages = data["stages"].as_array().unwrap();
    assert_eq!(stages.len(), 11);
    let transactions: Vec<_> = data["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let tx =
                Arc::new(SignedTransaction::<Transaction>::decode(&bytes(&r["signed"])).unwrap());
            assert_eq!(tx.hash(), hash(&r["hash"]));
            tx
        })
        .collect();
    let mut start = 0;
    let mut changes = Vec::new();
    let mut status = None;
    let mut old_events: Option<(ae_storage::events::Reader, ae_storage::events::Cursor)> = None;
    let mut last_stage = None;
    let mut checked = 0;
    for end in [4, 7, 185, 187] {
        let (prepared, settings) = prepared(lab, Protocol::Ceres, specification);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        if let Some(status) = status {
            assert_eq!(db.view().unwrap().status(), status);
        }
        if let Some((reader, cursor)) = old_events.as_ref() {
            assert!(reader.info().closed);
            assert!(matches!(
                db.events().after(cursor, 1),
                Err(ae_storage::events::Error::WrongSource)
            ));
        }
        assert_eq!(db.events().info().records, 0);
        for row in fixture["blocks"].as_array().unwrap() {
            verify(&db, row);
        }
        for row in &rows[..start] {
            verify_record(&db, row);
        }
        for (revision, change) in &changes {
            assert_eq!(
                db.view().unwrap().event(*revision).unwrap().as_ref(),
                Some(change)
            );
        }
        if let Some(step) = last_stage {
            stage(&db, fixture, step);
        }
        let running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let outcome=AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            let pool=handle.pow().unwrap().workers().unwrap().bindings().admission.current().unwrap().client;
            if let Some(step)=last_stage {client_locations(&handle,step).await;}
            for (index,row) in rows.iter().enumerate().take(end+1).skip(start) {
                if index==1 || index==6 {
                    let tx=transactions[usize::from(index==6)].clone();
                    let id=tx.hash();
                    let pushed=within(pool.push(tx,ae_mempool::pool::Event::Created,false).unwrap()).await.unwrap();
                    assert!(matches!(pushed.outcome,PushOutcome::Accepted{hash,inserted:true,..}if hash==id));
                    if index==1 {stage(&db,fixture,&stages[1]);client_locations(&handle,&stages[1]).await;checked+=1;}
                }
                if index==5 {
                    assert_eq!(db.pool_view().unwrap().members(4).unwrap(),vec![transactions[0].hash()]);
                    assert_eq!(db.pool_view().unwrap().transaction(transactions[0].hash()).unwrap().unwrap().encode(),transactions[0].encode());
                }
                let change=import(&handle,&db,row).await;
                if index==3 {
                    assert!(change.detached.is_empty()&&change.attached.is_empty()&&change.requeue.is_empty());
                    assert_eq!(change.old_tip,Some(change.new_tip));
                } else if index==4 {
                    assert_eq!(change.ancestor,Some(hash(&rows[0]["hash"])));
                    assert_eq!(change.detached,vec![hash(&rows[2]["hash"]),hash(&rows[1]["hash"])]);
                    assert_eq!(change.attached,vec![hash(&rows[3]["hash"]),hash(&rows[4]["hash"])]);
                    assert_eq!(change.requeue,vec![transactions[0].hash()]);
                } else {assert!(change.detached.is_empty()&&change.requeue.is_empty());}
                if matches!(index,1|5|6) {
                    assert_eq!(change.confirm,vec![(transactions[usize::from(index==6)].hash(),hash(&row["hash"]))]);
                } else {assert!(change.confirm.is_empty());}
                changes.push((db.view().unwrap().status().revision,change));
                let expected:Vec<_>=row["pool"].as_array().unwrap().iter().map(hash).collect();
                within(async {
                    loop {
                        let mut actual:Vec<_>=pool.peek(4,None,None).unwrap().await.unwrap().iter().map(|t|t.hash()).collect();
                        actual.sort();
                        if actual==expected {break;}
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                }).await;
                for step in stages.iter().filter(|s|s["label"]!="pending"&&s["records"].as_array().unwrap().len()==index+1) {
                    stage(&db,fixture,step);client_locations(&handle,step).await;last_stage=Some(step);checked+=1;
                }
            }
            status=Some(db.view().unwrap().status());
        }).catch_unwind().await;
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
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
    assert_eq!(checked, 11);
    assert_eq!(changes.len(), 188);
    let (opened, _) = prepared(lab, Protocol::Ceres, specification);
    let db = opened.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), status.unwrap());
    for row in fixture["blocks"].as_array().unwrap() {
        verify(db, row);
    }
    stage(db, fixture, stages.last().unwrap());
    assert_eq!(
        stages.last().unwrap()["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["canonical"] == false)
            .count(),
        2
    );
    for (revision, change) in changes {
        assert_eq!(db.view().unwrap().event(revision).unwrap(), Some(change));
    }
    observations(db, fixture);
}
