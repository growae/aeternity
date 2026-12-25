// Original GA oracle registration, named queries, responses and expiry refunds.
use super::*;
#[path = "canonical_ga_oracle_order.rs"]
mod order;
#[path = "canonical_ga_oracle_recovery.rs"]
mod recovery;
#[path = "canonical_ga_oracle_http.rs"]
mod wire;
use ae_state::{
    calls::ga_call_id,
    oracles::{ga_query_id, query_id},
};
use ae_tx::{OracleOperation, TransactionLeaf, Wrapper};
use ae_vm_fate::value::Value;

pub(super) fn fixture(fixtures: [(&str, &str); 3]) -> J {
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
    for key in ["ga_oracles", "fate_profiles"] {
        result[key] = tail["metadata"][key].clone();
    }
    assert_eq!(
        result["ga_oracles"]["blocks"].as_array().unwrap().len(),
        215
    );
    assert_eq!(result["ga_oracles"]["closing_height"], 581);
    result
}
fn integer(value: &J) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, number(value).as_bytes())
}
fn account<S: NodeReader>(trees: &Trees<S, S>, expected: &J) {
    let actual = trees
        .accounts
        .lookup(AccountPublicKey(hash(&expected["public"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(actual.serialize().unwrap(), bytes(&expected["encoded"]));
    assert_eq!(actual.nonce(), &number(&expected["nonce"]));
    assert_eq!(actual.balance(), &number(&expected["balance"]));
}
fn stage(db: &ae_storage::Database, fixture: &J, step: &J) {
    let view = db.view().unwrap();
    let trees = view.trees(hash(&step["hash"]), Default::default()).unwrap();
    for name in ["owner", "sponsor", "funder"] {
        account(&trees, &step[name]);
    }
    let ga = &fixture["ga_forks"];
    let owner = AccountPublicKey(hash(&ga["owner"]).0);
    let k = hash(&ga["contract"]).0;
    let ga_account = trees.accounts.lookup(owner).unwrap().unwrap();
    assert_eq!(ga_account.nonce(), &1.into());
    let auth = ga_account.authorization().unwrap();
    assert_eq!(auth.contract.value, k);
    assert_eq!(auth.function, bytes(&ga["auth_fun"]));
    assert_eq!(step["authorization"]["vm_version"], 5);
    assert_eq!(
        step["authorization"]["code"],
        ga["steps"][1]["authorization"]["contract"]["code"]
    );
    verify_contract(&trees, k, &step["authorization"]);
    let loaded = trees
        .contracts
        .lookup_with_code(k, Default::default())
        .unwrap()
        .unwrap()
        .0;
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(
        ae_vm_fate::encoding::decode(&store[&vec![0, 1]], Default::default()).unwrap(),
        Value::Integer(integer(&step["counter"]))
    );
    let name = trees
        .names
        .name(hash(&fixture["ga_oracles"]["name_hash"]).0)
        .unwrap();
    if step["name"].is_null() {
        assert!(name.is_none());
    } else {
        assert_eq!(
            name.unwrap().serialize().unwrap(),
            bytes(&step["name"]["encoded"])
        );
    }
    for expected in step["oracles"].as_array().unwrap() {
        let id = hash(&expected["public"]).0;
        let oracle = trees.oracles.oracle(id).unwrap();
        if expected["value"].is_null() {
            assert!(oracle.is_none());
        } else {
            let oracle = oracle.unwrap();
            assert_eq!(
                oracle.serialize().unwrap(),
                bytes(&expected["value"]["encoded"])
            );
            assert_eq!(oracle.public_key, id);
            assert_eq!(oracle.abi_version, 3.into());
            assert_eq!(oracle.query_format, vec![7]);
            assert_eq!(oracle.response_format, vec![7]);
            assert_eq!(
                oracle.expires_by,
                number(&expected["value"]["public"]["ttl"])
            );
        }
    }
    for (i, expected) in step["queries"].as_array().unwrap().iter().enumerate() {
        let oracle = hash(&expected["oracle"]).0;
        let id = hash(&expected["id"]).0;
        let query = trees.oracles.query(oracle, id).unwrap();
        if expected["value"].is_null() {
            assert!(query.is_none());
        } else {
            let query = query.unwrap();
            assert_eq!(
                query.serialize().unwrap(),
                bytes(&expected["value"]["encoded"])
            );
            assert_eq!(query.id, id);
            assert_eq!(query.oracle.value, oracle);
            assert_eq!(query.oracle.tag, ae_types::IdTag::Oracle);
            assert_eq!(
                query.sender.value,
                hash(&ga[if i < 2 { "funder" } else { "owner" }]).0
            );
            assert_eq!(query.sender_nonce, [29, 30, 0, 0, 0][i].into());
            assert_eq!(query.response_ttl, 2.into());
            assert_eq!(query.fee, [2000, 1000, 2000, 1000, 1000][i].into());
            assert_eq!(
                ae_vm_fate::encoding::decode(&query.query, Default::default()).unwrap(),
                Value::Integer([17, 19, 23, 37, 41][i].into())
            );
            if let Some(response) = &query.response {
                assert!(i < 3);
                assert_eq!(query.expires_by, 387.into());
                assert_eq!(
                    ae_vm_fate::encoding::decode(response, Default::default()).unwrap(),
                    Value::Integer([43, 31, 29][i].into())
                );
            } else {
                assert_eq!(query.expires_by, 389.into());
            }
            assert_eq!(
                api::decode_as(
                    ApiType::OracleQueryId,
                    expected["value"]["public"]["id"].as_str().unwrap()
                )
                .unwrap(),
                id
            );
        }
    }
}
async fn live_queries(handle: &node::Handle, db: &ae_storage::Database, step: &J) {
    use ae_chain::oracle::{Error, Kind, Reply};
    assert_eq!(db.view().unwrap().status().tip, Some(hash(&step["hash"])));
    for (key, kind, expected) in step["oracles"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| (hash(&o["public"]).0, Kind::Metadata, &o["value"]))
        .chain(step["queries"].as_array().unwrap().iter().map(|q| {
            (
                hash(&q["oracle"]).0,
                Kind::Query(hash(&q["id"]).0),
                &q["value"],
            )
        }))
    {
        let ticket = handle
            .importer()
            .unwrap()
            .oracle_query(8 << 20)
            .unwrap()
            .submit(key, kind, |reply| match reply {
                Ok(Reply::Metadata(o)) => Some(o.serialize().unwrap()),
                Ok(Reply::Query(q)) => Some(q.serialize().unwrap()),
                Err(Error::NotPresent) => None,
                other => panic!("oracle reply: {other:?}"),
            })
            .unwrap();
        assert_eq!(
            within(ticket.wait()).await.unwrap(),
            if expected.is_null() {
                None
            } else {
                Some(bytes(&expected["encoded"]))
            }
        );
    }
}
async fn transaction_lookup(handle: &node::Handle, step: &J) {
    use ae_node::http::transaction::{self, Location as ClientLocation};
    use ae_sync::chain::query::transactions::{Reply, Request};
    let ticket=handle.importer().unwrap().transaction_query(8<<20).unwrap().submit(Request::Hash(hash(&step["transaction_hash"])),|reply|match reply {
        Reply::Transaction{transaction:tx,header:Some(header)}=>json!({"status":200,"body":transaction::signed(&tx,ClientLocation::Mined{height:header.common().height,block:header.hash().unwrap()},Default::default()).unwrap()}),
        other=>panic!("included oracle transaction: {other:?}"),
    }).unwrap();
    assert_eq!(within(ticket.wait()).await.unwrap(), step["lookup"]);
}
fn observations(db: &ae_storage::Database, fixture: &J) {
    use ae_chain::transaction_info::{Error, Info};
    let view = db.view().unwrap();
    let data = &fixture["ga_oracles"];
    let rows = data["blocks"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    let stages = data["stages"].as_array().unwrap();
    let named = |label: &str| stages.iter().find(|s| s["label"] == label).unwrap();
    assert_eq!(steps.len(), 16);
    assert_eq!(stages.len(), 39);
    let mut counter = 8u64;
    let mut charges = Vec::new();
    for (i, step) in steps.iter().enumerate() {
        let row = rows.iter().find(|r| r["hash"] == step["hash"]).unwrap();
        let after = named(step["label"].as_str().unwrap());
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let before = view
            .trees(hash(&row["previous"]), Default::default())
            .unwrap();
        for who in ["owner", "sponsor", "funder"] {
            account(&before, &step["before"][who]);
        }
        let signed = SignedTransaction::<Transaction>::decode(&bytes(&step["signed"])).unwrap();
        let tx = signed.transaction();
        assert_eq!(signed.hash(), hash(&step["transaction_hash"]));
        let meta = tx.layers().iter().find_map(|l| match l.wrapper() {
            Wrapper::GaMeta(m) => Some(m),
            _ => None,
        });
        let sponsored = matches!(i, 0 | 7 | 11 | 13 | 15);
        let generalized = matches!(i, 0 | 7 | 11 | 12 | 13 | 14 | 15);
        assert_eq!(meta.is_some(), generalized);
        assert_eq!(
            tx.layers().len(),
            usize::from(generalized) + usize::from(sponsored)
        );
        assert_eq!(
            signed.signatures().len(),
            usize::from(!generalized || sponsored)
        );
        if sponsored {
            let Wrapper::PayingFor(p) = tx.view().layer().unwrap().wrapper() else {
                panic!("payer")
            };
            assert_eq!(p.payer.0, hash(&fixture["ga_forks"]["sponsor"]).0);
            assert_eq!(p.nonce, number(&after["sponsor"]["nonce"]));
        }
        let mut gas = BigInt::ZERO;
        let expected_info = if let Some(meta) = meta {
            counter += 1;
            assert_eq!(counter, after["counter"].as_u64().unwrap());
            assert_eq!(meta.ttl, None);
            assert_eq!(meta.gas, 50_000.into());
            assert_eq!(meta.abi_version, 3.into());
            assert_eq!(tx.leaf().nonce(), &0.into());
            let auth = &step["authorization"];
            assert_eq!(auth["authorization"]["counter"], counter);
            let owner = hash(&fixture["ga_forks"]["owner"]).0;
            let contract = hash(&fixture["ga_forks"]["contract"]).0;
            assert_eq!(meta.account.0, owner);
            let receipt = &auth["calls"][0];
            assert_eq!(auth["calls"].as_array().unwrap().len(), 1);
            let id = ga_call_id(meta.auth_id().0, contract);
            assert_eq!(id, hash(&receipt["id"]));
            assert_eq!(hash(&receipt["tree_prefix"]).0, owner);
            let call = trees.calls.lookup(&owner, id.0).unwrap().unwrap();
            assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
            assert_eq!(call.contract, contract);
            assert_eq!(call.return_type, ReturnType::Ok);
            assert_eq!(call.gas_used, 2326.into());
            assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
            gas = BigInt::from_bytes_be(Sign::Plus, call.gas_used.as_bytes())
                * BigInt::from_bytes_be(Sign::Plus, call.gas_price.as_bytes());
            let mut inner = tx.view().inner().unwrap();
            if sponsored {
                inner = inner.inner().unwrap();
            }
            let mut wire = fixture["network_id"].as_str().unwrap().as_bytes().to_vec();
            wire.extend(inner.encode());
            let auth_hash = ae_crypto::blake2b_256(&meta.serialize_auth_data(&wire));
            assert_eq!(auth_hash, hash(&auth["auth_hash"]));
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
            let kind = match i {
                0 | 15 => TransactionKind::OracleRegister,
                7 | 13 | 14 => TransactionKind::OracleQuery,
                11 => TransactionKind::OracleResponse,
                12 => TransactionKind::OracleExtend,
                _ => panic!("unexpected GA oracle step {i}"),
            };
            Ok(Info::Ga {
                call: ga_nested::historical_call(db, rows, row, meta, receipt).unwrap(),
                inner: Box::new(Info::Type(kind)),
            })
        } else {
            assert!(step["authorization"].is_null());
            Err(Error::WithoutInfo)
        };
        ga_nested::mined_info(db, &signed, expected_info);
        assert_eq!(after["counter"], counter);
        assert_eq!(after["owner"]["nonce"], 1);
        assert_eq!(
            after["sponsor"]["nonce"],
            [3, 4, 4, 4, 4, 4, 4, 5, 5, 6, 7, 8, 8, 9, 9, 10][i]
        );
        assert_eq!(
            after["funder"]["nonce"],
            [
                25, 25, 26, 27, 28, 29, 30, 30, 31, 31, 31, 31, 31, 31, 31, 31
            ][i]
        );
        let deep = transactions::accounting::deep_fee(tx.view(), &trees).unwrap();
        assert_eq!(deep, integer(&step["deep_fee"]));
        assert_eq!(gas, integer(&step["gas_fee"]));
        let charge = deep + gas;
        assert_eq!(charge, integer(&step["charge"]));
        let mut expected = [BigInt::ZERO, BigInt::ZERO, BigInt::ZERO];
        let paying = match i {
            0 | 1 | 7 | 9 | 10 | 11 | 13 | 15 => 1,
            12 | 14 => 0,
            _ => 2,
        };
        expected[paying] -= &charge;
        match i {
            3 => expected[2] -= integer(&data["name_fee"]),
            5 => expected[2] -= 2000,
            6 => expected[2] -= 1000,
            7 => expected[0] -= 2000,
            9 | 10 => expected[1] += 2000,
            11 => expected[0] += 1000,
            13 | 14 => expected[0] -= 1000,
            _ => (),
        }
        for (index, who) in ["owner", "sponsor", "funder"].into_iter().enumerate() {
            assert_eq!(
                integer(&after[who]["balance"]) - integer(&step["before"][who]["balance"]),
                expected[index],
                "{} {who}",
                step["label"]
            );
        }
        if let TransactionLeaf::Oracle(oracle) = tx.leaf() {
            match oracle.operation() {
                OracleOperation::Query { oracle: ident, .. } => {
                    let which = match i {
                        5 => 0,
                        6 => 1,
                        7 => 2,
                        13 => 3,
                        14 => 4,
                        _ => panic!("query index"),
                    };
                    let query = &after["queries"][which];
                    let resolved = hash(&query["oracle"]).0;
                    let id = if let Some(meta) = meta {
                        ga_query_id(meta.auth_id().0, resolved)
                    } else {
                        query_id(oracle.account(), oracle.nonce(), ident.value)
                    };
                    assert_eq!(id, hash(&query["id"]));
                    if which != 1 {
                        assert_eq!(ident.tag, ae_types::IdTag::Name);
                        assert_eq!(ident.value, hash(&data["name_hash"]).0);
                    }
                    if which == 0 {
                        assert_ne!(id, query_id(oracle.account(), oracle.nonce(), resolved));
                    }
                    if let Some(meta) = meta {
                        assert_ne!(id, ga_query_id(meta.auth_id().0, ident.value));
                    }
                }
                OracleOperation::Register { abi_version, .. } => {
                    assert!(matches!(i, 0 | 1 | 15));
                    assert_eq!(abi_version, &3.into());
                }
                OracleOperation::Extend { delta } => {
                    assert_eq!(i, 12);
                    assert_eq!(delta, &4.into());
                }
                OracleOperation::Response { .. } => assert!(matches!(i, 9 | 10 | 11)),
            }
        } else {
            assert!(matches!(i, 2 | 3 | 4 | 8));
        }
        charges.push(charge);
    }
    assert_eq!(counter, 15);
    for step in stages {
        stage(db, fixture, step);
    }
    assert_eq!(
        integer(&named("height_390")["owner"]["balance"])
            - integer(&named("height_389")["owner"]["balance"]),
        2000.into()
    );
    assert_eq!(
        named("height_390")["sponsor"],
        named("height_389")["sponsor"]
    );
    for (label, cache_count, object_count) in [
        ("third_close", 11, 7),
        ("height_388", 8, 4),
        ("height_390", 3, 2),
        ("height_396", 2, 2),
        ("height_400", 1, 1),
        ("register_again", 2, 2),
        ("height_403", 1, 1),
        ("height_404", 0, 0),
    ] {
        let trees = view
            .trees(hash(&named(label)["hash"]), Default::default())
            .unwrap();
        assert_eq!(entries(trees.oracles.cache()).len(), cache_count, "{label}");
        assert_eq!(entries(trees.oracles.tree()).len(), object_count, "{label}");
    }
    let groups = [0..3, 3..8, 8..15, 15..16];
    for (closing, range) in data["closing"].as_array().unwrap().iter().zip(groups) {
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
            let id = AccountPublicKey(hash(&delta["public"]).0);
            let old = before.accounts.lookup(id).unwrap().unwrap();
            let new = after.accounts.lookup(id).unwrap().unwrap();
            assert_eq!(old.balance(), &number(&delta["before"]));
            assert_eq!(new.balance(), &number(&delta["after"]));
            assert_eq!(new.balance(), &old.balance().add(&number(&delta["amount"])));
        }
    }
}
pub(super) async fn replay(lab: &Lab, specification: &Specification, fixture: &J) {
    let data = &fixture["ga_oracles"];
    let rows = data["blocks"].as_array().unwrap();
    let stages = data["stages"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    let mut ends: Vec<_> = [
        "first_close",
        "ga_named",
        "retarget",
        "ga_response",
        "direct_unanswered",
        "height_387",
        "height_388",
        "height_389",
        "height_390",
        "height_395",
        "height_396",
        "height_399",
        "height_400",
        "register_again",
        "height_402",
        "height_403",
        "height_404",
    ]
    .iter()
    .map(|label| {
        let step = stages.iter().find(|s| s["label"] == *label).unwrap();
        rows.iter().position(|r| r["hash"] == step["hash"]).unwrap()
    })
    .collect();
    for height in [563, 564, 565, 566, 580, 581] {
        ends.push(
            rows.iter()
                .position(|r| r["kind"] == "key" && r["height"] == height)
                .unwrap(),
        );
    }
    ends.sort_unstable();
    ends.dedup();
    assert_eq!(ends.len(), 23);
    let mut start = 0;
    let mut changes = Vec::new();
    let mut status = None;
    let mut checked = 0;
    let mut reopened = 0;
    let mut requests = 0;
    let mut transactions_checked = 0;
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
        for row in fixture["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .chain(rows[..start].iter())
        {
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
        let mut listener = None;
        let outcome = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            listener = Some(wire::Client::start(&mut running).await);
            let http = listener.as_mut().unwrap();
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
                live_queries(&handle, &db, step).await;
                http.stage(step).await;
                reopened += 1;
                if let Some(tx) = steps.iter().find(|tx| tx["hash"] == step["hash"]) {
                    http.transaction(tx).await;
                }
            }
            for row in &rows[start..=end] {
                if let Block::Micro(micro) = block(row) {
                    assert_eq!(micro.transactions.len(), 1);
                    let tx = Arc::new(micro.transactions[0].clone());
                    let id = tx.hash();
                    let pushed = within(
                        pool.push(tx, ae_mempool::pool::Event::Created, false)
                            .unwrap(),
                    )
                    .await
                    .unwrap();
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
                    live_queries(&handle, &db, step).await;
                    http.stage(step).await;
                    checked += 1;
                }
                for step in steps.iter().filter(|s| s["hash"] == row["hash"]) {
                    transaction_lookup(&handle, step).await;
                    http.transaction(step).await;
                    transactions_checked += 1;
                }
            }
            if end + 1 == rows.len() {
                // Query and oracle expiry must not erase the mined transactions.
                for step in steps {
                    http.transaction(step).await;
                }
            }
            http.settle().await;
            assert!(db.pool_view().unwrap().members(4).unwrap().is_empty());
            status = Some(db.view().unwrap().status());
        })
        .catch_unwind()
        .await;
        let exit = within(running.shutdown()).await.unwrap();
        if let Some(http) = listener {
            requests += http.joined();
        }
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
    assert_eq!(checked, 39);
    assert_eq!(reopened, 17);
    // Per version: 112 metadata, 280 queries, 518 lists and 37 transactions.
    assert_eq!(requests, 2 * (112 + 280 + 518 + 37));
    assert_eq!(transactions_checked, 16);
    assert_eq!(changes.len(), 215);
    let (opened, _) = prepared(lab, Protocol::Ceres, specification);
    let db = opened.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), status.unwrap());
    for row in fixture["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .chain(rows.iter())
    {
        verify(db, row);
    }
    for (revision, change) in changes {
        assert_eq!(db.view().unwrap().event(revision).unwrap(), Some(change));
    }
    observations(db, fixture);
    order::check(db, opened.configured().execution().execution(), fixture);
}
