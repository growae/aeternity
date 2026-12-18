use super::*;
use ae_tx::{
    CanonicalTransaction, ContractTransaction, SignedTransaction, Transaction, TransactionLeaf,
};
use ae_types::{Id, IdTag};

pub(super) fn contract(open: &configured::Open) -> Arc<SignedTransaction<Transaction>> {
    contract_at(open, 6, 1, 100000)
}
pub(super) fn contract_at(
    open: &configured::Open,
    protocol: u32,
    nonce: u64,
    gas: u64,
) -> Arc<SignedTransaction<Transaction>> {
    // Reuse the canonical original historical init transaction from the independent
    // execution corpus. Adapt owner, nonce, fee and miner gas price for this chain.
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../ae-execution/tests/fixtures/erlang_contract_create.json"
    ))
    .unwrap();
    fn resolve<'a>(mut v: &'a Value, pool: &'a Value) -> &'a Value {
        while let Some(i) = v.get("$ref").and_then(Value::as_u64) {
            v = &pool[i as usize]
        }
        v
    }
    let pool = &fixture["values"];
    let row = resolve(&fixture["root"]["cases"], pool)
        .as_array()
        .unwrap()
        .iter()
        .map(|r| resolve(r, pool))
        .find(|r| {
            r["protocol"] == protocol
                && r["case_id"] == 0
                && r["gas"] == 100000
                && resolve(&r["result"], pool)["kind"] == "ok"
        })
        .unwrap();
    let old =
        ContractTransaction::decode(&hex::decode(row["transaction"].as_str().unwrap()).unwrap())
            .unwrap();
    let mut tx = ContractTransaction::new(
        Id::new(IdTag::Account, payer().public_key().0),
        old.operation().clone(),
    )
    .unwrap();
    tx.set_nonce(nonce.into());
    tx.set_fee(100_000_000_000_000u64.into());
    tx.set_gas(gas.into());
    tx.set_gas_price(1_000_000_000u64.into());
    let mut payload = open.chain().settings().profile().signing_prefix(false);
    payload.extend(tx.encode());
    Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Contract(tx)),
        vec![payer().sign(&payload)],
    ))
}
pub(super) async fn mine(h: &node::Handle, count: i64, kind: Kind) {
    let done = h
        .commands()
        .unwrap()
        .client
        .submit(Command::Blocks { count, kind })
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        done.result.as_ref().unwrap().command.result.is_ok(),
        "{done:?}"
    );
}
#[tokio::test]
async fn http_transaction_info_executes_contract_and_survives_worker_replacement() {
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let tx = contract(prepared.configured());
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let mut cfg = config();
    cfg.groups.insert("transaction".into());
    let http = running.listen_http(cfg).await.unwrap();
    let address = http.status().address;
    let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
    for version in ["v2", "v3"] {
        let (code, _, body) = get(address, &format!("/{version}/transactions/{hash}/info")).await;
        assert_eq!(
            (code, body),
            (404, json!({"reason":"Transaction not found"}))
        );
        let (code, _, body) = get(address, &format!("/{version}/transactions/bad/info")).await;
        assert_eq!((code, body), (400, json!({"reason":"Invalid hash: hash"})));
    }
    mine(&h, 1, Kind::Key).await;
    let workers = h.pow().unwrap().workers().unwrap();
    workers
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
        .push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    for version in ["v2", "v3"] {
        let (code, _, body) = get(address, &format!("/{version}/transactions/{hash}/info")).await;
        assert_eq!((code, body), (404, json!({"reason":"Tx not mined"})));
    }
    mine(&h, 2, Kind::Any).await;
    let view = db.view().unwrap();
    let block = view.location(tx.hash()).unwrap().unwrap();
    let height = view.require_header(block).unwrap().common().height;
    let contract = ae_state::contracts::contract_id(
        payer().public_key(),
        ae_state::contracts::Nonce::Number(&1.into()),
    );
    let mut expected = None;
    for version in ["v2", "v3"] {
        let (code, headers, body) =
            get(address, &format!("/{version}/transactions/{hash}/info")).await;
        assert_eq!(code, 200, "{body}");
        assert_eq!(
            headers["access-control-allow-origin"],
            "https://client.example"
        );
        let call = &body["call_info"];
        assert_eq!(
            call["caller_id"],
            api::encode(ApiType::AccountPubkey, payer().public_key().as_ref())
        );
        assert_eq!(
            call["contract_id"],
            api::encode(ApiType::ContractPubkey, contract.as_ref())
        );
        assert_eq!(call["caller_nonce"], 1);
        assert_eq!(call["height"], height);
        assert_eq!(call["return_type"], "ok");
        assert!(call["gas_used"].as_u64().unwrap() > 0);
        assert_eq!(call["log"], json!([]));
        if let Some(expected) = &expected {
            assert_eq!(&body, expected)
        } else {
            expected = Some(body)
        }
    }
    let mut strings = expected.clone().unwrap();
    for field in ["caller_nonce", "height", "gas_used", "gas_price"] {
        strings["call_info"][field] =
            json!(strings["call_info"][field].as_u64().unwrap().to_string());
    }
    assert_eq!(
        get(
            address,
            &format!("/v3/transactions/{hash}/info?int-as-string=true")
        )
        .await
        .2,
        strings
    );
    let generation = workers.status().admission_generation;
    let command_generation = h.commands().unwrap().number;
    workers
        .restart(ae_sync::runtime::workers::Child::Admission, generation)
        .unwrap()
        .wait()
        .await
        .unwrap();
    within(async {
        loop {
            assert!(h.status().failure.is_none());
            if h.status().ready && h.commands().is_some_and(|c| c.number > command_generation) {
                break;
            }
            h.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(
        get(address, &format!("/v3/transactions/{hash}/info"))
            .await
            .2,
        expected.unwrap()
    );
    drop(view);
    db.rollback(
        ae_chain::repository::rollback::Target::Height(0),
        Default::default(),
    )
    .unwrap();
    let (code, _, body) = get(address, &format!("/v3/transactions/{hash}/info")).await;
    assert_eq!(
        (code, body),
        (404, json!({"reason":"Transaction not found"}))
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(http.status().joined);
}

#[tokio::test]
async fn historical_contract_receipts_follow_gc_switch_after_reopen() {
    use ae_chain::repository::retention::{Selection, Tree};
    let lab = Lab::new();
    let mut receipt = None;
    for (stage, enabled) in [(0, true), (1, true), (2, false), (3, true)] {
        let p = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
        let db = p.configured().chain().database().clone();
        let tx = contract(p.configured());
        let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
        let path = format!("/v3/transactions/{hash}/info");
        let mut settings = commands(&lab);
        if let node::Settings::OnDemand(s) = &mut settings {
            s.config.workers.gc.as_mut().unwrap().policy.enabled = enabled;
        }
        let mut running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let mut cfg = config();
        cfg.groups.insert("transaction".into());
        let http = running.listen_http(cfg).await.unwrap();
        let address = http.status().address;
        if stage == 0 {
            mine(&h, 1, Kind::Key).await;
            let workers = h.pow().unwrap().workers().unwrap();
            workers
                .bindings()
                .admission
                .current()
                .unwrap()
                .client
                .push(tx.clone(), ae_mempool::pool::Event::Created, false)
                .unwrap()
                .await
                .unwrap();
            mine(&h, 2, Kind::Any).await;
            mine(&h, 1, Kind::Key).await;
            let (code, _, body) = get(address, &path).await;
            assert_eq!(code, 200, "{body}");
            assert_eq!(body["call_info"]["return_type"], "ok");
            receipt = Some(body);
        }
        // Reopen enabled before any physical switch. The saved receipt
        // now lies below the worker's startup height.
        if stage == 1 {
            assert_eq!(db.gc_state().unwrap().epoch, 0);
            let (status, _, body) = get(address, &path).await;
            assert_eq!(status, 410, "{body}");
            assert!(
                db.begin_gc(Selection::new(&[Tree::Accounts]).unwrap())
                    .unwrap()
            );
            for _ in 0..64 {
                if !db.gc_step(Default::default()).unwrap().active() {
                    break;
                }
            }
        }
        let state = db.gc_state().unwrap();
        assert!(!state.active());
        let expected = receipt.as_ref().unwrap();
        if stage > 0 {
            assert!(state.height > expected["call_info"]["height"].as_u64().unwrap());
        }
        assert_eq!(state.floors[1], 0);
        if enabled && stage > 0 {
            let (code, _, body) = get(address, &path).await;
            assert_eq!(
                (code, body),
                (
                    410,
                    json!({"reason":"State data at the requested height has been garbage-collected"})
                )
            );
            let (code, _, body) = request(address, &format!("GET /v2/transactions/{hash}/info HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await;
            assert_eq!(code, 500);
            assert!(body.is_empty());
        } else {
            for version in ["v2", "v3"] {
                let (code, _, body) =
                    get(address, &format!("/{version}/transactions/{hash}/info")).await;
                assert_eq!(code, 200, "{body}");
                assert_eq!(&body, expected);
            }
        }
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(http.status().joined);
    }
}
