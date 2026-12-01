use super::*;
use ae_node::http::Target;
use ae_tx::{CanonicalTransaction, SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{Id, IdTag};

fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["transaction".into()].into(),
        ..config()
    }
}
fn spend(open: &configured::Open, nonce: u64, fee: u64) -> Arc<SignedTransaction<Transaction>> {
    let mut tx = Spend::new(payer().public_key(), Id::new(IdTag::Account, [43; 32])).unwrap();
    tx.set_nonce(nonce.into());
    tx.set_fee(fee.into());
    let mut raw = open.chain().settings().profile().signing_prefix(false);
    raw.extend(tx.encode());
    Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Spend(tx)),
        vec![payer().sign(&raw)],
    ))
}
fn hashes(body: &Value) -> Vec<String> {
    body["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["hash"].as_str().unwrap().into())
        .collect()
}
#[tokio::test]
async fn pending_transactions_http_reads_both_tables_without_mutation_and_recovers_after_replacement()
 {
    for persist in [false, true] {
        let lab = Lab::new();
        let p = super::internal::prepared(&lab, persist, true);
        let low = spend(p.configured(), 1, 100_000_000_000_000);
        let high = spend(p.configured(), 3, 200_000_000_000_000);
        let db = p.configured().chain().database().clone();
        let mut settings = commands(&lab);
        if let node::Settings::OnDemand(s) = &mut settings {
            s.config.workers.admission.requests = 4;
        }
        let mut running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let server = running.listen_http(internal()).await.unwrap();
        let address = server.status().address;
        assert_eq!(
            get(address, "/v3/debug/transactions/pending").await.2,
            json!({"transactions":[]})
        );
        pool.push(low.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        pool.candidate(6_000_000, Default::default(), Default::default())
            .unwrap()
            .await
            .unwrap();
        assert_eq!(pool.info().pool.visited, 1);
        pool.force_push(low.clone()).unwrap().await.unwrap();
        pool.push(high.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        let revision = db.pool_view().unwrap().revision();
        let expected =
            [high.hash(), low.hash(), low.hash()].map(|h| api::encode(ApiType::TxHash, h.as_ref()));
        for version in ["v2", "v3"] {
            for strings in [false, true] {
                let r = get(
                    address,
                    &format!("/{version}/debug/transactions/pending?int-as-string={strings}"),
                )
                .await;
                assert_eq!(r.0, 200, "{}", r.2);
                assert_eq!(hashes(&r.2), expected);
                assert_eq!(r.1["x-ae-height"], "0");
                assert_eq!(r.1["access-control-allow-origin"], "https://client.example");
                for (n, t) in r.2["transactions"].as_array().unwrap().iter().enumerate() {
                    assert_eq!(t["block_hash"], "none");
                    assert_eq!(
                        t["block_height"],
                        if version == "v3" && strings {
                            json!("-1")
                        } else {
                            json!(-1)
                        }
                    );
                    assert_eq!(
                        t["tx"]["nonce"],
                        if version == "v3" && strings {
                            json!(if n == 0 { "3" } else { "1" })
                        } else {
                            json!(if n == 0 { 3 } else { 1 })
                        }
                    );
                    assert_eq!(
                        api::decode(t["encoded_tx"].as_str().unwrap()).unwrap().1,
                        if n == 0 { high.encode() } else { low.encode() }
                    );
                }
            }
        }
        assert_eq!(db.pool_view().unwrap().revision(), revision);
        let submitted = pool.info().submitted;
        for (query, code) in [("ignored=%zz", 400), ("int-as-string=invalid", 500)] {
            let r = request(address,&format!("GET /v3/debug/transactions/pending?{query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await;
            assert_eq!(r.0, code);
            assert!(r.2.is_empty());
            assert!(!r.1.contains_key("x-ae-height"));
        }
        assert_eq!(pool.info().submitted, submitted);
        assert_eq!(
            get(
                address,
                "/v2/debug/transactions/pending?ignored=%zz&int-as-string=invalid"
            )
            .await
            .0,
            200
        );
        let mut held = vec![];
        for _ in 0..4 {
            held.push(pool.pending(Default::default()).unwrap().await.unwrap());
        }
        let busy = get(address, "/v3/debug/transactions/pending").await;
        assert_eq!(
            (busy.0, busy.2),
            (503, json!({"reason":"Temporary overload"}))
        );
        assert_eq!(busy.1["retry-after"], "3");
        assert_eq!(db.pool_view().unwrap().revision(), revision);
        drop(held);
        assert_eq!(get(address, "/v3/debug/transactions/pending").await.0, 200);
        let generation = workers.status().admission_generation;
        let command = h.commands().unwrap().number;
        workers
            .restart(ae_sync::runtime::workers::Child::Admission, generation)
            .unwrap()
            .wait()
            .await
            .unwrap();
        within(async {
            while !h.status().ready || h.commands().is_none_or(|c| c.number <= command) {
                h.changed().await.unwrap();
            }
        })
        .await;
        assert!(pool.pending(Default::default()).is_err());
        let r = get(address, "/v3/debug/transactions/pending").await;
        assert_eq!(r.0, 200);
        // Durable membership is per hash; a replacement reconstructs one copy.
        assert_eq!(hashes(&r.2), expected[..2]);
        let current = workers.bindings().admission.current().unwrap().client;
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(server.status().joined);
        assert!(current.pending(Default::default()).is_err());
    }
}
#[tokio::test]
async fn pending_transactions_http_respects_debug_gate_and_cuckoo_owner_without_commands() {
    for debug in [false, true] {
        let lab = Lab::new();
        let p = super::internal::prepared_family(&lab, false, debug, "pow_cuckoo");
        let tx = spend(p.configured(), 1, 100_000_000_000_000);
        let mut running = p.launch(cuckoo(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        assert!(h.commands().is_none());
        let pool = h
            .pow()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .admission
            .current()
            .unwrap()
            .client;
        pool.force_push(tx.clone()).unwrap().await.unwrap();
        let server = running.listen_http(internal()).await.unwrap();
        let address = server.status().address;
        let before = pool.info().submitted;
        for version in ["v2", "v3"] {
            let r=request(address,&format!("GET /{version}/debug/transactions/pending HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await;
            assert_eq!(r.0, if debug { 200 } else { 403 });
            if debug {
                assert_eq!(
                    hashes(&serde_json::from_slice(&r.2).unwrap()),
                    [api::encode(ApiType::TxHash, tx.hash().as_ref())]
                );
            } else {
                assert!(r.2.is_empty());
            }
        }
        assert_eq!(pool.info().submitted, before + if debug { 2 } else { 0 });
        assert!(within(running.shutdown()).await.unwrap().status().joined);
    }
}
