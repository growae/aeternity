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

#[allow(dead_code)]
#[path = "../../../common/pending_oracle.rs"]
mod pending_oracle;

#[tokio::test]
async fn pending_oracle_escaped_pages_reach_both_listeners_intact() {
    pending_oracle_listeners(
        128,
        Some([
            (
                11_543_758,
                "7bc3c84220a250c873262ca5c5ee088260dfa3436f48a1b23105f0fb44371ee7",
            ),
            (
                11_543_926,
                "f53dfbddbe887d55cc0caa4554558a54c560ee7d0adc4f58223eee0735d988bb",
            ),
        ]),
    )
    .await;
}

#[tokio::test]
async fn pending_oracle_large_escaped_pages_match_complete_native_responses() {
    pending_oracle_listeners(
        256,
        Some([
            (
                23_078_112,
                "8cfa1ddbf95781264bc3a27e49d60f662257d9df715cdd37400dac9941f8f133",
            ),
            (
                23_078_280,
                "677f8e221a7fbab0cf6f2c1b35d3354bceafbfd75f03c36c5a89906dd65423c8",
            ),
        ]),
    )
    .await;
}

#[tokio::test]
async fn pending_oracle_full_half_megabyte_queries_match_original_responses() {
    pending_oracle_listeners(
        512,
        Some([
            (
                46_146_766,
                "a9e718193bd62e399fe08fe650ed6d3e315ec99d8681c9c846f5ac6fffcb09a1",
            ),
            (
                46_146_934,
                "0f2a08131b5842712120ce45b7c986832ad18d77a326e53f268363a1c9384872",
            ),
        ]),
    )
    .await;
}

#[tokio::test]
async fn pending_oracle_640_kib_queries_match_native_on_both_listeners() {
    pending_oracle_listeners(
        640,
        Some([
            (
                57_681_114,
                "1bffa74612a8233502e1cde4396d41f0536fb6195f1d5216752d51589ef3d55c",
            ),
            (
                57_681_282,
                "3669a30fc839ef3ae3cc4c1182ea242a4f2349784133fec9af58e7705689f3a4",
            ),
        ]),
    )
    .await;
}
#[tokio::test]
async fn pending_oracle_near_pool_limit_match_native_on_both_listeners() {
    pending_oracle_listeners(
        682,
        Some([
            (
                61_465_820,
                "f3b57b7eac27aa8721fc46c03559f16a34c1b13457e379026e02bbe5fa9e9c67",
            ),
            (
                61_465_988,
                "bccad003e5167f6f68dbc2fa64bc6a4cd5a65e573befcde42e323eca9eaa0684",
            ),
        ]),
    )
    .await;
}
#[tokio::test]
async fn pending_oracle_mixed_lengths_and_js_separators_match_native_on_both_listeners() {
    check_pending_oracle_listeners(
        pending_oracle::mixed_query,
        Some([
            (
                58_086_456,
                "e364da25eed01634e01def35eb2666aecbe74203c9bb13a4feb740c3e3bffdfb",
            ),
            (
                58_086_624,
                "c3a66424b0da5eab6e33b2a1f68ffa6a6e79c64c13c2e9049bc5a2d2e29ce227",
            ),
        ]),
    )
    .await;
}
// Twelve query transactions on either side of the default snapshot
// allowance. On 64-bit targets each record and its Arc account for
// 267 bytes beyond the large query itself. The last query controls
// whether the complete snapshot weighs 8 MiB or one byte more.

#[tokio::test]
async fn pending_oracle_snapshot_zero_matches_both_original_endpoints() {
    check_pending_oracle_listeners(
        |_| vec![0; 704 << 10],
        Some([
            (
                63_448_267,
                "50748b110482e3c36850c9fd0431a61f27c9c736e1e5d2d10ea23ff923694389",
            ),
            (
                63_448_435,
                "d75d62a57c65d710db1ff8c1e9d8b654f9e824c148e4b2707946e55411c2ca72",
            ),
        ]),
    )
    .await;
}

#[tokio::test]
async fn pending_oracle_snapshot_plain_matches_both_original_endpoints() {
    check_pending_oracle_listeners(
        |_| vec![b'Q'; 768 << 10],
        Some([
            (
                22_029_548,
                "b180178236ab0ddb04c84899e3d8286114d59441ee44b4defc6605a02708f790",
            ),
            (
                22_029_716,
                "0bca6899aef8737a0c3c67482ea3103cd5edec3d6a0dbd119b80253ecbe52290",
            ),
        ]),
    )
    .await;
}

#[tokio::test]
async fn pending_oracle_snapshot_exact_matches_both_original_endpoints() {
    check_pending_oracle_listeners(
        |n| vec![b'T'; 698_783 + usize::from(n == 12) * 8],
        Some([
            (
                19_575_363,
                "8deffb7cea3fc983222197e08b8e4d8972cdf5150647bc173a2ff330d2bfb6a5",
            ),
            (
                19_575_531,
                "c68af016d7ada7149bf4c756a108287c9cec290cfd9ace62fe6c28f0a36d6341",
            ),
        ]),
    )
    .await;
}

#[tokio::test]
async fn pending_oracle_snapshot_over_matches_both_original_endpoints() {
    check_pending_oracle_listeners(
        |n| vec![b'T'; 698_783 + usize::from(n == 12) * 9],
        Some([
            (
                19_575_364,
                "f3eea165d13b65b9aa5984aa6f8a7450363ca4f03de03809b5393631a34a7d03",
            ),
            (
                19_575_532,
                "d6c408b3f130aed6af3e669a8a5c6e50f660d31facd4cb9dddcc2c4cb48438ac",
            ),
        ]),
    )
    .await;
}

#[tokio::test]
async fn pending_oracle_over_budget_returns_an_error_without_a_partial_page() {
    pending_oracle_listeners(800, None).await;
}

async fn pending_oracle_listeners(kib: usize, expected: Option<[(usize, &str); 2]>) {
    check_pending_oracle_listeners(|_| vec![0; kib << 10], expected).await;
}

async fn check_pending_oracle_listeners(
    query: impl Fn(u8) -> Vec<u8>,
    expected: Option<[(usize, &str); 2]>,
) {
    let lab = Lab::new();
    let sender = ae_types::AccountPublicKey([1; 32]);
    let account = api::encode(ApiType::AccountPubkey, sender.as_ref());
    // The account endpoint checks chain state before consulting the pool.
    lab.write(
        "alloc.json",
        serde_json::to_vec(&json!({ (account.clone()): 1_000_000_000_000_000_000u64 })).unwrap(),
    );
    let p = super::internal::prepared(&lab, false, true);
    let db = p.configured().chain().database().clone();
    let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let workers = h.pow().unwrap().workers().unwrap();
    let pool = workers.bindings().admission.current().unwrap().client;
    for nonce in 1..=12 {
        pool.force_push(pending_oracle::oracle(sender, &query(nonce), nonce))
            .unwrap()
            .await
            .unwrap();
    }
    let revision = db.pool_view().unwrap().revision();
    let mut external = config();
    external.groups.insert("account".into());
    let mut private = internal();
    #[cfg(feature = "test-support")]
    let output = external.output_probe.clone();
    external.timeout = Duration::from_secs(10);
    private.timeout = external.timeout;
    let listeners = running
        .listen_http_group(vec![external, private], None)
        .await
        .unwrap();
    let [public, debug] = listeners.as_slice() else {
        panic!("expected both pending transaction listeners");
    };
    #[cfg(feature = "test-support")]
    if let Some([(length, digest), _]) = expected {
        let mut writing = output.hold_next();
        let address = public.status().address;
        let get = format!(
            "GET /v3/accounts/{account}/transactions/pending HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        );
        let first_request = get.clone();
        let pending = tokio::spawn(async move { request(address, &first_request).await });
        assert_eq!(within(writing.entered()).await.unwrap(), 200);
        // The read job has ended, but the pending reply still owns its
        // pool credits and the external listener's single large read slot.
        let retained = pool.account_query_usage();
        assert_eq!(retained.0, 1);
        // The output owns the full snapshot even while the write is paused.
        let minimum = 8 << 20;
        let needed: usize = (1..=12)
            .map(|nonce| {
                query(nonce).len()
                    + 259
                    + std::mem::size_of::<std::sync::Arc<ae_mempool::pool::Signed>>()
            })
            .sum();
        assert_eq!(retained.1, minimum.max(needed) + 128);
        assert_eq!(request(address, &get).await.0, 503);
        assert_eq!(pool.account_query_usage(), retained);
        assert!(!pending.is_finished());
        assert!(writing.release());
        let (status, _, body) = within(pending).await.unwrap();
        assert_eq!((status, body.len()), (200, length));
        assert_eq!(hex::encode(ae_crypto::sha256(&body).0), digest);
        within(async {
            while pool.account_query_usage() != (0, 0) {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    // Compare the complete wire bodies from the original handlers, including
    // encoded_tx, escaped query bytes and the integer formatting of each API.
    for (address, route) in [
        (public.status().address, format!("accounts/{account}")),
        (debug.status().address, "debug".into()),
    ] {
        for (version, as_strings) in [("v2", false), ("v2", true), ("v3", false), ("v3", true)] {
            let path =
                format!("/{version}/{route}/transactions/pending?int-as-string={as_strings}");
            let (status, _, body) = request(
                address,
                &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            )
            .await;
            if let Some(pages) = expected {
                let (length, digest) = pages[usize::from(as_strings && version == "v3")];
                assert_eq!(status, 200, "{path}");
                assert_eq!(body.len(), length, "{path}");
                assert_eq!(hex::encode(ae_crypto::sha256(&body).0), digest, "{path}");
            } else {
                assert_eq!(status, 503, "{path}");
                assert_eq!(body, br#"{"reason":"Temporary overload"}"#, "{path}");
            }
            assert_eq!(db.pool_view().unwrap().revision(), revision);
        }
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}
