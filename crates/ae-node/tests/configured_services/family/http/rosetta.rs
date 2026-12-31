use super::*;
use ae_chain::repository::Read;
use ae_node::http::ConfiguredLimits;
use ae_node::http::Target;
#[cfg(feature = "test-support")]
#[path = "rosetta/admission.rs"]
mod admission;
#[path = "rosetta/block.rs"]
mod block;
#[path = "rosetta/chain.rs"]
mod chain;
#[cfg(unix)]
#[path = "rosetta/lifecycle.rs"]
mod lifecycle;
#[path = "rosetta/submission.rs"]
mod submission;
#[path = "rosetta/transactions.rs"]
mod transactions;
#[path = "rosetta/transfer.rs"]
mod transfer;

async fn post(address: SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    post_height(address, path, body, Some("0")).await
}
async fn post_height(
    address: SocketAddr,
    path: &str,
    body: &Value,
    height: Option<&str>,
) -> (u16, Value) {
    let body = body.to_string();
    let (code,headers,raw)=request(address,&format!("POST {path}?int-as-string=true&ignored=%zz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: https://client.example\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len())).await;
    assert_eq!(
        headers["access-control-allow-origin"],
        "https://client.example"
    );
    assert_eq!(headers.get("x-ae-height").map(String::as_str), height);
    (code, serde_json::from_slice(&raw).unwrap())
}
#[tokio::test]
async fn configured_rosetta_listeners_construct_parse_combine_and_hash_without_submitting() {
    let lab = Lab::new();
    let http = startup::settings();
    let (prepared, _) = startup::prepared(&lab, http, false);
    let network = prepared
        .configured()
        .chain()
        .settings()
        .profile()
        .network_id()
        .to_vec();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    // Construction and network metadata do not require a replay worker.
    let servers = running
        .listen_configured_http(ConfiguredLimits::default(), None)
        .await
        .unwrap();
    let addresses: Vec<_> = servers.iter().map(|s| s.status().address).collect();
    let fixture: Value =
        serde_json::from_str(include_str!("../../../fixtures/erlang_rosetta_core.json")).unwrap();
    let base = |id: &str| {
        fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["operation"] == id && r["label"] == "valid")
            .unwrap()["input"]
            .clone()
    };
    let net = json!({"blockchain":"aeternity","network":"deliberately-ignored"});
    let key = ae_crypto::Ed25519SecretKey::from_seed(&[5; 32]);
    let public =
        json!({"curve_type":"edwards25519","hex_bytes":hex::encode(key.public_key().as_ref())});
    let worker = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let submitted = worker.info().submitted;
    for address in &addresses[2..4] {
        let (code, list) = post(*address, "/network/list", &json!({})).await;
        assert_eq!(code, 200);
        assert_eq!(
            list["network_identifiers"][0]["network"],
            std::str::from_utf8(&network).unwrap()
        );
        let (code, options) = post(
            *address,
            "/network/options",
            &json!({"network_identifier":net}),
        )
        .await;
        assert_eq!(code, 200);
        assert_eq!(options["version"]["rosetta_version"], "1.4.10");
        assert!(options["allow"]["timestamp_start_index"].is_number());
        let (code, derived) = post(
            *address,
            "/construction/derive",
            &json!({"network_identifier":net,"public_key":public}),
        )
        .await;
        assert_eq!(code, 200);
        assert_eq!(derived["address"], derived["account_identifier"]["address"]);
        let mut payloads = base("constructionPayloads");
        payloads["network_identifier"] = net.clone();
        payloads["operations"][0]["account"]["address"] = derived["address"].clone();
        let (code, preprocess) = post(*address, "/construction/preprocess", &payloads).await;
        assert_eq!(code, 200);
        assert_eq!(preprocess["options"]["from"], derived["address"]);
        let (code, built) = post(*address, "/construction/payloads", &payloads).await;
        assert_eq!(code, 200);
        let unsigned = api::decode_as(
            ApiType::Transaction,
            built["unsigned_transaction"].as_str().unwrap(),
        )
        .unwrap();
        let mut expected = network.clone();
        expected.extend_from_slice(ae_crypto::blake2b_256(&unsigned).as_ref());
        assert_eq!(
            built["payloads"][0]["hex_bytes"],
            hex::encode_upper(&expected)
        );
        let signature = key.sign(&expected);
        let mut combine = json!({"network_identifier":net,"unsigned_transaction":built["unsigned_transaction"],"signatures":[{"hex_bytes":hex::encode(signature.as_ref()),"public_key":public,"signature_type":"ed25519","signing_payload":built["payloads"][0]}]});
        assert_eq!(
            post(*address, "/construction/combine", &combine).await,
            (
                500,
                json!({"code":8,"message":"Invalid input","retriable":false})
            )
        );
        combine["signatures"][0]["signing_payload"]["address"] = derived["address"].clone();
        let (code, combined) = post(*address, "/construction/combine", &combine).await;
        assert_eq!(code, 200);
        let signed = ae_tx::SignedTransaction::<ae_tx::Transaction>::decode(
            &api::decode_as(
                ApiType::Transaction,
                combined["signed_transaction"].as_str().unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(signed.signatures(), &[signature]);
        let (code, hash) = post(
            *address,
            "/construction/hash",
            &json!({"network_identifier":net,"signed_transaction":combined["signed_transaction"]}),
        )
        .await;
        assert_eq!(code, 200);
        assert_eq!(
            hash["transaction_identifier"]["hash"],
            api::encode(ApiType::TxHash, signed.hash().as_ref())
        );
        for is_signed in [false, true] {
            let tx = if is_signed {
                &combined["signed_transaction"]
            } else {
                &built["unsigned_transaction"]
            };
            let (code, parsed) = post(
                *address,
                "/construction/parse",
                &json!({"network_identifier":net,"signed":is_signed,"transaction":tx}),
            )
            .await;
            assert_eq!(code, 200);
            assert_eq!(parsed["operations"], payloads["operations"]);
            assert_eq!(
                parsed["account_identifier_signers"]
                    .as_array()
                    .unwrap()
                    .len(),
                usize::from(is_signed)
            );
        }
        for (id, path) in [
            ("accountCoins", "/account/coins"),
            ("call", "/call"),
            ("eventsBlocks", "/events/blocks"),
            ("searchTransactions", "/search/transactions"),
        ] {
            assert_eq!(post(*address, path, &base(id)).await, (501, json!({})));
        }
        let (code, body) = post(*address, "/construction/derive", &json!({})).await;
        assert_eq!(code, 400);
        assert_eq!(body["reason"], "validation_error");
        let (code, headers, _) = request(
            *address,
            "GET /network/list HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(code, 405);
        assert_eq!(headers["allow"], "POST");
        for (extra, expected) in [
            ("Accept: text/plain\r\n", 406),
            ("Content-Type: text/plain\r\n", 415),
        ] {
            assert_eq!(request(*address,&format!("POST /network/list HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{extra}Content-Length: 2\r\n\r\n{{}}")).await.0,expected);
        }
    }
    assert_eq!(worker.info().submitted, submitted);
    for address in &addresses[..2] {
        assert_eq!(request(*address,"POST /network/list HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{} ").await.0,404);
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(
        servers
            .iter()
            .all(|s| s.status().joined && s.status().active == 0)
    );
}

#[tokio::test]
async fn rosetta_metadata_and_mempool_follow_live_state_policy_and_worker_replacement() {
    for (persist, target) in [false, true].into_iter().flat_map(|persist| {
        [Target::Rosetta, Target::RosettaOffline].map(|target| (persist, target))
    }) {
        let lab = Lab::new();
        let prepared = construction::prepared(&lab, persist, false, &construction::initial());
        let database = prepared.configured().chain().database().clone();
        let transactions = [4, 2].map(|nonce| transfer_with_nonce(prepared.configured(), nonce));
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        let servers = [running
            .listen_http(Config {
                target,
                groups: ["Construction".into(), "Mempool".into()].into(),
                ..config()
            })
            .await
            .unwrap()];
        let workers = handle.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let net = json!({"blockchain":"aeternity","network":"deliberately-ignored"});
        let metadata = |key: &[u8]| json!({"network_identifier":net,"options":{"from":api::encode(ApiType::AccountPubkey,key)}});
        let payer_request = metadata(payer().public_key().as_ref());
        pool.set_minimum_miner_gas_price(1_000_000.into())
            .unwrap()
            .await
            .unwrap();
        for server in &servers {
            let address = server.status().address;
            assert_eq!(
                post(address, "/mempool", &json!({"network_identifier":net})).await,
                (200, json!({"transaction_identifiers":[]}))
            );
            let (code, body) = post(address, "/construction/metadata", &payer_request).await;
            assert_eq!(code, 200, "{body}");
            assert_eq!(body["metadata"], json!({"nonce":1,"fee":"20000000000"}));
        }
        for tx in &transactions {
            pool.push(tx.clone(), ae_mempool::pool::Event::Created, false)
                .unwrap()
                .await
                .unwrap();
        }
        pool.set_minimum_miner_gas_price(2_000_000.into())
            .unwrap()
            .await
            .unwrap();
        let held = pool.pending(Default::default()).unwrap().await.unwrap();
        let expected = json!({"transaction_identifiers":held.value.iter().map(|tx|json!({"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())})).collect::<Vec<_>>()});
        assert_eq!(
            expected["transaction_identifiers"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        drop(held);
        let before = database
            .view()
            .unwrap()
            .source()
            .prefix(&[], 100_000)
            .unwrap();
        for server in &servers {
            let address = server.status().address;
            let (code, body) = post(address, "/construction/metadata", &payer_request).await;
            assert_eq!(code, 200, "{body}");
            assert_eq!(body["metadata"], json!({"nonce":5,"fee":"40000000000"}));
            assert_eq!(
                body["suggested_fee"][0],
                json!({"value":"40000000000","currency":{"symbol":"AE","decimals":18}})
            );
            assert_eq!(
                post(
                    address,
                    "/construction/metadata",
                    &metadata(&construction::key(1))
                )
                .await
                .1["metadata"]["nonce"],
                17
            );
            let submitted = pool.info().submitted;
            assert_eq!(
                post(
                    address,
                    "/construction/metadata",
                    &metadata(&construction::key(50))
                )
                .await
                .1["metadata"]["nonce"],
                0
            );
            // GA still reads the current fee, but never asks for a pool nonce.
            assert_eq!(pool.info().submitted, submitted + 1);
            assert_eq!(
                post(
                    address,
                    "/construction/metadata",
                    &metadata(&construction::key(60))
                )
                .await,
                (
                    500,
                    json!({"code":8,"message":"Invalid input","retriable":false})
                )
            );
            assert_eq!(
                post(
                    address,
                    "/construction/metadata",
                    &json!({"network_identifier":net,"options":{"from":"bad"}})
                )
                .await
                .1["code"],
                6
            );
            assert_eq!(
                post(address, "/mempool", &json!({"network_identifier":net})).await,
                (200, expected.clone())
            );
            assert_eq!(
                post(
                    address,
                    "/mempool",
                    &json!({"network_identifier":{"blockchain":"other","network":"x"}})
                )
                .await,
                (501, json!({}))
            );
            assert_eq!(post(address, "/mempool", &json!({})).await.0, 400);
        }
        assert_eq!(
            database
                .view()
                .unwrap()
                .source()
                .prefix(&[], 100_000)
                .unwrap(),
            before
        );
        within(async {
            while pool.account_query_usage() != (0, 0) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let generation = workers.status().admission_generation;
        let command = handle.commands().unwrap().number;
        workers
            .restart(ae_sync::runtime::workers::Child::Admission, generation)
            .unwrap()
            .wait()
            .await
            .unwrap();
        within(async {
            while !handle.status().ready || handle.commands().is_none_or(|c| c.number <= command) {
                handle.changed().await.unwrap();
            }
        })
        .await;
        let replacement = workers.bindings().admission.current().unwrap().client;
        assert!(!pool.same_worker(&replacement));
        replacement
            .set_minimum_miner_gas_price(3_000_000.into())
            .unwrap()
            .await
            .unwrap();
        for server in &servers {
            let address = server.status().address;
            assert_eq!(
                post(address, "/construction/metadata", &payer_request)
                    .await
                    .1["metadata"],
                json!({"nonce":5,"fee":"60000000000"})
            );
            assert_eq!(
                post(address, "/mempool", &json!({"network_identifier":net})).await,
                (200, expected.clone())
            );
        }
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(servers.iter().all(|server| server.status().joined));
    }
}
