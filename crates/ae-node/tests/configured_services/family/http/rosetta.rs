use super::*;
use ae_node::http::ConfiguredLimits;

async fn post(address: SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    let body = body.to_string();
    let (code,headers,raw)=request(address,&format!("POST {path}?int-as-string=true&ignored=%zz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: https://client.example\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len())).await;
    assert_eq!(
        headers["access-control-allow-origin"],
        "https://client.example"
    );
    assert_eq!(headers["x-ae-height"], "0");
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
    // No debug permission and no dry-run worker is required by Rosetta.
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
