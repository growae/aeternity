use super::*;
use ae_chain::repository::Read;
use ae_node::http;
#[path = "../../../common/commitment.rs"]
mod commitment_fixture;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

pub(super) async fn get(server: &http::Handle, path: &str) -> (u16, Vec<u8>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(server.status().address).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut raw = vec![];
        stream.read_to_end(&mut raw).await.unwrap();
        let mut headers = [httparse::EMPTY_HEADER; 32];
        let mut response = httparse::Response::new(&mut headers);
        let end = response.parse(&raw).unwrap().unwrap();
        (response.code.unwrap(), raw[end..].to_vec())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn hyperchain_construction_http_reads_bound_nonce_and_contracts_in_both_storage_modes() {
    use ae_tx::CanonicalTransaction;
    use ae_types::{Id, IdTag};
    let parent = Parent::start();
    for persist in [false, true] {
        let mut lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let mut value = lab.config.user_map().clone();
        value["chain"]["persist"] = json!(persist);
        value["http"] = json!({"internal":{"debug_endpoints":true}});
        lab.config = Configuration::from_value(value).unwrap();
        let p = prepare(&lab, Default::default());
        let contracts = p.hyperchain().unwrap().execution().profile.contracts;
        let network = p.configured().chain().settings().profile().clone();
        let db = p.configured().chain().database().clone();
        assert_eq!(db.is_persistent(), persist);
        let s = settings(&lab, &p, Arc::new(move |_| Ok(Clock::new())));
        let mut running = p.launch(s, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running
            .listen_http(http::Config {
                listen: ([127, 0, 0, 1], 0).into(),
                target: http::Target::Internal,
                groups: ["debug".into()].into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let pool = h
            .hyperchain()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .admission
            .current()
            .unwrap()
            .client;
        let keys = h
            .hyperchain()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .keys
            .unwrap()
            .current()
            .unwrap();
        let signing = keys.signing_public_key().unwrap().await.unwrap();
        for version in ["v2", "v3"] {
            let fixture = commitment_fixture::corpus();
            let expected = fixture["core"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| {
                    row["input"]["name_hex"] == hex::encode(b"name.chain")
                        && row["input"]["salt"] == "1"
                        && row["input"]["failure"] == "none"
                })
                .unwrap();
            let (code, raw) = get(
                &server,
                &format!("/{version}/debug/names/commitment-id?name=name.chain&salt=1"),
            )
            .await;
            assert_eq!(u64::from(code), expected["code"].as_u64().unwrap());
            assert_eq!(
                serde_json::from_slice::<Value>(&raw).unwrap(),
                expected["body"]
            );
            let (code, raw) = get(&server, &format!("/{version}/debug/accounts/node")).await;
            assert_eq!(code, 200);
            assert_eq!(
                serde_json::from_slice::<Value>(&raw).unwrap(),
                json!({"pub_key":api::encode(ApiType::AccountPubkey,signing.as_ref())})
            );
            let (code, raw) = get(&server, &format!("/{version}/debug/crash")).await;
            assert_eq!(code, 500);
            assert_eq!(
                serde_json::from_slice::<Value>(&raw).unwrap(),
                json!({"reason":"Internal server error"})
            );
        }
        let submitted = pool.info().submitted;
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        let mut expected =
            ae_tx::Spend::new(signer(41).public_key(), Id::new(IdTag::Account, key(80))).unwrap();
        expected.set_nonce(1.into());
        expected.set_amount(1.into());
        expected.set_fee(0.into());
        for v3 in [false, true] {
            let prefix = if v3 { "v3" } else { "v2" };
            let body = json!({"sender_id":api::encode(ApiType::AccountPubkey,signer(41).public_key().as_ref()),"recipient_id":api::encode(ApiType::AccountPubkey,&key(80)),"amount":1,"fee":0,"payload":api::encode(ApiType::Bytearray,&[])});
            let actual = construction_post(
                &server,
                &format!("/{prefix}/debug/transactions/spend"),
                &body,
            )
            .await;
            assert_eq!(
                actual,
                (
                    200,
                    json!({"tx":api::encode(ApiType::Transaction,&expected.encode())})
                )
            );
            let mut inner = body.clone();
            inner["type"] = json!("SpendTx");
            inner["version"] = json!(1);
            inner["nonce"] = json!(1);
            let mut payload = network.signing_prefix(true);
            payload.extend(expected.encode());
            let signature = signer(41).sign(&payload);
            let mut sponsored = json!({"payer_id":api::encode(ApiType::AccountPubkey,signer(41).public_key().as_ref()),"nonce":1,"fee":0,"tx":{"tx":inner,"signatures":[api::encode(ApiType::Signature,signature.as_ref())]}});
            let result = construction_post(
                &server,
                &format!("/{prefix}/debug/transactions/paying-for"),
                &sponsored,
            )
            .await;
            assert_eq!(result.0, 200, "{result:?}");
            let tx = ae_tx::Transaction::decode(
                &api::decode_as(ApiType::Transaction, result.1["tx"].as_str().unwrap()).unwrap(),
            )
            .unwrap();
            assert_eq!(tx.view().kind(), ae_tx::TransactionKind::PayingFor);
            assert_eq!(tx.view().inner().unwrap().encode(), expected.encode());
            sponsored["tx"]["signatures"] = json!([]);
            assert_eq!(
                construction_post(
                    &server,
                    &format!("/{prefix}/debug/transactions/paying-for"),
                    &sponsored
                )
                .await,
                (400, json!({"reason":"Inner tx: invalid authentication"}))
            );
            let body = json!({"caller_id":api::encode(ApiType::AccountPubkey,signer(41).public_key().as_ref()),"contract_id":api::encode(ApiType::ContractPubkey,&contracts.staking),"abi_version":3,"amount":0,"fee":0,"gas":1,"gas_price":1,"call_data":api::encode(ApiType::ContractBytearray,&[]),"nonce":1});
            assert_eq!(
                construction_post(&server, &format!("/{prefix}/debug/contracts/call"), &body)
                    .await
                    .0,
                200
            );
        }
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        assert_eq!(pool.info().submitted, submitted + 2);
        assert_eq!(pool.account_query_usage(), (0, 0));
        h.importer().unwrap().stop();
        let body = json!({"owner_id":api::encode(ApiType::AccountPubkey,signer(41).public_key().as_ref()),"vm_version":7,"abi_version":3,"amount":0,"deposit":0,"fee":0,"gas":1,"gas_price":1,"code":api::encode(ApiType::ContractBytearray,&[]),"call_data":api::encode(ApiType::ContractBytearray,&[]),"nonce":1});
        assert_eq!(
            construction_post(&server, "/v3/debug/contracts/create", &body).await,
            (503, json!({"reason":"Not yet started"}))
        );
        let exit = tokio::time::timeout(Duration::from_secs(20), running.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(exit.status().joined);
        assert!(server.status().joined);
    }
}
async fn construction_post(server: &http::Handle, path: &str, body: &Value) -> (u16, Value) {
    tokio::time::timeout(Duration::from_secs(5),async {
        let mut stream=TcpStream::connect(server.status().address).await.unwrap();
        let body=body.to_string();
        stream.write_all(format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        let mut raw=vec![];stream.read_to_end(&mut raw).await.unwrap();
        let mut headers=[httparse::EMPTY_HEADER;32];let mut response=httparse::Response::new(&mut headers);
        let end=response.parse(&raw).unwrap().unwrap();
        (response.code.unwrap(),serde_json::from_slice(&raw[end..]).unwrap())
    }).await.unwrap()
}
#[tokio::test]
async fn hyperchain_http_reads_bound_contracts_and_epoch_without_mutations_and_retires_sources() {
    let parent = Parent::start();
    for persist in [false, true] {
        let mut lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let mut value = lab.config.user_map().clone();
        value["chain"]["persist"] = json!(persist);
        value["chain"]["consensus"]["0"]["config"]["parent_chain"]["consensus"] =
            json!({"network_id":"ae_parent_http"});
        lab.config = Configuration::from_value(value).unwrap();
        let p = prepare(&lab, Default::default());
        let contracts = p.hyperchain().unwrap().execution().profile.contracts;
        let db = p.configured().chain().database().clone();
        assert_eq!(db.is_persistent(), persist);
        let clock = Clock::new();
        let tick = clock.clone();
        let s = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
        let mut running = p.launch(s, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let source = h.hyperchain().unwrap().parent_utilities().unwrap();
        let importer = h.importer().unwrap();
        let server = running
            .listen_http(http::Config {
                listen: ([127, 0, 0, 1], 0).into(),
                groups: ["hyperchain".into()].into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let expected = json!({"staking":api::encode(ApiType::ContractPubkey,&contracts.staking),"election":api::encode(ApiType::ContractPubkey,&contracts.election),"rewards":api::encode(ApiType::ContractPubkey,&contracts.rewards)});
        for path in [
            "/v3/hyperchain/contracts",
            "/v3/hyperchain/contracts?int-as-string=true",
        ] {
            let (code, body) = get(&server, path).await;
            assert_eq!(code, 200);
            assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), expected);
        }
        let initial = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        let (code, body) = get(&server, "/v3/hyperchain/pin-tx").await;
        assert_eq!(
            (code, serde_json::from_slice::<Value>(&body).unwrap()),
            (404, json!({"reason":"No pin data available"}))
        );
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            initial
        );
        // Pinning must not compute a leader schedule itself. Warm the cache
        // through the actual producer and then join its stop before read checks.
        h.set_producing(true).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (code, body) = get(&server, "/v3/hyperchain/pin-tx").await;
                if code == 200 {
                    break;
                }
                assert_eq!(
                    (code, serde_json::from_slice::<Value>(&body).unwrap()),
                    (404, json!({"reason":"No pin data available"}))
                );
                tick.tick(&h.hyperchain().unwrap());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        h.set_producing(false).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(h.status().failure.is_none());
                let status = h.hyperchain().unwrap().status().producer.unwrap();
                if !status.producing && !status.stopping {
                    break;
                }
                while h.try_output().is_some() {}
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let (code, body) = get(&server, "/v3/hyperchain/pin-tx").await;
        assert_eq!(code, 200);
        let pin: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(pin["epoch"], 0);
        assert_eq!(pin["height"], 0);
        assert_eq!(pin["parent_type"], "aeternity");
        assert_eq!(pin["parent_network_id"], "ae_parent_http");
        assert_eq!(
            pin["block_hash"],
            api::encode(
                ApiType::KeyBlockHash,
                db.view().unwrap().identity().genesis.as_ref()
            )
        );
        let decoded = ae_hyperchain::pin::decode_parent(
            pin["parent_payload"].as_str().unwrap().as_bytes(),
            65536,
        )
        .unwrap();
        assert_eq!(decoded.epoch, 0.into());
        assert_eq!(decoded.height, 0.into());
        assert_eq!(decoded.block_hash, db.view().unwrap().identity().genesis.0);
        assert!([12, 13, 14].into_iter().any(|n| pin["last_leader"]
            == api::encode(ApiType::AccountPubkey, signer(n).public_key().as_ref())));
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        // Native Hyperchain endpoints declare no query parameters, including
        // int-as-string, so all query text is ignored without conversion.
        for query in ["int-as-string=true", "int-as-string=invalid", "ignored=%GG"] {
            let (code, body) = get(&server, &format!("/v3/hyperchain/pin-tx?{query}")).await;
            assert_eq!(code, 200);
            assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), pin);
        }
        assert_eq!(
            get(&server, "/v2/hyperchain/contracts").await,
            (404, vec![])
        );
        let mut reservations = vec![];
        while let Ok(work) = importer.service_work(1) {
            reservations.push(work);
        }
        assert!(!reservations.is_empty());
        let (code, body) = get(&server, "/v3/hyperchain/contracts").await;
        assert_eq!(
            (code, serde_json::from_slice::<Value>(&body).unwrap()),
            (503, json!({"reason":"Temporary overload"}))
        );
        drop(reservations);
        assert_eq!(get(&server, "/v3/hyperchain/pin-tx").await.0, 200);
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        let exit = running.shutdown().await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert!(h.hyperchain().unwrap().parent_utilities().is_none());
        assert!(source.check().is_err());
        assert!(server.status().joined);
    }
}
