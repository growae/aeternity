use super::*;
use ae_chain::repository::Read;
use ae_node::http;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

async fn get(server: &http::Handle, path: &str) -> (u16, Vec<u8>) {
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
