use super::*;
use ae_node::http;
use ae_tx::{SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{AccountPublicKey, Id, IdTag};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

async fn check(server: &http::Handle, path: &str) -> (u16, Value) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(server.status().address).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut bytes = vec![];
        stream.read_to_end(&mut bytes).await.unwrap();
        let mut fields = [httparse::EMPTY_HEADER; 64];
        let mut response = httparse::Response::new(&mut fields);
        let end = response.parse(&bytes).unwrap().unwrap();
        (
            response.code.unwrap(),
            serde_json::from_slice(&bytes[end..]).unwrap(),
        )
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn pool_check_http_uses_hyperchain_snapshot_and_preserves_shared_records_in_both_stores() {
    let parent = Parent::start();
    for persist in [false, true] {
        let mut lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let mut value = lab.config.user_map().clone();
        value["chain"]["persist"] = json!(persist);
        value["http"] = json!({"internal":{"debug_endpoints":true}});
        lab.config = Configuration::from_value(value).unwrap();
        let p = prepare(&lab, Default::default());
        let db = p.configured().chain().database().clone();
        let clock = Clock::new();
        let s = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
        let mut running = p.launch(s, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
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
        let server = running
            .listen_http_group(
                vec![http::Config {
                    listen: ([127, 0, 0, 1], 0).into(),
                    target: http::Target::Internal,
                    groups: ["internal".into()].into(),
                    ..Default::default()
                }],
                Some(http::DryRunConfig::new(
                    env!("CARGO_BIN_EXE_ae-dry-run-worker").into(),
                    std::env::temp_dir(),
                )),
            )
            .await
            .unwrap()
            .remove(0);
        let mut tx = Spend::new(
            AccountPublicKey([31; 32]),
            Id::new(IdTag::Account, [32; 32]),
        )
        .unwrap();
        tx.set_nonce(1.into());
        tx.set_fee(100_000_000_000_000u64.into());
        let tx = Arc::new(SignedTransaction::new(
            Transaction::new(TransactionLeaf::Spend(tx)),
            vec![],
        ));
        pool.force_push(tx.clone()).unwrap().await.unwrap();
        let path = format!(
            "/v3/debug/check-tx/pool/{}?int-as-string=true",
            api::encode(ApiType::TxHash, tx.hash().as_ref())
        );
        let before = db.pool_view().unwrap().revision();
        assert_eq!(
            check(&server, &path).await,
            (200, json!({"status":"account_not_found"}))
        );
        assert_eq!(db.pool_view().unwrap().revision(), before);
        assert!(
            db.pool_view()
                .unwrap()
                .transaction(tx.hash())
                .unwrap()
                .is_some()
        );
        assert_eq!(
            db.pool_view().unwrap().location(tx.hash()).unwrap(),
            ae_mempool::pool::Location::Pool
        );
        pool.delete(tx.hash()).unwrap().await.unwrap();
        let revision = db.pool_view().unwrap().revision();
        assert_eq!(
            check(&server, &path).await,
            (404, json!({"reason":"tx_not_found"}))
        );
        assert_eq!(db.pool_view().unwrap().revision(), revision);
        assert!(
            tokio::time::timeout(Duration::from_secs(20), running.shutdown())
                .await
                .unwrap()
                .unwrap()
                .status()
                .joined
        );
        assert!(server.status().joined);
        assert!(pool.delete(tx.hash()).is_err());
    }
}
