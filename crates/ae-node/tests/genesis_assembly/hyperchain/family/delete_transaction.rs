use super::*;
use ae_node::http;
use ae_tx::{SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{AccountPublicKey, Id, IdTag};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

async fn delete(server: &http::Handle, path: &str) -> (u16, Value) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(server.status().address).await.unwrap();
        stream
            .write_all(
                format!("DELETE {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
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
async fn deletion_http_uses_hyperchain_owner_and_keeps_shared_records_in_both_stores() {
    let parent = Parent::start();
    for persist in [false, true] {
        let mut lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let mut value = lab.config.user_map().clone();
        value["chain"]["persist"] = json!(persist);
        value["http"] = json!({"internal":{"debug_endpoints":false}});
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
            .listen_http(http::Config {
                listen: ([127, 0, 0, 1], 0).into(),
                target: http::Target::Internal,
                groups: ["node-operator".into()].into(),
                ..Default::default()
            })
            .await
            .unwrap();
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
            "/v3/node/operator/mempool/hash/{}?ignored=%zz&int-as-string=invalid",
            api::encode(ApiType::TxHash, tx.hash().as_ref())
        );
        assert_eq!(
            delete(&server, &path).await,
            (200, json!({"status":"deleted"}))
        );
        assert!(
            pool.pending(Default::default())
                .unwrap()
                .await
                .unwrap()
                .value
                .is_empty()
        );
        assert_eq!(
            db.pool_view().unwrap().location(tx.hash()).unwrap(),
            ae_mempool::pool::Location::Deleted
        );
        assert!(
            db.pool_view()
                .unwrap()
                .transaction(tx.hash())
                .unwrap()
                .is_some()
        );
        let revision = db.pool_view().unwrap().revision();
        assert_eq!(
            delete(&server, &path).await,
            (404, json!({"reason":"not_found"}))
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
