use super::*;
use ae_node::http;
use ae_tx::{SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{AccountPublicKey, Id, IdTag};

#[tokio::test]
async fn pending_transactions_http_uses_hyperchain_pool_without_chain_writes_in_both_stores() {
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
        let settings = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
        let mut running = p.launch(settings, || Ok(Default::default())).unwrap();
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
                groups: ["debug".into()].into(),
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
        let before = db.pool_view().unwrap().revision();
        for version in ["v2", "v3"] {
            let (code, raw) = super::http_hyperchain::get(
                &server,
                &format!("/{version}/debug/transactions/pending"),
            )
            .await;
            assert_eq!(code, 200);
            let body: Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(body["transactions"].as_array().unwrap().len(), 1);
            assert_eq!(
                body["transactions"][0]["hash"],
                ae_codec::api::encode(ae_codec::api::ApiType::TxHash, tx.hash().as_ref())
            );
        }
        assert_eq!(db.pool_view().unwrap().revision(), before);
        assert!(
            tokio::time::timeout(Duration::from_secs(20), running.shutdown())
                .await
                .unwrap()
                .unwrap()
                .status()
                .joined
        );
        assert!(server.status().joined);
        assert!(pool.pending(Default::default()).is_err());
    }
}
