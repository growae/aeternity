use super::*;
use ae_node::http::{DryRunConfig, Target};
use ae_tx::{CanonicalTransaction, SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{Id, IdTag};
fn worker() -> DryRunConfig {
    DryRunConfig::new(
        env!("CARGO_BIN_EXE_ae-dry-run-worker").into(),
        std::env::temp_dir(),
    )
}
fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["internal".into()].into(),
        timeout: Duration::from_secs(5),
        ..config()
    }
}
fn spend(open: &configured::Open, nonce: u64) -> Arc<SignedTransaction<Transaction>> {
    let mut tx = Spend::new(payer().public_key(), Id::new(IdTag::Account, [43; 32])).unwrap();
    tx.set_nonce(nonce.into());
    tx.set_amount(7u64.into());
    tx.set_fee(100_000_000_000_000u64.into());
    let mut raw = open.chain().settings().profile().signing_prefix(false);
    raw.extend(tx.encode());
    Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Spend(tx)),
        vec![payer().sign(&raw)],
    ))
}
fn path(hash: ae_types::Hash256, v3: bool) -> String {
    format!(
        "/{}/debug/check-tx/pool/{}",
        if v3 { "v3" } else { "v2" },
        api::encode(ApiType::TxHash, hash.as_ref())
    )
}
#[tokio::test]
async fn pool_check_http_reads_current_durable_membership_without_pool_or_chain_writes() {
    use ae_chain::repository::Read;
    for persist in [false, true] {
        let lab = Lab::new();
        let p = super::internal::prepared(&lab, persist, true);
        let tx = spend(p.configured(), 1);
        let high = spend(p.configured(), 2);
        let db = p.configured().chain().database().clone();
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        info::mine(&h, 1, Kind::Key).await;
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        pool.force_push(tx.clone()).unwrap().await.unwrap();
        pool.force_push(high.clone()).unwrap().await.unwrap();
        let server = running
            .listen_http_group(vec![internal()], Some(worker()))
            .await
            .unwrap()
            .remove(0);
        let address = server.status().address;
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        let submitted = pool.info().submitted;
        for v3 in [false, true] {
            assert_eq!(
                {
                    let r = get(address, &path(tx.hash(), v3)).await;
                    (r.0, r.2)
                },
                (200, json!({"status":"includable"}))
            );
            assert_eq!(
                {
                    let r = get(address, &path(high.hash(), v3)).await;
                    (r.0, r.2)
                },
                (200, json!({"status":"tx_nonce_too_high_for_account"}))
            );
            assert_eq!(
                {
                    let r = get(address, &path(ae_types::Hash256([99; 32]), v3)).await;
                    (r.0, r.2)
                },
                (404, json!({"reason":"tx_not_found"}))
            );
            let raw = format!(
                "GET /{}/debug/check-tx/pool/th_bad HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                if v3 { "v3" } else { "v2" }
            );
            let r = request(address, &raw).await;
            assert_eq!(r.0, 500);
            assert!(r.2.is_empty());
        }
        assert_eq!(pool.info().submitted, submitted);
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        pool.delete(high.hash()).unwrap().await.unwrap();
        assert_eq!(
            {
                let r = get(address, &path(high.hash(), true)).await;
                (r.0, r.2)
            },
            (404, json!({"reason":"tx_not_found"}))
        );
        let previous = h.commands().unwrap().number;
        workers
            .restart(
                ae_sync::runtime::workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        within(async {
            while !h.status().ready || h.commands().is_none_or(|c| c.number <= previous) {
                h.changed().await.unwrap();
            }
        })
        .await;
        assert_eq!(
            {
                let r = get(address, &path(tx.hash(), true)).await;
                (r.0, r.2)
            },
            (200, json!({"status":"includable"}))
        );
        info::mine(&h, 1, Kind::Micro).await;
        assert_eq!(
            {
                let r = get(address, &path(tx.hash(), true)).await;
                (r.0, r.2)
            },
            (200, json!({"status":"included"}))
        );
        assert!(within(running.shutdown()).await.unwrap().status().joined);
    }
}
#[tokio::test]
async fn pool_check_http_shares_dry_run_capacity_and_works_without_commands() {
    let lab = Lab::new();
    let p = super::internal::prepared_family(&lab, false, true, "pow_cuckoo");
    let tx = spend(p.configured(), 1);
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
    let mut cfg = worker();
    cfg.admission.requests = 1;
    cfg.admission.threads = 1;
    let server = running
        .listen_http_group(vec![internal()], Some(cfg))
        .await
        .unwrap()
        .remove(0);
    let address = server.status().address;
    let mut held = TcpStream::connect(address).await.unwrap();
    held.write_all(b"POST /v3/debug/transactions/dry-run HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 200\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    let mut interim = [0; 25];
    within(held.read_exact(&mut interim)).await.unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    let submitted = pool.info().submitted;
    let path = path(tx.hash(), true);
    let r = get(address, &path).await;
    assert_eq!(r.0, 503);
    assert_eq!(pool.info().submitted, submitted);
    drop(held);
    within(async {
        loop {
            let r = get(address, &path).await;
            if r.0 == 200 {
                assert_eq!(r.2, json!({"status":"includable"}));
                break;
            }
            assert_eq!(r.0, 503);
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}
