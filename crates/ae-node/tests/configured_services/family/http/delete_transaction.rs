use super::*;
use ae_node::http::Target;
use ae_tx::{CanonicalTransaction, SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{Id, IdTag};

fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["internal".into()].into(),
        ..config()
    }
}
fn spend(open: &configured::Open, nonce: u64) -> Arc<SignedTransaction<Transaction>> {
    let mut tx = Spend::new(payer().public_key(), Id::new(IdTag::Account, [43; 32])).unwrap();
    tx.set_nonce(nonce.into());
    tx.set_fee(100_000_000_000_000u64.into());
    let mut raw = open.chain().settings().profile().signing_prefix(false);
    raw.extend(tx.encode());
    Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Spend(tx)),
        vec![payer().sign(&raw)],
    ))
}
fn path(hash: ae_types::Hash256) -> String {
    format!(
        "/v3/node/operator/mempool/hash/{}",
        api::encode(ApiType::TxHash, hash.as_ref())
    )
}
pub(super) async fn delete(
    address: SocketAddr,
    path: &str,
) -> (u16, std::collections::BTreeMap<String, String>, Value) {
    let r=request(address,&format!("DELETE {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: https://client.example\r\n\r\n")).await;
    (r.0, r.1, serde_json::from_slice(&r.2).unwrap())
}

#[tokio::test]
async fn deletion_http_removes_both_tables_preserves_records_and_uses_replacement_in_both_stores() {
    for persist in [false, true] {
        let lab = Lab::new();
        let p = super::internal::prepared(&lab, persist, false);
        let target = spend(p.configured(), 1);
        let other = spend(p.configured(), 2);
        let db = p.configured().chain().database().clone();
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        info::mine(&h, 1, Kind::Key).await;
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        pool.push(target.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        pool.push(other.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        pool.candidate(6_000_000, Default::default(), Default::default())
            .unwrap()
            .await
            .unwrap();
        pool.force_push(target.clone()).unwrap().await.unwrap();
        assert_eq!(pool.info().pool.visited, 2);
        let servers = running
            .listen_http_group(
                vec![
                    internal(),
                    Config {
                        groups: ["external".into()].into(),
                        ..config()
                    },
                ],
                None,
            )
            .await
            .unwrap();
        let server = &servers[0];
        let address = server.status().address;
        let path = path(target.hash());
        let submitted = pool.info().submitted;
        let revision = db.pool_view().unwrap().revision();
        for method in ["GET", "HEAD", "POST"] {
            let r = request(
                address,
                &format!(
                    "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                ),
            )
            .await;
            assert_eq!(r.0, 405);
            assert_eq!(r.1["allow"], "DELETE");
            assert!(r.2.is_empty());
        }
        for bad in ["bad", "th_bad", "ak_bad", "%FF", &"1".repeat(129)] {
            let r = delete(address, &format!("/v3/node/operator/mempool/hash/{bad}")).await;
            assert_eq!((r.0, r.2), (400, json!({"reason":"Invalid hash: hash"})));
        }
        assert_eq!(pool.info().submitted, submitted);
        assert_eq!(db.pool_view().unwrap().revision(), revision);
        let r = delete(
            address,
            &format!("{path}?int-as-string=invalid&ignored=%zz"),
        )
        .await;
        assert_eq!((r.0, r.2), (200, json!({"status":"deleted"})));
        assert_eq!(r.1["x-ae-height"], "1");
        assert_eq!(r.1["access-control-allow-origin"], "https://client.example");
        assert_eq!(pool.info().submitted, submitted + 1);
        assert_eq!(
            pool.pending(Default::default())
                .unwrap()
                .await
                .unwrap()
                .value,
            vec![other.clone()]
        );
        assert_eq!(
            db.pool_view().unwrap().location(target.hash()).unwrap(),
            ae_mempool::pool::Location::Deleted
        );
        assert_eq!(
            db.pool_view().unwrap().transaction(target.hash()).unwrap(),
            Some(target.as_ref().clone())
        );
        let r = delete(address, &path).await;
        assert_eq!((r.0, r.2), (404, json!({"reason":"not_found"})));
        let command = h.commands().unwrap().number;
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
            while !h.status().ready || h.commands().is_none_or(|c| c.number <= command) {
                h.changed().await.unwrap();
            }
        })
        .await;
        assert!(pool.delete(target.hash()).is_err());
        let current = workers.bindings().admission.current().unwrap().client;
        current.force_push(target.clone()).unwrap().await.unwrap();
        let r = delete(address, &path).await;
        assert_eq!((r.0, r.2), (200, json!({"status":"deleted"})));
        current.force_push(target.clone()).unwrap().await.unwrap();
        info::mine(&h, 1, Kind::Micro).await;
        assert!(matches!(
            db.pool_view().unwrap().location(target.hash()).unwrap(),
            ae_mempool::pool::Location::Block(_)
        ));
        let revision = db.pool_view().unwrap().revision();
        let r = delete(address, &path).await;
        assert_eq!((r.0, r.2), (404, json!({"reason":"included"})));
        assert_eq!(db.pool_view().unwrap().revision(), revision);
        for missing in [
            path.replace("/v3/", "/v2/"),
            "/v3/node/operator/mempool/hash".into(),
        ] {
            let r = request(
                address,
                &format!(
                    "DELETE {missing} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                ),
            )
            .await;
            assert_eq!(r.0, 404);
        }
        let external = &servers[1];
        let r = request(
            external.status().address,
            &format!("DELETE {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert_eq!(r.0, 404);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(server.status().joined);
    }
}

#[tokio::test]
async fn deletion_http_backpressure_prevents_submission_then_recovers_without_commands() {
    let lab = Lab::new();
    let p = super::internal::prepared_family(&lab, false, true, "pow_cuckoo");
    let target = spend(p.configured(), 1);
    let db = p.configured().chain().database().clone();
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
    pool.force_push(target.clone()).unwrap().await.unwrap();
    let mut cfg = internal();
    cfg.submissions.requests = 1;
    let server = running.listen_http(cfg).await.unwrap();
    let address = server.status().address;
    let mut held = TcpStream::connect(address).await.unwrap();
    held.write_all(b"POST /v3/debug/contracts/create HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 200\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    let mut interim = [0; 25];
    within(held.read_exact(&mut interim)).await.unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    let submitted = pool.info().submitted;
    let revision = db.pool_view().unwrap().revision();
    let p = path(target.hash());
    let r = delete(address, &p).await;
    assert_eq!((r.0, r.2), (503, json!({"reason":"Temporary overload"})));
    assert_eq!(r.1["retry-after"], "3");
    assert_eq!(pool.info().submitted, submitted);
    assert_eq!(db.pool_view().unwrap().revision(), revision);
    drop(held);
    within(async {
        loop {
            let r = delete(address, &p).await;
            if r.0 == 200 {
                assert_eq!(r.2, json!({"status":"deleted"}));
                break;
            }
            assert_eq!(r.0, 503);
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(pool.info().submitted, submitted + 1);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}
