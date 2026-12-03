use super::*;

fn rejected(text: &str) -> Response {
    Response {
        success: false,
        text: format!("{text}\n"),
    }
}
fn encoded(tx: &ae_mempool::pool::Signed) -> String {
    api::encode(ApiType::Transaction, &tx.encode())
}

#[tokio::test]
async fn admin_mutations_preserve_native_reentry_force_and_confirmed_transaction_semantics() {
    for kind in ["on_demand", "pow_cuckoo"] {
        let lab = Lab::new();
        let p = prepare(lab.services(kind, json!({"dev_mode":true}), Default::default()));
        let db = p.configured().chain().database().clone();
        let tx = transfer(p.configured());
        let next = transfer_with_nonce(p.configured(), 2);
        let bad = ae_tx::SignedTransaction::new(
            tx.transaction().clone(),
            vec![ae_types::Signature([0; 64])],
        );
        let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
        let text = encoded(&tx);
        let bad_text = encoded(&bad);
        let bad_hash = api::encode(ApiType::TxHash, bad.hash().as_ref());
        let settings = if kind == "on_demand" {
            commands(&lab)
        } else {
            cuckoo(&lab)
        };
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let directory = socket::Directory::new();
        let path = directory.path();
        let server = Listener::bind(&path).unwrap().start(h.clone());
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let pushed = ok("The transaction is being put in the pool.\n");
        let deleted = ok("Tx deleted from the pool.\n");
        let known = rejected("Transaction push failed: already_known");
        let missing = rejected("Transaction not present in the tx-pool");
        let submitted = pool.info().submitted;
        assert_eq!(
            read(&path, &["push", &text, "-t", "0"]).await,
            rejected("Admin request timed out before submission")
        );
        assert_eq!(pool.info().submitted, submitted);
        assert_eq!(
            read(&path, &["push", "tx_invalid", "-t", "0"]).await,
            rejected("Decode error, the transaction is invalid")
        );
        assert_eq!(pool.info().submitted, submitted);
        assert_eq!(read(&path, &["push", &text]).await, pushed);
        assert_eq!(pool.info().submitted, submitted + 1);
        assert_eq!(read(&path, &["push", &text]).await, known);
        assert_eq!(read(&path, &["size"]).await, ok("1"));
        assert_eq!(read(&path, &["delete", &hash]).await, deleted);
        assert_eq!(read(&path, &["delete", &hash]).await, missing);
        assert_eq!(
            read(&path, &["push", &text, "--force", "false"]).await,
            known
        );
        assert_eq!(read(&path, &["size"]).await, ok("0"));
        assert_eq!(read(&path, &["push", "-f", &text]).await, pushed);
        let inspection = read(&path, &["inspect", &hash]).await;
        assert_eq!(read(&path, &["push", &text, "--force=true"]).await, pushed);
        assert_eq!(read(&path, &["inspect", &hash]).await, inspection);
        let before = pool.info().submitted;
        let concurrent = ["push", text.as_str()];
        let (a, b, c, d) = tokio::join!(
            read(&path, &concurrent),
            read(&path, &concurrent),
            read(&path, &concurrent),
            read(&path, &concurrent)
        );
        for response in [a, b, c, d] {
            assert_eq!(response, known);
        }
        assert_eq!(pool.info().submitted, before + 4);
        let generation = h.commands().map(|c| c.number);
        let production = h.pow().unwrap().status().production_starts;
        workers
            .restart(
                ae_sync::runtime::workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        after_admission_restart(&mut h, production).await;
        let old_count = pool.info().submitted;
        assert!(pool.delete(tx.hash()).is_err());
        assert_eq!(read(&path, &["delete", &hash]).await, deleted);
        assert_eq!(pool.info().submitted, old_count);
        assert_eq!(
            read(&path, &["push", &bad_text]).await,
            rejected("Transaction push failed: signature_check_failed")
        );
        assert_eq!(read(&path, &["push", &bad_text, "--force"]).await, pushed);
        assert_eq!(
            db.pool_view().unwrap().location(bad.hash()).unwrap(),
            ae_mempool::pool::Location::Pool
        );
        assert_eq!(read(&path, &["push", &text, "--force"]).await, pushed);
        if kind == "on_demand" {
            tokio::time::timeout(Duration::from_secs(20), async {
                while !h.status().ready || h.commands().is_none_or(|c| Some(c.number) <= generation)
                {
                    assert!(h.status().running && h.status().failure.is_none());
                    h.changed().await.unwrap();
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("{kind}: replacement producer unavailable: {:?}", h.status())
            });
            let mined = h
                .commands()
                .unwrap()
                .client
                .submit(Command::Blocks {
                    count: 2,
                    kind: Kind::Any,
                })
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                mined.result.as_ref().unwrap().command.result.is_ok(),
                "{:?}",
                mined.result
            );
            assert!(matches!(
                db.pool_view().unwrap().location(tx.hash()).unwrap(),
                ae_mempool::pool::Location::Block(_)
            ));
            assert!(!matches!(
                db.pool_view().unwrap().location(bad.hash()).unwrap(),
                ae_mempool::pool::Location::Block(_)
            ));
            assert_eq!(
                read(&path, &["push", &text]).await,
                rejected("Transaction push failed: already_accepted")
            );
            assert_eq!(
                read(&path, &["delete", &hash]).await,
                rejected("Transaction already accepted")
            );
        } else {
            assert_eq!(read(&path, &["delete", &bad_hash]).await, deleted);
        }
        // Confirm admission before disconnecting without reading the reply.
        // Closing before authentication can make Darwin's peer PID lookup fail;
        // buffered bytes alone do not prove the server accepted any work.
        let current = workers.bindings().admission.current().unwrap().client;
        let submitted = current.info().submitted;
        let mut raw = UnixStream::connect(&path).await.unwrap();
        let frame = serde_json::to_vec(&["tx_pool", "push", &encoded(&next)]).unwrap();
        raw.write_u32(frame.len() as u32).await.unwrap();
        raw.write_all(&frame).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while current.info().submitted == submitted {
                assert!(h.status().running && h.status().failure.is_none());
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{kind}: no accepted submission: {:?}", current.info()));
        drop(raw);
        tokio::time::timeout(Duration::from_secs(20), async {
            while db.pool_view().unwrap().location(next.hash()).unwrap()
                != ae_mempool::pool::Location::Pool
            {
                assert!(h.status().running && h.status().failure.is_none());
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{kind}: disconnected submission not present: location {:?}, runtime {:?}, admission {:?}",
                db.pool_view().unwrap().location(next.hash()),
                h.status(),
                workers.bindings().admission.current().unwrap().client.info(),
            )
        });
        assert_eq!(current.info().submitted, submitted + 1);
        assert_eq!(
            current
                .peek(10, None, None)
                .unwrap()
                .await
                .unwrap()
                .iter()
                .filter(|t| t.hash() == next.hash())
                .count(),
            1
        );
        server.stop_accepting();
        let exit = within(running.shutdown()).await.unwrap();
        within(server.join()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert_eq!(
            db.pool_view().unwrap().location(next.hash()).unwrap(),
            ae_mempool::pool::Location::Pool
        );
    }
}
