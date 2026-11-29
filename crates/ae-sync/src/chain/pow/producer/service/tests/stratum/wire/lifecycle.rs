use super::*;

#[tokio::test]
async fn malformed_wire_blocks_fail_before_the_blocked_producer_queue() {
    for phase in ["sign", "micro_insert"] {
        let (mut node, block) = fixture(false).await;
        let (gate, entered) = commit_gate(&mut node);
        let _open = OpenPreparation(gate.clone());
        if phase == "sign" {
            gate.open();
        }
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = start(&node, false, &ticks);
        let client = worker.client();
        let capacity = node.importer.available();
        let mut wire = Wire::new(&node).await;
        let mut release = pause_signer(&node, phase);
        node.push(1);
        until(|| {
            client.status().signatures == 1
                && client.status().pending
                && (phase == "sign" || entered.load(Ordering::SeqCst) == 1)
        });
        let before = client.status().request_revision;
        wire.send(&message(
            Kind::KeyBlock,
            BTreeMap::from([("key_block".into(), Value::Binary(vec![0]))]),
        ))
        .await;
        wire.wait(|s| s.blocks.counts.ignored == 1).await;
        let Block::Micro(mut invalid) = block else {
            panic!()
        };
        invalid.transactions.clear();
        wire.block(&Block::Micro(invalid), false).await;
        let status = wire.wait(|s| s.blocks.counts.ignored == 2).await;
        assert!(matches!(
            status.blocks.last.unwrap().result,
            Ok(blocks::Outcome::Ignored(blocks::Ignored::Invalid(_)))
        ));
        assert_eq!(client.status().request_revision, before);
        assert_eq!(node.db.view().unwrap().status().revision, 2);
        assert!(!wire.remote.is_closed());
        eventually(|| node.importer.available() == capacity).await;
        release.open();
        gate.open();
        micro(&client);
        wire.stop(&node, capacity).await;
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}

#[tokio::test]
async fn peer_close_cancels_queued_light_intake_and_retains_reconstruction_leases_until_settled() {
    for concurrent in [false, true] {
        for phase in ["sign", "micro_insert"] {
            let mut config = chain::Config::default();
            if concurrent {
                config.bytes = 256 << 20;
            }
            let (mut node, block) = fixture_with_config(false, config).await;
            let hash = block.hash().unwrap();
            let (gate, entered) = commit_gate(&mut node);
            let _open = OpenPreparation(gate.clone());
            if phase == "sign" {
                gate.open();
            }
            let ticks = Arc::new(AtomicU64::new(0));
            let worker = start(&node, false, &ticks);
            let client = worker.client();
            let capacity = node.importer.available();
            let mut wire = Wire::new(&node).await;
            let mut release = pause_signer(&node, phase);
            node.push(1);
            until(|| {
                client.status().signatures == 1
                    && client.status().pending
                    && (phase == "sign" || entered.load(Ordering::SeqCst) == 1)
            });
            let before = client.status().request_revision;
            wire.send(&announcement(&block, true)).await;
            let request = wire.incoming(Kind::GetBlockTransactions).await;
            assert_eq!(
                request.message().fields()["hash"],
                Value::Binary(hash.0.to_vec())
            );
            wire.send(&announcement(&block, true)).await;
            let status = wire
                .wait(|s| {
                    if concurrent {
                        s.blocks.counts.ignored == 1
                    } else {
                        s.blocks.counts.refused == 1
                    }
                })
                .await;
            if concurrent {
                assert!(matches!(
                    status.blocks.last.as_ref().unwrap().result,
                    Ok(blocks::Outcome::Ignored(blocks::Ignored::Duplicate))
                ));
            } else {
                assert!(
                    matches!(&status.blocks.last.as_ref().unwrap().result, Err(sync::Error::Import(chain::Failure { error: chain::Error::Busy, progress: Some(report) })) if report.accepted.is_empty())
                );
            }
            wire.send(&transactions(&block)).await;
            eventually(|| client.status().request_revision > before).await;
            // The duplicate lease outlives reconstruction and follows the
            // original incoming block while its write waits behind production.
            wire.send(&announcement(&block, true)).await;
            let status = wire
                .wait(|s| {
                    if concurrent {
                        s.blocks.counts.ignored == 2
                    } else {
                        s.blocks.counts.refused == 2
                    }
                })
                .await;
            if concurrent {
                assert!(matches!(
                    status.blocks.last.as_ref().unwrap().result,
                    Ok(blocks::Outcome::Ignored(blocks::Ignored::Duplicate))
                ));
            } else {
                assert!(
                    matches!(&status.blocks.last.as_ref().unwrap().result, Err(sync::Error::Import(chain::Failure { error: chain::Error::Busy, progress: Some(report) })) if report.accepted.is_empty())
                );
            }
            assert_eq!(status.blocks.active, 1);
            assert!(status.blocks.available_bytes < wire.block_bytes);
            wire.remote.shutdown();
            let status = wire
                .wait(|s| s.blocks.counts.failed == 1 && s.blocks.active == 0)
                .await;
            assert_eq!(status.blocks.last.unwrap().result, Err(sync::Error::Stale));
            assert!(status.blocks.available_bytes < wire.block_bytes);
            assert_eq!(node.importer.available().0 + 1, capacity.0);
            release.open();
            gate.open();
            micro(&client);
            eventually(|| {
                client.status().controls_pending == 0 && node.importer.available() == capacity
            })
            .await;
            assert!(node.db.view().unwrap().record(hash).unwrap().is_none());
            wire.stop(&node, capacity).await;
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none());
        }
    }
}

#[tokio::test]
async fn producer_replacement_closes_old_wire_intake_before_accepting_a_fresh_announcement() {
    let (node, block) = fixture(true).await;
    let ticks = Arc::new(AtomicU64::new(0));
    let worker = start(&node, false, &ticks);
    let client = worker.client();
    let capacity = node.importer.available();
    let mut wire = Wire::new(&node).await;
    let mut release = pause_signer(&node, "sign");
    node.push(1);
    until(|| client.status().signatures == 1 && client.status().pending);
    let before = client.status().request_revision;
    wire.block(&block, false).await;
    eventually(|| client.status().request_revision > before).await;
    let mut report = worker.shutdown().unwrap();
    assert!(!report.is_settled());
    let status = wire.wait(|s| s.blocks.counts.failed == 1).await;
    let Err(sync::Error::Import(failure)) = status.blocks.last.unwrap().result else {
        panic!()
    };
    assert_eq!(failure.error, chain::Error::Closed);
    assert_eq!(failure.progress, Some(chain::Report::default()));
    assert_eq!(node.db.view().unwrap().status().revision, 2);
    eventually(|| node.importer.available() == capacity).await;
    assert!(matches!(
        producer::Worker::spawn(
            &node.importer,
            node.generator(),
            node.keys(),
            producer::Config {
                external_key_work: true,
                ..node.config()
            },
            producer::SystemClock
        ),
        Err(producer::Error::Ownership(_))
    ));
    release.open();
    until(|| report.poll());
    drop(report);
    let replacement = start(&node, false, &ticks);
    wire.block(&block, false).await;
    let status = wire.wait(|s| s.blocks.counts.accepted == 1).await;
    let Ok(blocks::Outcome::Accepted(report)) = status.blocks.last.unwrap().result else {
        panic!()
    };
    assert_eq!(report.accepted[0].hash, block.hash().unwrap());
    assert!(matches!(
        report.accepted[0].outcome,
        chain::Outcome::Committed { .. }
    ));
    assert_eq!(
        node.db.view().unwrap().canonical_key(2).unwrap(),
        Some(block.hash().unwrap())
    );
    wire.stop(&node, capacity).await;
    let mut report = replacement.shutdown().unwrap();
    until(|| report.poll());
    assert!(report.status.failure.is_none());
}

#[tokio::test]
async fn downloaded_generations_interleave_controls_and_keep_committed_prefixes_on_late_failure() {
    for invalid_tail in [false, true] {
        for phase in ["sign", "micro_insert"] {
            let mut node = tokio::task::spawn_blocking(|| Node::with_cuckoo(true))
                .await
                .unwrap();
            let gate = Arc::new(PreparationGate(
                std::sync::Mutex::new(false),
                std::sync::Condvar::new(),
            ));
            let _open = OpenPreparation(gate.clone());
            let entered = Arc::new(AtomicU64::new(0));
            let wait = gate.clone();
            let count = entered.clone();
            Arc::get_mut(&mut node.importer.context)
                .unwrap()
                .commit_hook = Some(Arc::new(move |db, update| {
                if count.fetch_add(1, Ordering::SeqCst) > 0 {
                    generator::Clock::unix_millis(wait.as_ref());
                }
                db.commit(update)
            }));
            if phase == "sign" {
                gate.open();
            }
            let ticks = Arc::new(AtomicU64::new(0));
            let worker = start(&node, false, &ticks);
            let client = worker.client();
            node.push(1);
            let (first, _) = micro(&client);
            until(|| client.status().top == first);
            let (node, block) = tokio::task::spawn_blocking(move || {
                let block = external_micro(&node, 2);
                (node, block)
            })
            .await
            .unwrap();
            let previous = node.db.view().unwrap().require_block(first).unwrap();
            let key = node
                .db
                .view()
                .unwrap()
                .require_block(client.status().key)
                .unwrap();
            let mut micros = vec![previous, block.clone()];
            if invalid_tail {
                let Block::Micro(mut invalid) = block.clone() else {
                    panic!()
                };
                invalid.header.transactions_hash = [77; 32];
                micros.push(Block::Micro(invalid));
            }
            let capacity = node.importer.available();
            let mut wire = Wire::new(&node).await;
            let mut release = pause_signer(&node, phase);
            node.push(2);
            until(|| {
                client.status().signatures == 2
                    && client.status().pending
                    && (phase == "sign" || entered.load(Ordering::SeqCst) == 2)
            });
            let before = client.status().request_revision;
            wire.ping(&node, false).await;
            let request = wire.incoming(Kind::GetGeneration).await;
            assert_eq!(
                request.message().fields()["hash"],
                Value::Binary(key.hash().unwrap().0.to_vec())
            );
            assert_eq!(request.message().fields()["forward"], Value::Boolean(true));
            let response = Message::response_ok(
                &message(
                    Kind::Generation,
                    BTreeMap::from([
                        ("key_block".into(), Value::Binary(key.encode().unwrap())),
                        (
                            "micro_blocks".into(),
                            Value::List(
                                micros
                                    .iter()
                                    .map(|b| Value::Binary(b.encode().unwrap()))
                                    .collect(),
                            ),
                        ),
                        ("forward".into(), Value::Boolean(true)),
                    ]),
                ),
                Default::default(),
            )
            .unwrap();
            wire.send(&response).await;
            eventually(|| client.status().request_revision > before).await;
            let stop = client.control(control::Command::Stop).unwrap();
            ticks_after(&client, &ticks);
            assert_eq!(node.db.view().unwrap().status().revision, 3);
            assert_eq!(node.importer.available().0 + 1, capacity.0);
            release.open();
            gate.open();
            let (_, earlier) = micro(&client);
            let status = wire
                .wait(|s| s.counts.finished + s.counts.failed == 1)
                .await;
            let completed = status.last.unwrap();
            assert_eq!(completed.progress.present, 1);
            assert_eq!(completed.progress.committed, 1);
            if invalid_tail {
                let Err(sync::Error::Import(failure)) = completed.result else {
                    panic!("{completed:?}")
                };
                assert!(matches!(failure.error, chain::Error::Validation { .. }));
                let progress = failure.progress.unwrap();
                assert_eq!(progress.accepted.len(), 2);
                assert_eq!(progress.accepted[0].hash, first);
                assert_eq!(progress.accepted[0].outcome, chain::Outcome::Present);
                assert_eq!(progress.accepted[1].hash, block.hash().unwrap());
            } else {
                assert_eq!(
                    completed.result,
                    Ok(sync::Finish::Forward {
                        requested: key.hash().unwrap()
                    })
                );
            }
            let observed = stop
                .try_result()
                .unwrap()
                .unwrap()
                .result
                .as_ref()
                .unwrap()
                .observed_revision;
            assert!(observed >= earlier);
            assert!(observed < node.db.view().unwrap().status().revision);
            assert_eq!(
                node.db
                    .view()
                    .unwrap()
                    .require_block(block.hash().unwrap())
                    .unwrap(),
                block
            );
            wire.stop(&node, capacity).await;
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none());
        }
    }
}
