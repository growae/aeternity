use super::*;

#[test]
fn graceful_intake_close_drains_accepted_writes_without_waiting_for_unused_reservations() {
    let node = Node::with_cuckoo(true);
    let sealed = work(&node);
    let bytes = Block::Key(sealed.header().clone()).encode().unwrap();
    let unused = node.importer.jobs.reserve(1).unwrap();
    let ticks = Arc::new(AtomicU64::new(0));
    let worker = start(&node, false, &ticks);
    let client = worker.client();
    let (entered, release) = keys::pause(&node.keys());
    let mut release = ReleaseSigner(Some(release));
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    node.push(1);
    until(|| client.status().signatures == 1 && client.status().pending);
    let before = client.status().request_revision;
    let ticket = node
        .importer
        .import_synced_block(bytes.clone(), WALL)
        .unwrap();
    until(|| client.status().request_revision > before);
    node.importer.close_intake();
    assert!(matches!(
        node.importer.import_block(bytes, WALL),
        Err(chain::Error::Closed)
    ));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let drain = node.importer.drain_intake();
            tokio::pin!(drain);
            assert!(
                tokio::time::timeout(Duration::from_millis(10), &mut drain)
                    .await
                    .is_err()
            );
            release.open();
            tokio::time::timeout(Duration::from_secs(5), drain)
                .await
                .unwrap();
            let result = ticket.wait().await.unwrap();
            assert!(matches!(
                result.accepted[0].outcome,
                chain::Outcome::Committed { .. }
            ));
        });
    assert_eq!(
        node.db.view().unwrap().canonical_key(2).unwrap(),
        Some(sealed.hash())
    );
    drop(unused);
    let mut report = worker.shutdown().unwrap();
    until(|| report.poll());
}

fn packet(key: &Block, micros: &[Block], direction: chain::Direction) -> Vec<u8> {
    use ae_p2p::message::{Kind, Message, Value};
    Message::new(
        Kind::Generation,
        1,
        std::collections::BTreeMap::from([
            ("key_block".into(), Value::Binary(key.encode().unwrap())),
            (
                "micro_blocks".into(),
                Value::List(
                    micros
                        .iter()
                        .map(|block| Value::Binary(block.encode().unwrap()))
                        .collect(),
                ),
            ),
            (
                "forward".into(),
                Value::Boolean(direction == chain::Direction::Forward),
            ),
        ]),
        Default::default(),
    )
    .unwrap()
    .encode_packet(Default::default())
    .unwrap()
}

#[test]
fn synchronized_generation_orders_each_block_and_retains_the_acknowledged_prefix() {
    for invalid_tail in [false, true] {
        let mut node = Node::with_cuckoo(true);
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
            // Produce the first real microblock, then gate the second one.
            if count.fetch_add(1, Ordering::SeqCst) > 0 {
                generator::Clock::unix_millis(wait.as_ref());
            }
            db.commit(update)
        }));
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = start(&node, false, &ticks);
        let client = worker.client();
        node.push(1);
        let (first, _) = micro(&client);
        until(|| client.status().top == first);
        let previous = node.db.view().unwrap().require_block(first).unwrap();
        let sealed = work(&node);
        assert_eq!(sealed.header().common.previous_hash, first.0);
        let (packet, requested, direction) = if invalid_tail {
            let Block::Micro(mut invalid) = previous.clone() else {
                panic!()
            };
            invalid.header.transactions_hash = [77; 32];
            let key = node
                .db
                .view()
                .unwrap()
                .require_block(client.status().key)
                .unwrap();
            let requested = key.hash().unwrap();
            (
                packet(
                    &key,
                    &[previous, Block::Micro(invalid)],
                    chain::Direction::Forward,
                ),
                requested,
                chain::Direction::Forward,
            )
        } else {
            (
                packet(
                    &Block::Key(sealed.header().clone()),
                    &[previous],
                    chain::Direction::Backward,
                ),
                sealed.hash(),
                chain::Direction::Backward,
            )
        };
        node.push(2);
        until(|| entered.load(Ordering::SeqCst) == 2 && client.status().pending);
        let before = client.status().request_revision;
        let mut ticket = node
            .importer
            .import(packet, requested, direction, WALL)
            .unwrap();
        until(|| client.status().request_revision > before);
        let stop = client.control(control::Command::Stop).unwrap();
        gate.open();
        let (_, second_revision) = micro(&client);
        let mut result = None;
        until(|| {
            drop(outputs(&client));
            if result.is_none() {
                result = ticket.try_result();
            }
            result.is_some() && stop.try_result().unwrap().is_some()
        });
        let result = result.unwrap();
        let applied = stop.try_result().unwrap().unwrap();
        let observed = applied.result.as_ref().unwrap().observed_revision;
        assert!(observed >= second_revision);
        let report = if invalid_tail {
            let failure = result.unwrap_err();
            assert!(matches!(failure.error, chain::Error::Validation { .. }));
            let progress = failure.progress.unwrap();
            assert_eq!(progress.accepted.len(), 1);
            progress
        } else {
            let report = result.unwrap();
            assert_eq!(report.accepted.len(), 2);
            let chain::Outcome::Committed { revision } = report.accepted[1].outcome else {
                panic!()
            };
            assert!(
                observed < revision,
                "generation swallowed the control between its block calls"
            );
            assert_eq!(report.accepted[1].hash, sealed.hash());
            report
        };
        assert_eq!(report.accepted[0].hash, first);
        assert_eq!(report.accepted[0].outcome, chain::Outcome::Present);
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}

#[test]
fn importer_stop_and_cancellation_preserve_an_already_committed_intake_result() {
    let mut node = Node::with_cuckoo(true);
    let sealed = work(&node);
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
        let committed = db.commit(update)?;
        count.fetch_add(1, Ordering::SeqCst);
        generator::Clock::unix_millis(wait.as_ref());
        Ok(committed)
    }));
    let ticks = Arc::new(AtomicU64::new(0));
    let worker = start(&node, false, &ticks);
    let mut ticket = node
        .importer
        .import_block(Block::Key(sealed.header().clone()).encode().unwrap(), WALL)
        .unwrap();
    until(|| entered.load(Ordering::SeqCst) == 1);
    ticket.cancel();
    node.importer.stop();
    assert!(ticket.try_result().is_none());
    gate.open();
    let mut result = None;
    until(|| {
        result = ticket.try_result();
        result.is_some()
    });
    let report = result.unwrap().unwrap();
    assert!(matches!(
        report.accepted[0].outcome,
        chain::Outcome::Committed { .. }
    ));
    assert_eq!(report.accepted[0].hash, sealed.hash());
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    let mut report = worker.shutdown().unwrap();
    until(|| report.poll());
}

#[test]
fn uncertain_external_intake_keeps_its_error_and_orders_the_visible_durable_prefix() {
    for committed in [false, true] {
        let mut node = Node::with_cuckoo(true);
        let sealed = work(&node);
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
            count.fetch_add(1, Ordering::SeqCst);
            generator::Clock::unix_millis(wait.as_ref());
            if committed {
                db.commit(update)?;
            }
            Err(repo::Error::Backend(
                "controlled intake acknowledgement".into(),
            ))
        }));
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = start(&node, false, &ticks);
        let client = worker.client();
        let before = node.db.events().info().status.revision;
        let mut ticket = node
            .importer
            .import_synced_block(Block::Key(sealed.header().clone()).encode().unwrap(), WALL)
            .unwrap();
        until(|| entered.load(Ordering::SeqCst) == 1);
        let stop = client.control(control::Command::Stop).unwrap();
        let start = client
            .control(control::Command::Start(Default::default()))
            .unwrap();
        ticks_after(&client, &ticks);
        assert!(stop.try_result().unwrap().is_none());
        gate.open();
        let mut result = None;
        until(|| {
            drop(outputs(&client));
            if result.is_none() {
                result = ticket.try_result();
            }
            result.is_some() && start.try_result().unwrap().is_some()
        });
        assert!(matches!(
            result.unwrap().unwrap_err().error,
            chain::Error::CommitUncertain { .. }
        ));
        assert!(node.importer.recovery_required());
        let after = node.db.events().info().status.revision;
        assert_eq!(after > before, committed);
        for control in [&stop, &start] {
            assert!(
                control
                    .try_result()
                    .unwrap()
                    .unwrap()
                    .result
                    .as_ref()
                    .unwrap()
                    .observed_revision
                    >= after
            );
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}

#[test]
fn importer_stop_resolves_queued_intake_without_waiting_for_the_blocked_signer() {
    let node = Node::with_cuckoo(true);
    let sealed = work(&node);
    let ticks = Arc::new(AtomicU64::new(0));
    let worker = start(&node, false, &ticks);
    let client = worker.client();
    let (entered, release) = keys::pause(&node.keys());
    let mut release = ReleaseSigner(Some(release));
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    node.push(1);
    until(|| client.status().signatures == 1 && client.status().pending);
    let before = client.status().request_revision;
    let mut ticket = node
        .importer
        .import_block(Block::Key(sealed.header().clone()).encode().unwrap(), WALL)
        .unwrap();
    until(|| client.status().request_revision > before);
    node.importer.stop();
    let mut result = None;
    until(|| {
        result = ticket.try_result();
        result.is_some()
    });
    let failure = result.unwrap().unwrap_err();
    assert_eq!(failure.error, chain::Error::Closed);
    assert_eq!(failure.progress, Some(chain::Report::default()));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), node.importer.join())
                .await
                .unwrap();
        });
    assert!(node.db.view().unwrap().canonical_key(2).unwrap().is_none());
    release.open();
    let mut report = worker.shutdown().unwrap();
    until(|| report.poll());
}

#[test]
fn cancelled_queued_intake_cannot_insert_after_the_earlier_micro_finishes() {
    let node = Node::with_cuckoo(true);
    let sealed = work(&node);
    let ticks = Arc::new(AtomicU64::new(0));
    let worker = start(&node, false, &ticks);
    let client = worker.client();
    let (entered, release) = keys::pause(&node.keys());
    let mut release = ReleaseSigner(Some(release));
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    node.push(1);
    until(|| client.status().signatures == 1 && client.status().pending);
    let before = client.status().request_revision;
    let mut ticket = node
        .importer
        .import_block(Block::Key(sealed.header().clone()).encode().unwrap(), WALL)
        .unwrap();
    until(|| client.status().request_revision > before);
    ticket.cancel();
    let stop = client.control(control::Command::Stop).unwrap();
    release.open();
    micro(&client);
    let mut result = None;
    until(|| {
        drop(outputs(&client));
        if result.is_none() {
            result = ticket.try_result();
        }
        result.is_some() && stop.try_result().unwrap().is_some()
    });
    let failure = result.unwrap().unwrap_err();
    assert_eq!(failure.error, chain::Error::Cancelled);
    assert_eq!(failure.progress, Some(chain::Report::default()));
    assert!(node.db.view().unwrap().canonical_key(2).unwrap().is_none());
    let mut report = worker.shutdown().unwrap();
    until(|| report.poll());
}

#[test]
fn producer_retirement_keeps_the_actual_intake_result_and_closes_the_old_route() {
    let mut node = Node::with_cuckoo(true);
    let sealed = work(&node);
    let bytes = Block::Key(sealed.header().clone()).encode().unwrap();
    let (gate, inserted) = commit_gate(&mut node);
    let _open = OpenPreparation(gate.clone());
    let ticks = Arc::new(AtomicU64::new(0));
    let worker = start(&node, false, &ticks);
    let mut ticket = node.importer.import_block(bytes.clone(), WALL).unwrap();
    until(|| inserted.load(Ordering::SeqCst) == 1);
    let mut report = worker.shutdown().unwrap();
    assert!(!report.is_settled());
    gate.open();
    let mut result = None;
    until(|| {
        report.poll();
        if result.is_none() {
            result = ticket.try_result();
        }
        report.is_settled() && result.is_some()
    });
    assert!(result.unwrap().is_ok());
    assert_eq!(
        node.db.view().unwrap().canonical_key(2).unwrap(),
        Some(sealed.hash())
    );
    drop(report);
    // A closed bound producer must not silently become an unbound importer.
    let mut stale = node.importer.import_block(bytes.clone(), WALL).unwrap();
    let mut result = None;
    until(|| {
        result = stale.try_result();
        result.is_some()
    });
    let failure = result.unwrap().unwrap_err();
    assert_eq!(failure.error, chain::Error::Closed);
    assert_eq!(failure.progress, Some(chain::Report::default()));
    assert_eq!(inserted.load(Ordering::SeqCst), 1);
    let replacement = start(&node, false, &ticks);
    let mut present = node.importer.import_block(bytes, WALL).unwrap();
    let mut result = None;
    until(|| {
        drop(outputs(&replacement.client()));
        result = present.try_result();
        result.is_some()
    });
    assert_eq!(
        result.unwrap().unwrap().accepted[0].outcome,
        chain::Outcome::Present
    );
    let mut report = replacement.shutdown().unwrap();
    until(|| report.poll());
}

#[test]
fn invalid_external_intake_is_rejected_while_micro_signing_or_insertion_is_blocked() {
    for phase in ["sign", "micro_insert"] {
        for synced in [false, true] {
            let mut node = Node::with_cuckoo(true);
            let mut invalid = work(&node).header().clone();
            invalid.seal = [0; 42];
            let invalid = Block::Key(invalid).encode().unwrap();
            let (gate, inserted) = commit_gate(&mut node);
            if phase == "sign" {
                gate.open();
            }
            let _open = OpenPreparation(gate.clone());
            let ticks = Arc::new(AtomicU64::new(0));
            let worker = start(&node, false, &ticks);
            let client = worker.client();
            let mut release = if phase == "sign" {
                let (entered, release) = keys::pause(&node.keys());
                let guard = ReleaseSigner(Some(release));
                entered.recv_timeout(Duration::from_secs(5)).unwrap();
                guard
            } else {
                ReleaseSigner(None)
            };
            node.push(1);
            until(|| {
                client.status().signatures == 1
                    && client.status().pending
                    && (phase == "sign" || inserted.load(Ordering::SeqCst) == 1)
            });
            let before = client.status().request_revision;
            for bytes in [vec![0], invalid] {
                let mut ticket = if synced {
                    node.importer.import_synced_block(bytes, WALL)
                } else {
                    node.importer.import_block(bytes, WALL)
                }
                .unwrap();
                let mut result = None;
                until(|| {
                    result = ticket.try_result();
                    result.is_some()
                });
                let failure = result.unwrap().unwrap_err();
                assert!(matches!(
                    failure.error,
                    chain::Error::Block(_) | chain::Error::Validation { .. }
                ));
                assert_eq!(failure.progress, Some(chain::Report::default()));
                assert_eq!(client.status().request_revision, before);
            }
            release.open();
            gate.open();
            micro(&client);
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none());
        }
    }
}

#[test]
fn full_external_intake_cannot_starve_the_earlier_micro_admission() {
    let node = Node::with_cuckoo(true);
    let sealed = work(&node);
    let bytes = Block::Key(sealed.header().clone()).encode().unwrap();
    let ticks = Arc::new(AtomicU64::new(0));
    let worker = start(&node, false, &ticks);
    let client = worker.client();
    let (entered, release) = keys::pause(&node.keys());
    let mut release = ReleaseSigner(Some(release));
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    node.push(1);
    until(|| client.status().signatures == 1 && client.status().pending);
    let before = client.status().request_revision;
    let mut tickets = Vec::new();
    loop {
        match node.importer.import_block(bytes.clone(), WALL) {
            Ok(ticket) => tickets.push(ticket),
            Err(chain::Error::Busy) => break,
            Err(error) => panic!("{error:?}"),
        }
    }
    assert!(!tickets.is_empty());
    let count = tickets.len();
    until(|| client.status().request_revision == before + count as u64);
    assert!(
        tickets
            .iter_mut()
            .all(|ticket| ticket.try_result().is_none())
    );
    release.open();
    let (_, micro_revision) = micro(&client);
    until(|| {
        drop(outputs(&client));
        client.status().applied_revision == before + count as u64
    });
    // Completed, unread responses still own the original input/output quota.
    assert!(matches!(
        node.importer.import_block(bytes, WALL),
        Err(chain::Error::Busy)
    ));
    let mut committed = 0;
    for mut ticket in tickets {
        let mut result = None;
        until(|| {
            result = ticket.try_result();
            result.is_some()
        });
        let report = result.unwrap().unwrap();
        if let chain::Outcome::Committed { revision } = report.accepted[0].outcome {
            assert!(micro_revision < revision);
            committed += 1;
        }
    }
    assert_eq!(committed, 1);
    let mut report = worker.shutdown().unwrap();
    until(|| report.poll());
    assert!(report.status.failure.is_none());
}

#[test]
fn external_intake_keeps_its_arrival_order_behind_accepted_micro_work() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/erlang_external_intake_order.json"
    ))
    .unwrap();
    let rows: Vec<_> = native["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["block"] == "external_key")
        .collect();
    assert_eq!(rows.len(), 32);
    for row in rows {
        assert_eq!(row["early_reply"], false);
        assert_eq!(row["validation_before_release"], true);
        let strict = row["strict"].as_bool().unwrap();
        let phase = row["gate"].as_str().unwrap();
        let external_first = row["action"][0] == "external";
        let stop = row["action"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a == "stop");
        let mut node = Node::with_cuckoo(true);
        let sealed = work(&node);
        let bytes = Block::Key(sealed.header().clone()).encode().unwrap();
        let (gate, inserted) = commit_gate(&mut node);
        if phase == "sign" {
            gate.open();
        }
        let _open = OpenPreparation(gate.clone());
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = start(&node, strict, &ticks);
        let client = worker.client();
        let mut release = if phase == "sign" {
            let (entered, release) = keys::pause(&node.keys());
            let guard = ReleaseSigner(Some(release));
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            guard
        } else {
            ReleaseSigner(None)
        };
        node.push(1);
        until(|| {
            client.status().signatures == 1
                && client.status().pending
                && (phase == "sign" || inserted.load(Ordering::SeqCst) == 1)
        });
        let command = if stop {
            control::Command::Stop
        } else {
            control::Command::Start(control::Options {
                strictly_follow_top: Some(!strict),
            })
        };
        let mut control = if external_first {
            None
        } else {
            Some(client.control(command).unwrap())
        };
        let before = client.status().request_revision;
        let mut incoming = if row["api"] == "post" {
            node.importer.import_block(bytes, WALL)
        } else {
            node.importer.import_synced_block(bytes, WALL)
        }
        .unwrap();
        let mut early = None;
        // A validated intake must take a producer queue position. Waiting for
        // that observable position (or an erroneous early receipt) avoids a
        // timing-only assertion that the importer has not run yet.
        until(|| {
            early = incoming.try_result();
            early.is_some() || client.status().request_revision > before
        });
        assert!(
            early.is_none(),
            "external intake completed before the accepted micro signature: api={}, strict={strict}, result={early:?}",
            row["api"]
        );
        if external_first {
            control = Some(client.control(command).unwrap());
        }
        let control = control.unwrap();
        release.open();
        gate.open();
        let (_, micro_revision) = micro(&client);
        let mut result = None;
        until(|| {
            drop(outputs(&client));
            if result.is_none() {
                result = incoming.try_result();
            }
            result.is_some() && control.try_result().unwrap().is_some()
        });
        let result = result.unwrap().unwrap();
        let chain::Outcome::Committed { revision } = result.accepted[0].outcome else {
            panic!("fresh external key must commit")
        };
        let applied = control.try_result().unwrap().unwrap();
        let applied = applied.result.as_ref().unwrap();
        assert!(micro_revision < revision);
        if external_first {
            assert!(revision <= applied.observed_revision);
        } else {
            assert!(
                micro_revision <= applied.observed_revision && applied.observed_revision < revision
            );
        }
        assert_eq!(applied.options.strict(), strict);
        assert_eq!(
            node.db.view().unwrap().canonical_key(2).unwrap(),
            Some(sealed.hash())
        );
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}
