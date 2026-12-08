use super::*;
use ae_chain::block::Block;
use ae_mempool::pool::{Event, PushOutcome};
use ae_node::operational_log::{Handle as Log, Limits, Owner as Logger, Settings, Sink};

fn logger(lab: &Lab) -> Logger {
    Logger::open(
        Settings {
            root: lab.0.join("progress-log"),
            level: None,
            hwm: None,
            history_layout: None,
        },
        Limits {
            console: false,
            ..Limits::default()
        },
    )
    .unwrap()
}
fn messages(log: &Log) -> Vec<String> {
    std::fs::read_to_string(log.settings().root.join(Sink::General.filename()))
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            assert_eq!(row["level"], "info");
            assert_eq!(row["sink"], Sink::General.filename());
            row["message"].as_str().unwrap().to_owned()
        })
        .collect()
}
fn progress(log: &Log) -> Vec<String> {
    messages(log)
        .into_iter()
        .filter(|s| !s.starts_with("Tx pool events hashes: "))
        .collect()
}
fn micro_count(db: &ae_storage::Database) -> usize {
    let view = db.view().unwrap();
    let Block::Micro(micro) = view.require_block(view.status().tip.unwrap()).unwrap() else {
        panic!("actual committed microblock")
    };
    micro.transactions.len()
}
async fn command(h: &node::Handle, ticket: emitter::Ticket) {
    let Reply::Command(done) = reply(h, ticket).await else {
        panic!("real command receipt")
    };
    assert!(done.result.as_ref().unwrap().command.result.is_ok());
    // Do not retain command output credit while awaiting later commands.
    drop(done);
}

#[tokio::test]
async fn committed_top_progress_logs_real_empty_and_populated_microblocks_and_timer_keys() {
    for persist in [false, true] {
        let lab = Lab::new();
        let clock = ManualClock::new();
        let mut p = prepared(&lab, persist, json!({}), clock.clone());
        let txs = [
            transfer_with_nonce(p.configured(), 1),
            transfer_with_nonce(p.configured(), 2),
        ];
        let db = p.configured().chain().database().clone();
        let owner = logger(&lab);
        let log = owner.handle();
        p.configure_development_logging(Some(log.clone()));
        let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = r.handle();
        ready(&mut h).await;
        let e = h.development_emitter().unwrap();
        observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
        command(&h, e.emit_microblock().unwrap()).await;
        observe(&h, &e, |s| s.top_events == 2).await;
        assert_eq!(micro_count(&db), 0);
        for (i, tx) in txs.iter().enumerate() {
            assert!(matches!(
                pool(&h)
                    .push(tx.clone(), Event::Created, false)
                    .unwrap()
                    .await
                    .unwrap()
                    .outcome,
                PushOutcome::Accepted { .. }
            ));
            observe(&h, &e, |s| s.pool_events == i as u64 + 1).await;
        }
        command(&h, e.emit_microblock().unwrap()).await;
        observe(&h, &e, |s| s.top_events == 3).await;
        assert_eq!(micro_count(&db), 2);
        {
            let view = db.view().unwrap();
            for tx in &txs {
                assert_eq!(view.location(tx.hash()).unwrap(), view.status().tip);
                assert_eq!(
                    view.transaction(tx.hash()).unwrap().unwrap().encode(),
                    tx.encode()
                );
            }
        }
        command(&h, e.emit_keyblocks(1).unwrap()).await;
        observe(&h, &e, |s| s.top_events == 4).await;
        reply(&h, e.set_keyblock_interval(5).unwrap()).await;
        clock.advance(5);
        observe(&h, &e, |s| s.completed_commands == 5 && s.top_events == 5).await;
        assert_eq!(height(&db), 3);
        assert_eq!(e.status().timer_commands, 1);
        assert_eq!(e.status().transaction_commands, 0);
        close(r, e).await;
        let done = within(owner.shutdown()).await.unwrap();
        assert!(done.joined && done.failure.is_none());
        assert_eq!(
            progress(&log),
            [
                "New key block - height: 1",
                "New micro block - height: 1, 0 txs",
                "New micro block - height: 1, 2 txs",
                "New key block - height: 2",
                "New key block - height: 3",
            ]
        );
        assert_eq!((done.accepted, done.written), (7, 7));
        assert_eq!(messages(&log).len(), 7);
    }
}

#[tokio::test]
async fn enabling_auto_logs_actual_nonempty_peek_before_top_effects_and_skips_repeated_or_empty() {
    let lab = Lab::new();
    let mut p = prepared(&lab, true, json!({}), ManualClock::new());
    let txs = [
        transfer_with_nonce(p.configured(), 1),
        transfer_with_nonce(p.configured(), 2),
    ];
    let db = p.configured().chain().database().clone();
    let owner = logger(&lab);
    let log = owner.handle();
    p.configure_development_logging(Some(log.clone()));
    let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
    for (i, tx) in txs.iter().enumerate() {
        assert!(matches!(
            pool(&h)
                .push(tx.clone(), Event::Created, false)
                .unwrap()
                .await
                .unwrap()
                .outcome,
            PushOutcome::Accepted { .. }
        ));
        observe(&h, &e, |s| s.pool_events == i as u64 + 1).await;
    }
    assert_eq!(
        pool(&h).peek(100, None, None).unwrap().await.unwrap().len(),
        2
    );
    assert!(matches!(
        reply(&h, e.auto_emit_microblocks(true).unwrap()).await,
        Reply::Applied
    ));
    observe(&h, &e, |s| s.completed_commands == 2 && s.top_events == 3).await;
    for tx in &txs {
        let view = db.view().unwrap();
        let location = view.location(tx.hash()).unwrap().unwrap();
        let Block::Micro(micro) = view.require_block(location).unwrap() else {
            panic!("included micro")
        };
        assert_eq!(micro.transactions.len(), 2);
        assert!(
            micro
                .transactions
                .iter()
                .any(|found| found.encode() == tx.encode())
        );
    }
    reply(&h, e.auto_emit_microblocks(true).unwrap()).await;
    assert_eq!(e.status().pool_peeks, 1);
    reply(&h, e.auto_emit_microblocks(false).unwrap()).await;
    reply(&h, e.auto_emit_microblocks(true).unwrap()).await;
    assert_eq!(e.status().pool_peeks, 2);
    assert_eq!(e.status().enable_commands, 1);
    assert_eq!(e.status().admitted_commands, 2);
    assert!(
        pool(&h)
            .peek(100, None, None)
            .unwrap()
            .await
            .unwrap()
            .is_empty()
    );
    close(r, e).await;
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && done.failure.is_none());
    assert_eq!(
        progress(&log),
        [
            "New key block - height: 1",
            "2 txs already in mempool",
            "New micro block - height: 1, 2 txs",
            "New key block - height: 2",
        ]
    );
    assert_eq!((done.accepted, done.written), (6, 6));
}
