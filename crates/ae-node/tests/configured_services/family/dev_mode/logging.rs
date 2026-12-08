use super::*;
use ae_codec::api::{ApiType, decode_as};
use ae_mempool::pool::{Event, PushOutcome};
use ae_node::operational_log::{Handle as Log, Limits, Owner as Logger, Settings, Sink};
use ae_types::Hash256;

fn logger(lab: &Lab) -> Logger {
    Logger::open(
        Settings {
            root: lab.0.join("event-log"),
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
fn records(log: &Log) -> Vec<Hash256> {
    messages(log)
        .into_iter()
        .filter_map(|message| {
            message
                .strip_prefix("Tx pool events hashes: ")
                .map(str::to_owned)
        })
        .flat_map(|payload| {
            let hashes: Vec<String> = serde_json::from_str(&payload).unwrap();
            hashes.into_iter().map(|hash| {
                Hash256(
                    decode_as(ApiType::TxHash, &hash)
                        .unwrap()
                        .try_into()
                        .unwrap(),
                )
            })
        })
        .collect()
}
fn tops(log: &Log) -> Vec<String> {
    messages(log)
        .into_iter()
        .filter(|message| message.starts_with("New "))
        .collect()
}

#[tokio::test]
async fn disabled_automatic_emission_logs_real_created_and_received_without_mining() {
    for persist in [false, true] {
        let lab = Lab::new();
        let mut p = prepared(&lab, persist, json!({}), ManualClock::new());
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
        let pool = pool(&h);
        for (index, event) in [Event::Created, Event::Received].into_iter().enumerate() {
            let submission = pool
                .push(txs[index].clone(), event, false)
                .unwrap()
                .await
                .unwrap();
            assert!(matches!(submission.outcome, PushOutcome::Accepted { .. }));
            observe(&h, &e, |s| s.pool_events == index as u64 + 1).await;
        }
        let cursor = pool.event_cursor();
        let cached = pool
            .push(txs[1].clone(), Event::Received, true)
            .unwrap()
            .await
            .unwrap();
        assert!(matches!(cached.outcome, PushOutcome::Cached));
        assert_eq!(pool.event_cursor(), cursor);
        assert!(matches!(
            reply(&h, e.settings().unwrap()).await,
            Reply::Settings(_)
        ));
        within(log.flush()).await.unwrap();
        assert_eq!(
            records(&log),
            txs.iter().map(|tx| tx.hash()).collect::<Vec<_>>()
        );
        assert_eq!(
            (
                e.status().pool_events,
                e.status().transaction_commands,
                e.status().admitted_commands
            ),
            (2, 0, 1)
        );
        assert_eq!(height(&db), 1);
        let pending = pool.peek(10, None, None).unwrap().await.unwrap();
        assert_eq!(pending.len(), 2);
        let view = db.view().unwrap();
        for tx in &txs {
            assert_eq!(view.location(tx.hash()).unwrap(), None);
            assert_eq!(
                pending
                    .iter()
                    .find(|p| p.hash() == tx.hash())
                    .unwrap()
                    .encode(),
                tx.encode()
            );
        }
        drop(view);
        close(r, e).await;
        let done = within(owner.shutdown()).await.unwrap();
        assert!(done.joined && !done.running && !done.accepting);
        assert_eq!(
            (done.accepted, done.written, done.failed_records),
            (3, 3, 0)
        );
        assert_eq!(tops(&log), ["New key block - height: 1"]);
    }
}

#[tokio::test]
async fn automatic_emission_keeps_real_inclusion_and_accepted_log_prefix_through_join() {
    let lab = Lab::new();
    let mut p = prepared(
        &lab,
        true,
        json!({"auto_emit_microblocks":true}),
        ManualClock::new(),
    );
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
    for (index, event) in [Event::Created, Event::Received].into_iter().enumerate() {
        assert!(matches!(
            pool(&h)
                .push(txs[index].clone(), event, false)
                .unwrap()
                .await
                .unwrap()
                .outcome,
            PushOutcome::Accepted { .. }
        ));
        observe(&h, &e, |s| {
            s.completed_commands == index as u64 + 2 && s.top_events == 2 * index as u64 + 3
        })
        .await;
        let view = db.view().unwrap();
        let location = view.location(txs[index].hash()).unwrap().unwrap();
        let ae_chain::block::Block::Micro(micro) = view.require_block(location).unwrap() else {
            panic!("actual microblock")
        };
        assert!(
            micro
                .transactions
                .iter()
                .any(|tx| tx.hash() == txs[index].hash())
        );
        assert_eq!(
            view.transaction(txs[index].hash())
                .unwrap()
                .unwrap()
                .encode(),
            txs[index].encode()
        );
    }
    assert_eq!(
        (e.status().pool_events, e.status().transaction_commands),
        (2, 2)
    );
    close(r, e).await;
    // No explicit pre-close log flush: owned shutdown must drain admitted logs.
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && done.failure.is_none());
    assert_eq!((done.accepted, done.written), (7, 7));
    assert_eq!(
        tops(&log),
        [
            "New key block - height: 1",
            "New micro block - height: 1, 1 txs",
            "New key block - height: 2",
            "New micro block - height: 2, 1 txs",
            "New key block - height: 3",
        ]
    );
    assert_eq!(
        records(&log),
        txs.iter().map(|tx| tx.hash()).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn closed_log_admission_does_not_change_real_pool_effects_or_emitter_controls() {
    let lab = Lab::new();
    let mut p = prepared(&lab, false, json!({}), ManualClock::new());
    let tx = transfer(p.configured());
    let db = p.configured().chain().database().clone();
    let owner = logger(&lab);
    let log = owner.handle();
    p.configure_development_logging(Some(log.clone()));
    let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
    assert!(within(owner.shutdown()).await.unwrap().joined);
    assert!(matches!(
        pool(&h)
            .push(tx.clone(), Event::Created, false)
            .unwrap()
            .await
            .unwrap()
            .outcome,
        PushOutcome::Accepted { .. }
    ));
    observe(&h, &e, |s| s.pool_events == 1).await;
    assert!(matches!(
        reply(&h, e.settings().unwrap()).await,
        Reply::Settings(_)
    ));
    assert!(e.status().failure.is_none());
    assert_eq!(
        (
            e.status().transaction_commands,
            e.status().admitted_commands
        ),
        (0, 1)
    );
    assert_eq!(height(&db), 1);
    assert_eq!(db.view().unwrap().location(tx.hash()).unwrap(), None);
    assert_eq!(
        pool(&h).peek(10, None, None).unwrap().await.unwrap()[0].encode(),
        tx.encode()
    );
    assert_eq!(log.status().accepted, 1);
    assert!(records(&log).is_empty());
    assert_eq!(tops(&log), ["New key block - height: 1"]);
    close(r, e).await;
}
