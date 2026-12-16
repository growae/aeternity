use super::*;
use ae_mempool::pool::{Event, PushOutcome};
use ae_node::operational_log::{Limits, Owner as Logger, Settings, Sink};
use ae_sync::runtime::workers::Child;

struct Hold {
    base: Instant,
    armed: AtomicBool,
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}
impl emitter::Clock for Hold {
    fn now(&self) -> Instant {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .unwrap();
        }
        self.base
    }
}
fn hold() -> (
    Arc<Hold>,
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    (
        Arc::new(Hold {
            base: Instant::now(),
            armed: AtomicBool::new(false),
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(released),
        }),
        waiting,
        release,
    )
}
async fn restart(h: &node::Handle) -> u64 {
    let workers = h.pow().unwrap().workers().unwrap();
    let generation = workers.status().admission_generation;
    let ticket = workers.restart(Child::Admission, generation).unwrap();
    within(async {
        let waiting = ticket.wait();
        tokio::pin!(waiting);
        loop {
            tokio::select! {
                result = &mut waiting => break result.unwrap(),
                _ = tokio::time::sleep(Duration::from_millis(2)) => while h.try_output().is_some() {},
            }
        }
    }).await
}
async fn rebound(h: &node::Handle, previous: u64) {
    within(async {
        loop {
            while h.try_output().is_some() {}
            assert!(
                h.status().running && h.status().failure.is_none(),
                "{:?}",
                h.status()
            );
            if h.status().ready && h.commands().is_some_and(|c| c.number > previous) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
}
async fn push(
    h: &node::Handle,
    tx: Arc<ae_tx::SignedTransaction<ae_tx::Transaction>>,
    event: Event,
) {
    assert!(matches!(
        pool(h)
            .push(tx, event, false)
            .unwrap()
            .await
            .unwrap()
            .outcome,
        PushOutcome::Accepted { .. }
    ));
}
fn included(db: &ae_storage::Database, tx: &ae_tx::SignedTransaction<ae_tx::Transaction>) {
    let view = db.view().unwrap();
    assert!(view.location(tx.hash()).unwrap().is_some());
    assert_eq!(
        view.transaction(tx.hash()).unwrap().unwrap().encode(),
        tx.encode()
    );
}
async fn failure(h: &node::Handle, e: &emitter::Handle) -> emitter::Error {
    within(async {
        loop {
            while h.try_output().is_some() {}
            if let Some(error) = e.status().failure {
                break error;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}

#[tokio::test]
async fn idle_pool_replacement_keeps_settings_and_one_bootstrap_then_uses_new_pool() {
    for persist in [false, true] {
        let lab = Lab::new();
        let clock = ManualClock::new();
        let p = prepared(&lab, persist, json!({"keyblock_interval":5}), clock.clone());
        let tx = transfer_with_nonce(p.configured(), 1);
        let db = p.configured().chain().database().clone();
        let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = r.handle();
        ready(&mut h).await;
        let e = h.development_emitter().unwrap();
        // The top event is counted before the emitter publishes its timers.
        // Take the pre-restart snapshot only after both are visible.
        observe(&h, &e, |s| {
            s.completed_commands == 1
                && s.top_events == 1
                && s.key_deadline == Some(clock.base + Duration::from_secs(5))
        })
        .await;
        let before = e.status();
        let old = pool(&h);
        let command_generation = h.commands().unwrap().number;
        assert_eq!(restart(&h).await, 2);
        rebound(&h, command_generation).await;
        assert!(old.info().joined && !old.same_worker(&pool(&h)));
        push(&h, tx.clone(), Event::Received).await;
        observe(&h, &e, |s| s.pool_events == 1).await;
        assert_eq!(e.status().settings, before.settings);
        assert_eq!(e.status().key_deadline, before.key_deadline);
        assert_eq!(e.status().admitted_commands, 1);
        assert_eq!(height(&db), 1);
        assert!(matches!(
            reply(&h, e.auto_emit_microblocks(true).unwrap()).await,
            Reply::Applied
        ));
        observe(&h, &e, |s| s.completed_commands == 2).await;
        included(&db, &tx);
        assert_eq!(e.status().bootstrap_commands, 1);
        assert_eq!(e.status().pool_peeks, 1);
        assert_eq!(e.status().enable_commands, 1);
        close(r, e).await;
    }
}

#[tokio::test]
async fn retired_and_replacement_unread_events_keep_hash_order_and_actual_inclusion() {
    for persist in [false, true] {
        let lab = Lab::new();
        let (clock, waiting, release) = hold();
        let mut p = prepared(
            &lab,
            persist,
            json!({"auto_emit_microblocks":true}),
            clock.clone(),
        );
        let txs = [
            transfer_with_nonce(p.configured(), 1),
            transfer_with_nonce(p.configured(), 2),
        ];
        let db = p.configured().chain().database().clone();
        let logger = Logger::open(
            Settings {
                root: lab.0.join("replacement-log"),
                level: None,
                hwm: None,
                history_layout: None,
            },
            Limits {
                console: false,
                ..Limits::default()
            },
        )
        .unwrap();
        let log = logger.handle();
        p.configure_development_logging(Some(log.clone()));
        let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = r.handle();
        ready(&mut h).await;
        let e = h.development_emitter().unwrap();
        observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
        clock.armed.store(true, Ordering::SeqCst);
        within(waiting).await.unwrap();
        let old = pool(&h);
        push(&h, txs[0].clone(), Event::Created).await;
        let generation = h.commands().unwrap().number;
        assert_eq!(restart(&h).await, 2);
        rebound(&h, generation).await;
        push(&h, txs[1].clone(), Event::Received).await;
        assert!(old.info().joined);
        assert_eq!(e.status().pool_events, 0);
        release.send(()).unwrap();
        observe(&h, &e, |s| s.pool_events == 2 && s.completed_commands == 2).await;
        for tx in &txs {
            included(&db, tx);
        }
        assert_eq!(e.status().bootstrap_commands, 1);
        assert_eq!(e.status().transaction_commands, 1);
        assert_eq!(e.status().pool_peeks, 0);
        assert_eq!(e.status().pending_hashes, 0);
        close(r, e).await;
        assert!(within(logger.shutdown()).await.unwrap().failure.is_none());
        let hashes: Vec<String> =
            std::fs::read_to_string(log.settings().root.join(Sink::General.filename()))
                .unwrap()
                .lines()
                .filter_map(|line| {
                    let row: Value = serde_json::from_str(line).unwrap();
                    row["message"]
                        .as_str()
                        .unwrap()
                        .strip_prefix("Tx pool events hashes: ")
                        .map(|payload| serde_json::from_str::<Vec<String>>(payload).unwrap())
                })
                .flatten()
                .collect();
        assert_eq!(
            hashes,
            txs.iter()
                .map(|tx| ae_codec::api::encode(ae_codec::api::ApiType::TxHash, &tx.hash().0))
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn replacement_feed_loss_is_explicit_without_pool_scan_or_emission_replay() {
    let lab = Lab::new();
    let (clock, waiting, release) = hold();
    let p = prepared(
        &lab,
        false,
        json!({"auto_emit_microblocks":true}),
        clock.clone(),
    );
    let txs = [
        transfer_with_nonce(p.configured(), 1),
        transfer_with_nonce(p.configured(), 2),
    ];
    let db = p.configured().chain().database().clone();
    let mut settings = commands(&lab);
    let node::Settings::OnDemand(s) = &mut settings else {
        unreachable!()
    };
    s.config.workers.admission.event_count = 1;
    let r = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
    clock.armed.store(true, Ordering::SeqCst);
    within(waiting).await.unwrap();
    let generation = h.commands().unwrap().number;
    assert_eq!(restart(&h).await, 2);
    rebound(&h, generation).await;
    for tx in &txs {
        push(&h, tx.clone(), Event::Created).await;
    }
    release.send(()).unwrap();
    let expected = emitter::Error::FeedGap {
        source: "pool",
        missed: 1,
    };
    assert_eq!(failure(&h, &e).await, expected);
    assert_eq!(e.status().admitted_commands, 1);
    assert_eq!(e.status().transaction_commands, 0);
    assert_eq!(e.status().pool_peeks, 0);
    assert!(
        matches!(within(r.wait()).await, Err(node::Error::Development(error)) if error == expected)
    );
    assert!(e.status().joined);
    for tx in txs {
        assert_eq!(db.view().unwrap().location(tx.hash()).unwrap(), None);
    }
}

#[tokio::test]
async fn skipped_pool_incarnation_is_visible_instead_of_silent_resubscription() {
    let lab = Lab::new();
    let (clock, waiting, release) = hold();
    let p = prepared(&lab, false, json!({}), clock.clone());
    let db = p.configured().chain().database().clone();
    let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
    clock.armed.store(true, Ordering::SeqCst);
    within(waiting).await.unwrap();
    for expected in [2, 3] {
        let generation = h.commands().unwrap().number;
        assert_eq!(restart(&h).await, expected);
        rebound(&h, generation).await;
    }
    release.send(()).unwrap();
    let expected = emitter::Error::PoolGenerationGap {
        expected: 2,
        actual: 3,
    };
    assert_eq!(failure(&h, &e).await, expected);
    assert_eq!(e.status().admitted_commands, 1);
    assert_eq!(e.status().bootstrap_commands, 1);
    assert_eq!(e.status().pool_peeks, 0);
    assert_eq!(height(&db), 1);
    assert!(
        matches!(within(r.wait()).await, Err(node::Error::Development(error)) if error == expected)
    );
    assert!(e.status().joined);
}

#[tokio::test]
async fn accepted_emission_keeps_its_terminal_receipt_across_pool_replacement() {
    use ae_sync::chain::on_demand::{control, runtime as command};
    let lab = Lab::new();
    let p = prepared(&lab, false, json!({}), ManualClock::new());
    let db = p.configured().chain().database().clone();
    let tx = transfer_with_nonce(p.configured(), 1);
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let gate = Arc::new(Gate {
        db: db.clone(),
        armed: AtomicBool::new(false),
        at_height: 1,
        entered: Mutex::new(Some(entered)),
        release: Mutex::new(released),
    });
    let mut settings = commands(&lab);
    let node::Settings::OnDemand(s) = &mut settings else {
        unreachable!()
    };
    s.clock = gate.clone();
    let r = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
    let generation = h.commands().unwrap();
    gate.armed.store(true, Ordering::SeqCst);
    let ticket = e.emit_keyblocks(1).unwrap();
    within(waiting).await.unwrap();
    observe(&h, &e, |s| s.admitted_commands == 2 && s.command_in_flight).await;
    let id = e.status().last_command_id.unwrap();
    assert_eq!(restart(&h).await, 2);
    within(async {
        while generation.client.status().accepting {
            while h.try_output().is_some() {}
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    // Rebinding closes the old controller, but this real preparation remains
    // owned until it returns. The emitter must not replace this accepted ticket.
    assert_eq!(e.status().completed_commands, 1);
    release.send(()).unwrap();
    let Reply::Command(done) = reply(&h, ticket).await else {
        panic!("owned command receipt")
    };
    assert_eq!(done.accepted.id, id);
    let report = done.result.as_ref().unwrap();
    assert!(matches!(
        &report.command.result,
        Err(control::Error::Host(command::Error::Stopped))
    ));
    assert!(report.command.produced.is_empty() && report.admissions.is_empty());
    assert!(!report.recovery_required);
    drop(done);
    rebound(&h, generation.number).await;
    assert_eq!(e.status().admitted_commands, 2);
    assert_eq!(e.status().completed_commands, 2);
    assert_eq!(e.status().unsuccessful_commands, 1);
    assert_eq!(e.status().bootstrap_commands, 1);
    assert_eq!(height(&db), 1);
    push(&h, tx.clone(), Event::Created).await;
    observe(&h, &e, |s| s.pool_events == 1).await;
    let Reply::Command(done) = reply(&h, e.emit_microblock().unwrap()).await else {
        panic!("new generation command")
    };
    assert!(done.result.as_ref().unwrap().command.result.is_ok());
    drop(done);
    included(&db, &tx);
    assert_eq!(e.status().admitted_commands, 3);
    assert_eq!(e.status().completed_commands, 3);
    assert_eq!(e.status().bootstrap_commands, 1);
    close(r, e).await;
}
