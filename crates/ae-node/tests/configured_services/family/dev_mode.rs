use super::*;

#[path = "dev_mode/bootstrap.rs"]
mod bootstrap;
use ae_node::dev_mode::{self as emitter, Reply};
use std::{
    sync::{Mutex, atomic::AtomicBool},
    time::Instant,
};

struct ManualClock {
    base: Instant,
    seconds: AtomicU64,
}
impl ManualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            base: Instant::now(),
            seconds: AtomicU64::new(0),
        })
    }
    fn advance(&self, seconds: u64) {
        self.seconds.fetch_add(seconds, Ordering::SeqCst);
    }
}
impl emitter::Clock for ManualClock {
    fn now(&self) -> Instant {
        self.base + Duration::from_secs(self.seconds.load(Ordering::SeqCst))
    }
}
fn prepared(
    lab: &Lab,
    persist: bool,
    settings: Value,
    clock: Arc<dyn emitter::Clock>,
) -> node::Prepared {
    let config=Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":persist,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "dev_mode":settings
    })).unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &config.resolve(&context).unwrap(),
        None,
        &lab.0,
        &empty(),
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    let mut p = node::Prepared::new(open, Default::default()).unwrap();
    p.configure_development_emitter_with_clock(clock).unwrap();
    p
}
async fn observe(
    h: &node::Handle,
    e: &emitter::Handle,
    mut condition: impl FnMut(&emitter::Status) -> bool,
) {
    within(async {
        loop {
            while h.try_output().is_some() {}
            let status = e.status();
            assert!(status.failure.is_none(), "{status:?}");
            if condition(&status) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
}
async fn reply(h: &node::Handle, ticket: emitter::Ticket) -> Reply {
    within(async {
        let waiting = ticket.wait();
        tokio::pin!(waiting);
        loop {
            tokio::select! {
                result=&mut waiting=>break result.unwrap(),
                _=tokio::time::sleep(Duration::from_millis(2))=>while h.try_output().is_some() {},
            }
        }
    })
    .await
}
fn height(db: &ae_storage::Database) -> u64 {
    let v = db.view().unwrap();
    v.require_header(v.status().tip.unwrap())
        .unwrap()
        .common()
        .height
}
fn pool(h: &node::Handle) -> ae_storage::pool::worker::Client {
    h.pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
}
async fn close(r: node::Running, e: emitter::Handle) {
    let exit = within(r.shutdown()).await.unwrap();
    assert!(exit.status().joined);
    assert!(e.status().joined && !e.status().running);
    assert_eq!(e.status().outstanding_controls, 0);
}

#[tokio::test]
async fn development_emitter_bootstraps_once_with_zero_intervals_in_both_backends() {
    for persist in [false, true] {
        let lab = Lab::new();
        let clock = ManualClock::new();
        let p = prepared(&lab, persist, json!({}), clock.clone());
        let db = p.configured().chain().database().clone();
        let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = r.handle();
        ready(&mut h).await;
        let e = h.development_emitter().unwrap();
        observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
        assert_eq!(height(&db), 1);
        assert_eq!(e.status().bootstrap_commands, 1);
        let view = db.view().unwrap();
        let tip = view.status().tip.unwrap();
        let ae_chain::block::Block::Key(key) = view.require_block(tip).unwrap() else {
            panic!("actual key")
        };
        assert_eq!(key.beneficiary, [42; 32]);
        // Native emit_kb directly admits a candidate with nonce 0; only the
        // separate on-demand sealing callback sets the nonce to 1338.
        assert_eq!((key.target, key.nonce), (1338, 0));
        assert_eq!(key.seal, [0; 42]);
        drop(view);
        clock.advance(3600);
        assert!(
            matches!(reply(&h,e.settings().unwrap()).await,Reply::Settings(settings) if settings==emitter::Settings::default())
        );
        assert_eq!(e.status().admitted_commands, 1);
        assert_eq!(height(&db), 1);
        close(r, e).await;
    }
}

#[tokio::test]
async fn independent_deadlines_and_zero_interval_deliver_real_blocks() {
    let lab = Lab::new();
    let clock = ManualClock::new();
    let p = prepared(
        &lab,
        false,
        json!({"keyblock_interval":5,"microblock_interval":3}),
        clock.clone(),
    );
    let db = p.configured().chain().database().clone();
    let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| {
        s.completed_commands == 1 && s.key_deadline.is_some()
    })
    .await;
    assert_eq!(
        e.status().key_deadline,
        Some(clock.base + Duration::from_secs(5))
    );
    assert_eq!(e.status().micro_deadline, None);
    clock.advance(4);
    reply(&h, e.settings().unwrap()).await;
    assert_eq!(height(&db), 1);
    clock.advance(1);
    observe(&h, &e, |s| s.completed_commands == 2 && s.top_events == 2).await;
    assert_eq!(height(&db), 2);
    assert_eq!(e.status().timer_commands, 1);
    let Reply::Command(done) = reply(&h, e.emit_microblock().unwrap()).await else {
        panic!("command receipt")
    };
    assert!(done.result.as_ref().unwrap().command.result.is_ok());
    drop(done);
    observe(&h, &e, |s| s.micro_deadline.is_some()).await;
    let before = db.view().unwrap().status().tip.unwrap();
    assert_eq!(
        e.status().micro_deadline,
        Some(clock.base + Duration::from_secs(8))
    );
    reply(&h, e.set_microblock_interval(0).unwrap()).await;
    clock.advance(3);
    observe(&h, &e, |s| s.completed_commands == 4 && s.top_events == 4).await;
    let view = db.view().unwrap();
    let tip = view.status().tip.unwrap();
    assert_ne!(before, tip);
    assert!(matches!(
        view.require_block(tip).unwrap(),
        ae_chain::block::Block::Micro(_)
    ));
    drop(view);
    assert_eq!(e.status().micro_deadline, None);
    assert_eq!(e.status().timer_commands, 2);
    close(r, e).await;
}

#[tokio::test]
async fn created_and_received_spends_trigger_actual_transaction_inclusion() {
    for persist in [false, true] {
        let lab = Lab::new();
        let p = prepared(
            &lab,
            persist,
            json!({"auto_emit_microblocks":true}),
            ManualClock::new(),
        );
        let txs = [
            transfer_with_nonce(p.configured(), 1),
            transfer_with_nonce(p.configured(), 2),
        ];
        let db = p.configured().chain().database().clone();
        let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = r.handle();
        ready(&mut h).await;
        let e = h.development_emitter().unwrap();
        observe(&h, &e, |s| s.completed_commands == 1).await;
        for (index, event) in [
            ae_mempool::pool::Event::Created,
            ae_mempool::pool::Event::Received,
        ]
        .into_iter()
        .enumerate()
        {
            pool(&h)
                .push(txs[index].clone(), event, false)
                .unwrap()
                .await
                .unwrap();
            observe(&h, &e, |s| s.completed_commands == index as u64 + 2).await;
            let view = db.view().unwrap();
            let block = view
                .location(txs[index].hash())
                .unwrap()
                .expect("committed transaction location");
            let ae_chain::block::Block::Micro(micro) = view.require_block(block).unwrap() else {
                panic!("microblock")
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
        assert_eq!(e.status().transaction_commands, 2);
        assert_eq!(e.status().pool_events, 2);
        assert_eq!(e.status().pool_peeks, 0);
        close(r, e).await;
    }
}

#[tokio::test]
async fn repeated_pool_admission_does_not_confirm_until_the_emitter_is_enabled() {
    use ae_mempool::pool::{Error as PolicyError, Event, Location, PushOutcome};
    use ae_storage::pool::{Failure, worker::Error as WorkerError};

    // The native instant_tx_confirm_hook returns ok without producing a block,
    // including after a forced call. Only the development emitter should mine.
    for persist in [false, true] {
        let lab = Lab::new();
        let p = prepared(
            &lab,
            persist,
            json!({"auto_emit_microblocks":false}),
            ManualClock::new(),
        );
        let tx = transfer(p.configured());
        let db = p.configured().chain().database().clone();
        let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = r.handle();
        ready(&mut h).await;
        let e = h.development_emitter().unwrap();
        observe(&h, &e, |s| s.completed_commands == 1).await;
        let before = db.view().unwrap().status();
        let client = pool(&h);
        let accepted = client.receive(tx.clone()).unwrap().await.unwrap();
        assert_eq!(
            accepted.outcome,
            PushOutcome::Accepted {
                hash: tx.hash(),
                inserted: true,
                event: Event::Received
            }
        );
        // Development mode omits the connection supervisor. A second
        // receipt passes through to the pool, which knows the transaction.
        assert_eq!(
            client.gossip_cache().stats(),
            Err(WorkerError::CacheUnavailable)
        );
        assert_eq!(
            client.receive(tx.clone()).unwrap().await,
            Err(WorkerError::Service(Failure::Policy(
                PolicyError::AlreadyKnown
            )))
        );
        // A caller that already observed a cache hit skips admission.
        assert_eq!(
            client
                .push(tx.clone(), Event::Received, true)
                .unwrap()
                .await
                .unwrap()
                .outcome,
            PushOutcome::Cached
        );
        assert_eq!(
            client
                .push(tx.clone(), Event::Created, false)
                .unwrap()
                .await,
            Err(WorkerError::Service(Failure::Policy(
                PolicyError::AlreadyKnown
            )))
        );
        let forced = client.force_push(tx.clone()).unwrap().await.unwrap();
        assert_eq!(
            forced.outcome,
            PushOutcome::Accepted {
                hash: tx.hash(),
                inserted: false,
                event: Event::Created
            }
        );
        observe(&h, &e, |s| s.pool_events == 2).await;
        assert_eq!(db.view().unwrap().status(), before);
        assert_eq!(
            db.pool_view().unwrap().location(tx.hash()).unwrap(),
            Location::Pool
        );
        assert_eq!(client.peek(10, None, None).unwrap().await.unwrap().len(), 1);
        assert_eq!(e.status().admitted_commands, 1);
        assert_eq!(e.status().transaction_commands, 0);

        reply(&h, e.auto_emit_microblocks(true).unwrap()).await;
        let id = db.view().unwrap().location(tx.hash()).unwrap().unwrap();
        let ae_chain::block::Block::Micro(block) = db.view().unwrap().require_block(id).unwrap()
        else {
            panic!()
        };
        assert_eq!(block.transactions.len(), 1);
        assert_eq!(block.transactions[0].encode(), tx.encode());
        assert_eq!(
            db.pool_view().unwrap().location(tx.hash()).unwrap(),
            Location::Block(id)
        );
        assert!(
            client
                .peek(10, None, None)
                .unwrap()
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(e.status().enable_commands, 1);
        assert_eq!(e.status().pool_peeks, 1);
        assert_eq!(e.status().pool_events, 2);
        close(r, e).await;
    }
}

#[tokio::test]
async fn auto_enable_checks_existing_pool_but_startup_true_does_not_scan() {
    let lab = Lab::new();
    let p = prepared(&lab, true, json!({}), ManualClock::new());
    let tx = transfer(p.configured());
    let db = p.configured().chain().database().clone();
    let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| s.completed_commands == 1).await;
    pool(&h)
        .push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    observe(&h, &e, |s| s.pool_events == 1).await;
    assert_eq!(e.status().admitted_commands, 1);
    assert_eq!(db.view().unwrap().location(tx.hash()).unwrap(), None);
    close(r, e).await;
    drop(h);
    drop(db);
    let p = prepared(
        &lab,
        true,
        json!({"keyblock_interval":7,"auto_emit_microblocks":true}),
        ManualClock::new(),
    );
    let db = p.configured().chain().database().clone();
    let r = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| s.initialized).await;
    reply(&h, e.auto_emit_microblocks(true).unwrap()).await;
    assert_eq!(e.status().admitted_commands, 0);
    assert_eq!(e.status().pool_peeks, 0);
    assert_eq!(e.status().key_deadline, None);
    assert_eq!(db.view().unwrap().location(tx.hash()).unwrap(), None);
    assert_eq!(
        pool(&h).peek(100, None, None).unwrap().await.unwrap()[0].hash(),
        tx.hash()
    );
    reply(&h, e.auto_emit_microblocks(false).unwrap()).await;
    reply(&h, e.auto_emit_microblocks(true).unwrap()).await;
    assert!(db.view().unwrap().location(tx.hash()).unwrap().is_some());
    assert_eq!(e.status().pool_peeks, 1);
    assert_eq!(e.status().enable_commands, 1);
    reply(&h, e.auto_emit_microblocks(true).unwrap()).await;
    assert_eq!(e.status().pool_peeks, 1);
    assert_eq!(e.status().admitted_commands, 1);
    close(r, e).await;
}

struct Gate {
    db: Arc<ae_storage::Database>,
    armed: AtomicBool,
    at_height: u64,
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}
impl generator::Clock for Gate {
    fn unix_millis(&self) -> i128 {
        if height(&self.db) >= self.at_height && self.armed.swap(false, Ordering::SeqCst) {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                let _ = entered.send(());
            }
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .unwrap();
        }
        generator::SystemClock.unix_millis()
    }
}
#[tokio::test]
async fn dropped_emitter_caller_keeps_committed_prefix_through_joined_shutdown() {
    let lab = Lab::new();
    let p = prepared(&lab, false, json!({}), ManualClock::new());
    let db = p.configured().chain().database().clone();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let gate = Arc::new(Gate {
        db: db.clone(),
        armed: AtomicBool::new(false),
        at_height: 2,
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
    observe(&h, &e, |s| s.completed_commands == 1).await;
    gate.armed.store(true, Ordering::SeqCst);
    let ticket = e.emit_keyblocks(2).unwrap();
    within(waiting).await.unwrap();
    assert_eq!(height(&db), 2);
    observe(&h, &e, |s| s.admitted_commands == 2).await;
    let queued: Vec<_> = (0..7).map(|_| e.settings().unwrap()).collect();
    assert_eq!(e.status().outstanding_controls, 8);
    assert!(matches!(e.settings(), Err(emitter::Error::Busy)));
    drop(ticket);
    // Dropping the caller cannot release the executing request's credit.
    assert_eq!(e.status().outstanding_controls, 8);
    let command_client = h.commands().unwrap().client;
    let stopping = tokio::spawn(r.shutdown());
    within(async {
        while command_client.status().accepting {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    release.send(()).unwrap();
    let exit = within(stopping).await.unwrap().unwrap();
    assert!(exit.status().joined);
    assert_eq!(height(&db), 2);
    assert_eq!(e.status().admitted_commands, 2);
    assert_eq!(e.status().completed_commands, 2);
    assert_eq!(e.status().unsuccessful_commands, 1);
    assert!(e.status().joined);
    for ticket in queued {
        assert!(matches!(
            within(ticket.wait()).await,
            Err(emitter::Error::Closed)
        ));
    }
    assert_eq!(e.status().outstanding_controls, 0);
}

#[tokio::test]
async fn a_small_retained_pool_gap_is_reported_without_scanning_or_resubmission() {
    let lab = Lab::new();
    let p = prepared(
        &lab,
        false,
        json!({"auto_emit_microblocks":true}),
        ManualClock::new(),
    );
    let txs = [
        transfer_with_nonce(p.configured(), 1),
        transfer_with_nonce(p.configured(), 2),
    ];
    let db = p.configured().chain().database().clone();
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
    s.config.workers.admission.event_count = 1;
    let r = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    observe(&h, &e, |s| s.completed_commands == 1).await;
    gate.armed.store(true, Ordering::SeqCst);
    let ticket = e.emit_keyblocks(1).unwrap();
    within(waiting).await.unwrap();
    for tx in &txs {
        pool(&h)
            .push(tx.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
    }
    release.send(()).unwrap();
    let Reply::Command(done) = reply(&h, ticket).await else {
        panic!("owned receipt")
    };
    assert!(done.result.as_ref().unwrap().command.result.is_ok());
    drop(done);
    within(async {
        while e.status().failure.is_none() {
            while h.try_output().is_some() {}
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    assert_eq!(
        e.status().failure,
        Some(emitter::Error::FeedGap {
            source: "pool",
            missed: 1
        })
    );
    assert_eq!(e.status().admitted_commands, 2);
    assert_eq!(e.status().transaction_commands, 0);
    assert_eq!(e.status().pool_peeks, 0);
    assert!(matches!(
        within(r.wait()).await,
        Err(node::Error::Development(emitter::Error::FeedGap {
            source: "pool",
            missed: 1
        }))
    ));
    assert!(e.status().joined);
    for tx in txs {
        assert_eq!(db.view().unwrap().location(tx.hash()).unwrap(), None);
    }
}

#[path = "dev_mode/logging.rs"]
mod logging;

#[path = "dev_mode/progress.rs"]
mod progress;

#[path = "dev_mode/replacement.rs"]
mod replacement;

#[path = "dev_mode/imported_top.rs"]
mod imported_top;
