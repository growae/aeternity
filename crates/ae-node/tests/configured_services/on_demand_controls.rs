use super::*;
use ae_sync::chain::pow::producer::{self, control};

fn start(
    lab: &Lab,
    beneficiary: bool,
    generator_controls: usize,
    requests: usize,
) -> (
    root::Running,
    Arc<ae_storage::Database>,
    ae_storage::snapshots::Owner,
) {
    let p = prepared(lab, false);
    let db = p.configured().chain().database().clone();
    let snapshots = p.snapshots().clone();
    let mut cfg = root_config(lab);
    cfg.production.generator.controls = generator_controls;
    cfg.production.producer.control_requests = requests;
    if beneficiary {
        let mut mining = producer::mining::Config::new(AccountPublicKey([42; 32]));
        mining.instances.clear();
        cfg.production.mining = Some(mining);
    }
    let running = root::launch_on_demand(p, cfg, Arc::new(group::SystemClocks::default()), || {
        Ok(Default::default())
    })
    .unwrap();
    (running, db, snapshots)
}
async fn ready(h: &root::Handle) -> group::Generation<ae_vm_fate::maps::order::Otp26> {
    within(async {
        loop {
            while h.try_output().is_some() {}
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            if let Some(g) = h.production().and_then(|p| p.current()) {
                let s = g.producer.status();
                if s.activated
                    && s.controls_pending == 0
                    && s.request_revision == s.applied_revision
                    && !s.promotion_pending
                    && !s.generator_pending
                {
                    return g;
                }
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}
async fn result(h: &root::Handle, ticket: &control::Ticket) -> Arc<control::Completion> {
    within(async {
        loop {
            while h.try_output().is_some() {}
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            if let Some(result) = ticket.try_result().unwrap() {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}
fn strict(value: bool) -> control::Command {
    control::Command::Start(control::Options {
        strictly_follow_top: Some(value),
    })
}

#[tokio::test]
async fn explicit_controls_match_native_sequences_and_bound_retained_results() {
    let native: Value = serde_json::from_str(include_str!(
        "../../../ae-sync/tests/fixtures/erlang_conductor_controls.json"
    ))
    .unwrap();
    for beneficiary in [false, true] {
        let lab = Lab::new();
        let (running, db, snapshots) = start(&lab, beneficiary, 8, 8);
        let h = running.handle();
        root_ready(&h, 1).await;
        let g = ready(&h).await;
        let expected = native["sequences"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["beneficiary"] == beneficiary)
            .unwrap();
        let commands = [
            control::Command::Stop,
            control::Command::Stop,
            strict(true),
            strict(false),
            control::Command::Stop,
            control::Command::Start(Default::default()),
        ];
        let mut receipts = Vec::new();
        for (command, row) in commands
            .into_iter()
            .zip(expected["steps"].as_array().unwrap())
        {
            let ticket = h.control(command).unwrap();
            let done = result(&h, &ticket).await;
            let status = g.producer.status();
            assert_eq!(status.enabled, row["state"]["producing"] == "running");
            assert_eq!(status.leader, row["state"]["leader"].as_bool().unwrap());
            assert_eq!(
                status.options.strictly_follow_top,
                row["state"]["options"]
                    .get("strictly_follow_top")
                    .and_then(Value::as_bool)
            );
            if row["reply"] == "ok" {
                let applied = done.result.as_ref().unwrap();
                assert_eq!(applied.enabled, status.enabled);
                assert_eq!(applied.options, status.options);
                assert_eq!(
                    applied.stop_mining,
                    row["effects"]
                        .as_array()
                        .unwrap()
                        .contains(&json!(["publish", "stop_mining"]))
                );
            } else {
                assert_eq!(done.result, Err(producer::Error::BeneficiaryNotConfigured));
            }
            receipts.push(done);
        }
        let a = h.control(control::Command::Stop).unwrap();
        let b = h.control(control::Command::Stop).unwrap();
        assert!(matches!(
            h.control(control::Command::Stop),
            Err(root::Error::Control(control::Error::Busy))
        ));
        let a_done = result(&h, &a).await;
        let b_done = result(&h, &b).await;
        drop(a);
        assert!(matches!(
            h.control(control::Command::Stop),
            Err(root::Error::Control(control::Error::Busy))
        ));
        assert!(
            a_done.result.as_ref().unwrap().stop_mining
                && b_done.result.as_ref().unwrap().stop_mining
        );
        drop(receipts.pop());
        let next = within(async {
            loop {
                while h.try_output().is_some() {}
                match h.control(control::Command::Stop) {
                    Ok(ticket) => return ticket,
                    Err(root::Error::Control(control::Error::Busy)) => (),
                    Err(error) => panic!("{error:?}"),
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        assert!(result(&h, &next).await.result.as_ref().unwrap().stop_mining);
        assert!(db.view().unwrap().canonical_key(1).unwrap().is_none());
        let exit = running.shutdown().await.unwrap();
        assert_root_joined(&exit);
        assert!(exit.status.failure.is_none(), "{:?}", exit.status);
        assert!(
            b.try_result()
                .unwrap()
                .unwrap()
                .result
                .as_ref()
                .unwrap()
                .stop_mining
        );
        drop(g);
        assert_eq!(snapshots.live_snapshots(), 0);
    }
}

#[tokio::test]
async fn explicit_stop_waits_for_generator_ack_and_orders_start_options() {
    let native: Value = serde_json::from_str(include_str!(
        "../../../ae-sync/tests/fixtures/erlang_conductor_controls.json"
    ))
    .unwrap();
    assert!(
        native["blocked"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["blocked_replies"] == true)
    );
    let lab = Lab::new();
    let (running, db, snapshots) = start(&lab, true, 1, 16);
    let h = running.handle();
    root_ready(&h, 1).await;
    let g = ready(&h).await;
    let held = g.generator.stop().unwrap();
    within(async {
        while held.try_result().is_none() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    let commands = [
        control::Command::Stop,
        strict(true),
        control::Command::Stop,
        control::Command::Start(Default::default()),
    ];
    let tickets: Vec<_> = commands
        .into_iter()
        .map(|c| h.control(c).unwrap())
        .collect();
    within(async {
        while g.producer.status().control_active != Some(tickets[0].accepted().revision) {
            while h.try_output().is_some() {}
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    assert!(tickets.iter().all(|t| t.try_result().unwrap().is_none()));
    assert_eq!(g.producer.status().controls_pending, 4);
    assert!(!g.producer.status().enabled);
    drop(held);
    let mut receipts = Vec::new();
    for (i, ticket) in tickets.iter().enumerate() {
        let done = result(&h, ticket).await;
        let applied = done.result.as_ref().unwrap();
        assert_eq!(applied.enabled, i % 2 == 1);
        assert_eq!(applied.stop_mining, i % 2 == 0);
        assert_eq!(
            applied.options.strictly_follow_top,
            [Some(false), Some(true), Some(true), None][i]
        );
        receipts.push(done);
    }
    let key = sealed_candidate(&h, 1).await;
    h.importer()
        .unwrap()
        .import_created_key(key.clone(), key.time, None)
        .unwrap()
        .wait()
        .await
        .unwrap();
    within(async {
        loop {
            while h.try_output().is_some() {}
            let s = g.producer.status();
            if s.leader
                && !s.promotion_pending
                && !s.generator_pending
                && g.generator.status().generating
            {
                break;
            }
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    let unchanged = h.control(strict(true)).unwrap();
    let unchanged = result(&h, &unchanged).await;
    let applied = unchanged.result.as_ref().unwrap();
    assert!(applied.enabled && applied.leader);
    assert!(!applied.stop_mining);
    assert_eq!(applied.options, control::Options::default());
    let stopped = h.control(control::Command::Stop).unwrap();
    assert!(!result(&h, &stopped).await.result.as_ref().unwrap().leader);
    let key = sealed_candidate(&h, 2).await;
    h.importer()
        .unwrap()
        .import_created_key(key.clone(), key.time, None)
        .unwrap()
        .wait()
        .await
        .unwrap();
    within(async {
        loop {
            while h.try_output().is_some() {}
            let s = g.producer.status();
            if s.leader
                && !s.promotion_pending
                && !s.generator_pending
                && g.generator.status().generating
            {
                break;
            }
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    assert!(!g.producer.status().enabled);
    let repeated = h.control(control::Command::Stop).unwrap();
    let applied = result(&h, &repeated).await;
    assert!(applied.result.as_ref().unwrap().stop_mining);
    assert!(!applied.result.as_ref().unwrap().leader);
    assert!(!g.generator.status().generating);
    let key = sealed_candidate(&h, 3).await;
    h.importer()
        .unwrap()
        .import_created_key(key.clone(), key.time, None)
        .unwrap()
        .wait()
        .await
        .unwrap();
    within(async {
        loop {
            while h.try_output().is_some() {}
            let s = g.producer.status();
            if s.leader
                && !s.promotion_pending
                && !s.generator_pending
                && g.generator.status().generating
            {
                break;
            }
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    let restarted = h.control(strict(true)).unwrap();
    let applied = result(&h, &restarted).await;
    assert!(applied.result.as_ref().unwrap().enabled);
    assert!(!applied.result.as_ref().unwrap().leader);
    assert!(applied.result.as_ref().unwrap().options.strict());
    let ignored = h
        .control(control::Command::Start(Default::default()))
        .unwrap();
    let applied = result(&h, &ignored).await;
    assert!(!applied.result.as_ref().unwrap().leader);
    assert!(applied.result.as_ref().unwrap().options.strict());
    drop(ready(&h).await);
    assert!(g.generator.status().generating);
    assert!(db.view().unwrap().canonical_key(4).unwrap().is_none());
    let exit = running.shutdown().await.unwrap();
    assert_root_joined(&exit);
    assert!(exit.status.failure.is_none(), "{:?}", exit.status);
    drop(g);
    assert_eq!(snapshots.live_snapshots(), 0);
}

#[tokio::test]
async fn explicit_control_options_survive_rebind_and_cancelled_requests_are_not_replayed() {
    let lab = Lab::new();
    let (running, db, snapshots) = start(&lab, true, 1, 8);
    let h = running.handle();
    root_ready(&h, 1).await;
    let old = ready(&h).await;
    let first = h.control(strict(true)).unwrap();
    let committed = result(&h, &first).await;
    assert!(committed.result.as_ref().unwrap().options.strict());
    let held = old.generator.stop().unwrap();
    within(async {
        while held.try_result().is_none() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    let stop = h.control(control::Command::Stop).unwrap();
    let start = h
        .control(control::Command::Start(Default::default()))
        .unwrap();
    within(async {
        while old.producer.status().control_active != Some(stop.accepted().revision) {
            while h.try_output().is_some() {}
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    old.producer.request_shutdown();
    for ticket in [&stop, &start] {
        let done = result(&h, ticket).await;
        assert_eq!(done.result, Err(producer::Error::Closed));
    }
    drop(held);
    let replacement = within(async {
        loop {
            let g = ready(&h).await;
            if g.id != old.id {
                return g;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    // Desired state survives replacement; the old explicit requests retain
    // their Closed receipts and are never resubmitted to the new generation.
    assert!(replacement.producer.status().enabled);
    assert_eq!(
        replacement.producer.status().options,
        control::Options::default()
    );
    assert_eq!(replacement.producer.status().control_retained, 0);
    assert_eq!(
        stop.try_result().unwrap().unwrap().result,
        Err(producer::Error::Closed)
    );
    assert_eq!(
        start.try_result().unwrap().unwrap().result,
        Err(producer::Error::Closed)
    );
    let strict = h.control(control::Command::Stop).unwrap();
    result(&h, &strict).await;
    let strict = h
        .control(control::Command::Start(control::Options {
            strictly_follow_top: Some(true),
        }))
        .unwrap();
    result(&h, &strict).await;
    within(
        h.workers()
            .unwrap()
            .restart(workers::Child::Admission, 1)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    root_ready(&h, 2).await;
    let rebound = ready(&h).await;
    assert!(rebound.producer.status().enabled && rebound.producer.status().options.strict());
    assert!(committed.result.as_ref().unwrap().options.strict());
    assert!(db.view().unwrap().canonical_key(1).unwrap().is_none());
    let exit = running.shutdown().await.unwrap();
    assert_root_joined(&exit);
    assert!(exit.status.failure.is_none(), "{:?}", exit.status);
    drop((old, replacement, rebound));
    assert_eq!(snapshots.live_snapshots(), 0);
}

#[tokio::test]
async fn controls_preserve_promotion_of_a_committed_prefix_before_stopped_manual_micro() {
    let lab = Lab::new();
    let p = prepared(&lab, false);
    let tx = transaction(&p);
    let db = p.configured().chain().database().clone();
    let snapshots = p.snapshots().clone();
    let mut cfg = root_config(&lab);
    let mut mining = producer::mining::Config::new(AccountPublicKey([42; 32]));
    mining.instances.clear();
    cfg.production.mining = Some(mining);
    let (sent, entered) = mpsc::sync_channel(1);
    let (release, recv) = mpsc::channel();
    let pause = Arc::new(ProducerPause {
        armed: false.into(),
        entered: sent,
        release: Mutex::new(Some(recv)),
    });
    let running = root::launch_on_demand(
        p,
        cfg,
        Arc::new(PausedProducerClocks {
            clock: pause.clone(),
            epoch: std::time::Instant::now(),
        }),
        || Ok(Default::default()),
    )
    .unwrap();
    let mut release = Release(Some(release));
    let h = running.handle();
    root_ready(&h, 1).await;
    let key = sealed_candidate(&h, 1).await;
    pause.armed.store(true, Ordering::SeqCst);
    within(async {
        while entered.try_recv().is_err() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    h.workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
        .push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    h.importer()
        .unwrap()
        .import_created_key(key.clone(), key.time, None)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let tickets: Vec<_> = [control::Command::Stop, strict(true), control::Command::Stop]
        .into_iter()
        .map(|c| h.control(c).unwrap())
        .collect();
    assert!(tickets.iter().all(|t| t.try_result().unwrap().is_none()));
    release.open();
    for ticket in &tickets {
        result(&h, ticket).await.result.as_ref().unwrap();
    }
    let g = ready(&h).await;
    let keys = h
        .workers()
        .unwrap()
        .bindings()
        .keys
        .unwrap()
        .current()
        .unwrap()
        .info()
        .keys;
    assert_eq!(keys.signing.0, key.miner);
    assert_ne!(keys.candidate.0, key.miner);
    assert!(!g.producer.status().enabled && !g.producer.status().leader);
    assert!(db.view().unwrap().location(tx.hash()).unwrap().is_none());
    let micro = h.commands().unwrap().client.submit(Command::Micro).unwrap();
    let done = shared_result(&h, &micro).await;
    assert!(done.result.as_ref().unwrap().command.result.is_ok());
    assert!(db.view().unwrap().location(tx.hash()).unwrap().is_some());
    let exit = running.shutdown().await.unwrap();
    assert_root_joined(&exit);
    assert!(exit.status.failure.is_none(), "{:?}", exit.status);
    drop(g);
    assert_eq!(snapshots.live_snapshots(), 0);
}

#[tokio::test]
async fn coalesced_desired_updates_cannot_cross_explicit_start_requests() {
    let lab = Lab::new();
    let p = prepared(&lab, false);
    let db = p.configured().chain().database().clone();
    let mut cfg = root_config(&lab);
    let mut mining = producer::mining::Config::new(AccountPublicKey([42; 32]));
    mining.instances.clear();
    cfg.production.mining = Some(mining);
    let (sent, entered) = mpsc::sync_channel(1);
    let (release, recv) = mpsc::channel();
    let pause = Arc::new(ProducerPause {
        armed: false.into(),
        entered: sent,
        release: Mutex::new(Some(recv)),
    });
    let running = root::launch_on_demand(
        p,
        cfg,
        Arc::new(PausedProducerClocks {
            clock: pause.clone(),
            epoch: std::time::Instant::now(),
        }),
        || Ok(Default::default()),
    )
    .unwrap();
    let mut release = Release(Some(release));
    let h = running.handle();
    root_ready(&h, 1).await;
    let g = ready(&h).await;
    pause.armed.store(true, Ordering::SeqCst);
    within(async {
        while entered.try_recv().is_err() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    h.set_enabled(true).unwrap();
    let ignored = h.control(strict(true)).unwrap();
    h.set_enabled(false).unwrap();
    let applied = h.control(strict(true)).unwrap();
    // Only these adjacent updates may collapse. Removing the earlier true
    // would make the first explicit start incorrectly replace its options.
    h.set_enabled(false).unwrap();
    h.set_enabled(true).unwrap();
    assert!(ignored.try_result().unwrap().is_none());
    assert!(applied.try_result().unwrap().is_none());
    release.open();
    let ignored = result(&h, &ignored).await;
    let applied = result(&h, &applied).await;
    assert_eq!(
        ignored.result.as_ref().unwrap().options.strictly_follow_top,
        Some(false)
    );
    assert_eq!(
        applied.result.as_ref().unwrap().options.strictly_follow_top,
        Some(true)
    );
    let current = ready(&h).await;
    assert!(current.producer.status().enabled && current.producer.status().options.strict());
    assert!(db.view().unwrap().canonical_key(1).unwrap().is_none());
    let exit = running.shutdown().await.unwrap();
    assert_root_joined(&exit);
    assert!(exit.status.failure.is_none(), "{:?}", exit.status);
    drop((g, current));
}
