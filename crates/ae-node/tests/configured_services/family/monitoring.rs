use super::*;
use ae_node::monitor;
use ae_tx::TransactionLeaf;

fn config(autostart: bool, secret: bool) -> Value {
    // payer() below is owned deterministic development fixture material.
    let mut bytes = vec![41; 32];
    bytes.extend(payer().public_key().0);
    json!({"active":true,"publisher":{
        "pubkey":api::encode(ApiType::AccountPubkey,&payer().public_key().0),
        "privkey":if secret { api::encode(ApiType::Signature,&bytes) } else { String::new() },
        "autostart":autostart,"amount":20_000,"ttl":2,"interval":3_600_000
    }})
}
fn prepared(lab: &Lab, persist: bool, monitoring: Value) -> (node::Prepared, node::Settings) {
    prepared_with_metrics(lab, persist, monitoring, true)
}
fn prepared_with_metrics(
    lab: &Lab,
    persist: bool,
    monitoring: Value,
    metrics: bool,
) -> (node::Prepared, node::Settings) {
    prepared_with_metrics_and_nonce_offset(lab, persist, monitoring, metrics, None)
}
fn prepared_with_metrics_and_nonce_offset(
    lab: &Lab,
    persist: bool,
    monitoring: Value,
    metrics: bool,
    nonce_offset: Option<u64>,
) -> (node::Prepared, node::Settings) {
    let mut value = json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":persist,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "metrics":{"host":"127.0.0.1","port":0},
        "monitoring":monitoring
    });
    if let Some(offset) = nonce_offset {
        value["mempool"] = json!({"nonce_offset":offset});
    }
    let cfg = Configuration::from_value(value).unwrap();
    let ctx = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let resolved = cfg.resolve(&ctx).unwrap();
    let open = configured::Prepared::load(
        &resolved,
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
    let mut settings = commands(lab);
    if nonce_offset.is_some() {
        // This fixture supplies its own worker settings, so bind the actual
        // resolved nonce policy without changing its other runtime settings.
        let policy = ae_node::configuration::runtime::pool_policy(&resolved).unwrap();
        let node::Settings::OnDemand(on_demand) = &mut settings else {
            unreachable!("on-demand monitor fixture");
        };
        on_demand.config.workers.pool.policy.nonce_offset = policy.nonce_offset;
    }
    if metrics {
        p.configure_metrics(&resolved, &mut settings).unwrap();
    }
    (p, settings)
}
async fn observed(
    monitor: &monitor::Handle,
    label: &str,
    mut condition: impl FnMut(&monitor::Status) -> bool,
) {
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        while !condition(&monitor.status()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(result.is_ok(), "{label}: {:?}", monitor.status());
}
async fn blocks(h: &node::Handle, count: i64, kind: Kind) {
    let request = h
        .commands()
        .unwrap()
        .client
        .submit(Command::Blocks { count, kind })
        .unwrap();
    let done = within(async {
        let waiting = request.wait();
        tokio::pin!(waiting);
        loop {
            tokio::select! {
                result=&mut waiting=>break result.unwrap(),
                _=tokio::time::sleep(Duration::from_millis(2))=>while h.try_output().is_some() {},
            }
        }
    })
    .await;
    assert!(
        done.result.as_ref().unwrap().command.result.is_ok(),
        "{:?}",
        done
    );
}
fn metric(h: &node::Handle, suffix: &str) -> num_bigint::BigInt {
    use ae_sync::{
        observe::{
            registry::{Reading, Value},
            reporter::Points,
        },
        routing::Part,
    };
    let name = ["ae", "epoch", "aemon"]
        .into_iter()
        .chain(suffix.split('.'))
        .map(Part::atom)
        .collect();
    let Reading::Values(values) = h
        .metrics()
        .unwrap()
        .registry()
        .unwrap()
        .get_value(&name, &Points::default_points())
        .unwrap()
    else {
        panic!("enabled metric expected")
    };
    let Value::Integer(value) = &values[0].1 else {
        panic!("integer metric expected")
    };
    value.clone()
}

#[tokio::test]
async fn configured_monitor_publishes_real_self_spend_confirms_and_expires_with_owned_shutdown() {
    for persist in [false, true] {
        let lab = Lab::new();
        let (p, settings) = prepared(&lab, persist, config(true, true));
        let db = p.configured().chain().database().clone();
        let network = p.configured().chain().settings().profile().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().expect("configured monitoring");
        observed(&monitor, "automatic publication", |s| s.submitted == 1).await;
        monitor.stop_publishing().unwrap();
        observed(&monitor, "publisher stop", |s| !s.publishing).await;
        let first = monitor.status().last_transaction.unwrap();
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
        let txs = pool.peek(10, None, None).unwrap().await.unwrap();
        let first_tx = txs.iter().find(|s| s.hash() == first).unwrap();
        let TransactionLeaf::Spend(spend) = first_tx.transaction().leaf() else {
            panic!("monitor spend")
        };
        assert_eq!(spend.sender(), payer().public_key());
        assert_eq!(spend.recipient().value, payer().public_key().0);
        assert_eq!(spend.amount(), &20_000.into());
        assert_eq!(spend.nonce(), &1.into());
        // Native candidate selection requires height < ttl; a genesis ttl1
        // publication cannot enter the first height1 microblock.
        assert_eq!(spend.ttl(), &2.into());
        let pricing = first_tx
            .transaction()
            .view()
            .pricing(&1.into(), ae_protocol::Protocol::Ceres);
        let fee = num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, spend.fee().as_bytes());
        assert!(
            fee >= pricing.minimum_fee,
            "publication also covers the synthetic fork at height1"
        );
        assert!(
            std::str::from_utf8(spend.payload())
                .unwrap()
                .starts_with("0:kh_")
        );
        assert!(
            first_tx
                .verify_signers(
                    &[payer().public_key()],
                    &network,
                    ae_protocol::Protocol::Roma,
                    false
                )
                .is_ok()
        );
        assert_eq!(metric(&h, "publisher.post_tx.success"), 1.into());
        blocks(&h, 2, Kind::Any).await;
        blocks(&h, 1, Kind::Key).await;
        observed(&monitor, "first confirmation", |s| s.confirmed == 1).await;
        assert!(db.view().unwrap().location(first).unwrap().is_some());
        assert_eq!(monitor.status().queued, 0);
        assert_eq!(monitor.status().expired, 0);
        assert!(monitor.status().generations >= 2);

        // Submit another real transaction, then produce only key blocks. It
        // remains unconfirmed until the strict native ttl < height boundary.
        let second = monitor.single_transaction().await.unwrap();
        assert_eq!(monitor.status().submitted, 2);
        assert_eq!(monitor.status().queued, 1);
        blocks(&h, 3, Kind::Key).await;
        observed(&monitor, "generation at ttl equality", |s| {
            s.revision == Some(db.view().unwrap().status().revision)
        })
        .await;
        assert_eq!(monitor.status().expired, 0);
        blocks(&h, 1, Kind::Key).await;
        observed(&monitor, "strict later expiry", |s| s.expired == 1).await;
        assert_eq!(monitor.status().queued, 0);
        assert!(db.view().unwrap().location(second).unwrap().is_none());
        assert_eq!(metric(&h, "publisher.post_tx.success"), 2.into());
        assert_eq!(monitor.status().metric_errors, 0);
        assert_eq!(monitor.status().last_error, None);
        let final_chain = db.view().unwrap().status();
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().joined && !monitor.status().running);
        assert_eq!(
            monitor.single_transaction().await,
            Err(monitor::Error::Closed)
        );
        drop((h, pool, db));
        if persist {
            let (reopened, _) = prepared(&lab, true, config(false, true));
            let database = reopened.configured().chain().database();
            assert_eq!(database.view().unwrap().status(), final_chain);
            assert!(database.view().unwrap().location(first).unwrap().is_some());
        }
    }
}

#[tokio::test]
async fn configured_monitor_requires_explicit_activation_and_keeps_public_only_observation() {
    for monitoring in [json!({}), config(true, false)] {
        let lab = Lab::new();
        let active = monitoring.get("active").is_some();
        let (p, settings) = prepared(&lab, false, monitoring);
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        if active {
            let monitor = h.monitoring().unwrap();
            observed(&monitor, "public-only observer initialization", |s| {
                s.revision.is_some()
            })
            .await;
            assert_eq!(monitor.status().submitted, 0);
            assert!(!monitor.status().publishing);
            assert_eq!(
                monitor.single_transaction().await,
                Err(monitor::Error::NoSigningKey)
            );
            blocks(&h, 2, Kind::Key).await;
            observed(&monitor, "public-only generation observation", |s| {
                s.generations >= 2
            })
            .await;
            assert_eq!(monitor.status().submitted, 0);
        } else {
            assert!(h.monitoring().is_none());
        }
        assert!(within(running.shutdown()).await.unwrap().status().joined);
    }
}

#[tokio::test]
async fn configured_monitor_retains_a_delayed_admission_receipt_until_completion_and_shutdown() {
    use ae_chain::instrumentation::{self, Counter};
    use std::sync::{Mutex, mpsc};
    struct Gate {
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Mutex<mpsc::Receiver<()>>,
        pushes: AtomicU64,
    }
    impl instrumentation::Sink for Gate {
        fn event(&self, event: instrumentation::Event) {
            if event == instrumentation::Event::Counter(Counter::PoolPush, 1) {
                self.pushes.fetch_add(1, Ordering::Relaxed);
                if let Some(entered) = self.entered.lock().unwrap().take() {
                    let _ = entered.send(());
                    self.release
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                }
            }
        }
        fn start(&self, _: instrumentation::Stage) -> Option<Box<dyn instrumentation::Span>> {
            None
        }
    }
    struct Release(Option<mpsc::Sender<()>>);
    impl Drop for Release {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }
    for shutdown in [false, true] {
        let lab = Lab::new();
        let (p, settings) = prepared_with_metrics(&lab, true, config(false, true), false);
        let db = p.configured().chain().database().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "delayed-receipt observer initialization", |s| {
            s.revision.is_some()
        })
        .await;
        let (entered, wait) = tokio::sync::oneshot::channel();
        let (release, receiver) = mpsc::channel();
        let gate = Arc::new(Gate {
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(receiver),
            pushes: AtomicU64::new(0),
        });
        // The publisher submits through the actual pool and durable database
        // owned by this tiny node; no metric exporter is bound in this case.
        let binding = db.instrumentation().bind(gate.clone()).unwrap();
        let release = Release(Some(release));
        let client = monitor.clone();
        let submitted = tokio::spawn(async move { client.single_transaction().await });
        within(wait).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2100)).await;
        assert!(
            !submitted.is_finished(),
            "accepted receipt must outlive observation timeout"
        );
        assert_eq!(monitor.status().submitted, 0);
        assert_eq!(gate.pushes.load(Ordering::Relaxed), 1);
        if shutdown {
            h.request_shutdown();
        }
        drop(release);
        let hash = within(submitted).await.unwrap().unwrap();
        assert_eq!(monitor.status().submitted, 1);
        assert_eq!(monitor.status().queued, 1);
        assert_eq!(monitor.status().last_transaction, Some(hash));
        assert_eq!(gate.pushes.load(Ordering::Relaxed), 1);
        assert_eq!(
            db.pool_view().unwrap().location(hash).unwrap(),
            ae_mempool::pool::Location::Pool
        );
        drop(binding);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().joined);
        assert_eq!(monitor.status().failure, None);
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn configured_monitor_resumes_after_observer_lag_over_explicit_rollback() {
    use ae_chain::repository::rollback;
    for persist in [false, true] {
        let lab = Lab::new();
        let (p, settings) = prepared_with_metrics(&lab, persist, config(false, true), false);
        let db = p.configured().chain().database().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "rollback observer initialization", |s| {
            s.revision.is_some()
        })
        .await;
        let first = monitor.single_transaction().await.unwrap();
        let before = db.view().unwrap().status().revision;
        let mut held = monitor.observation_probe().hold_next();
        within(held.entered()).await.unwrap();
        blocks(&h, 2, Kind::Any).await;
        assert!(db.view().unwrap().location(first).unwrap().is_some());
        // The memory case puts the removal witness beyond one 64-entry
        // observation batch; the persistent case exercises durable rollback.
        if !persist {
            blocks(&h, 65, Kind::Key).await;
        }
        let old = db
            .view()
            .unwrap()
            .event(before + 1)
            .unwrap()
            .unwrap()
            .new_tip;
        assert!(db.view().unwrap().block(old).unwrap().is_some());
        db.rollback(rollback::Target::Height(0), Default::default())
            .unwrap();
        let view = db.view().unwrap();
        let rolled = view.status().revision;
        assert!(view.block(old).unwrap().is_none());
        assert!(view.event(rolled).unwrap().unwrap().removed.contains(&old));
        if !persist {
            assert!(rolled - before > 64);
        }
        let genesis = view.canonical_key(0).unwrap().unwrap();
        drop(view);
        let parent = h.status();
        assert!(parent.ready, "{parent:?}");
        assert_eq!(h.importer().unwrap().cached_height(), None);
        // Rollback invalidates the importer's derived height cache. The actual
        // canonical snapshot is already readable and must permit observation
        // without an unrelated current() query reseeding that cache.
        let snapshot = ae_storage::snapshots::Owner::current(&db)
            .unwrap()
            .view()
            .unwrap();
        assert_eq!(snapshot.value.status().revision, rolled);
        assert_eq!(snapshot.value.status().tip, Some(genesis));
        assert_eq!(
            snapshot
                .value
                .require_header(genesis)
                .unwrap()
                .common()
                .height,
            0
        );
        drop(snapshot);
        assert_eq!(h.importer().unwrap().cached_height(), None);
        held.release().unwrap();
        observed(&monitor, "rollback resynchronization", |s| {
            s.revision == Some(rolled)
        })
        .await;
        let status = monitor.status();
        assert_eq!(h.importer().unwrap().cached_height(), None);
        assert_eq!(status.rollback_recoveries, 1);
        assert_eq!(status.last_rollback_witness, Some(rolled));
        assert_eq!(status.skipped_observations, rolled - before);
        assert!(status.skipped_observations <= status.recovery_lookahead_limit);
        assert!(!status.recovery_pending);
        assert_eq!(
            (status.confirmed, status.expired, status.generations),
            (0, 0, 0)
        );
        assert_eq!(
            status.queued, 1,
            "rollback resync preserves the publisher TTL queue"
        );
        assert_eq!(status.last_error, None);

        blocks(&h, 1, Kind::Key).await;
        let second = monitor.single_transaction().await.unwrap();
        assert_ne!(first, second, "new height is part of publisher payload");
        blocks(&h, 1, Kind::Micro).await;
        blocks(&h, 1, Kind::Key).await;
        observed(&monitor, "replacement-chain confirmation", |s| {
            s.confirmed == 1
        })
        .await;
        assert!(db.view().unwrap().location(second).unwrap().is_some());
        assert_eq!(monitor.status().queued, 1);
        assert_eq!(monitor.status().expired, 0);
        blocks(&h, 1, Kind::Key).await;
        observed(&monitor, "rollback queue ttl equality", |s| {
            s.revision == Some(db.view().unwrap().status().revision)
        })
        .await;
        assert_eq!(monitor.status().expired, 0);
        blocks(&h, 1, Kind::Key).await;
        observed(&monitor, "rollback queue strict expiry", |s| s.expired == 1).await;
        assert_eq!(monitor.status().queued, 0);
        assert_eq!(monitor.status().submitted, 2);
        assert_eq!(monitor.status().rollback_recoveries, 1);
        assert_eq!(monitor.status().last_error, None);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().joined);
    }
}

#[cfg(feature = "test-support")]
#[path = "monitor_lifecycle.rs"]
mod ownership;

#[cfg(feature = "test-support")]
#[path = "monitor_observation.rs"]
mod observation_retry;

#[path = "monitoring/logging.rs"]
mod logging;
