use super::*;
use ae_node::operational_log::{Handle as Log, Level, Limits, Owner, Settings, Sink};
use ae_sync::{
    observe::registry::Kind as MetricKind,
    routing::{Name, Part},
};

fn name(suffix: &str) -> Name {
    ["ae", "epoch", "aemon"]
        .into_iter()
        .chain(suffix.split('.'))
        .map(Part::atom)
        .collect()
}
fn messages(log: &Log) -> Vec<String> {
    std::fs::read_to_string(log.settings().root.join(Sink::General.filename()))
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            assert_eq!(row["level"], "error");
            assert_eq!(row["sink"], Sink::General.filename());
            row["message"].as_str().unwrap().to_owned()
        })
        .collect()
}
async fn caught_up(monitor: &monitor::Handle, db: &ae_storage::Database) {
    let revision = db.view().unwrap().status().revision;
    observed(monitor, "metric error event consumed", |s| {
        s.revision == Some(revision)
    })
    .await;
}

#[tokio::test]
async fn configured_monitor_logs_observer_and_publisher_errors_without_stopping_work() {
    for persist in [false, true] {
        let lab = Lab::new();
        let mut configuration = config(false, true);
        configuration["publisher"]["fee"] = json!(100_000_000_000_000u64);
        let (mut prepared, settings) = prepared(&lab, persist, configuration);
        let db = prepared.configured().chain().database().clone();
        let logger = Owner::open(
            Settings {
                root: lab.0.join("monitor-log"),
                level: None,
                hwm: None,
                history_layout: None,
            },
            Limits {
                console: false,
                ..Default::default()
            },
        )
        .unwrap();
        let log = logger.handle();
        prepared.configure_monitor_logging(Some(log.clone()));
        let running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "monitor baseline", |s| s.revision.is_some()).await;
        let registry = h.metrics().unwrap().registry().unwrap();
        let difficulty = name("chain.top.difficulty");
        within(registry.delete(&difficulty).unwrap()).await.unwrap();
        blocks(&h, 1, Kind::Key).await;
        caught_up(&monitor, &db).await;
        assert_eq!(monitor.status().metric_errors, 1);
        within(log.flush()).await.unwrap();
        assert_eq!(
            messages(&log),
            [
                "Monitoring metric update failed: ae.epoch.aemon.chain.top.difficulty; error = NotFound"
            ]
        );

        within(
            registry
                .ensure(&difficulty, MetricKind::Gauge, true)
                .unwrap(),
        )
        .await
        .unwrap();
        let forks = name("forks.micro.count");
        within(registry.delete(&forks).unwrap()).await.unwrap();
        within(registry.ensure(&forks, MetricKind::Gauge, true).unwrap())
            .await
            .unwrap();
        // single_tx does not start the publisher. It must neither retry
        // observer registration on the conflicting gauge nor create its own
        // counters. A missing success counter cannot undo the accepted spend.
        let success = name("publisher.post_tx.success");
        assert!(matches!(
            registry.metric_info(&success),
            Err(ae_sync::observe::registry::Error::NotFound)
        ));
        let transaction = within(monitor.single_transaction()).await.unwrap();
        observed(&monitor, "publisher metric failure retained", |s| {
            s.metric_errors == 2
        })
        .await;
        assert_eq!(
            (monitor.status().submitted, monitor.status().queued),
            (1, 1)
        );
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
        let pending = within(pool.peek(10, None, None).unwrap()).await.unwrap();
        let signed = pending.iter().find(|tx| tx.hash() == transaction).unwrap();
        let TransactionLeaf::Spend(spend) = signed.transaction().leaf() else {
            panic!("real monitor spend");
        };
        assert_eq!(spend.sender(), payer().public_key());
        assert_eq!(spend.nonce(), &1.into());
        assert!(matches!(
            registry.metric_info(&success),
            Err(ae_sync::observe::registry::Error::NotFound)
        ));
        within(log.flush()).await.unwrap();
        assert_eq!(
            messages(&log),
            [
                "Monitoring metric update failed: ae.epoch.aemon.chain.top.difficulty; error = NotFound",
                "Monitoring metric update failed: ae.epoch.aemon.publisher.post_tx.success; error = NotFound",
            ]
        );
        within(registry.delete(&forks).unwrap()).await.unwrap();
        within(registry.ensure(&forks, MetricKind::Counter, true).unwrap())
            .await
            .unwrap();
        within(registry.delete(&difficulty).unwrap()).await.unwrap();
        let mut filtered = log.settings();
        filtered.level = Some(Level::None);
        log.configure(filtered).unwrap();
        blocks(&h, 1, Kind::Key).await;
        caught_up(&monitor, &db).await;
        assert_eq!(monitor.status().metric_errors, 3);
        assert_eq!(log.status().filtered, 1);
        let closed = within(logger.shutdown()).await.unwrap();
        assert!(closed.joined && !closed.accepting);
        assert_eq!((closed.accepted, closed.written), (2, 2));
        // Logging is now actually closed while the same real monitor still
        // consumes a committed key. No retry, recreation or worker stop occurs.
        blocks(&h, 1, Kind::Key).await;
        caught_up(&monitor, &db).await;
        let status = monitor.status();
        assert_eq!(status.metric_errors, 4);
        assert_eq!(
            (
                status.submitted,
                status.queued,
                status.confirmed,
                status.expired
            ),
            (1, 1, 0, 0)
        );
        assert_eq!(status.failure, None);
        assert_eq!(status.last_error, None);
        assert_eq!(messages(&log).len(), 2);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().joined);
    }
}

#[tokio::test]
async fn periodic_publisher_reports_an_absent_balance_without_creating_a_counter() {
    let lab = Lab::new();
    lab.write("alloc.json", b"{}");
    let (mut prepared, settings) = prepared(&lab, false, config(true, true));
    let logger = Owner::open(
        Settings {
            root: lab.0.join("absent-balance-log"),
            level: None,
            hwm: None,
            history_layout: None,
        },
        Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let log = logger.handle();
    prepared.configure_monitor_logging(Some(log.clone()));
    let running = prepared
        .launch(settings, || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    // Periodic publication checks balance before posting. A single
    // transaction has no balance read and cannot exercise this path.
    observed(&monitor, "periodic publication completed", |s| {
        s.publication_attempts > 0
            && !s.publication_in_flight
            && (s.submitted > 0 || s.last_error.is_some())
    })
    .await;
    let status = monitor.status();
    assert!(status.running && status.publishing && status.failure.is_none());
    // The missing account selects nonce zero. Admission accepts this
    // spend, so only the earlier balance update reports a missing metric.
    assert_eq!(status.submitted, 1);
    assert_eq!(status.last_error, None);
    assert_eq!(metric(&h, "publisher.post_tx.success"), 1.into());
    assert_eq!(status.metric_errors, 1);
    let registry = h.metrics().unwrap().registry().unwrap();
    assert!(matches!(
        registry.metric_info(&name("publisher.post_tx.error")),
        Err(ae_sync::observe::registry::Error::NotFound)
    ));
    assert!(matches!(
        registry.metric_info(&name("publisher.balance.not_found")),
        Err(ae_sync::observe::registry::Error::NotFound)
    ));
    assert!(registry.metric_info(&name("publisher.balance")).is_ok());
    within(log.flush()).await.unwrap();
    assert_eq!(
        messages(&log),
        [
            "Monitoring metric update failed: ae.epoch.aemon.publisher.balance.not_found; error = NotFound"
        ]
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(within(logger.shutdown()).await.unwrap().joined);
}
