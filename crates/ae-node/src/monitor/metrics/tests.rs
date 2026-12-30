use super::*;
use crate::operational_log::{Limits, Owner, Settings};
use ae_sync::observe::{registry::Reading, reporter::Points};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-monitor-metrics-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn settings(&self, level: Option<Level>) -> Settings {
        Settings {
            root: self.0.clone(),
            level,
            hwm: None,
            history_layout: None,
        }
    }
    fn messages(&self) -> Vec<String> {
        std::fs::read_to_string(self.0.join(Sink::General.filename()))
            .unwrap()
            .lines()
            .map(|line| {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                assert_eq!(row["level"], "error");
                assert_eq!(row["sink"], Sink::General.filename());
                row["message"].as_str().unwrap().to_owned()
            })
            .collect()
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}
fn registry() -> registry::Owner {
    registry::Owner::spawn(Arc::new(registry::Store::new(Default::default()).unwrap())).unwrap()
}
fn installed(client: Option<registry::Client>, logging: Option<Handle>) -> Metrics {
    let mut metrics = Metrics::attach(client, logging);
    metrics.install().unwrap();
    metrics
}
fn integer(client: &registry::Client, suffix: &str) -> BigInt {
    let Reading::Values(values) = client
        .get_value(&name(suffix), &Points::default_points())
        .unwrap()
    else {
        panic!("enabled scalar metric");
    };
    let Value::Integer(value) = &values[0].1 else {
        panic!("integer metric");
    };
    value.clone()
}

#[tokio::test]
async fn registry_failures_log_exact_action_and_metric_and_preserve_good_updates() {
    let dir = Directory::new();
    let logger = Owner::open(
        dir.settings(None),
        Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let log = logger.handle();
    let mut registry = registry();
    let client = registry.client();
    within(
        client
            .ensure(&name("forks.micro.count"), Kind::Gauge, true)
            .unwrap(),
    )
    .await
    .unwrap();
    let worker_client = client.clone();
    let worker_log = log.clone();
    // A type mismatch aborts this installation. A new attempt after the
    // conflicting entry has been removed can reuse the earlier metrics.
    let mut metrics = within(tokio::task::spawn_blocking(move || {
        let mut metrics = Metrics::attach(Some(worker_client), Some(worker_log));
        assert_eq!(
            metrics.install(),
            Err(crate::monitor::Error::StartupMetricConflict(
                "forks.micro.count"
            ))
        );
        metrics
    }))
    .await
    .unwrap();
    assert_eq!(metrics.errors, 1);
    assert_eq!(
        client.metric_info(&name("chain.top.difficulty")),
        Err(registry::Error::NotFound)
    );
    within(client.delete(&name("forks.micro.count")).unwrap())
        .await
        .unwrap();
    let mut metrics = within(tokio::task::spawn_blocking(move || {
        metrics.install().unwrap();
        metrics.start_publisher().unwrap();
        metrics
    }))
    .await
    .unwrap();
    within(client.delete(&name("chain.top.difficulty")).unwrap())
        .await
        .unwrap();
    metrics.value("chain.top.difficulty", 7);
    metrics.value("publisher.post_tx.success", 1);
    assert_eq!(metrics.errors, 2);
    assert_eq!(integer(&client, "publisher.post_tx.success"), 1.into());
    let done = within(logger.shutdown()).await.unwrap();
    assert!(done.joined && !done.running);
    assert_eq!(
        (done.accepted, done.written, done.failed_records),
        (2, 2, 0)
    );
    assert_eq!(
        dir.messages(),
        [
            "Monitoring metric create failed: ae.epoch.aemon.forks.micro.count; error = TypeMismatch",
            "Monitoring metric update failed: ae.epoch.aemon.chain.top.difficulty; error = NotFound",
        ]
    );
    within(registry.finish()).await;
    assert!(client.info().joined);
}

#[tokio::test]
async fn filtered_and_closed_output_preserve_metric_error_accounting() {
    let dir = Directory::new();
    let logger = Owner::open(
        dir.settings(Some(Level::None)),
        Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let log = logger.handle();
    let mut registry = registry();
    let client = registry.client();
    within(
        client
            .ensure(&name("publisher.post_tx.success"), Kind::Counter, true)
            .unwrap(),
    )
    .await
    .unwrap();
    let mut metrics = Metrics {
        client: Some(client.clone()),
        logging: Some(log.clone()),
        errors: 0,
    };
    metrics.value("chain.top.difficulty", 10);
    metrics.value("publisher.post_tx.success", 1);
    assert_eq!(metrics.errors, 1);
    assert_eq!(integer(&client, "publisher.post_tx.success"), 1.into());
    assert_eq!(log.status().filtered, 1);
    let done = within(logger.shutdown()).await.unwrap();
    assert!(done.joined && !done.accepting);
    metrics.value("chain.top.difficulty", 11);
    metrics.value("publisher.post_tx.success", 1);
    assert_eq!(metrics.errors, 2);
    assert_eq!(integer(&client, "publisher.post_tx.success"), 2.into());
    assert_eq!((log.status().accepted, log.status().written), (0, 0));
    assert!(dir.messages().is_empty());
    metrics.logging = None;
    metrics.value("chain.top.difficulty", 12);
    metrics.value("publisher.post_tx.success", 1);
    assert_eq!(metrics.errors, 3);
    assert_eq!(integer(&client, "publisher.post_tx.success"), 3.into());
    within(registry.finish()).await;
    assert!(client.info().joined);
}

#[tokio::test]
async fn missing_publisher_balance_updates_only_an_existing_error_counter() {
    let dir = Directory::new();
    let logger = Owner::open(
        dir.settings(None),
        Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let mut registry = registry();
    let client = registry.client();
    let worker = client.clone();
    let log = logger.handle();
    let mut metrics = within(tokio::task::spawn_blocking(move || {
        let mut metrics = installed(Some(worker), Some(log));
        metrics.start_publisher().unwrap();
        metrics
    }))
    .await
    .unwrap();
    assert_eq!(metrics.errors, 0);

    // aemon_metrics:create(publisher) ensures the balance gauge. The atom
    // branch of publisher_balance/1 only tries to update a named counter.
    let missing = "publisher.balance.not_found";
    metrics.value("publisher.balance", 41);
    metrics.value(missing, 1);
    assert_eq!(metrics.errors, 1);
    assert_eq!(
        client.get_value(&name(missing), &Points::default_points()),
        Err(registry::Error::NotFound)
    );
    assert_eq!(integer(&client, "publisher.balance"), 41.into());
    metrics.value("publisher.balance", 23);
    assert_eq!(integer(&client, "publisher.balance"), 23.into());

    within(client.ensure(&name(missing), Kind::Counter, true).unwrap())
        .await
        .unwrap();
    metrics.value(missing, 1);
    metrics.value(missing, 1);
    assert_eq!(integer(&client, missing), 2.into());
    assert_eq!(metrics.errors, 1);
    let done = within(logger.shutdown()).await.unwrap();
    assert!(done.joined && !done.running);
    assert_eq!(
        dir.messages(),
        [
            "Monitoring metric update failed: ae.epoch.aemon.publisher.balance.not_found; error = NotFound"
        ]
    );
    within(registry.finish()).await;
    assert!(client.info().joined);
}

#[tokio::test]
async fn publisher_post_failures_update_only_the_native_reason_counter() {
    use crate::monitor::Error;
    use ae_mempool::pool::Error as Policy;
    use ae_storage::pool::{Failure, worker};

    let mut registry = registry();
    let client = registry.client();
    let worker_client = client.clone();
    let mut metrics = within(tokio::task::spawn_blocking(move || {
        let mut metrics = installed(Some(worker_client), None);
        metrics.start_publisher().unwrap();
        metrics
    }))
    .await
    .unwrap();
    let rejected = |e| Error::Pool(worker::Error::Service(Failure::Policy(e)));
    metrics.post_failure(&rejected(Policy::NonceTooLow));
    metrics.post_failure(&rejected(Policy::NonceTooHigh));
    metrics.post_failure(&Error::MaximumFeeAdjustments);
    assert_eq!(
        integer(&client, "publisher.post_tx.nonce_too_low"),
        1.into()
    );
    assert_eq!(
        integer(&client, "publisher.post_tx.nonce_too_high"),
        1.into()
    );
    assert_eq!(
        integer(&client, "publisher.post_tx.max_adjustment"),
        1.into()
    );
    assert_eq!(integer(&client, "publisher.post_tx.success"), 0.into());
    assert_eq!(metrics.errors, 0);

    let generic = "publisher.post_tx.error";
    let expired = "publisher.post_tx.ttl_expired";
    metrics.post_failure(&rejected(Policy::TtlExpired));
    assert_eq!(metrics.errors, 1);
    for suffix in [generic, expired] {
        assert_eq!(
            client.get_value(&name(suffix), &Points::default_points()),
            Err(registry::Error::NotFound)
        );
    }
    // An independently registered generic counter must never collect TTL errors.
    within(client.ensure(&name(generic), Kind::Counter, true).unwrap())
        .await
        .unwrap();
    metrics.value(generic, 1);
    metrics.post_failure(&rejected(Policy::TtlExpired));
    assert_eq!(metrics.errors, 2);
    within(client.ensure(&name(expired), Kind::Counter, true).unwrap())
        .await
        .unwrap();
    metrics.post_failure(&rejected(Policy::TtlExpired));
    metrics.post_failure(&rejected(Policy::ResourceLimit));
    metrics.post_failure(&rejected(Policy::NotFound));
    metrics.post_failure(&Error::Pool(worker::Error::Timeout));
    assert_eq!(integer(&client, generic), 1.into());
    assert_eq!(integer(&client, expired), 1.into());
    assert_eq!(metrics.errors, 2);
    within(registry.finish()).await;
    assert!(client.info().joined);
}

#[tokio::test]
async fn observer_installs_ttl_and_generation_metrics_before_publisher_start() {
    let mut registry = registry();
    let client = registry.client();
    let worker = client.clone();
    let mut metrics = within(tokio::task::spawn_blocking(move || {
        installed(Some(worker), None)
    }))
    .await
    .unwrap();

    for suffix in [
        "chain.top.difficulty",
        "gen_stats.tx.monitoring",
        "publisher.queue.size",
        "publisher.queue.ttl_expired",
    ] {
        assert!(client.metric_info(&name(suffix)).is_ok(), "{suffix}");
    }
    for suffix in [
        "publisher.balance",
        "publisher.post_tx.success",
        "publisher.post_tx.max_adjustment",
        "publisher.post_tx.nonce_too_low",
        "publisher.post_tx.nonce_too_high",
    ] {
        assert_eq!(
            client.metric_info(&name(suffix)),
            Err(registry::Error::NotFound),
            "{suffix}"
        );
    }
    // single_tx can finish before start. An absent success counter is
    // reported without creating it or interrupting the queue observations.
    metrics.value("publisher.post_tx.success", 1);
    metrics.value("publisher.queue.size", 1);
    assert_eq!(metrics.errors, 1);
    assert_eq!(
        client.metric_info(&name("publisher.post_tx.success")),
        Err(registry::Error::NotFound)
    );
    within(registry.finish()).await;
    assert!(client.info().joined);
}

#[tokio::test]
async fn publisher_start_only_ensures_its_own_metrics_and_jobs_preserve_deletions() {
    let mut registry = registry();
    let client = registry.client();
    let worker = client.clone();
    let mut metrics = within(tokio::task::spawn_blocking(move || {
        installed(Some(worker), None)
    }))
    .await
    .unwrap();
    let difficulty = name("chain.top.difficulty");
    within(client.delete(&difficulty).unwrap()).await.unwrap();
    let success = "publisher.post_tx.success";
    within(client.ensure(&name(success), Kind::Counter, true).unwrap())
        .await
        .unwrap();
    metrics.value(success, 7);
    let start = |mut metrics: Metrics| {
        tokio::task::spawn_blocking(move || {
            metrics.start_publisher().unwrap();
            metrics
        })
    };
    let mut metrics = within(start(metrics)).await.unwrap();
    assert_eq!(integer(&client, success), 7.into());
    assert_eq!(
        integer(&client, "publisher.post_tx.max_adjustment"),
        0.into()
    );
    let balance = name("publisher.balance");
    assert!(client.metric_info(&balance).is_ok());
    within(client.delete(&balance).unwrap()).await.unwrap();
    let mut job = Metrics::attach(Some(client.clone()), None);
    job.value("publisher.balance", 11);
    assert_eq!(job.errors, 1);
    assert_eq!(client.metric_info(&balance), Err(registry::Error::NotFound));
    metrics.value(success, 1);
    let metrics = within(start(metrics)).await.unwrap();
    assert_eq!(metrics.errors, 0);
    assert_eq!(integer(&client, success), 8.into());
    assert!(client.metric_info(&balance).is_ok());
    assert_eq!(
        client.metric_info(&difficulty),
        Err(registry::Error::NotFound)
    );
    within(registry.finish()).await;
    assert!(client.info().joined);
}

const STARTUP_ORDER: [&str; 17] = [
    "publisher.queue.size",
    "publisher.queue.ttl_expired",
    "forks.micro.count",
    "forks.micro.height",
    "confirmation.delay",
    "block.propagation_time.key",
    "block.propagation_time.micro",
    "block.time_since_prev.key",
    "block.time_since_prev.micro",
    "block.tx.total.micro",
    "block.gas.total.micro",
    "block.gas.per_tx.micro",
    "block.size.per_tx.micro",
    "chain.top.difficulty",
    "gen_stats.tx.total",
    "gen_stats.tx.monitoring",
    "gen_stats.microblocks.total",
];

#[tokio::test]
async fn startup_conflict_ttl_does_not_start_other_observers() {
    startup_conflicts(0..2).await;
}

#[tokio::test]
async fn startup_conflict_on_chain_keeps_only_the_registered_prefix() {
    startup_conflicts(2..14).await;
}

#[tokio::test]
async fn startup_conflict_statistics_ends_at_the_first_wrong_type() {
    startup_conflicts(14..17).await;
}

async fn startup_conflicts(indices: std::ops::Range<usize>) {
    for index in indices {
        let mut registry = registry();
        let client = registry.client();
        let suffix = STARTUP_ORDER[index];
        let other = if suffix == "forks.micro.count" {
            Kind::Gauge
        } else {
            Kind::Counter
        };
        within(client.create(&name(suffix), other, true).unwrap())
            .await
            .unwrap();
        client
            .update(&name(suffix), &Value::Integer(73.into()))
            .unwrap();
        let worker = client.clone();
        let metrics = within(tokio::task::spawn_blocking(move || {
            let mut metrics = Metrics::attach(Some(worker), None);
            assert_eq!(
                metrics.install(),
                Err(crate::monitor::Error::StartupMetricConflict(suffix))
            );
            metrics
        }))
        .await
        .unwrap();
        assert_eq!(metrics.errors, 1);
        assert_eq!(integer(&client, suffix), 73.into());
        for (ordinal, entry) in STARTUP_ORDER.iter().enumerate() {
            let info = client.metric_info(&name(entry));
            if ordinal <= index {
                assert!(info.is_ok(), "missing {entry} at conflict {suffix}");
            } else {
                assert_eq!(
                    info,
                    Err(registry::Error::NotFound),
                    "registered {entry} beyond conflict {suffix}"
                );
            }
        }
        within(registry.finish()).await;
        assert!(client.info().joined);
    }
}

#[tokio::test]
async fn registration_backlog_publisher_keeps_the_first_unadmitted_ensure() {
    registration_backlog(true).await;
}

#[tokio::test]
async fn registration_backlog_statistics_keeps_the_first_unadmitted_ensure() {
    registration_backlog(false).await;
}

async fn registration_backlog(publisher: bool) {
    let mut owner = registry::Owner::spawn(Arc::new(
        registry::Store::new(ae_sync::observe::reporter::Limits {
            requests: 1,
            ..Default::default()
        })
        .unwrap(),
    ))
    .unwrap();
    let client = owner.client();
    let (first, second, error) = if publisher {
        (
            "publisher.balance",
            "publisher.post_tx.success",
            crate::monitor::Error::PublisherMetricConflict("publisher.balance"),
        )
    } else {
        (
            "gen_stats.tx.total",
            "gen_stats.tx.monitoring",
            crate::monitor::Error::StatisticsMetricConflict("gen_stats.tx.total"),
        )
    };
    within(client.create(&name(first), Kind::Counter, true).unwrap())
        .await
        .unwrap();
    credit_released(&client).await;
    client
        .update(&name(first), &Value::Integer(73.into()))
        .unwrap();
    // This real outstanding ticket owns the single shared request credit
    // until its result is consumed, even if the manager has already replied.
    let held = client.ensure(&name(first), Kind::Counter, true).unwrap();
    assert_eq!(client.info().pending, 1);
    let mut metrics = Metrics::attach(Some(client.clone()), None);
    let mut pending = Registration::default();
    let poll = |metrics: &mut Metrics, pending: &mut Registration| {
        if publisher {
            metrics.poll_publisher(
                pending,
                &mut std::task::Context::from_waker(std::task::Waker::noop()),
            )
        } else {
            metrics.poll_registration(pending)
        }
    };
    for _ in 0..3 {
        assert!(
            poll(&mut metrics, &mut pending).is_pending(),
            "registration skipped the full registry"
        );
        assert_eq!((pending.next, metrics.errors), (0, 0));
        assert!(pending.ticket.is_none());
        assert_eq!(client.info().pending, 1);
    }
    within(held).await.unwrap();
    let result = within(async {
        loop {
            if let std::task::Poll::Ready(result) = poll(&mut metrics, &mut pending) {
                break result;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    assert_eq!(result, Err(error));
    assert_eq!(metrics.errors, 1);
    assert_eq!(integer(&client, first), 73.into());
    assert_eq!(
        client.metric_info(&name(second)),
        Err(registry::Error::NotFound)
    );
    credit_released(&client).await;
    assert_eq!(client.info().pending, 0);
    within(owner.finish()).await;
    assert!(client.info().joined);
}

// The task and its reply share a credit. The receiver may wake before the
// task has dropped its own share, so observe release on the registry watch.
async fn credit_released(client: &registry::Client) {
    let mut changes = client.clone();
    within(async {
        while changes.info().pending != 0 {
            changes.changed().await;
        }
    })
    .await;
}

#[tokio::test]
async fn registration_backlog_timeout_prevents_late_admission_for_each_worker() {
    let mut owner = registry::Owner::spawn(Arc::new(
        registry::Store::new(ae_sync::observe::reporter::Limits {
            requests: 1,
            ..Default::default()
        })
        .unwrap(),
    ))
    .unwrap();
    let client = owner.client();
    let mut metrics = Metrics::attach(Some(client.clone()), None);
    for (stage, first) in [
        "publisher.queue.size",
        "publisher.balance",
        "gen_stats.tx.total",
    ]
    .into_iter()
    .enumerate()
    {
        let held = client
            .ensure(&name("test.busy"), Kind::Counter, true)
            .unwrap();
        let mut pending = Registration::default();
        let poll = |metrics: &mut Metrics, pending: &mut Registration| match stage {
            0 => metrics.poll_install(pending),
            1 => metrics.poll_publisher(
                pending,
                &mut std::task::Context::from_waker(std::task::Waker::noop()),
            ),
            _ => metrics.poll_registration(pending),
        };
        assert!(poll(&mut metrics, &mut pending).is_pending());
        let started = pending.started.unwrap();
        assert!(poll(&mut metrics, &mut pending).is_pending());
        assert_eq!(pending.started, Some(started));
        // Advance only this call's age. Let the registry become available
        // before polling again to detect a late admission past the deadline.
        pending.started = Some(started - Duration::from_secs(5));
        within(held).await.unwrap();
        assert_eq!(
            poll(&mut metrics, &mut pending),
            std::task::Poll::Ready(Err(crate::monitor::Error::MetricRegistrationTimeout(first)))
        );
        assert_eq!(metrics.errors, stage as u64 + 1);
        assert_eq!(pending.next, 0);
        credit_released(&client).await;
        assert_eq!(client.info().pending, 0);
        assert_eq!(
            client.metric_info(&name(first)),
            Err(registry::Error::NotFound)
        );
    }
    within(owner.finish()).await;
    assert!(client.info().joined);
}
