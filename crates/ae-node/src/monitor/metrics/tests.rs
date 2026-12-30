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

#[derive(Clone, Copy)]
enum RegistrationGroup {
    Startup,
    Publisher,
    Statistics,
}

impl RegistrationGroup {
    fn first(self) -> &'static str {
        match self {
            Self::Startup => "publisher.queue.size",
            Self::Publisher => "publisher.balance",
            Self::Statistics => "gen_stats.tx.total",
        }
    }
    fn poll(
        self,
        metrics: &mut Metrics,
        pending: &mut Registration,
    ) -> std::task::Poll<Result<(), crate::monitor::Error>> {
        match self {
            Self::Startup => metrics.poll_install(pending),
            Self::Publisher => metrics.poll_publisher(
                pending,
                &mut std::task::Context::from_waker(std::task::Waker::noop()),
            ),
            Self::Statistics => metrics.poll_registration(pending),
        }
    }
    async fn finish(
        self,
        metrics: &mut Metrics,
        pending: &mut Registration,
    ) -> Result<(), crate::monitor::Error> {
        within(async {
            loop {
                if let std::task::Poll::Ready(result) = self.poll(metrics, pending) {
                    break result;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
    }
}

#[tokio::test]
async fn registration_unavailable_before_admission_does_not_skip_to_the_next_metric() {
    let mut owner = registry();
    let client = owner.client();
    within(owner.finish()).await;
    for group in [
        RegistrationGroup::Startup,
        RegistrationGroup::Publisher,
        RegistrationGroup::Statistics,
    ] {
        let mut metrics = Metrics::attach(Some(client.clone()), None);
        let mut pending = Registration::default();
        let result = group.finish(&mut metrics, &mut pending).await;
        assert_eq!(
            result,
            Err(crate::monitor::Error::MetricRegistrationUnavailable(
                group.first()
            ))
        );
        assert_eq!((metrics.errors, pending.next), (1, 0));
        assert!(pending.ticket.is_none());
    }
}

struct ManagerGate {
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[derive(Default)]
struct ManagerClock(std::sync::Mutex<Option<ManagerGate>>);
// Pause one check of the real admin queue. The clock returns ordinary
// system time and cannot inject a registry result or alter a metric.
impl ae_sync::observe::reporter::Clock for ManagerClock {
    fn now(&self) -> ae_sync::observe::reporter::Time {
        if std::thread::current().name() == Some("ae-metrics-admin")
            && let Some(gate) = self.0.lock().unwrap().take()
        {
            let _ = gate.entered.send(());
            let _ = gate.release.recv_timeout(Duration::from_secs(20));
        }
        ae_sync::observe::reporter::Clock::now(&ae_sync::observe::reporter::SystemClock)
    }
}

async fn paused_admin() -> (registry::Owner, std::sync::mpsc::Sender<()>) {
    let clock = Arc::new(ManagerClock::default());
    let store = registry::Store::with_clock(Default::default(), clock.clone()).unwrap();
    let owner = registry::Owner::spawn(Arc::new(store)).unwrap();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (sender, release) = std::sync::mpsc::channel();
    *clock.0.lock().unwrap() = Some(ManagerGate { entered, release });
    // Wake an idle admin. This barrier need not have run for the publisher
    // ensure to queue behind the hold.
    let _wake = owner.client().barrier(registry::Manager::Admin).unwrap();
    within(waiting).await.unwrap();
    (owner, sender)
}

#[tokio::test]
async fn registration_unavailable_startup_does_not_ignore_a_lost_admin_reply() {
    lost_reply(RegistrationGroup::Startup).await;
}

#[tokio::test]
async fn registration_unavailable_publisher_does_not_ignore_a_lost_admin_reply() {
    lost_reply(RegistrationGroup::Publisher).await;
}

#[tokio::test]
async fn registration_unavailable_statistics_does_not_ignore_a_lost_admin_reply() {
    lost_reply(RegistrationGroup::Statistics).await;
}

async fn lost_reply(group: RegistrationGroup) {
    let (mut owner, release) = paused_admin().await;
    let client = owner.client();
    let mut metrics = Metrics::attach(Some(client.clone()), None);
    let mut pending = Registration::default();
    assert!(group.poll(&mut metrics, &mut pending).is_pending());
    assert!(pending.ticket.is_some());
    let restarted = client.restart(registry::Manager::Admin, 1).unwrap();
    // Administrative restart drops the queued request while waiting for
    // the old worker. Its caller must see the failure before replacement.
    let result = group.finish(&mut metrics, &mut pending).await;
    release.send(()).unwrap();
    assert_eq!(within(restarted).await, Ok(2));
    assert_eq!(
        result,
        Err(crate::monitor::Error::MetricRegistrationUnavailable(
            group.first()
        ))
    );
    assert_eq!((metrics.errors, pending.next), (1, 0));
    assert!(pending.ticket.is_none());
    assert_eq!(
        client.metric_info(&name(group.first())),
        Err(registry::Error::NotFound)
    );
    let mut retry = Registration::default();
    group.finish(&mut metrics, &mut retry).await.unwrap();
    assert!(client.metric_info(&name(group.first())).is_ok());
    assert_eq!(metrics.errors, 1);
    credit_released(&client).await;
    within(owner.finish()).await;
    assert!(client.info().joined);
}

#[tokio::test]
async fn registration_unavailable_cancels_existing_and_queued_periodic_posts() {
    use crate::monitor::publisher_owner::{TimerSlot, Timers};
    use std::{sync::atomic::AtomicUsize, time::Instant};
    let mut owner = registry();
    let mut metrics = Metrics::attach(Some(owner.client()), None);
    let slots = Arc::new(AtomicUsize::new(0));
    let mut timers = Timers::default();
    let at = Instant::now();
    timers.start(at, TimerSlot::reserve(&slots).unwrap());
    let group = RegistrationGroup::Publisher;
    within(async {
        loop {
            match timers.try_activate(|| at, None, |pending| group.poll(&mut metrics, pending)) {
                Ok(true) => tokio::time::sleep(Duration::from_millis(2)).await,
                Ok(false) => break,
                Err((error, _)) => panic!("initial Start failed: {error:?}"),
            }
        }
    })
    .await;
    assert!(timers.take_due(at));
    timers.complete(|| Ok(at + Duration::from_secs(1))).unwrap();
    within(owner.finish()).await;
    for _ in 0..2 {
        timers.start(at, TimerSlot::reserve(&slots).unwrap());
    }
    let (error, reserved) = timers
        .try_activate(|| at, None, |p| group.poll(&mut metrics, p))
        .unwrap_err();
    assert_eq!(
        error,
        crate::monitor::Error::MetricRegistrationUnavailable(group.first())
    );
    assert!(!timers.running() && !timers.registering() && timers.next().is_none());
    assert_eq!(slots.load(Ordering::Acquire), 1);
    drop(reserved);
    assert_eq!(slots.load(Ordering::Acquire), 0);
    assert_eq!(metrics.errors, 1);
}

#[tokio::test]
async fn registration_unavailable_repeated_statistics_failures_share_the_restart_limit() {
    use crate::monitor::{Error, publisher_owner::RestartBudget, statistics_owner};
    use std::{
        sync::{Mutex, atomic::AtomicBool},
        time::Instant,
    };
    let mut owner = registry();
    let mut metrics = Metrics::attach(Some(owner.client()), None);
    within(owner.finish()).await;
    let mut stats = statistics_owner::Owner::<ae_storage::snapshots::Reader>::new(
        Arc::new(AtomicBool::new(false)),
        Arc::new(Mutex::new(())),
        Arc::new(Mutex::new(Default::default())),
        #[cfg(feature = "test-support")]
        Default::default(),
    );
    let at = Instant::now();
    let mut budget = RestartBudget::with_origin(at);
    // The initial child exit has already claimed one of the five attempts.
    assert!(budget.allow(at));
    let group = RegistrationGroup::Statistics;
    for retry in 1..=5 {
        let mut pending = Registration::default();
        let failure = group.finish(&mut metrics, &mut pending).await.unwrap_err();
        assert_eq!(failure, Error::MetricRegistrationUnavailable(group.first()));
        assert_eq!(
            stats.registration_done(Err(failure.clone()), &mut budget, || at),
            retry < 5
        );
        assert_eq!(stats.take_notice(), Some(failure));
        assert_eq!(stats.status().initialization_failures, retry);
        assert_eq!(stats.status().registering, retry < 5);
    }
    assert_eq!(stats.failure(), Some(&Error::RestartExhausted));
    assert_eq!(stats.status().requests, 0);
    assert_eq!(metrics.errors, 5);
    stats.finish();
}

#[tokio::test]
async fn registration_unavailable_delayed_poll_keeps_an_already_delivered_reply() {
    let (mut owner, release) = paused_admin().await;
    let client = owner.client();
    let mut metrics = Metrics::attach(Some(client.clone()), None);
    let group = RegistrationGroup::Publisher;
    let mut pending = Registration::default();
    assert!(group.poll(&mut metrics, &mut pending).is_pending());
    let deadline = pending.started.unwrap() + Duration::from_secs(5);
    release.send(()).unwrap();
    within(client.barrier(registry::Manager::Admin).unwrap())
        .await
        .unwrap();
    assert!(client.metric_info(&name(group.first())).is_ok());
    // As in gen:do_call/4, check a delivered reply before reporting timeout.
    tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
    group.finish(&mut metrics, &mut pending).await.unwrap();
    assert_eq!((pending.next, metrics.errors), (5, 0));
    assert!(
        client
            .metric_info(&name("publisher.post_tx.nonce_too_high"))
            .is_ok()
    );
    credit_released(&client).await;
    within(owner.finish()).await;
}

#[tokio::test]
async fn registration_unavailable_expired_admitted_ensure_can_finish_without_a_post() {
    let (mut owner, release) = paused_admin().await;
    let client = owner.client();
    let mut metrics = Metrics::attach(Some(client.clone()), None);
    let group = RegistrationGroup::Publisher;
    let mut pending = Registration::default();
    assert!(group.poll(&mut metrics, &mut pending).is_pending());
    assert!(pending.ticket.is_some());
    pending.started = Some(pending.started.unwrap() - Duration::from_secs(5));
    let result = group.poll(&mut metrics, &mut pending);
    release.send(()).unwrap();
    assert_eq!(
        result,
        std::task::Poll::Ready(Err(crate::monitor::Error::MetricRegistrationTimeout(
            group.first()
        )))
    );
    within(client.barrier(registry::Manager::Admin).unwrap())
        .await
        .unwrap();
    assert_eq!((pending.next, metrics.errors), (0, 1));
    assert!(pending.ticket.is_none());
    assert!(client.metric_info(&name(group.first())).is_ok());
    assert_eq!(
        client.metric_info(&name("publisher.post_tx.success")),
        Err(registry::Error::NotFound)
    );
    credit_released(&client).await;
    within(owner.finish()).await;
}

#[tokio::test]
async fn registration_unavailable_preserves_explicitly_disabled_metrics() {
    let mut metrics = Metrics::default();
    for group in [
        RegistrationGroup::Startup,
        RegistrationGroup::Publisher,
        RegistrationGroup::Statistics,
    ] {
        let mut pending = Registration::default();
        group.finish(&mut metrics, &mut pending).await.unwrap();
        assert_eq!(metrics.errors, 0);
        assert!(pending.ticket.is_none());
    }
}
