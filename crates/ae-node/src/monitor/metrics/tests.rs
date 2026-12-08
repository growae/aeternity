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
    // Installation waits for actual registry manager receipts on a blocking
    // worker, just as the production monitor and publisher threads do.
    let mut metrics = within(tokio::task::spawn_blocking(move || {
        Metrics::install(Some(worker_client), Some(worker_log))
    }))
    .await
    .unwrap();
    assert_eq!(metrics.errors, 1);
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
