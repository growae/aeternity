use super::*;
use crate::observe::{
    registry::{Error, Owner, Reading, Value, histogram::probe},
    report,
    reporter::{self, Limits, Points, Selector, Source},
};
use std::sync::Arc;

struct TestClock(std::time::Instant);
impl reporter::Clock for TestClock {
    fn now(&self) -> reporter::Time {
        reporter::Time {
            monotonic: self.0,
            unix_microseconds: 1_258_000_000_000_000,
        }
    }
}

fn prefix() -> Name {
    ["ae", "epoch", "aecore", "queues"]
        .into_iter()
        .map(Part::atom)
        .collect()
}
fn probe_client(store: &Store, name: &Name) -> probe::Client {
    store.lock().entries[name]
        .histogram
        .as_ref()
        .unwrap()
        .client()
        .unwrap()
}

fn settled(store: &Store) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while store.histogram_usage().pending != 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "probe receipt settled"
        );
        std::thread::yield_now();
    }
    assert_eq!(store.histogram_usage().pending_bytes, 0);
}

#[test]
fn native_queue_catalog_has_all_names_defaults_and_idempotent_values() {
    // Counter defaults include ms_since_reset. A fixed clock makes the
    // native zero age deterministic before and after idempotent installation.
    let clock = Arc::new(TestClock(std::time::Instant::now()));
    let store = Arc::new(Store::with_clock(Limits::default(), clock).unwrap());
    let owner = Owner::spawn(store.clone()).unwrap();
    install(&store);
    // Literal names from the original regulators schema, independent of ALL.
    let expected: Vec<Entry> = [
        "gc_scan",
        "http_read",
        "http_update",
        "sc_ws_handlers",
        "sync_gossip",
        "sync_ping",
        "sync_tasks",
        "tx_pool_push",
    ]
    .into_iter()
    .flat_map(|queue| {
        ["accepted", "rejected"]
            .into_iter()
            .flat_map(move |outcome| {
                [false, true].map(|wait| Entry {
                    name: prefix()
                        .into_iter()
                        .chain([Part::atom(queue), Part::atom(outcome)])
                        .chain(wait.then(|| Part::atom("wait")))
                        .collect(),
                    kind: if wait { "histogram" } else { "counter" }.into(),
                    enabled: true,
                })
            })
    })
    .collect();
    assert_eq!(expected.len(), 32);
    assert_eq!(entries(), expected);
    assert_eq!(store.find_entries(&prefix()).unwrap(), expected);
    assert_eq!(store.histogram_usage().workers, 16);
    // The ordinary reporter source selects default counter/histogram points.
    let samples = store
        .read(&Selector::Find(prefix()), &Points::default_points())
        .unwrap();
    assert_eq!(samples.len(), 32);
    for (entry, sample) in expected.iter().zip(&samples) {
        assert_eq!(sample.metric, entry.name);
        let points = if entry.kind == "counter" {
            vec![Part::atom("value"), Part::atom("ms_since_reset")]
        } else {
            assert_eq!(
                store.histogram_options(&entry.name).unwrap(),
                HistogramOptions::default()
            );
            vec![
                Part::atom("n"),
                Part::atom("mean"),
                Part::atom("min"),
                Part::atom("max"),
                Part::atom("median"),
                Part::Integer(50.into()),
                Part::Integer(75.into()),
                Part::Integer(90.into()),
                Part::Integer(95.into()),
                Part::Integer(99.into()),
                Part::Integer(999.into()),
            ]
        };
        assert_eq!(
            sample.values,
            points
                .into_iter()
                .map(|point| (point, report::Value::Integer(0.into())))
                .collect::<Vec<_>>()
        );
    }
    let counter = name(Queue::HttpRead, Outcome::Accepted, false);
    store.update(&counter, &Value::Integer(7.into())).unwrap();
    let retained = store.retained_bytes();
    install(&store);
    assert_eq!(store.histogram_usage().workers, 16);
    assert_eq!(store.retained_bytes(), retained);
    assert_eq!(
        store
            .get_value(&counter, &Points::default_points())
            .unwrap(),
        Reading::Values(vec![
            (Part::atom("value"), Value::Integer(7.into())),
            (Part::atom("ms_since_reset"), Value::Integer(0.into())),
        ])
    );
    drop(owner);
    assert_eq!(store.histogram_usage(), probe::Usage::default());
}

#[test]
fn explicit_owner_allowance_keeps_best_effort_and_shared_limits() {
    for owners in [0, 1025] {
        assert!(matches!(
            Store::with_histogram_owners(Limits::default(), owners),
            Err(reporter::Error::Limit)
        ));
    }
    assert_eq!(probe::Limits::default().workers, 32);
    let store = Arc::new(Store::with_histogram_owners(Limits::default(), 1).unwrap());
    let owner = Owner::spawn(store.clone()).unwrap();
    install(&store);
    let entries = store.find_entries(&prefix()).unwrap();
    assert_eq!(
        entries.len(),
        17,
        "all 16 counters survive later histogram refusals"
    );
    assert_eq!(entries.iter().filter(|e| e.kind == "counter").count(), 16);
    assert_eq!(store.histogram_usage().workers, 1);
    assert_eq!(
        entries.iter().find(|e| e.kind == "histogram").unwrap().name,
        name(Queue::GcScan, Outcome::Accepted, true)
    );
    assert_eq!(
        store.info(&name(Queue::TxPoolPush, Outcome::Rejected, true)),
        Err(Error::NotFound)
    );
    drop(owner);
    assert_eq!(store.histogram_usage(), probe::Usage::default());

    // Two owners still share one request/receipt allowance, even with owner 44.
    let limits = Limits {
        requests: 1,
        ..Default::default()
    };
    let store = Arc::new(Store::with_histogram_owners(limits, 44).unwrap());
    let owner = Owner::spawn(store.clone()).unwrap();
    let a = name(Queue::HttpRead, Outcome::Accepted, true);
    let b = name(Queue::HttpUpdate, Outcome::Accepted, true);
    for n in [&a, &b] {
        store
            .create_histogram(n, &HistogramOptions::default())
            .unwrap();
    }
    let (first, second) = (probe_client(&store, &a), probe_client(&store, &b));
    let points = Points::One(Part::atom("n"));
    let receipt = first.values(&points).unwrap();
    assert_eq!(store.histogram_usage().pending, 1);
    assert!(matches!(second.values(&points), Err(Error::Busy)));
    receipt.blocking_wait().unwrap();
    settled(&store);
    second.values(&points).unwrap().blocking_wait().unwrap();
    settled(&store);
    assert_eq!(store.histogram_usage().pending, 0);
    assert_eq!(store.histogram_usage().pending_bytes, 0);
    drop(owner);
    assert_eq!(store.histogram_usage(), probe::Usage::default());

    // Raising owners does not override a deliberately small pending-byte cap.
    let store = Arc::new(
        Store::with_histogram_owners(
            Limits {
                pending_bytes: 128,
                ..Default::default()
            },
            44,
        )
        .unwrap(),
    );
    let owner = Owner::spawn(store.clone()).unwrap();
    store
        .create_histogram(&a, &HistogramOptions::default())
        .unwrap();
    let client = probe_client(&store, &a);
    assert!(matches!(client.values(&points), Err(Error::Busy)));
    client.reset().unwrap().blocking_wait().unwrap();
    settled(&store);
    assert_eq!(store.histogram_usage().pending_bytes, 0);
    drop(owner);
    assert_eq!(store.histogram_usage(), probe::Usage::default());

    // Nor does it override the registry/cache retained-byte ceiling.
    let store = Arc::new(
        Store::with_histogram_owners(
            Limits {
                retained_bytes: 2048,
                ..Default::default()
            },
            44,
        )
        .unwrap(),
    );
    let owner = Owner::spawn(store.clone()).unwrap();
    let small = ["ae", "epoch", "histogram"].map(Part::atom).to_vec();
    store
        .create_histogram(
            &small,
            &HistogramOptions {
                cache_ms: 60_000,
                ..Default::default()
            },
        )
        .unwrap();
    let bytes = store.retained_bytes();
    assert_eq!(
        store.get_value(&small, &Points::default_points()),
        Err(Error::Limit)
    );
    assert_eq!(store.retained_bytes(), bytes);
    assert_eq!(store.cache_read(&small, &Part::atom("mean")).unwrap(), None);
    drop(owner);
    assert_eq!(store.histogram_usage(), probe::Usage::default());
}
