use super::*;
use crate::observe::chain_probe::{Event, Timestamp};
use std::{
    thread,
    time::{Duration, Instant},
};

fn setup() -> (crate::test_support::Node, Store) {
    let node = crate::test_support::Node::new();
    let store = Store::new(Default::default()).unwrap();
    store.claim().unwrap();
    let mut options = ChainProbeOptions::default();
    options.sampling.interval_ms = None;
    store.install_chain_probe(&node.db, &options).unwrap();
    (node, store)
}
fn sample(store: &Store) {
    let count = store.chain_probe_info().unwrap().unwrap().accepted + 1;
    store.sample_chain_probe().unwrap();
    let until = Instant::now() + Duration::from_secs(3);
    while store.chain_probe_info().unwrap().unwrap().completed < count {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(1));
    }
}
fn current(store: &Store) -> pool::worker::Client {
    store.lock().entries[&predefined::name("chain")]
        .sampled_probe
        .as_ref()
        .unwrap()
        .client()
        .unwrap()
}
fn value(n: impl Into<num_bigint::BigInt>) -> Reading {
    Reading::Values(vec![(
        Part::atom("total_difficulty"),
        Value::Integer(n.into()),
    )])
}

#[test]
fn chain_probe_cache_options_and_pool_probe_keep_independent_owners() {
    let (node, store) = setup();
    let name = predefined::name("chain");
    let initial = chain::Input::new(&node.db).sample().unwrap();
    store
        .install_pool_probe(&PoolProbeOptions {
            sampling: pool::worker::Options {
                interval_ms: None,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
    let pool_client = store.lock().entries[&predefined::name("tx_pool")]
        .sampled_probe
        .as_ref()
        .unwrap()
        .client()
        .unwrap();
    sample(&store);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(value(initial.clone()))
    );
    assert_eq!(pool_client.info().accepted, 0);
    let first = current(&store);
    store
        .set_chain_probe(ChainProbeSettings {
            sampling: Some(pool::worker::Options {
                datapoints: vec![],
                interval_ms: None,
            }),
            cache_ms: Some(60_000),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(value(initial.clone()))
    );
    assert_eq!(
        store.info(&name).unwrap().datapoints,
        Some(chain::default_options().datapoints)
    );
    store.reset(&name).unwrap();
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(Reading::Values(vec![]))
    );
    sample(&store);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(value(initial.clone()))
    );
    store.set_enabled(&name, false).unwrap();
    assert!(first.info().joined);
    assert!(!pool_client.info().closing);
    store.set_enabled(&name, true).unwrap();
    let next = current(&store);
    assert_eq!(store.info(&name).unwrap().datapoints, Some(vec![]));
    sample(&store);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(Reading::Values(vec![]))
    );
    store.remove(&name).unwrap();
    assert!(next.info().joined && !pool_client.info().joined);
    store.close();
    assert!(pool_client.info().joined);
}

#[test]
fn chain_event_clocks_survive_reset_but_stop_and_restart_with_probe_lifecycle() {
    let (_node, store) = setup();
    let name = predefined::name("chain");
    for suffix in ["mining.interval", "chain.top_change.interval"] {
        store
            .create(&predefined::name(suffix), Kind::Gauge, true)
            .unwrap();
    }
    let event = |kind, time| {
        assert!(
            store
                .chain_event(kind, Timestamp::from_microseconds(time))
                .unwrap()
        )
    };
    let read = |suffix| {
        store
            .get_value(&predefined::name(suffix), &Points::One(Part::atom("value")))
            .unwrap()
    };
    let integer = |n: u64| Reading::Values(vec![(Part::atom("value"), Value::Integer(n.into()))]);
    event(Event::BlockCreated, 0);
    event(Event::TopChanged, 1_000_000);
    event(Event::BlockCreated, 5000);
    assert_eq!(read("mining.interval"), integer(5));
    store.reset(&name).unwrap();
    event(Event::BlockCreated, 12000);
    event(Event::TopChanged, 1_030_000);
    assert_eq!(read("mining.interval"), integer(7));
    assert_eq!(read("chain.top_change.interval"), integer(30));
    store.set_enabled(&name, false).unwrap();
    event(Event::BlockCreated, 100_000);
    assert_eq!(read("mining.interval"), integer(7));
    store.set_enabled(&name, true).unwrap();
    event(Event::BlockCreated, 200_000);
    assert_eq!(
        read("mining.interval"),
        integer(7),
        "fresh owner starts without a prior event"
    );
    event(Event::BlockCreated, 211_000);
    assert_eq!(read("mining.interval"), integer(11));
    store.set_global_enabled(false).unwrap();
    event(Event::BlockCreated, 220_000);
    assert_eq!(read("mining.interval"), integer(11));
    store.set_global_enabled(true).unwrap();
    event(Event::BlockCreated, 222_000);
    assert_eq!(
        read("mining.interval"),
        integer(2),
        "global update gate does not stop probe event clocks"
    );
    store.remove(&name).unwrap();
    event(Event::BlockCreated, 999_000);
    assert_eq!(
        read("mining.interval"),
        integer(2),
        "deleted native probe no longer receives events"
    );
    store.close();
}

#[test]
fn sampled_chain_difficulty_is_not_replaced_by_general_observer_frames() {
    let (node, store) = setup();
    let name = predefined::name("chain");
    let initial = chain::Input::new(&node.db).sample().unwrap();
    sample(&store);
    let snapshot = crate::observe::metrics::Snapshot {
        chain_revision: 0,
        pool_chain_revision: 0,
        registry_revision: 0,
        metrics: vec![crate::observe::metrics::Metric {
            name: "ae.epoch.aecore.chain.total_difficulty",
            value: crate::observe::metrics::Number::Integer(999),
        }],
    };
    store.publish(&snapshot).unwrap();
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(value(initial.clone()))
    );
    assert!(
        store
            .valid(&Selector::Metric(name.clone()), &Points::default_points())
            .unwrap()
    );
    let sample = store
        .read(&Selector::Metric(name), &Points::default_points())
        .unwrap();
    assert_eq!(
        sample[0].values,
        vec![(
            Part::atom("total_difficulty"),
            report::Value::Integer(initial)
        )]
    );
    store.remove(&predefined::name("chain")).unwrap();
    store.publish(&snapshot).unwrap();
    assert!(
        !store
            .find_entries(&predefined::name("chain"))
            .unwrap()
            .iter()
            .any(|entry| entry.name == predefined::name("chain"))
    );
    store.close();
}

#[test]
fn periodic_frames_do_not_recreate_deleted_chain_or_pool_probes() {
    let (_node, store) = setup();
    store
        .install_pool_probe(&PoolProbeOptions::default())
        .unwrap();
    for (suffix, metric) in [
        ("chain", "ae.epoch.aecore.chain.total_difficulty"),
        ("tx_pool", "ae.epoch.aecore.tx_pool.pending_txs"),
    ] {
        let name = predefined::name(suffix);
        store.remove(&name).unwrap();
        store
            .publish(&crate::observe::metrics::Snapshot {
                chain_revision: 1,
                pool_chain_revision: 1,
                registry_revision: 1,
                metrics: vec![crate::observe::metrics::Metric {
                    name: metric,
                    value: crate::observe::metrics::Number::Integer(99),
                }],
            })
            .unwrap();
        assert_eq!(store.info(&name), Err(Error::NotFound));
    }
    store.close();
}

#[test]
fn named_chain_probes_keep_separate_clocks_and_each_delivers_fixed_histogram_updates() {
    let node = crate::test_support::Node::new();
    let store = Store::new(Default::default()).unwrap();
    store.claim().unwrap();
    let names = [vec![Part::atom("first")], vec![Part::atom("second")]];
    let mut options = ChainProbeOptions::default();
    options.sampling.interval_ms = None;
    for name in &names {
        store
            .install_chain_probe_at(name, &node.db, &options)
            .unwrap();
    }
    let clients: Vec<_> = names
        .iter()
        .map(|name| {
            store.lock().entries[name]
                .sampled_probe
                .as_ref()
                .unwrap()
                .client()
                .unwrap()
        })
        .collect();
    let target = predefined::name("mining.interval");
    store.create(&target, Kind::Counter, true).unwrap();
    let event = |time| {
        assert_eq!(
            store.chain_event(Event::BlockCreated, Timestamp::from_microseconds(time)),
            Ok(true)
        )
    };
    let sum = |n: u64| {
        assert_eq!(
            store.get_value(&target, &Points::One(Part::atom("value"))),
            Ok(Reading::Values(vec![(
                Part::atom("value"),
                Value::Integer(n.into())
            )]))
        )
    };
    event(0);
    event(1000);
    sum(2);
    store.set_enabled(&names[0], false).unwrap();
    assert!(clients[0].info().joined && !clients[1].info().joined);
    event(4000);
    sum(5);
    store
        .set_chain_probe_at(
            &names[0],
            ChainProbeSettings {
                enabled: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
    let fresh = store.lock().entries[&names[0]]
        .sampled_probe
        .as_ref()
        .unwrap()
        .client()
        .unwrap();
    event(8000);
    sum(9);
    event(12000);
    sum(17);
    store.remove(&names[1]).unwrap();
    assert!(clients[1].info().joined && !fresh.info().joined);
    event(15000);
    sum(20);
    assert_eq!(
        store.pool_probe_options_at(&names[0]),
        Err(Error::TypeMismatch)
    );
    assert_eq!(
        store.sample_pool_probe_at(&names[0]),
        Err(Error::TypeMismatch)
    );
    assert_eq!(
        store.set_pool_probe_at(&names[0], Default::default()),
        Err(Error::TypeMismatch)
    );
    store.sample_chain_probe_at(&names[0]).unwrap();
    let until = Instant::now() + Duration::from_secs(3);
    while store
        .chain_probe_info_at(&names[0])
        .unwrap()
        .unwrap()
        .completed
        < 1
    {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        store.get_value(&names[0], &Points::default_points()),
        Ok(value(chain::Input::new(&node.db).sample().unwrap()))
    );
    assert_eq!(store.chain_probe_options_at(&names[0]), Ok(options));
    assert_eq!(store.chain_probe_info(), Err(Error::NotFound));
    store.close();
    assert!(fresh.info().joined);
    assert_eq!(store.retained_bytes(), 0);
}
