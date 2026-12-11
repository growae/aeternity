use super::*;
use std::{
    thread,
    time::{Duration, Instant},
};

fn manual() -> PoolProbeOptions {
    PoolProbeOptions {
        sampling: pool::worker::Options {
            interval_ms: None,
            ..Default::default()
        },
        ..Default::default()
    }
}
fn setup(options: PoolProbeOptions) -> Store {
    let store = Store::new(Default::default()).unwrap();
    store.claim().unwrap();
    store.install_pool_probe(&options).unwrap();
    store
}
fn client(store: &Store) -> pool::worker::Client {
    store.lock().entries[&predefined::name("tx_pool")]
        .sampled_probe
        .as_ref()
        .unwrap()
        .client()
        .unwrap()
}
fn wait(store: &Store, count: u64) {
    let until = Instant::now() + Duration::from_secs(3);
    while store.pool_probe_info().unwrap().unwrap().completed < count {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(1));
    }
}
fn sample(store: &Store) {
    let count = store.pool_probe_info().unwrap().unwrap().accepted;
    store.sample_pool_probe().unwrap();
    wait(store, count + 1);
}
fn values(value: u64, count: usize) -> Reading {
    Reading::Values(vec![
        (
            Part::atom("pending_txs"),
            Value::Integer(value.into())
        );
        count
    ])
}

#[test]
fn public_probe_options_take_effect_on_later_owner_and_retirement_joins() {
    let store = setup(manual());
    let name = predefined::name("tx_pool");
    let first = client(&store);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 0))
    );
    sample(&store);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 1))
    );
    let empty = pool::worker::Options {
        datapoints: vec![],
        interval_ms: None,
    };
    store
        .set_pool_probe(PoolProbeSettings {
            sampling: Some(empty.clone()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(store.pool_probe_options().unwrap().sampling, empty);
    assert_eq!(
        store.info(&name).unwrap().datapoints,
        Some(pool::Probe::default_points())
    );
    sample(&store);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 1))
    );
    store.update(&name, &Value::Atom("ignored".into())).unwrap();
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 1))
    );
    store.reset(&name).unwrap();
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 0))
    );
    store.set_enabled(&name, false).unwrap();
    assert!(first.info().joined && !first.info().running);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(Reading::Disabled)
    );
    assert_eq!(store.sample_pool_probe(), Err(Error::Disabled));
    assert_eq!(
        store.set_pool_probe(Default::default()),
        Err(Error::Disabled)
    );
    // This enable uses the previous empty points. Its new default points are
    // saved for the subsequent owner, just like exometer:module_setopts.
    store
        .set_pool_probe(PoolProbeSettings {
            enabled: Some(true),
            sampling: Some(manual().sampling),
            ..Default::default()
        })
        .unwrap();
    sample(&store);
    assert_eq!(store.info(&name).unwrap().datapoints, Some(vec![]));
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 0))
    );
    let second = client(&store);
    store.set_enabled(&name, false).unwrap();
    assert!(second.info().joined);
    store.set_enabled(&name, true).unwrap();
    sample(&store);
    let third = client(&store);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 1))
    );
    store.remove(&name).unwrap();
    assert!(third.info().joined && third.info().pending_bytes == 0);
    store.install_pool_probe(&manual()).unwrap();
    let fourth = client(&store);
    store.close();
    assert!(fourth.info().joined && fourth.info().pending == 0);
    assert_eq!(store.pool_probe_info(), Err(Error::Closed));
    assert_eq!(store.retained_bytes(), 0);
}

#[tokio::test]
async fn registered_probe_uses_live_pool_and_observer_frames_preserve_its_cache() {
    use crate::test_support::{Node, transaction, within};
    let mut node = Node::new();
    let store = Arc::new(Store::new(Default::default()).unwrap());
    let mut owner = Owner::spawn(store.clone()).unwrap();
    store.install_pool_probe(&manual()).unwrap();
    let probe = client(&store);
    let name = predefined::name("tx_pool");
    let (binding_owner, binding) = bindings::Owner::new(&node.db);
    let registry = owner.client();
    registry.bind_pool_probe(binding.clone()).unwrap();
    sample(&store);
    assert_eq!(
        registry.get_value(&name, &Points::default_points()),
        Ok(values(0, 1))
    );
    let old = node.client();
    binding_owner.install(bindings::Pool::new(old.clone()), 1);
    within(old.force_push(transaction()).unwrap())
        .await
        .unwrap();
    sample(&store);
    assert_eq!(
        registry.get_value(&name, &Points::default_points()),
        Ok(values(1, 1))
    );
    let frame = super::super::super::metrics::Snapshot {
        chain_revision: 0,
        pool_chain_revision: 0,
        registry_revision: 0,
        metrics: vec![super::super::super::metrics::Metric {
            name: "ae.epoch.aecore.tx_pool.pending_txs",
            value: super::super::super::metrics::Number::Integer(999),
        }],
    };
    store.publish(&frame).unwrap();
    assert_eq!(
        registry.get_value(&name, &Points::default_points()),
        Ok(values(1, 1))
    );
    assert_eq!(
        store.put(vec![Metric {
            entry: store.info(&name).unwrap().entry,
            values: vec![(
                Part::atom("pending_txs"),
                report::Value::Integer(999.into())
            )]
        }]),
        Err(StoreError::Configuration)
    );
    assert_eq!(
        store
            .read(&Selector::Metric(name.clone()), &Points::default_points())
            .unwrap()[0]
            .values,
        vec![(Part::atom("pending_txs"), report::Value::Integer(1.into()))]
    );
    binding_owner.withdraw();
    sample(&store);
    assert_eq!(
        registry.get_value(&name, &Points::default_points()),
        Ok(values(1, 1))
    );
    node.stop_worker();
    sample(&store);
    assert_eq!(
        registry.get_value(&name, &Points::default_points()),
        Ok(values(0, 1))
    );
    owner.finish().await;
    assert!(probe.info().joined && registry.info().joined);
}

#[test]
fn outer_cache_filters_unknown_points_preserves_duplicates_and_reset_scope() {
    let mut options = manual();
    let pending = Part::atom("pending_txs");
    let unknown = Part::atom("unknown");
    options.sampling.datapoints = vec![pending.clone(), pending.clone(), unknown.clone()];
    let store = setup(options);
    let name = predefined::name("tx_pool");
    sample(&store);
    // Direct callback filtering keeps its duplicated data, even if requested once.
    assert_eq!(
        store.get_value(&name, &Points::One(pending.clone())),
        Ok(values(0, 2))
    );
    store.set_cache(&name, 60_000).unwrap();
    assert_eq!(
        store.get_value(&name, &Points::One(pending.clone())),
        Ok(values(0, 1))
    );
    assert_eq!(
        store.get_value(
            &name,
            &Points::Many(vec![unknown.clone(), pending.clone(), pending.clone()])
        ),
        Ok(values(0, 2))
    );
    assert_eq!(
        store.get_value(&name, &Points::One(unknown.clone())),
        Ok(values(0, 0))
    );
    let alias = Alias::Binary(b"pending".to_vec());
    store.add_alias(&alias, &name, &pending).unwrap();
    assert_eq!(store.alias_value(&alias), Ok(values(0, 1)));
    let foreign = Part::atom("foreign");
    store
        .cache_write(&name, &foreign, &Value::Integer(7.into()), 60_000)
        .unwrap();
    store
        .cache_write(&name, &unknown, &Value::Integer(8.into()), 60_000)
        .unwrap();
    store.reset(&name).unwrap();
    assert_eq!(store.cache_read(&name, &pending), Ok(None));
    assert_eq!(store.cache_read(&name, &unknown), Ok(None));
    assert_eq!(
        store.cache_read(&name, &foreign),
        Ok(Some(Value::Integer(7.into())))
    );
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 0))
    );
    sample(&store);
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(values(0, 2))
    );
    store.set_enabled(&name, false).unwrap();
    assert_eq!(store.cache_read(&name, &foreign), Ok(None));
    store.close();
}

#[test]
fn registration_and_cache_budget_failures_are_atomic() {
    let limits = Limits {
        retained_bytes: 1000,
        ..Default::default()
    };
    let small = Store::new(limits).unwrap();
    small.claim().unwrap();
    assert_eq!(small.install_pool_probe(&manual()), Err(Error::Limit));
    assert_eq!(small.retained_bytes(), 0);
    assert_eq!(small.pool_probe_info(), Err(Error::NotFound));
    small.close();
    let store = setup(manual());
    let before = store.retained_bytes();
    assert_eq!(store.install_pool_probe(&manual()), Err(Error::Exists));
    let name = predefined::name("tx_pool");
    let mut invalid = manual().sampling;
    invalid.datapoints = vec![Part::atom("pending_txs"); store.limits.report.parts + 1];
    assert_eq!(
        store.set_pool_probe(PoolProbeSettings {
            sampling: Some(invalid),
            ..Default::default()
        }),
        Err(Error::Limit)
    );
    assert_eq!(store.pool_probe_options().unwrap(), manual());
    assert_eq!(store.retained_bytes(), before);
    let point = Part::atom("pending_txs");
    let large = Value::Integer(num_bigint::BigInt::from(1u8) << 512usize);
    let fresh = vec![
        (point.clone(), Value::Integer(1.into())),
        (point.clone(), large.clone()),
    ];
    let mut state = store.lock();
    assert_eq!(
        store
            .cache_fill(
                &mut state,
                &name,
                std::slice::from_ref(&point),
                fresh,
                100,
                store.clock.now()
            )
            .unwrap(),
        values(1, 1)
    );
    drop(state);
    assert_eq!(store.cache_read(&name, &point), Ok(Some(large)));
    store.cache_delete(&name, None).unwrap();
    assert_eq!(
        store.retained_bytes(),
        before,
        "the final duplicate value must be fully charged"
    );
    store.close();
}

#[tokio::test]
async fn named_pool_probes_bind_independently_and_generic_controls_target_the_name() {
    use crate::test_support::{Node, transaction, within};
    let node = Node::new();
    let store = Store::new(Default::default()).unwrap();
    store.claim().unwrap();
    let names = [
        vec![],
        vec![Part::atom("custom"), Part::List(vec![Part::atom("pool")])],
    ];
    for name in &names {
        store.install_pool_probe_at(name, &manual()).unwrap();
    }
    assert_eq!(store.pool_probe_info(), Err(Error::NotFound));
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
    let sample_at = |index: usize| {
        let target = clients[index].info().accepted + 1;
        store.sample_pool_probe_at(&names[index]).unwrap();
        let until = Instant::now() + Duration::from_secs(3);
        while clients[index].info().completed < target {
            assert!(Instant::now() < until);
            thread::sleep(Duration::from_millis(1));
        }
    };
    let (binding_owner, binding) = bindings::Owner::new(&node.db);
    assert_eq!(store.bind_pool_probes(binding), Ok(2));
    binding_owner.install(bindings::Pool::new(node.client()), 1);
    within(node.client().force_push(transaction()).unwrap())
        .await
        .unwrap();
    sample_at(0);
    assert_eq!(
        store.get_value(&names[0], &Points::default_points()),
        Ok(values(1, 1))
    );
    assert_eq!(
        store.get_value(&names[1], &Points::default_points()),
        Ok(values(0, 0))
    );
    sample_at(1);
    assert_eq!(
        store.get_value(&names[1], &Points::default_points()),
        Ok(values(1, 1))
    );
    assert_eq!(
        store.chain_probe_options_at(&names[0]),
        Err(Error::TypeMismatch)
    );
    assert_eq!(
        store.set_chain_probe_at(&names[0], Default::default()),
        Err(Error::TypeMismatch)
    );
    assert_eq!(
        store.install_pool_probe_at(&names[0], &manual()),
        Err(Error::Exists)
    );
    store.set_enabled(&names[0], false).unwrap();
    assert!(clients[0].info().joined && !clients[1].info().joined);
    store
        .set_pool_probe_at(
            &names[0],
            PoolProbeSettings {
                enabled: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(store.pool_probe_options_at(&names[0]).unwrap().enabled);
    let fresh = store.lock().entries[&names[0]]
        .sampled_probe
        .as_ref()
        .unwrap()
        .client()
        .unwrap();
    store.sample_pool_probe_at(&names[0]).unwrap();
    let until = Instant::now() + Duration::from_secs(3);
    while fresh.info().completed < 1 {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        store.get_value(&names[0], &Points::default_points()),
        Ok(values(1, 1))
    );
    store.remove(&names[1]).unwrap();
    assert!(clients[1].info().joined && !fresh.info().joined);
    store.close();
    assert!(fresh.info().joined);
    assert_eq!(store.retained_bytes(), 0);
}
