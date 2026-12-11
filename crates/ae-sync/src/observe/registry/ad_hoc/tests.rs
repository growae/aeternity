use super::*;

fn scalar(kind: Kind, enabled: bool, cache_ms: u64) -> Specification {
    Specification::Scalar {
        kind,
        enabled,
        cache_ms,
    }
}
#[test]
fn ad_hoc_ensure_checks_requested_type_and_initializes_scalar_cache() {
    let store = Arc::new(Store::new(Default::default()).unwrap());
    store.claim().unwrap();
    let name = vec![Part::atom("custom")];
    store
        .ensure_ad_hoc(&name, scalar(Kind::Gauge, false, 17))
        .unwrap();
    assert_eq!(
        store.get_value(&name, &Points::default_points()),
        Ok(Reading::Disabled)
    );
    store.set_enabled(&name, true).unwrap();
    assert_eq!(store.info(&name).unwrap().cache_ms, Some(17));
    assert_eq!(
        store.ensure_ad_hoc(&name, scalar(Kind::Gauge, true, 0)),
        Err(Error::TypeMismatch)
    );
    assert_eq!(
        store.ensure_ad_hoc(&name, Specification::Pool(Default::default())),
        Err(Error::TypeMismatch)
    );
    let existing = vec![Part::atom("existing")];
    store
        .put(vec![Metric {
            entry: Entry {
                name: existing.clone(),
                kind: "ad_hoc".into(),
                enabled: true,
            },
            values: vec![],
        }])
        .unwrap();
    assert_eq!(
        store.ensure_ad_hoc(&existing, scalar(Kind::Counter, true, u64::MAX)),
        Ok(())
    );
    assert_eq!(store.find_entries(&existing).unwrap()[0].kind, "ad_hoc");
    let invalid = vec![Part::atom("invalid")];
    assert_eq!(
        store.ensure_ad_hoc(&invalid, scalar(Kind::Gauge, true, u64::MAX)),
        Err(Error::Limit)
    );
    assert_eq!(store.info(&invalid), Err(Error::NotFound));
    let histogram = vec![Part::atom("histogram")];
    store
        .ensure_ad_hoc(&histogram, Specification::Histogram(Default::default()))
        .unwrap();
    assert_eq!(store.info(&histogram).unwrap().entry.kind, "histogram");
    store.close();
    assert_eq!(store.retained_bytes(), 0);
    assert_eq!(store.histogram_usage(), histogram::probe::Usage::default());
}

#[test]
fn concurrent_ad_hoc_creation_has_one_winner_and_one_type_mismatch() {
    let store = Arc::new(Store::new(Default::default()).unwrap());
    let gate = Arc::new(std::sync::Barrier::new(3));
    let mut threads = vec![];
    for kind in [Kind::Counter, Kind::Gauge] {
        let store = store.clone();
        let gate = gate.clone();
        threads.push(std::thread::spawn(move || {
            gate.wait();
            store.ensure_ad_hoc(&vec![Part::atom("same")], scalar(kind, true, 19))
        }));
    }
    gate.wait();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| **r == Err(Error::TypeMismatch))
            .count(),
        1
    );
    assert_eq!(
        store.info(&vec![Part::atom("same")]).unwrap().cache_ms,
        Some(19)
    );
    store.close();
}

#[test]
fn empty_configured_catalog_prevents_observer_probe_and_interval_recreation() {
    use ae_chain::instrumentation::{Event, Sink};
    let node = crate::test_support::Node::new();
    let store = Arc::new(Store::new(Default::default()).unwrap());
    store.claim().unwrap();
    let feed = predefined::Feed::install(store.clone()).unwrap();
    store.configure_probe_catalog().unwrap();
    let (_owner, binding) = crate::bindings::Owner::new(&node.db);
    assert_eq!(store.bind_pool_probes(binding), Ok(0));
    store
        .publish(&crate::observe::metrics::Snapshot {
            chain_revision: 0,
            pool_chain_revision: 0,
            registry_revision: 0,
            metrics: vec![
                crate::observe::metrics::Metric {
                    name: "ae.epoch.aecore.chain.total_difficulty",
                    value: crate::observe::metrics::Number::Integer(100),
                },
                crate::observe::metrics::Metric {
                    name: "ae.epoch.aecore.tx_pool.pending_txs",
                    value: crate::observe::metrics::Number::Integer(100),
                },
            ],
        })
        .unwrap();
    assert_eq!(store.info(&predefined::name("chain")), Err(Error::NotFound));
    assert_eq!(
        store.info(&predefined::name("tx_pool")),
        Err(Error::NotFound)
    );
    feed.event(Event::BlockCreated);
    std::thread::sleep(std::time::Duration::from_millis(20));
    feed.event(Event::BlockCreated);
    assert_eq!(
        store.get_value(
            &predefined::name("mining.interval"),
            &Points::One(Part::atom("n"))
        ),
        Ok(Reading::Values(vec![(
            Part::atom("n"),
            Value::Integer(0.into())
        )]))
    );
    assert_eq!(feed.info().rejected, 0);
    store.close();
}
