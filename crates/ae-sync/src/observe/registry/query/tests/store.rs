use super::*;
use crate::observe::{
    registry::{Kind, Metric},
    reporter::{self, Clock, Time},
};
use std::{cell::Cell, sync::Arc, time::Instant};

struct FixedClock(Instant);
impl Clock for FixedClock {
    fn now(&self) -> Time {
        Time {
            monotonic: self.0,
            unix_microseconds: 1_258_000_001_000_000,
        }
    }
}
fn store() -> Store {
    Store::with_clock(
        reporter::Limits::default(),
        Arc::new(FixedClock(Instant::now())),
    )
    .unwrap()
}

#[test]
fn real_registry_queries_preserve_raw_values_defaults_order_and_frame_presence() {
    let store = store();
    let gauge = entry("gauge_value", true);
    let counter = entry("counter_value", true);
    let disabled = entry("disabled_value", false);
    let frame = entry("frame_value", true);
    store.create(&gauge.name, Kind::Gauge, true).unwrap();
    store.create(&counter.name, Kind::Counter, true).unwrap();
    store.create(&disabled.name, Kind::Gauge, false).unwrap();
    let raw = Value::Tuple(vec![
        Value::Atom("raw".into()),
        Value::Binary(vec![0, 255]),
        Value::List(vec![
            Value::Float(1.25),
            Value::Integer((num_bigint::BigInt::from(1) << 100) + 7),
        ]),
    ]);
    store.update(&gauge.name, &raw).unwrap();
    store
        .update(&counter.name, &Value::Integer((-17).into()))
        .unwrap();
    store
        .put(vec![Metric {
            entry: frame.clone(),
            values: vec![(Part::atom("value"), report::Value::Integer(3.into()))],
        }])
        .unwrap();
    assert_eq!(store.info(&frame.name), Err(ReadError::SampledEntry));
    let mut query = Queries::new(
        BTreeSet::from(["unknown_but_existing".into()]),
        Default::default(),
    )
    .unwrap();
    let mut supplied = frame.clone();
    supplied.kind = "counter".into();
    assert_eq!(
        query
            .filter_entries(&store, &[supplied.clone()], &[b"*/type=counter"])
            .unwrap()[0]
            .entries,
        vec![supplied]
    );
    let values = query
        .get_values(
            &store,
            &[
                b"ae.epoch.gauge_value/value,unknown_but_existing,95,value",
                b"ae.epoch.counter_value",
                b"ae.epoch.counter_value/default",
                b"*/status=disabled",
            ],
        )
        .unwrap();
    assert_eq!(
        values[0][0].value,
        Ok(Reading::Values(vec![
            (Part::atom("value"), raw.clone()),
            (
                Part::atom("unknown_but_existing"),
                Value::Atom("undefined".into())
            ),
            (Part::Integer(95.into()), Value::Atom("undefined".into())),
            (Part::atom("value"), raw),
        ]))
    );
    assert_eq!(
        values[1][0].value,
        Ok(Reading::Values(vec![
            (Part::atom("value"), Value::Integer((-17).into())),
            (Part::atom("ms_since_reset"), Value::Integer(0.into()))
        ]))
    );
    assert_eq!(
        values[2][0].value,
        Ok(Reading::Values(vec![(
            Part::atom("default"),
            Value::Atom("undefined".into())
        )]))
    );
    assert_eq!(
        values[3],
        vec![Row {
            entry: disabled,
            value: Ok(Reading::Values(vec![]))
        }]
    );
    let groups = query
        .find_entries_with_status(&store, &[b"*"], Status::Any)
        .unwrap();
    let mut ordered = groups[0].entries.clone();
    ordered.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(groups[0].entries, ordered);
    let state = store.lock();
    assert!(
        !state.owned
            && !state.chain_events_owned
            && !state.pool_probe_owned
            && !state.runtime_probe_owned
    );
    assert!(state.cache.is_empty());
}

struct Changed<'a> {
    store: &'a Store,
    remove: Name,
    disable: Name,
    selections: Cell<usize>,
    reads: Cell<usize>,
}
impl Backend for Changed<'_> {
    fn select(
        &self,
        command: &Command,
        index: usize,
        budget: &mut Budget,
    ) -> Result<Vec<Entry>, Error> {
        let selected = Backend::select(self.store, command, index, budget)?;
        self.selections.set(self.selections.get() + 1);
        if self.selections.get() == 2 {
            self.store.remove(&self.remove).unwrap();
            self.store.set_enabled(&self.disable, false).unwrap();
        }
        Ok(selected)
    }
    fn exists(&self, name: &Name) -> Result<bool, ReadError> {
        Backend::exists(self.store, name)
    }
    fn read(&self, name: &Name, points: &Points) -> Result<Reading, ReadError> {
        assert_eq!(self.selections.get(), 2);
        self.reads.set(self.reads.get() + 1);
        self.store.get_value(name, points)
    }
}

#[test]
fn real_registry_transitions_between_selection_and_read_keep_captured_rows() {
    let store = store();
    let removed = entry("removed", true);
    let disabled = entry("changed_status", true);
    store.create(&removed.name, Kind::Gauge, true).unwrap();
    store.create(&disabled.name, Kind::Gauge, true).unwrap();
    let backend = Changed {
        store: &store,
        remove: removed.name.clone(),
        disable: disabled.name.clone(),
        selections: Cell::new(0),
        reads: Cell::new(0),
    };
    let rows = queries()
        .values(
            &backend,
            &[b"ae.epoch.removed/value", b"ae.epoch.changed_status/value"],
        )
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Row {
                entry: removed,
                value: Err(ReadError::NotFound)
            }],
            vec![Row {
                entry: disabled.clone(),
                value: Ok(Reading::Disabled)
            }]
        ]
    );
    assert_eq!(backend.reads.get(), 2);
    assert_eq!(
        queries()
            .filter_entries(&store, &[disabled.clone()], &[b"*"])
            .unwrap()[0]
            .entries,
        vec![disabled]
    );
    store.close();
    assert!(queries().get_values(&store, &[]).unwrap().is_empty());
    assert!(queries().find_entries(&store, &[]).unwrap().is_empty());
    assert_eq!(
        queries().find_entries(&store, &[b"*"]),
        Err(Error::Registry {
            phase: Phase::Select,
            index: 0,
            source: ReadError::Closed
        })
    );
}

#[test]
fn aggregate_read_rejection_retains_actual_cache_effect_and_skips_later_reads() {
    let store = store();
    let first = entry("first", true);
    let second = entry("second", true);
    for entry in [&first, &second] {
        store.create(&entry.name, Kind::Gauge, true).unwrap();
        store.set_cache(&entry.name, 1000).unwrap();
    }
    store
        .update(&first.name, &Value::Binary(vec![7; 4096]))
        .unwrap();
    let mut query = Queries::new(
        Default::default(),
        Limits {
            result_bytes: 2048,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        query.get_values(&store, &[b"ae.epoch.first/value", b"ae.epoch.second/value"]),
        Err(Error::Limit)
    );
    assert!(
        store
            .cache_info(&first.name, &Part::atom("value"))
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .cache_info(&second.name, &Part::atom("value"))
            .unwrap()
            .is_none()
    );
    store.set_cache(&first.name, 0).unwrap();
    store
        .update(&first.name, &Value::Integer(5.into()))
        .unwrap();
    let result = query
        .get_values(&store, &[b"ae.epoch.first/value"])
        .unwrap();
    assert_eq!(result[0][0].value, Ok(value(5)));
}
