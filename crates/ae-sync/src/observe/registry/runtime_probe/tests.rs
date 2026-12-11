use super::*;
use serde_json::{Value as Json, json};
use std::{
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Default)]
struct Input {
    seed: AtomicU64,
    released: Arc<AtomicUsize>,
    clients: Mutex<Vec<worker::Client>>,
    gate: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}
struct Bound(Arc<AtomicUsize>);
impl Drop for Bound {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
impl worker::Source for Input {
    fn statistics(&self) -> Result<runtime::Statistics, worker::SourceError> {
        let gate = self.gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        let n = self.seed.load(Ordering::SeqCst);
        Ok(runtime::Statistics {
            processes: (n + 1).into(),
            io_in: (n + 2).into(),
            io_out: (n + 3).into(),
            memory_total: (n + 4).into(),
            memory_processes: (n + 5).into(),
            memory_processes_used: (n + 6).into(),
            memory_system: (n + 7).into(),
            memory_atom: (n + 8).into(),
            memory_atom_used: (n + 9).into(),
            memory_binary: (n + 10).into(),
            memory_ets: (n + 11).into(),
        })
    }
    fn register(
        &self,
        client: worker::Client,
        triggers: &'static [(&'static str, Option<u64>)],
    ) -> Result<Box<dyn worker::Registration>, worker::SourceError> {
        assert_eq!(triggers, &runtime::TRIGGERS);
        self.clients.lock().unwrap().push(client);
        Ok(Box::new(Bound(self.released.clone())))
    }
}
impl Input {
    fn client(&self) -> worker::Client {
        self.clients.lock().unwrap().last().unwrap().clone()
    }
    fn block(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered, wait) = mpsc::channel();
        let (release, ready) = mpsc::channel();
        assert!(
            self.gate
                .lock()
                .unwrap()
                .replace((entered, ready))
                .is_none()
        );
        (wait, release)
    }
}
struct Fixed(Instant);
impl Clock for Fixed {
    fn now(&self) -> reporter::Time {
        reporter::Time {
            monotonic: self.0,
            unix_microseconds: 0,
        }
    }
}
fn setup(options: RuntimeProbeOptions) -> (Arc<Store>, Arc<Input>) {
    let store =
        Arc::new(Store::with_clock(Default::default(), Arc::new(Fixed(Instant::now()))).unwrap());
    store.claim().unwrap();
    let input = Arc::new(Input::default());
    store
        .install_runtime_probe(input.clone(), &options)
        .unwrap();
    (store, input)
}
fn fixture() -> Json {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_runtime_metrics_registry.json"
    ))
    .unwrap()
}
fn term(p: &Part) -> Json {
    match p {
        Part::Atom(s) => json!({"atom":s}),
        Part::Integer(n) => json!({"integer":n.to_string()}),
        Part::Binary(b) => json!({"binary":hex::encode_upper(b)}),
        Part::List(v) => json!({"list":v.iter().map(term).collect::<Vec<_>>()}),
        Part::Tuple(v) => json!({"tuple":v.iter().map(term).collect::<Vec<_>>()}),
    }
}
fn atom(s: &str) -> Json {
    json!({"atom":s})
}
fn tuple(v: Vec<Json>) -> Json {
    json!({"tuple":v})
}
fn list(v: Vec<Json>) -> Json {
    json!({"list":v})
}
fn integer(n: &num_bigint::BigInt) -> Json {
    json!({"integer":n.to_string()})
}
fn reading(value: Result<Reading, Error>) -> Json {
    match value.unwrap() {
        Reading::Disabled => tuple(vec![atom("ok"), atom("disabled")]),
        Reading::Values(v) => tuple(vec![
            atom("ok"),
            list(
                v.into_iter()
                    .map(|(p, v)| {
                        let Value::Integer(n) = v else {
                            panic!("native integer")
                        };
                        tuple(vec![term(&p), integer(&n)])
                    })
                    .collect(),
            ),
        ]),
    }
}
fn ok(value: Result<(), Error>) -> Json {
    match value {
        Ok(()) => atom("ok"),
        Err(Error::Disabled) => tuple(vec![atom("error"), atom("disabled")]),
        Err(Error::InvalidAlias) => tuple(vec![atom("error"), atom("invalid")]),
        Err(Error::InvalidStatus) => tuple(vec![
            atom("exception"),
            atom("error"),
            tuple(vec![
                atom("case_clause"),
                tuple(vec![atom("status"), atom("disabled")]),
            ]),
        ]),
        other => panic!("{other:?}"),
    }
}
fn metadata_json(store: &Store) -> Json {
    store
        .info(&name())
        .unwrap()
        .datapoints
        .map_or_else(|| atom("undefined"), |p| list(p.iter().map(term).collect()))
}
fn points(v: Vec<Part>) -> Points {
    Points::Many(v)
}

#[test]
fn original_registry_cache_reset_options_aliases_and_lifecycle_match_every_step() {
    let native = fixture();
    let rows = native["steps"].as_array().unwrap();
    let mut index = 0;
    let mut check = |id: &str, result: Json| {
        assert_eq!(rows[index]["id"], id);
        assert_eq!(rows[index]["result"], result, "{id}");
        index += 1;
    };
    let (store, input) = setup(Default::default());
    let first = input.client();
    let n = name();
    let k = Part::List(runtime::name(&["procs"]));
    let u = Part::atom("updates");
    let alias = Alias::Atom("runtime_updates".into());
    check(
        "default",
        reading(store.get_value(&n, &Points::default_points())),
    );
    check("metadata", metadata_json(&store));
    check(
        "explicit_duplicates",
        reading(store.get_value(
            &n,
            &points(vec![
                k.clone(),
                u.clone(),
                k.clone(),
                Part::atom("unknown"),
                Part::Binary(b"updates".to_vec()),
            ]),
        )),
    );
    check("alias_updates", ok(store.add_alias(&alias, &n, &u)));
    check(
        "alias_list_rejected",
        ok(store.add_alias(&Alias::Atom("runtime_procs".into()), &n, &k)),
    );
    first.monitor("long_gc").unwrap().blocking_wait().unwrap();
    let Reading::Values(values) = store.alias_value(&alias).unwrap() else {
        panic!()
    };
    let Value::Integer(v) = &values[0].1 else {
        panic!()
    };
    check("alias_read", tuple(vec![atom("ok"), integer(v)]));
    check(
        "enable_cache",
        ok(store.set_runtime_probe(RuntimeProbeSettings {
            cache_ms: Some(100000),
            ..Default::default()
        })),
    );
    check(
        "cache_fill_duplicates",
        reading(store.get_value(
            &n,
            &points(vec![k.clone(), u.clone(), k.clone(), u.clone()]),
        )),
    );
    let pair = Part::Tuple(vec![u.clone(), Part::Integer(1.into())]);
    check(
        "cache_metadata_pair",
        ok(store
            .cache_write(&n, &pair, &Value::Integer(77.into()), 100000)
            .map(|_| ())),
    );
    check(
        "default_cached_pair",
        reading(store.get_value(&n, &Points::default_points())),
    );
    input.seed.store(100, Ordering::SeqCst);
    first.refresh().unwrap().blocking_wait().unwrap();
    check(
        "cached_old_values",
        reading(store.get_value(&n, &points(vec![u.clone(), k.clone()]))),
    );
    check(
        "gauge_updated",
        reading(store.get_value(
            &runtime::name(&["procs"]),
            &Points::One(Part::atom("value")),
        )),
    );
    check("reset", ok(store.reset(&n)));
    first.datapoints().unwrap().blocking_wait().unwrap();
    check(
        "cached_after_reset",
        reading(store.get_value(&n, &points(vec![u.clone(), k.clone()]))),
    );
    assert_eq!(store.cache_read(&n, &pair).unwrap(), None);
    check("pair_cache_after_reset", atom("not_found"));
    check(
        "default_after_reset",
        reading(store.get_value(&n, &Points::default_points())),
    );
    check(
        "disable_cache",
        ok(store.set_runtime_probe(RuntimeProbeSettings {
            cache_ms: Some(0),
            ..Default::default()
        })),
    );
    check(
        "fresh_after_reset",
        reading(store.get_value(&n, &points(vec![u.clone(), k.clone()]))),
    );
    check(
        "public_options",
        ok(store.set_runtime_probe(RuntimeProbeSettings {
            datapoints: Some(vec![]),
            ..Default::default()
        })),
    );
    check("metadata_after_options", metadata_json(&store));
    check("already_enabled", ok(store.set_enabled(&n, true)));
    check("disable", ok(store.set_enabled(&n, false)));
    assert_eq!(input.released.load(Ordering::SeqCst), 1);
    check(
        "disable_joins",
        atom(if first.info().joined { "true" } else { "false" }),
    );
    check(
        "disabled_read",
        reading(store.get_value(&n, &points(vec![u.clone(), k.clone()]))),
    );
    check("disabled_metadata", metadata_json(&store));
    check(
        "disabled_options",
        ok(store.set_runtime_probe(RuntimeProbeSettings {
            cache_ms: Some(0),
            ..Default::default()
        })),
    );
    check("already_disabled", ok(store.set_enabled(&n, false)));
    assert_eq!(store.cache_read(&n, &u).unwrap(), None);
    check("cache_cleared_on_disable", atom("not_found"));
    input.seed.store(200, Ordering::SeqCst);
    check("reenable", ok(store.set_enabled(&n, true)));
    assert_eq!(input.clients.lock().unwrap().len(), 2);
    check(
        "fresh_owner",
        reading(store.get_value(&n, &points(vec![u, k]))),
    );
    check(
        "gauge_not_reset_by_ensure",
        reading(store.get_value(
            &runtime::name(&["procs"]),
            &Points::One(Part::atom("value")),
        )),
    );
    assert_eq!(index, 31);
    store.close();
    assert!(input.client().info().joined);
    assert_eq!(input.released.load(Ordering::SeqCst), 2);
}

#[test]
fn blocked_gauge_publication_and_read_can_retire_without_registry_deadlock() {
    let (store, input) = setup(RuntimeProbeOptions {
        cache_ms: 100000,
        ..Default::default()
    });
    let old = input.client();
    let (entered, release) = input.block();
    let refresh = old.refresh().unwrap();
    entered.recv_timeout(Duration::from_secs(3)).unwrap();
    let before = old.info().accepted;
    let reading_store = store.clone();
    let reading = thread::spawn(move || {
        reading_store.get_value(&name(), &Points::One(Part::atom("updates")))
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    while old.info().accepted == before {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    let retiring = store.clone();
    let (done, wait) = mpsc::channel();
    let join = thread::spawn(move || {
        done.send(retiring.set_enabled(&name(), false)).unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    while !old.info().closing {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(wait.recv_timeout(Duration::from_millis(20)).is_err());
    release.send(()).unwrap();
    refresh.blocking_wait().unwrap();
    wait.recv_timeout(Duration::from_secs(3)).unwrap().unwrap();
    join.join().unwrap();
    assert_eq!(reading.join().unwrap(), Err(Error::Stale));
    assert!(old.info().joined);
    assert_eq!(old.info().pending, 0);
    assert_eq!(
        store.cache_read(&name(), &Part::atom("updates")).unwrap(),
        None
    );
    store.set_enabled(&name(), true).unwrap();
    assert_eq!(input.clients.lock().unwrap().len(), 2);
    store.close();
    assert!(input.client().info().joined);
}

#[tokio::test(flavor = "current_thread")]
async fn registry_service_reads_nested_points_and_joins_runtime_owner() {
    let store = Arc::new(Store::new(Default::default()).unwrap());
    let mut owner = super::super::Owner::spawn(store.clone()).unwrap();
    let service = owner.client();
    let input = Arc::new(Input::default());
    service
        .install_runtime_probe(input.clone(), &Default::default())
        .unwrap();
    let current = input.client();
    let query = Points::One(Part::List(runtime::name(&["procs"])));
    assert!(
        matches!(service.get_value(&name(),&query).unwrap(),Reading::Values(v) if v==vec![(Part::List(runtime::name(&["procs"])),Value::Integer(1.into()))])
    );
    let info = service.metric_info(&name()).unwrap();
    let dp = info.datapoints.unwrap();
    assert_eq!(dp.len(), 17);
    assert!(dp.iter().all(|p| matches!(p, Part::Tuple(_))));
    assert!(
        !store
            .valid(
                &Selector::Metric(name()),
                &Points::One(Part::atom("updates"))
            )
            .unwrap()
    );
    assert!(
        store
            .valid(&Selector::Metric(name()), &Points::One(dp[0].clone()))
            .unwrap()
    );
    assert_eq!(
        store.read(&Selector::Metric(name()), &query).unwrap()[0].values[0].1,
        report::Value::Integer(1.into())
    );
    service
        .set_runtime_probe(RuntimeProbeSettings {
            cache_ms: Some(50),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(service.runtime_probe_options().unwrap().cache_ms, 50);
    current.monitor("long_gc").unwrap().await.unwrap();
    assert!(service.runtime_probe_info().unwrap().unwrap().ready);
    owner.finish().await;
    assert!(service.info().joined);
    assert!(current.info().joined);
    assert_eq!(input.released.load(Ordering::SeqCst), 1);
    assert_eq!(store.get_value(&name(), &query), Err(Error::Closed));
}

#[test]
fn deletion_dormant_install_and_failed_worker_keep_owner_lifetimes_separate() {
    let (store, input) = setup(RuntimeProbeOptions {
        enabled: false,
        ..Default::default()
    });
    assert!(input.clients.lock().unwrap().is_empty());
    assert_eq!(store.runtime_probe_info().unwrap(), None);
    assert_eq!(
        store.get_value(&runtime::name(&["procs"]), &Points::default_points()),
        Err(Error::NotFound)
    );
    store.set_enabled(&name(), true).unwrap();
    let first = input.client();
    first
        .monitor("unknown")
        .unwrap()
        .blocking_wait()
        .unwrap_err();
    assert_eq!(
        store.get_value(&name(), &Points::One(Part::atom("updates"))),
        Err(Error::Closed)
    );
    store.set_enabled(&name(), false).unwrap();
    assert!(first.info().joined);
    store.remove(&runtime::name(&["procs"])).unwrap();
    store.remove(&runtime::name(&["io", "in"])).unwrap();
    let revision = store.catalog(None).unwrap().unwrap().revision;
    store.set_enabled(&name(), true).unwrap();
    assert_eq!(store.catalog(None).unwrap().unwrap().revision, revision + 3);
    let second = input.client();
    store.remove(&name()).unwrap();
    assert!(second.info().joined);
    assert_eq!(store.runtime_probe_info(), Err(Error::NotFound));
    let snapshot = super::super::Metric {
        entry: Entry {
            name: name(),
            kind: "probe".into(),
            enabled: true,
        },
        values: vec![(Part::atom("updates"), report::Value::Integer(99.into()))],
    };
    store.store_frame(vec![snapshot], false, true).unwrap();
    assert_eq!(store.runtime_probe_info(), Err(Error::NotFound));
    store
        .install_runtime_probe(input.clone(), &Default::default())
        .unwrap();
    let third = input.client();
    store.close();
    assert!(third.info().joined);
    assert_eq!(input.released.load(Ordering::SeqCst), 3);
}

#[test]
fn named_runtime_probes_preserve_independent_callbacks_cache_and_retirement() {
    let store = Arc::new(Store::new(Default::default()).unwrap());
    store.claim().unwrap();
    let names = [vec![Part::atom("runtime_a")], vec![Part::atom("runtime_b")]];
    let inputs = [Arc::new(Input::default()), Arc::new(Input::default())];
    inputs[1].seed.store(100, Ordering::SeqCst);
    for (name, input) in names.iter().zip(&inputs) {
        store
            .install_runtime_probe_at(name, input.clone(), &Default::default())
            .unwrap();
    }
    assert_eq!(store.runtime_probe_info(), Err(Error::NotFound));
    let clients: Vec<_> = inputs.iter().map(|i| i.client()).collect();
    let point = Part::List(runtime::name(&["procs"]));
    let query = Points::One(point.clone());
    let value = |n: u64| {
        Ok(Reading::Values(vec![(
            point.clone(),
            Value::Integer(n.into()),
        )]))
    };
    assert_eq!(store.get_value(&names[0], &query), value(1));
    assert_eq!(store.get_value(&names[1], &query), value(101));
    store
        .set_runtime_probe_at(
            &names[0],
            RuntimeProbeSettings {
                cache_ms: Some(60_000),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        store.runtime_probe_options_at(&names[0]).unwrap().cache_ms,
        60_000
    );
    assert_eq!(
        store.runtime_probe_options_at(&names[1]).unwrap().cache_ms,
        0
    );
    assert_eq!(store.get_value(&names[0], &query), value(1));
    inputs[0].seed.store(10, Ordering::SeqCst);
    clients[0].refresh().unwrap().blocking_wait().unwrap();
    assert_eq!(store.get_value(&names[0], &query), value(1));
    store.set_enabled(&names[0], false).unwrap();
    assert!(clients[0].info().joined && !clients[1].info().joined);
    assert_eq!(store.cache_read(&names[0], &point).unwrap(), None);
    store.set_enabled(&names[0], true).unwrap();
    assert_eq!(store.get_value(&names[0], &query), value(11));
    assert!(
        store
            .runtime_probe_info_at(&names[0])
            .unwrap()
            .unwrap()
            .ready
    );
    assert_eq!(store.get_value(&names[1], &query), value(101));
    let fresh = inputs[0].client();
    store.remove(&names[1]).unwrap();
    assert!(clients[1].info().joined && !fresh.info().joined);
    store.close();
    assert!(fresh.info().joined);
    assert_eq!(store.retained_bytes(), 0);
    assert_eq!(inputs[0].released.load(Ordering::SeqCst), 2);
    assert_eq!(inputs[1].released.load(Ordering::SeqCst), 1);
}

#[test]
fn named_runtime_registration_accounts_for_names_and_preserves_callback_created_gauge() {
    let store = Arc::new(Store::new(Default::default()).unwrap());
    store.claim().unwrap();
    let input = Arc::new(Input::default());
    let oversized = vec![Part::Binary(vec![0; store.limits.report.bytes + 1])];
    assert_eq!(
        store.install_runtime_probe_at(&oversized, input.clone(), &Default::default()),
        Err(Error::Limit)
    );
    assert!(input.clients.lock().unwrap().is_empty());
    let name = runtime::name(&["procs"]);
    assert_eq!(
        store.install_runtime_probe_at(&name, input.clone(), &Default::default()),
        Err(Error::Exists)
    );
    assert_eq!(store.info(&name).unwrap().entry.kind, "gauge");
    assert!(input.client().info().joined);
    assert_eq!(input.released.load(Ordering::SeqCst), 1);
    let short = vec![];
    let long = vec![Part::Binary(vec![b'x'; 500])];
    let disabled = RuntimeProbeOptions {
        enabled: false,
        ..Default::default()
    };
    let before = store.retained_bytes();
    store
        .install_runtime_probe_at(&short, input.clone(), &disabled)
        .unwrap();
    let short_bytes = store.retained_bytes() - before;
    let before = store.retained_bytes();
    store
        .install_runtime_probe_at(&long, input, &disabled)
        .unwrap();
    assert!(store.retained_bytes() - before > short_bytes + 500);
    store.close();
    assert_eq!(store.retained_bytes(), 0);
}

#[tokio::test]
async fn named_builtin_registrations_match_native_startup_name_and_type_vectors() {
    fn part(v: &Json) -> Part {
        if let Some(v) = v.get("atom") {
            Part::atom(v.as_str().unwrap())
        } else if let Some(v) = v.get("integer") {
            Part::Integer(v.as_str().unwrap().parse().unwrap())
        } else if let Some(v) = v.get("binary") {
            Part::Binary(hex::decode(v.as_str().unwrap()).unwrap())
        } else if let Some(v) = v.get("list") {
            Part::List(v.as_array().unwrap().iter().map(part).collect())
        } else {
            Part::Tuple(v["tuple"].as_array().unwrap().iter().map(part).collect())
        }
    }
    fn name(v: &Json) -> Name {
        v["list"].as_array().unwrap().iter().map(part).collect()
    }
    let vectors: Json = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_metric_probe_names.json"
    ))
    .unwrap();
    assert_eq!(vectors["cases"].as_array().unwrap().len(), 5);
    let node = crate::test_support::Node::new();
    for row in vectors["cases"].as_array().unwrap() {
        let store = Arc::new(Store::new(Default::default()).unwrap());
        let mut owner = super::super::Owner::spawn(store.clone()).unwrap();
        let service = owner.client();
        let input = Arc::new(Input::default());
        for item in row["input"]["list"].as_array().unwrap() {
            let pair = item["tuple"].as_array().unwrap();
            let name = name(&pair[0]);
            match pair[1]["atom"].as_str().unwrap() {
                "aec_tx_pool_metrics_probe" => service
                    .install_pool_probe_at(&name, &Default::default())
                    .unwrap(),
                "aec_chain_metrics_probe" => service
                    .install_chain_probe_at(&name, &node.db, &Default::default())
                    .unwrap(),
                "aec_monitor_metrics_probe" => service
                    .install_runtime_probe_at(&name, input.clone(), &Default::default())
                    .unwrap(),
                module => panic!("unexpected native fixture provider {module}"),
            }
        }
        let actual: Vec<_> = store
            .find_entries(&vec![])
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "probe")
            .map(|e| {
                let entry = store.lock();
                let entry = &entry.entries[&e.name];
                let module = if entry.runtime_probe.is_some() {
                    "aec_monitor_metrics_probe"
                } else {
                    match entry.sampled_probe.as_ref().unwrap().kind {
                        super::super::sampled_probe::Kind::Pool => "aec_tx_pool_metrics_probe",
                        super::super::sampled_probe::Kind::Chain => "aec_chain_metrics_probe",
                    }
                };
                tuple(vec![
                    list(e.name.iter().map(term).collect()),
                    atom(&e.kind),
                    atom(module),
                ])
            })
            .collect();
        let expected: Vec<_> = row["entries"]["list"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| tuple(e["tuple"].as_array().unwrap()[..3].to_vec()))
            .collect();
        assert_eq!(actual, expected, "{}", row["id"]);
        owner.finish().await;
        assert!(service.info().joined);
        assert_eq!(store.retained_bytes(), 0);
        assert!(
            input
                .clients
                .lock()
                .unwrap()
                .iter()
                .all(|c| c.info().joined)
        );
    }
}
