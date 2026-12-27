use super::operator::Input;
use super::*;
use ae_node::configuration::{
    application_input::Term,
    metrics::probes::{Builtin, Failure, Provider, ProviderError, Reason, Selection},
};
use ae_sync::observe::{
    registry::{self, ad_hoc::Specification},
    runtime_probe::{self, worker},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

fn database() -> Arc<ae_storage::Database> {
    let network = ae_protocol::NetworkProfile::custom(
        b"ae_metric_probe_startup".to_vec(),
        vec![ae_protocol::Activation {
            height: 0,
            protocol: ae_protocol::Protocol::Roma,
        }],
    )
    .unwrap();
    let identity = ae_chain::repository::Identity::new(
        &network,
        ae_types::Hash256::ZERO,
        ae_types::Hash256::ZERO,
    );
    Arc::new(
        ae_storage::Database::open_in_memory(identity, Default::default(), Default::default())
            .unwrap(),
    )
}
#[derive(Default)]
struct FixtureSource {
    fail: bool,
    clients: Mutex<Vec<worker::Client>>,
    released: Arc<AtomicUsize>,
}
struct Subscription(Arc<AtomicUsize>);
impl Drop for Subscription {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
impl worker::Source for FixtureSource {
    fn statistics(&self) -> Result<runtime_probe::Statistics, worker::SourceError> {
        if self.fail {
            return Err(worker::SourceError::Failed);
        }
        Ok(runtime_probe::Statistics {
            processes: 1.into(),
            io_in: 2.into(),
            io_out: 3.into(),
            memory_total: 4.into(),
            memory_processes: 5.into(),
            memory_processes_used: 6.into(),
            memory_system: 7.into(),
            memory_atom: 8.into(),
            memory_atom_used: 9.into(),
            memory_binary: 10.into(),
            memory_ets: 11.into(),
        })
    }
    fn register(
        &self,
        client: worker::Client,
        triggers: &'static [(&'static str, Option<u64>)],
    ) -> Result<Box<dyn worker::Registration>, worker::SourceError> {
        assert_eq!(triggers, &runtime_probe::TRIGGERS);
        self.clients.lock().unwrap().push(client);
        Ok(Box::new(Subscription(self.released.clone())))
    }
}
struct Providers {
    builtin: Builtin,
    calls: Mutex<Vec<String>>,
}
impl Provider for Providers {
    fn specification(
        &self,
        module: &str,
        database: &Arc<ae_storage::Database>,
    ) -> Result<Specification, ProviderError> {
        self.calls.lock().unwrap().push(module.into());
        match module {
            "custom_probe_spec" => Ok(Specification::Scalar {
                kind: registry::Kind::Gauge,
                enabled: true,
                cache_ms: 17,
            }),
            _ => self.builtin.specification(module, database),
        }
    }
}
fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}
fn decode(value: &Value) -> Term {
    if let Some(v) = value["atom"].as_str() {
        Term::Atom(v.into())
    } else if let Some(v) = value["integer"].as_str() {
        Term::Integer(v.parse().unwrap())
    } else if let Some(v) = value["binary"].as_str() {
        let bytes = bytes(v);
        Term::Bits {
            length: bytes.len() * 8,
            bytes,
        }
    } else if let Some(v) = value["list"].as_array() {
        Term::List(v.iter().map(decode).collect())
    } else if let Some(v) = value["tuple"].as_array() {
        Term::Tuple(v.iter().map(decode).collect())
    } else {
        let v = value["improper"].as_array().unwrap();
        Term::Improper(vec![decode(&v[0])], Box::new(decode(&v[1])))
    }
}
fn erl(v: &Value) -> String {
    if let Some(v) = v["atom"].as_str() {
        format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'"))
    } else if let Some(v) = v["integer"].as_str() {
        v.into()
    } else if let Some(v) = v["binary"].as_str() {
        format!(
            "<<{}>>",
            bytes(v)
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        )
    } else if let Some(v) = v["list"].as_array() {
        format!("[{}]", v.iter().map(erl).collect::<Vec<_>>().join(","))
    } else if let Some(v) = v["tuple"].as_array() {
        format!("{{{}}}", v.iter().map(erl).collect::<Vec<_>>().join(","))
    } else {
        let v = v["improper"].as_array().unwrap();
        format!("[{}|{}]", erl(&v[0]), erl(&v[1]))
    }
}
fn part(v: &Value) -> routing::Part {
    match decode(v) {
        Term::Atom(s) => routing::Part::Atom(s),
        Term::Integer(n) => routing::Part::Integer(n),
        Term::Bits { bytes, .. } => routing::Part::Binary(bytes),
        Term::List(_) => {
            routing::Part::List(v["list"].as_array().unwrap().iter().map(part).collect())
        }
        Term::Tuple(_) => {
            routing::Part::Tuple(v["tuple"].as_array().unwrap().iter().map(part).collect())
        }
        _ => panic!("name fixture"),
    }
}
fn name(v: &Value) -> routing::Name {
    v["list"].as_array().unwrap().iter().map(part).collect()
}
fn encode_part(v: &routing::Part) -> Value {
    match v {
        routing::Part::Atom(v) => json!({"atom":v}),
        routing::Part::Integer(v) => json!({"integer":v.to_string()}),
        routing::Part::Binary(v) => {
            json!({"binary":v.iter().map(|b|format!("{b:02X}")).collect::<String>()})
        }
        routing::Part::List(v) => json!({"list":v.iter().map(encode_part).collect::<Vec<_>>()}),
        routing::Part::Tuple(v) => json!({"tuple":v.iter().map(encode_part).collect::<Vec<_>>()}),
    }
}
fn result(value: Result<(), Failure>) -> Value {
    let reason = match value {
        Ok(()) => return json!({"tuple":[{"atom":"ok"},{"atom":"ok"}]}),
        Err(Failure {
            reason: Reason::FunctionClause,
            ..
        }) => "function_clause",
        Err(Failure {
            reason: Reason::BadArg,
            ..
        }) => "badarg",
        Err(Failure {
            reason: Reason::Provider(ProviderError::Undefined),
            ..
        }) => "undef",
        Err(Failure {
            reason: Reason::Registry(registry::Error::TypeMismatch),
            ..
        }) => "type_mismatch",
        other => panic!("unexpected native result {other:?}"),
    };
    json!({"tuple":[{"atom":"exception"},{"atom":"error"},{"atom":reason}]})
}
#[tokio::test]
async fn captured_probe_startup_preserves_twenty_four_native_results_entries_and_provider_priority()
{
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_metric_probe_startup.json")).unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 25);
    let input = Input::new("[].");
    let database = database();
    let mut compared = 0;
    for row in fixture["cases"].as_array().unwrap() {
        if row["id"] == "init_failure" {
            continue;
        } // Native facade refuses a pool name; Rust source failure has its own concrete test below.
        let absent = row["id"] == "absent";
        input.write(&if absent {
            "[].".into()
        } else {
            format!(
                "[{{aecore,[{{metrics_probes,{}}},{{'$setup_vars',{}}}]}}].",
                erl(&row["input"]),
                erl(&row["vars"])
            )
        });
        let snapshot = input.capture();
        let mut context = context(&json!({}));
        snapshot.apply(&mut context).unwrap();
        let config = Configuration::from_value(json!({})).unwrap();
        let selected = Metrics::resolve(&config.resolve(&context).unwrap())
            .unwrap()
            .probes;
        let selected = if absent {
            assert_eq!(selected, Selection::RustDefault);
            Selection::Explicit(Term::List(vec![]))
        } else {
            selected
        };
        assert_eq!(
            selected,
            Selection::Explicit(decode(&row["expanded"]["tuple"][1]))
        );
        assert!(
            !snapshot
                .retained_only()
                .contains(&("aecore", "metrics_probes"))
        );
        let store = Arc::new(registry::Store::new(Default::default()).unwrap());
        let mut owner = registry::Owner::spawn(store.clone()).unwrap();
        for seed in row["seeds"]["list"].as_array().unwrap() {
            let pair = seed["tuple"].as_array().unwrap();
            store
                .put(vec![registry::Metric {
                    entry: routing::Entry {
                        name: name(&pair[0]),
                        kind: pair[1]["atom"].as_str().unwrap().into(),
                        enabled: true,
                    },
                    values: vec![],
                }])
                .unwrap();
        }
        let source = Arc::new(FixtureSource::default());
        let provider = Providers {
            builtin: Builtin {
                runtime: Some(source.clone()),
            },
            calls: Mutex::new(vec![]),
        };
        let got = selected.install(&store, &database, &provider);
        assert_eq!(result(got), row["result"], "{}", row["id"]);
        let actual:Vec<_>=store.find_entries(&vec![]).unwrap().into_iter().filter(|e|!e.name.starts_with(&runtime_probe::name(&[]))).map(|e| {
            let module=if store.pool_probe_options_at(&e.name).is_ok(){"aec_tx_pool_metrics_probe"}else if store.chain_probe_options_at(&e.name).is_ok(){"aec_chain_metrics_probe"}else if store.runtime_probe_options_at(&e.name).is_ok(){"aec_monitor_metrics_probe"}else{"exometer"};
            json!({"tuple":[{"list":e.name.iter().map(encode_part).collect::<Vec<_>>()},{"atom":e.kind},{"atom":module}]})
        }).collect();
        let expected: Vec<_> = row["entries"]["list"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| json!({"tuple":e["tuple"].as_array().unwrap()[..3].to_vec()}))
            .collect();
        assert_eq!(actual, expected, "{}", row["id"]);
        if row["id"] == "custom_spec" {
            assert_eq!(
                store
                    .info(&vec![routing::Part::atom("custom")])
                    .unwrap()
                    .cache_ms,
                Some(17)
            );
        }
        if row["id"] == "duplicate_same" {
            assert_eq!(
                *provider.calls.lock().unwrap(),
                ["aec_tx_pool_metrics_probe", "aec_tx_pool_metrics_probe"]
            );
        }
        if row["id"] == "reversed" {
            assert_eq!(
                *provider.calls.lock().unwrap(),
                [
                    "aec_monitor_metrics_probe",
                    "aec_chain_metrics_probe",
                    "aec_tx_pool_metrics_probe"
                ]
            );
        }
        owner.finish().await;
        assert!(owner.client().info().joined);
        assert_eq!(store.retained_bytes(), 0);
        assert!(
            source
                .clients
                .lock()
                .unwrap()
                .iter()
                .all(|c| c.info().joined)
        );
        compared += 1;
    }
    assert_eq!(compared, 24);
}
#[tokio::test]
async fn runtime_provider_absence_and_source_failure_preserve_prior_entries_until_owner_shutdown() {
    let db = database();
    let input = Input::new(
        "[{aecore,[{metrics_probes,[{[a],aec_tx_pool_metrics_probe},{[b],aec_monitor_metrics_probe},{[c],aec_chain_metrics_probe}]}]}].",
    );
    let selection = super::operator::resolved(&input.capture(), json!({}))
        .unwrap()
        .probes;
    for fail in [false, true] {
        let store = Arc::new(registry::Store::new(Default::default()).unwrap());
        let mut owner = registry::Owner::spawn(store.clone()).unwrap();
        let source = Arc::new(FixtureSource {
            fail: true,
            ..Default::default()
        });
        let provider = Builtin {
            runtime: fail.then(|| source.clone() as Arc<dyn worker::Source>),
        };
        let reason = if fail {
            Reason::Registry(registry::Error::Panicked)
        } else {
            Reason::Registry(registry::Error::SourceUnavailable)
        };
        assert_eq!(
            selection.install(&store, &db, &provider),
            Err(Failure { index: 1, reason })
        );
        assert!(
            store
                .pool_probe_info_at(&vec![routing::Part::atom("a")])
                .unwrap()
                .unwrap()
                .running
        );
        for name in ["b", "c"] {
            assert_eq!(
                store.info(&vec![routing::Part::atom(name)]),
                Err(registry::Error::NotFound)
            );
        }
        // A matching ad_hoc entry bypasses callback initialization, including
        // source acquisition; a resolved probe entry mismatches first.
        store
            .put(vec![registry::Metric {
                entry: routing::Entry {
                    name: vec![routing::Part::atom("existing")],
                    kind: "ad_hoc".into(),
                    enabled: true,
                },
                values: vec![],
            }])
            .unwrap();
        let specification = Builtin::default()
            .specification("aec_monitor_metrics_probe", &db)
            .unwrap();
        assert_eq!(
            store.ensure_ad_hoc(
                &vec![routing::Part::atom("existing")],
                specification.clone()
            ),
            Ok(())
        );
        assert_eq!(
            store.ensure_ad_hoc(&vec![routing::Part::atom("a")], specification),
            Err(registry::Error::TypeMismatch)
        );
        owner.finish().await;
        assert!(owner.client().info().joined);
        assert_eq!(store.retained_bytes(), 0);
        assert!(source.clients.lock().unwrap().is_empty());
    }
}
#[test]
fn probe_selection_uses_the_captured_generation_and_typed_input_without_eager_provider_calls() {
    let input = Input::new(
        "[{aecore,[{'$setup_vars',[{\"PROBES\",{value,[{[saved],missing_module}]}}]},{metrics_probes,{'$value',\"$PROBES\"}}]}].",
    );
    let snapshot = input.capture();
    let first = super::operator::resolved(&snapshot, json!({}))
        .unwrap()
        .probes;
    input.write("[{aecore,[{metrics_probes,[]}]}].");
    assert_eq!(
        super::operator::resolved(&snapshot, json!({}))
            .unwrap()
            .probes,
        first
    );
    assert_eq!(
        super::operator::resolved(&input.capture(), json!({}))
            .unwrap()
            .probes,
        Selection::Explicit(Term::List(vec![]))
    );
    let context = context(&json!({"metrics_probes":[]}));
    let config = Configuration::from_value(json!({})).unwrap();
    assert!(matches!(
        Metrics::resolve(&config.resolve(&context).unwrap()),
        Err(Error::Resolution(_))
    ));
}

fn mixed_datapoint_rules() -> Value {
    json!({"metrics":{"port":0, "rules":[
        {"name":"ae.epoch.aecore.**","datapoints":"value,unknownpoint","actions":"none"},
        {"name":"ae.epoch.aecore.**","datapoints":"value,updates","actions":"log"},
        {"actions":"send"}
    ]}})
}

#[test]
fn default_first_height_route_matches_the_original_release_probe_list() {
    let cfg = Configuration::from_value(mixed_datapoint_rules()).unwrap();
    let defaults = Metrics::resolve(&cfg.resolve(&context(&json!({}))).unwrap()).unwrap();
    assert_eq!(defaults.probes, Selection::RustDefault);
    let native: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_metric_probe_startup.json")).unwrap();
    let release = native["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "release_defaults")
        .unwrap();
    let input = Input::new(&format!(
        "[{{aecore,[{{metrics_probes,{}}}]}}].",
        erl(&release["input"])
    ));
    let explicit = super::operator::resolved(&input.capture(), mixed_datapoint_rules()).unwrap();
    assert_eq!(
        explicit.probes,
        Selection::Explicit(decode(&release["input"]))
    );
    for metrics in [defaults, explicit] {
        let mut routing = None;
        metrics
            .apply(&mut routing, &mut observe::Config::default())
            .unwrap();
        let setup = routing.unwrap();
        let mut engine = routing::Engine::new(setup.config, setup.entries, setup.atoms).unwrap();
        let mut key = routing::Key {
            name: registry::predefined::name("chain.height"),
            datapoint: routing::Part::atom("value"),
        };
        assert_eq!(engine.cached(&key).unwrap(), None);
        assert_eq!(
            engine.destinations(&key).unwrap(),
            Some(vec!["log".to_owned()])
        );
        key.datapoint = routing::Part::atom("default");
        assert_eq!(engine.cached(&key).unwrap(), Some(vec!["send".to_owned()]));
    }
}

#[test]
fn selected_monitor_allows_mixed_datapoint_rules_before_the_first_probe_report() {
    let input = Input::new("[].");
    let user = mixed_datapoint_rules();
    let height = routing::Key {
        name: registry::predefined::name("chain.height"),
        datapoint: routing::Part::atom("value"),
    };
    let monitor = routing::Key {
        name: registry::predefined::name("custom"),
        datapoint: routing::Part::atom("updates"),
    };
    for (text, routes_updates) in [
        ("[].", true),
        ("[{aecore,[{metrics_probes,[]}]}].", false),
        (
            "[{aecore,[{metrics_probes,[{[ae,epoch,aecore,custom],aec_chain_metrics_probe}]}]}].",
            false,
        ),
        (
            "[{aecore,[{metrics_probes,[{[pool],aec_tx_pool_metrics_probe},{[ae,epoch,aecore,custom],aec_monitor_metrics_probe}]}]}].",
            true,
        ),
    ] {
        input.write(text);
        let metrics = super::operator::resolved(&input.capture(), user.clone()).unwrap();
        let mut routing = None;
        metrics
            .apply(&mut routing, &mut observe::Config::default())
            .unwrap();
        let setup = routing.unwrap();
        let mut engine = routing::Engine::new(setup.config, setup.entries, setup.atoms).unwrap();
        let action = if routes_updates { "log" } else { "send" };
        let expected = Some(vec![action.to_owned()]);
        assert_eq!(engine.destinations(&height).unwrap(), expected, "{text}");
        if routes_updates {
            engine
                .register(vec![routing::Entry {
                    name: monitor.name.clone(),
                    kind: "probe".into(),
                    enabled: true,
                }])
                .unwrap();
            assert_eq!(engine.destinations(&monitor).unwrap(), expected);
            assert_eq!(engine.cached(&height).unwrap(), expected);
        }
    }
}

#[test]
fn monitor_datapoint_obeys_the_existing_atom_quota_before_publication() {
    let input = Input::new("[{aecore,[{metrics_probes,[]}]}].");
    let mut observer = observe::Config::default();
    let mut routing = None;
    super::operator::resolved(&input.capture(), json!({}))
        .unwrap()
        .apply(&mut routing, &mut observer)
        .unwrap();
    let setup = routing.as_mut().unwrap();
    let mut known = setup.atoms.clone();
    for entry in &setup.entries {
        known.insert(entry.kind.clone());
        for part in &entry.name {
            if let routing::Part::Atom(atom) = part {
                known.insert(atom.clone());
            }
        }
    }
    assert!(!known.contains("updates"));
    setup.config.limits.atoms = known.len();
    observer.interval = Duration::from_secs(29);
    input.write("[{aecore,[{metrics_probes,[{[eper],aec_monitor_metrics_probe}]}]}].");
    let metrics = super::operator::resolved(
        &input.capture(),
        json!({"metrics":{"rules":[
            {"datapoints":"value,updates","actions":"log"}
        ]}}),
    )
    .unwrap();
    assert!(matches!(
        metrics.apply(&mut routing, &mut observer),
        Err(Error::Routing(routing::Error::Limit))
    ));
    let setup = routing.as_mut().unwrap();
    assert!(!setup.atoms.contains("updates"));
    assert!(setup.config.rules.is_empty());
    assert_eq!(observer.interval, Duration::from_secs(29));
    setup.config.limits.atoms += 1;
    metrics.apply(&mut routing, &mut observer).unwrap();
    assert!(routing.unwrap().atoms.contains("updates"));
}
