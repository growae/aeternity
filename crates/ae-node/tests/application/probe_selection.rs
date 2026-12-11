use super::*;
use ae_node::application::{self, command::Command as OperatorCommand};
use ae_sync::{
    observe::{registry, reporter::Points},
    routing::Part,
};
use std::{collections::BTreeMap, ffi::OsString, path::Path};
fn stage(lab: &Lab, value: &str) -> application::Plan {
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    lab.write("node.json", &config);
    std::fs::write(
        lab.0.join("probes.config"),
        format!("[{{aecore,[{{metrics_probes,{value}}}]}}]."),
    )
    .unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("probes")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(values).unwrap() else {
        panic!("run")
    };
    let plan = args
        .stage(
            &lab.0,
            &BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]),
            Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap();
    // Startup uses the captured generation, not a second file read.
    std::fs::write(lab.0.join("probes.config"), "[].").unwrap();
    plan
}
async fn until(mut f: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while !f() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn configured_empty_probe_selection_starts_without_default_probe_recreation() {
    let lab = Lab::new("on_demand", true);
    let mut running = stage(&lab, "[]").open().unwrap().launch().unwrap();
    running.start_http().await.unwrap();
    let parent = running.handle();
    until(|| parent.status().ready).await;
    let metrics = parent.metrics().unwrap();
    let client = metrics.registry().unwrap();
    let store = metrics.store().unwrap();
    // Pass the ordinary five-second callback interval and several observer frames.
    tokio::time::sleep(Duration::from_millis(5200)).await;
    for suffix in ["chain", "tx_pool", "eper"] {
        assert_eq!(
            client.metric_info(&registry::predefined::name(suffix)),
            Err(registry::Error::NotFound)
        );
    }
    running
        .storage()
        .database()
        .instrumentation()
        .event(ae_chain::instrumentation::Event::BlockCreated);
    tokio::time::sleep(Duration::from_millis(20)).await;
    running
        .storage()
        .database()
        .instrumentation()
        .event(ae_chain::instrumentation::Event::BlockCreated);
    assert_eq!(
        client.get_value(
            &registry::predefined::name("mining.interval"),
            &Points::One(Part::atom("n"))
        ),
        Ok(registry::Reading::Values(vec![(
            Part::atom("n"),
            registry::Value::Integer(0.into())
        )]))
    );
    // An explicit list is authoritative: the implicit Rust process collector
    // is omitted too, so an empty selection owns no callback collectors.
    assert!(parent.process_metrics().is_none());
    super::staging::stop(running).await;
    assert!(parent.status().joined && client.info().joined);
    assert_eq!(store.retained_bytes(), 0);
}
#[tokio::test]
async fn configured_named_pool_and_chain_probes_sample_and_join_in_the_application() {
    let lab = Lab::new("on_demand", true);
    let mut running = stage(
        &lab,
        "[{[custom,pool],aec_tx_pool_metrics_probe},{[custom,chain],aec_chain_metrics_probe}]",
    )
    .open()
    .unwrap()
    .launch()
    .unwrap();
    running.start_http().await.unwrap();
    let parent = running.handle();
    until(|| parent.status().ready).await;
    assert!(parent.process_metrics().is_none());
    let metrics = parent.metrics().unwrap();
    let client = metrics.registry().unwrap();
    let store = metrics.store().unwrap();
    let pool = vec![Part::atom("custom"), Part::atom("pool")];
    let chain = vec![Part::atom("custom"), Part::atom("chain")];
    until(|| {
        store.pool_probe_info_at(&pool).unwrap().unwrap().completed >= 1
            && store
                .chain_probe_info_at(&chain)
                .unwrap()
                .unwrap()
                .completed
                >= 1
    })
    .await;
    for (name, point) in [(&pool, "pending_txs"), (&chain, "total_difficulty")] {
        let registry::Reading::Values(values) =
            client.get_value(name, &Points::default_points()).unwrap()
        else {
            panic!("enabled")
        };
        assert_eq!(values.len(), 1);
        assert_eq!(values[0].0, Part::atom(point));
    }
    for suffix in ["chain", "tx_pool"] {
        assert_eq!(
            client.metric_info(&registry::predefined::name(suffix)),
            Err(registry::Error::NotFound)
        );
    }
    assert!(metrics.predefined().unwrap().info().last_error.is_none());
    super::staging::stop(running).await;
    assert!(parent.status().joined && client.info().joined);
    assert_eq!(store.retained_bytes(), 0);
}
#[test]
fn configured_probe_failure_is_reported_after_the_correct_item_and_releases_startup() {
    for (value, reason) in [
        (
            "[{[a],aec_tx_pool_metrics_probe},{[a],aec_tx_pool_metrics_probe}]",
            "TypeMismatch",
        ),
        (
            "[{[a],aec_tx_pool_metrics_probe},{[b],unknown_probe_module}]",
            "Undefined",
        ),
        (
            "[{[a],aec_tx_pool_metrics_probe},{[b],aec_monitor_metrics_probe}]",
            "SourceUnavailable",
        ),
        ("[{[a],aec_tx_pool_metrics_probe}|tail]", "FunctionClause"),
    ] {
        let lab = Lab::new("on_demand", true);
        let prepared = stage(&lab, value).open().unwrap();
        let error = match prepared.launch() {
            Ok(_) => panic!("invalid probe startup succeeded"),
            Err(error) => error,
        };
        assert_eq!(error.phase, "runtime launch");
        assert!(error.detail().contains("index: 1"), "{error:?}");
        assert!(error.detail().contains(reason), "{error:?}");
        // Reopen the same small application after failure; no stale registry or
        // partial callback owner may prevent its next complete generation.
        let _prepared = stage(&lab, "[]").open().unwrap();
    }
}

#[tokio::test]
async fn explicit_application_provider_can_create_a_scalar_and_is_evaluated_at_startup() {
    use ae_node::configuration::metrics::probes::{Builtin, Provider, ProviderError};
    use ae_sync::observe::registry::ad_hoc::Specification;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Custom(Arc<AtomicUsize>);
    impl Provider for Custom {
        fn specification(
            &self,
            module: &str,
            database: &Arc<ae_storage::Database>,
        ) -> Result<Specification, ProviderError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            if module == "custom_probe_spec" {
                Ok(Specification::Scalar {
                    kind: registry::Kind::Gauge,
                    enabled: true,
                    cache_ms: 17,
                })
            } else {
                Builtin::default().specification(module, database)
            }
        }
    }
    let lab = Lab::new("on_demand", true);
    let mut prepared = stage(&lab, "[{[custom,gauge],custom_probe_spec}]")
        .open()
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    prepared
        .configure_metric_probe_provider(Arc::new(Custom(calls.clone())))
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let mut running = prepared.launch().unwrap();
    running.start_http().await.unwrap();
    let parent = running.handle();
    until(|| parent.status().ready).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let client = parent.metrics().unwrap().registry().unwrap();
    let name = vec![Part::atom("custom"), Part::atom("gauge")];
    let info = client.metric_info(&name).unwrap();
    assert_eq!(info.entry.kind, "gauge");
    assert_eq!(info.cache_ms, Some(17));
    assert_eq!(
        client.get_value(&name, &Points::One(Part::atom("value"))),
        Ok(registry::Reading::Values(vec![(
            Part::atom("value"),
            registry::Value::Integer(0.into())
        )]))
    );
    super::staging::stop(running).await;
    assert!(parent.status().joined && client.info().joined);
}
