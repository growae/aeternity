use super::*;
use ae_node::{
    application::{self, command::Command as OperatorCommand},
    configuration::{
        application_input::Snapshot,
        metrics::{
            Metrics, ProcessSelection,
            probes::{Builtin, Provider, ProviderError},
        },
    },
    runtime,
};
use ae_sync::{
    observe::{process, registry, reporter::Points},
    routing::Part,
};
use futures_util::FutureExt;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    panic::AssertUnwindSafe,
    path::Path,
    sync::{Arc, Mutex},
};

fn lab() -> Lab {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    lab.write("node.json", &config);
    lab
}
fn operator(lab: &Lab, process: Option<bool>, probes: Option<&str>) {
    let mut fields = vec![];
    if let Some(value) = process {
        fields.push(format!("{{rust_process_metrics,{value}}}"));
    }
    if let Some(value) = probes {
        fields.push(format!("{{metrics_probes,{value}}}"));
    }
    std::fs::write(
        lab.0.join("process.config"),
        format!("[{{aecore,[{}]}}].", fields.join(",")),
    )
    .unwrap();
}
fn arguments(lab: &Lab) -> Box<application::command::Arguments> {
    let OperatorCommand::Run(arguments) = OperatorCommand::parse(
        lab.command()
            .get_args()
            .map(ToOwned::to_owned)
            .chain([OsString::from("-config"), OsString::from("process")]),
    )
    .unwrap() else {
        panic!("run expected")
    };
    arguments
}
fn environment(lab: &Lab) -> BTreeMap<OsString, OsString> {
    BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())])
}
fn capture(lab: &Lab) -> Snapshot {
    arguments(lab)
        .capture_operator(
            &lab.0,
            &environment(lab),
            Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap()
}
fn stage(lab: &Lab, captured: &Snapshot) -> application::Plan {
    arguments(lab)
        .stage_with_operator(
            &lab.0,
            &environment(lab),
            Path::new(env!("CARGO_BIN_EXE_ae-node")),
            captured,
        )
        .unwrap()
}
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(12), future)
        .await
        .unwrap()
}
async fn until(mut condition: impl FnMut() -> bool) {
    within(async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

// Each test catches its observations before joining the actual current owner.
// Retired clients remain observable across replacement and failure recovery.
#[derive(Default)]
struct Active {
    running: Option<application::Running>,
    retired: Vec<(runtime::Handle, Option<process::Client>, u64)>,
}
impl Active {
    fn launch(&mut self, prepared: application::Prepared) {
        assert!(self.running.is_none());
        self.running = Some(prepared.launch().unwrap());
    }
    fn running(&self) -> &application::Running {
        self.running.as_ref().unwrap()
    }
    async fn ready(&mut self) {
        within(self.running.as_mut().unwrap().start_http())
            .await
            .unwrap();
        until(|| self.running().handle().status().ready).await;
    }
    async fn stop(&mut self) {
        let Some(running) = self.running.take() else {
            return;
        };
        let parent = running.handle();
        let metrics = parent.metrics().unwrap();
        let store = metrics.store().unwrap();
        let registry = metrics.registry().unwrap();
        let process = parent.process_metrics();
        let result = within(running.shutdown()).await;
        let samples = process.as_ref().map_or(0, |p| p.info().samples);
        self.retired.push((parent.clone(), process, samples));
        let exit = result.unwrap();
        assert!(exit.status().joined && !exit.status().running);
        assert!(parent.status().joined && registry.info().joined);
        assert_eq!(store.retained_bytes(), 0);
        self.assert_retired();
    }
    fn assert_retired(&self) {
        for (parent, process, samples) in &self.retired {
            assert!(parent.status().joined);
            if let Some(process) = process {
                let info = process.info();
                assert!(info.joined && !info.running, "{info:?}");
                assert_eq!(info.samples, *samples);
            }
        }
    }
    async fn finish(&mut self, outcome: std::thread::Result<()>) {
        self.stop().await;
        self.assert_retired();
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }
}

fn value(store: &registry::Store, name: &[Part], value: u64) -> bool {
    store.get_value(&name.to_vec(), &Points::One(Part::atom("value")))
        == Ok(registry::Reading::Values(vec![(
            Part::atom("value"),
            registry::Value::Integer(value.into()),
        )]))
}
#[cfg(any(target_os = "macos", target_os = "linux"))]
async fn actual_sample(parent: &runtime::Handle) {
    let process = parent.process_metrics().unwrap();
    let store = parent.metrics().unwrap().store().unwrap();
    until(|| {
        let info = process.info();
        let Some(sample) = info.last else {
            return false;
        };
        let (Ok(memory), Ok(cpu)) = (sample.memory, sample.cpu) else {
            return false;
        };
        info.samples > 0
            && info.ready
            && info.running
            && memory.resident_bytes > 0
            && memory.threads > 0
            && value(
                &store,
                &process::name("memory.resident_bytes"),
                memory.resident_bytes,
            )
            && value(&store, &process::name("cpu.user_us"), cpu.user_us)
            && value(&store, &process::name("memory.available"), 1)
            && value(&store, &process::name("cpu.available"), 1)
    })
    .await;
}

#[tokio::test]
#[cfg(any(target_os = "macos", target_os = "linux"))]
async fn enabled_process_selection_with_empty_probes_samples_and_joins_actual_collector() {
    let lab = lab();
    operator(&lab, Some(true), Some("[]"));
    let captured = capture(&lab);
    let plan = stage(&lab, &captured);
    operator(&lab, Some(false), Some("[]"));
    let mut active = Active::default();
    let outcome = AssertUnwindSafe(async {
        active.launch(plan.open().unwrap());
        active.ready().await;
        let parent = active.running().handle();
        actual_sample(&parent).await;
        let store = parent.metrics().unwrap().store().unwrap();
        for suffix in ["chain", "tx_pool", "eper"] {
            assert_eq!(
                store.info(&registry::predefined::name(suffix)),
                Err(registry::Error::NotFound)
            );
        }
        assert_eq!(parent.status().metrics_error, None);
    })
    .catch_unwind()
    .await;
    active.finish(outcome).await;
}

#[tokio::test]
async fn disabled_process_selection_keeps_default_pool_and_chain_callbacks() {
    let lab = lab();
    operator(&lab, Some(false), None);
    let mut active = Active::default();
    let outcome = AssertUnwindSafe(async {
        active.launch(stage(&lab, &capture(&lab)).open().unwrap());
        active.ready().await;
        let parent = active.running().handle();
        assert!(parent.process_metrics().is_none());
        let store = parent.metrics().unwrap().store().unwrap();
        until(|| {
            store
                .pool_probe_info_at(&registry::predefined::name("tx_pool"))
                .unwrap()
                .is_some_and(|s| s.completed >= 1)
                && store
                    .chain_probe_info_at(&registry::predefined::name("chain"))
                    .unwrap()
                    .is_some_and(|s| s.completed >= 1)
        })
        .await;
        for entry in process::entries() {
            assert_eq!(store.info(&entry.name), Err(registry::Error::NotFound));
        }
    })
    .catch_unwind()
    .await;
    active.finish(outcome).await;
}

#[derive(Default)]
struct TracedProvider(Mutex<Vec<String>>);
impl Provider for TracedProvider {
    fn specification(
        &self,
        module: &str,
        database: &Arc<ae_storage::Database>,
    ) -> Result<registry::ad_hoc::Specification, ProviderError> {
        self.0.lock().unwrap().push(module.into());
        if module == "test_scalar" {
            Ok(registry::ad_hoc::Specification::Scalar {
                kind: registry::Kind::Gauge,
                enabled: true,
                cache_ms: 0,
            })
        } else {
            Builtin::default().specification(module, database)
        }
    }
}

#[tokio::test]
#[cfg(any(target_os = "macos", target_os = "linux"))]
async fn enabled_process_selection_preserves_explicit_named_provider_order() {
    let lab = lab();
    operator(
        &lab,
        Some(true),
        Some(
            "[{[custom,pool],aec_tx_pool_metrics_probe},{[custom,chain],aec_chain_metrics_probe}]",
        ),
    );
    let calls = Arc::new(TracedProvider::default());
    let mut active = Active::default();
    let outcome = AssertUnwindSafe(async {
        let mut prepared = stage(&lab, &capture(&lab)).open().unwrap();
        prepared
            .configure_metric_probe_provider(calls.clone())
            .unwrap();
        assert!(calls.0.lock().unwrap().is_empty());
        active.launch(prepared);
        active.ready().await;
        let parent = active.running().handle();
        actual_sample(&parent).await;
        let store = parent.metrics().unwrap().store().unwrap();
        let pool = vec![Part::atom("custom"), Part::atom("pool")];
        let chain = vec![Part::atom("custom"), Part::atom("chain")];
        until(|| {
            store
                .pool_probe_info_at(&pool)
                .unwrap()
                .is_some_and(|s| s.completed > 0)
                && store
                    .chain_probe_info_at(&chain)
                    .unwrap()
                    .is_some_and(|s| s.completed > 0)
        })
        .await;
        assert_eq!(
            *calls.0.lock().unwrap(),
            ["aec_tx_pool_metrics_probe", "aec_chain_metrics_probe"]
        );
        for suffix in ["chain", "tx_pool", "eper"] {
            assert_eq!(
                store.info(&registry::predefined::name(suffix)),
                Err(registry::Error::NotFound)
            );
        }
    })
    .catch_unwind()
    .await;
    active.finish(outcome).await;
}

#[tokio::test]
async fn enabled_process_selection_preserves_source_failures_and_availability_collision_cleanup() {
    let lab = lab();
    operator(&lab, Some(false), Some("[]"));
    let original = stage(&lab, &capture(&lab));
    let prepared = original.clone().open().unwrap();
    let storage = prepared.storage().clone();
    drop(prepared);
    let mut active = Active::default();
    let outcome = AssertUnwindSafe(async {
        for (probes, reason, expected) in [
            (
                "[{[first],test_scalar},{[legacy],aec_monitor_metrics_probe}]",
                "SourceUnavailable",
                vec!["test_scalar", "aec_monitor_metrics_probe"],
            ),
            (
                "[{[first],test_scalar},{[later],unknown_module}]",
                "Undefined",
                vec!["test_scalar", "unknown_module"],
            ),
            (
                "[{[ae,epoch,rust,process,cpu,available],test_scalar}]",
                "Configuration",
                vec!["test_scalar"],
            ),
        ] {
            operator(&lab, Some(true), Some(probes));
            let calls = Arc::new(TracedProvider::default());
            let mut prepared = stage(&lab, &capture(&lab))
                .bind(&storage)
                .unwrap()
                .activate()
                .unwrap();
            prepared
                .configure_metric_probe_provider(calls.clone())
                .unwrap();
            // Assign any unexpected success before asserting, so its owner is
            // still joined by the outer cleanup path.
            let error = match prepared.launch() {
                Ok(running) => {
                    active.running = Some(running);
                    panic!("startup unexpectedly succeeded")
                }
                Err(error) => error,
            };
            assert_eq!(error.phase, "runtime launch");
            assert!(error.detail().contains(reason), "{error:?}");
            if reason != "Configuration" {
                assert!(error.detail().contains("index: 1"), "{error:?}");
            }
            assert_eq!(*calls.0.lock().unwrap(), expected);
            active.launch(original.clone().bind(&storage).unwrap().activate().unwrap());
            active.ready().await;
            assert!(active.running().handle().process_metrics().is_none());
            active.stop().await;
        }
    })
    .catch_unwind()
    .await;
    active.finish(outcome).await;
}

#[tokio::test]
#[cfg(any(target_os = "macos", target_os = "linux"))]
async fn enabled_process_value_collision_retains_legacy_gauge_and_reports_process_info() {
    let lab = lab();
    operator(
        &lab,
        Some(true),
        Some("[{[ae,epoch,rust,process,cpu,user_us],test_scalar}]"),
    );
    let mut active = Active::default();
    let outcome = AssertUnwindSafe(async {
        let mut prepared = stage(&lab, &capture(&lab)).open().unwrap();
        prepared
            .configure_metric_probe_provider(Arc::new(TracedProvider::default()))
            .unwrap();
        active.launch(prepared);
        active.ready().await;
        let parent = active.running().handle();
        let process = parent.process_metrics().unwrap();
        let store = parent.metrics().unwrap().store().unwrap();
        until(|| process.info().publication_errors > 0).await;
        let name = process::name("cpu.user_us");
        store
            .update(&name, &registry::Value::Integer(777.into()))
            .unwrap();
        let previous = process.info();
        until(|| process.info().samples > previous.samples).await;
        let observed = process.info();
        assert!(observed.publication_errors > previous.publication_errors);
        assert_eq!(
            observed.last_error,
            Some(process::Error::Registry(registry::Error::Exists))
        );
        assert!(value(&store, &name, 777));
        assert!(parent.status().ready && observed.running && observed.ready);
        // Publication errors are visible on the process Client; the existing
        // aggregate metrics status does not promote each one to a fatal error.
        assert_eq!(parent.status().metrics_error, None);
    })
    .catch_unwind()
    .await;
    active.finish(outcome).await;
}

#[tokio::test]
#[cfg(any(target_os = "macos", target_os = "linux"))]
async fn process_selection_reuses_cli_capture_and_joins_fresh_snapshot_replacements() {
    let lab = lab();
    operator(&lab, Some(true), Some("[]"));
    let captured = capture(&lab);
    let mut previous = stage(&lab, &captured);
    let mut active = Active::default();
    let outcome = AssertUnwindSafe(async {
        active.launch(previous.clone().open().unwrap());
        active.ready().await;
        let storage = active.running().storage().clone();
        let cache = storage.configuration();
        actual_sample(&active.running().handle()).await;
        // Ordinary CLI JSON reload reuses captured application input. Only
        // explicit recapture sees the newly written false value.
        operator(&lab, Some(false), Some("[]"));
        let retained = stage(&lab, &captured);
        assert_eq!(
            Metrics::resolve(&retained.configuration().resolved())
                .unwrap()
                .process,
            ProcessSelection::Enabled
        );
        let disabled = stage(&lab, &capture(&lab));
        assert_eq!(
            Metrics::resolve(&disabled.configuration().resolved())
                .unwrap()
                .process,
            ProcessSelection::Disabled
        );
        operator(&lab, Some(true), Some("[]"));
        let enabled = stage(&lab, &capture(&lab));
        for (candidate, expected) in [(retained, true), (disabled, false), (enabled, true)] {
            let mut transition = cache.begin_transition().unwrap();
            let bound = candidate
                .clone()
                .bind_reload(&storage, &transition)
                .unwrap();
            let old_store = active
                .running()
                .handle()
                .metrics()
                .unwrap()
                .store()
                .unwrap();
            active.stop().await;
            active.launch(bound.activate().unwrap());
            active.ready().await;
            let parent = active.running().handle();
            assert_eq!(parent.process_metrics().is_some(), expected);
            let new_store = parent.metrics().unwrap().store().unwrap();
            assert!(!Arc::ptr_eq(&old_store, &new_store));
            assert_eq!(old_store.retained_bytes(), 0);
            if expected {
                actual_sample(&parent).await;
            }
            within(
                active
                    .running()
                    .apply_reload(&previous, &candidate, &mut transition),
            )
            .await
            .unwrap();
            transition.commit().unwrap();
            active.assert_retired();
            previous = candidate;
        }
    })
    .catch_unwind()
    .await;
    active.finish(outcome).await;
}

#[tokio::test]
#[cfg(any(target_os = "macos", target_os = "linux"))]
async fn process_selection_joins_rejected_http_candidate_and_recovers_previous_source() {
    let lab = lab();
    operator(&lab, Some(false), Some("[]"));
    let original = stage(&lab, &capture(&lab));
    let mut active = Active::default();
    let outcome = AssertUnwindSafe(async {
        active.launch(original.clone().open().unwrap());
        active.ready().await;
        let storage = active.running().storage().clone();
        let cache = storage.configuration();
        let before = cache.snapshot().unwrap();
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = lab.config();
        config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
        lab.write("node.json", &config);
        operator(&lab, Some(true), Some("[]"));
        let candidate = stage(&lab, &capture(&lab));
        let mut transition = cache.begin_transition().unwrap();
        let bound = candidate
            .clone()
            .bind_reload(&storage, &transition)
            .unwrap();
        active.stop().await;
        active.launch(bound.activate().unwrap());
        let rejected = active.running().handle();
        actual_sample(&rejected).await;
        let error = within(active.running.as_mut().unwrap().start_http())
            .await
            .err()
            .expect("owned listener prevents candidate HTTP binding");
        assert_eq!(error.phase, "HTTP bind");
        let rejected_snapshot = cache.snapshot().unwrap();
        assert_eq!(rejected_snapshot.revision, before.revision);
        assert_eq!(rejected_snapshot.source, before.source);
        assert_eq!(
            rejected_snapshot.configuration.user_map(),
            before.configuration.user_map()
        );
        active.stop().await;
        assert!(rejected.process_metrics().unwrap().info().joined);
        drop(occupied);
        transition.prepare_rollback().unwrap();
        active.launch(
            original
                .clone()
                .bind_reload(&storage, &transition)
                .unwrap()
                .activate()
                .unwrap(),
        );
        active.ready().await;
        assert!(active.running().handle().process_metrics().is_none());
        within(active.running().recover_reload(&mut transition))
            .await
            .unwrap();
        transition.commit().unwrap();
        let recovered = cache.snapshot().unwrap();
        // Both prepare_rollback and recover restore the retained snapshot;
        // each records its normal cache revision without changing the source.
        assert_eq!(recovered.revision, before.revision + 2);
        assert_eq!(recovered.source, before.source);
        assert_eq!(
            recovered.configuration.user_map(),
            before.configuration.user_map()
        );
        active.assert_retired();
    })
    .catch_unwind()
    .await;
    active.finish(outcome).await;
}
