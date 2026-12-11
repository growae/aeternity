use super::*;
use ae_sync::{
    observe::{process, registry, reporter::Points},
    routing::Part,
};

#[tokio::test]
#[cfg(any(target_os = "macos", target_os = "linux"))]
async fn configured_process_collector_samples_real_host_values_and_joins_with_application() {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    lab.write("node.json", &config);
    let mut running = super::staging::stage(&lab)
        .unwrap()
        .open()
        .unwrap()
        .launch()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .unwrap();
    let parent = running.handle();
    let process = parent.process_metrics().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !parent.status().ready || process.info().samples < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let previous = process.info();
    tokio::time::timeout(Duration::from_secs(9), async {
        while process.info().samples <= previous.samples {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let info = process.info();
    assert!(
        info.sampled_at
            .unwrap()
            .duration_since(previous.sampled_at.unwrap())
            >= ae_sync::observe::runtime_probe::UPDATE_INTERVAL
    );
    assert!(
        info.ready && info.running && info.last_error.is_none(),
        "{info:?}"
    );
    let sample = info.last.unwrap();
    let memory = sample.memory.unwrap();
    assert!(memory.resident_bytes > 0 && memory.threads > 0);
    let cpu = sample.cpu.unwrap();
    let metrics = parent.metrics().unwrap();
    let registry = metrics.registry().unwrap();
    for (suffix, value) in [
        ("memory.resident_bytes", memory.resident_bytes),
        ("threads", memory.threads),
        ("cpu.user_us", cpu.user_us),
        ("memory.available", 1),
        ("cpu.available", 1),
    ] {
        assert_eq!(
            registry
                .get_value(&process::name(suffix), &Points::One(Part::atom("value")))
                .unwrap(),
            registry::Reading::Values(vec![(
                Part::atom("value"),
                registry::Value::Integer(value.into())
            )])
        );
    }
    assert_eq!(
        registry.metric_info(&registry::runtime_probe::name()),
        Err(registry::Error::NotFound)
    );
    super::staging::stop(running).await;
    assert!(process.info().joined && !process.info().running && parent.status().joined);
    assert!(registry.info().joined && metrics.store().unwrap().retained_bytes() == 0);
}
