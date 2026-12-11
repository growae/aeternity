use super::*;
use ae_sync::observe::{pool, registry, reporter::Points};
use std::sync::Arc;

async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
fn pending(client: &registry::Client) -> registry::Reading {
    client
        .get_value(
            &registry::predefined::name("tx_pool"),
            &Points::default_points(),
        )
        .unwrap()
}
fn value(n: u64) -> registry::Reading {
    registry::Reading::Values(vec![(
        ae_sync::routing::Part::atom("pending_txs"),
        registry::Value::Integer(n.into()),
    )])
}

#[tokio::test]
async fn application_pool_probe_samples_periodically_survives_worker_replacement_and_joins() {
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
    until(|| parent.status().ready).await;
    let metrics = parent.metrics().unwrap();
    let registry = metrics.registry().unwrap();
    assert_eq!(
        registry.pool_probe_options().unwrap(),
        registry::PoolProbeOptions::default()
    );
    assert_eq!(pool::SAMPLE_INTERVAL, Duration::from_secs(5));
    until(|| registry.pool_probe_info().unwrap().unwrap().completed >= 1).await;
    assert_eq!(pending(&registry), value(0));
    let workers = parent.pow().unwrap().workers().unwrap().clone();
    let binding = workers.bindings().admission;
    let first = binding.current().unwrap().client;
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../ae-storage/tests/fixtures/public_bootstrap.json"
    ))
    .unwrap();
    let bytes = ae_codec::api::decode_as(
        ae_codec::api::ApiType::Transaction,
        fixture["micros"][0]["transactions"]["transactions"][0]["encoded_tx"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let transaction = Arc::new(ae_mempool::pool::Signed::decode(&bytes).unwrap());
    tokio::time::timeout(
        Duration::from_secs(5),
        first.force_push(transaction).unwrap(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(first.info().pool.active + first.info().pool.visited, 1);
    // Exercise the real five-second timer, without manually requesting a sample.
    until(|| pending(&registry) == value(1)).await;
    let before = registry.pool_probe_info().unwrap().unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        workers
            .restart(
                ae_sync::runtime::workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    let next = binding.current().unwrap().client;
    assert!(!first.same_worker(&next));
    // Pool tables are reconstituted by the worker. Read the current generation,
    // then wait for another automatic callback from the same metric owner.
    let expected = (next.info().pool.active + next.info().pool.visited) as u64;
    until(|| registry.pool_probe_info().unwrap().unwrap().completed > before.completed).await;
    assert_eq!(pending(&registry), value(expected));
    let after = registry.pool_probe_info().unwrap().unwrap();
    assert!(after.accepted > before.accepted && after.failed == 0 && after.running);
    super::staging::stop(running).await;
    assert!(parent.status().joined && workers.status().joined && registry.info().joined);
    assert_eq!(registry.pool_probe_info(), Err(registry::Error::Closed));
    assert_eq!(metrics.store().unwrap().retained_bytes(), 0);
}
