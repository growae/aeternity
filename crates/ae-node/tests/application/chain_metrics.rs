use super::*;
use ae_sync::{
    chain::on_demand::control::{Command as ConsensusCommand, Kind},
    observe::{registry, reporter::Points},
};
use num_bigint::{BigInt, Sign};

async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
fn difficulty(database: &ae_storage::Database) -> BigInt {
    let view = database.view().unwrap();
    let record = view.require_record(view.status().tip.unwrap()).unwrap();
    BigInt::from_bytes_be(Sign::Plus, record.difficulty.as_bytes())
}
fn sampled(client: &registry::Client) -> registry::Reading {
    client
        .get_value(
            &registry::predefined::name("chain"),
            &Points::default_points(),
        )
        .unwrap()
}
fn value(n: BigInt) -> registry::Reading {
    registry::Reading::Values(vec![(
        ae_sync::routing::Part::atom("total_difficulty"),
        registry::Value::Integer(n),
    )])
}
fn count(client: &registry::Client) -> BigInt {
    let registry::Reading::Values(values) = client
        .get_value(
            &registry::predefined::name("mining.interval"),
            &Points::One(ae_sync::routing::Part::atom("n")),
        )
        .unwrap()
    else {
        panic!("enabled histogram");
    };
    let registry::Value::Integer(n) = &values[0].1 else {
        panic!("integer count");
    };
    n.clone()
}

async fn event(database: &ae_storage::Database) {
    // Native slot-histogram `n` counts summarized samples, not input events.
    // Separate events beyond the default 10 ms slot so each accepted interval
    // adds one sample without depending on same-slot extra-value selection.
    tokio::time::sleep(Duration::from_millis(20)).await;
    database
        .instrumentation()
        .event(ae_chain::instrumentation::Event::BlockCreated);
}

#[tokio::test]
async fn application_chain_probe_samples_new_blocks_and_owns_interval_event_lifecycle() {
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
    let database = running.storage().database().clone();
    let initial = difficulty(&database);
    until(|| registry.chain_probe_info().unwrap().unwrap().completed >= 1).await;
    assert_eq!(sampled(&registry), value(initial.clone()));
    assert_eq!(
        registry.chain_probe_options().unwrap(),
        registry::ChainProbeOptions::default()
    );
    let before = registry.chain_probe_info().unwrap().unwrap();
    let done = tokio::time::timeout(
        Duration::from_secs(10),
        parent
            .commands()
            .unwrap()
            .client
            .submit(ConsensusCommand::Blocks {
                count: 1,
                kind: Kind::Key,
            })
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        done.result.as_ref().unwrap().command.result.is_ok(),
        "{done:?}"
    );
    let expected = difficulty(&database);
    assert!(expected > initial);
    until(|| {
        registry.chain_probe_info().unwrap().unwrap().completed > before.completed
            && sampled(&registry) == value(expected.clone())
    })
    .await;
    let name = registry::predefined::name("chain");
    event(&database).await;
    event(&database).await;
    let before = count(&registry);
    registry.set_enabled(&name, false).unwrap();
    event(&database).await;
    event(&database).await;
    assert_eq!(count(&registry), before);
    registry.set_enabled(&name, true).unwrap();
    event(&database).await;
    assert_eq!(
        count(&registry),
        before,
        "fresh probe owns fresh event clocks"
    );
    event(&database).await;
    assert_eq!(count(&registry), &before + 1);
    registry.reset(&name).unwrap();
    event(&database).await;
    assert_eq!(count(&registry), &before + 2, "reset keeps the event clock");
    metrics.store().unwrap().remove(&name).unwrap();
    event(&database).await;
    assert_eq!(
        count(&registry),
        &before + 2,
        "deletion stops event handling"
    );
    super::staging::stop(running).await;
    assert!(
        parent.status().joined
            && registry.info().joined
            && metrics.store().unwrap().retained_bytes() == 0
    );
}
