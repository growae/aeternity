use super::staging::{stage, stop};
use super::*;
use ae_node::{application, configuration::Configuration};
use ae_p2p::registry::configuration::{Source, Unavailable};
use ae_sync::analytics::NATIVE_CONNECTION_LIMIT;

async fn launch(plan: &application::Plan) -> application::Running {
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    running.start_http().await.unwrap();
    running
}
pub(super) fn patch(running: &application::Running, value: Value) {
    running
        .storage()
        .configuration()
        .update(
            Configuration::from_value(value).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
}
pub(super) async fn limits(running: &application::Running) -> (usize, usize) {
    let network = running
        .handle()
        .pow()
        .unwrap()
        .connections()
        .unwrap()
        .current()
        .unwrap()
        .network;
    let metrics = network.metrics().unwrap().wait().await.unwrap();
    (
        usize::try_from(metrics.maximum_inbound.as_integer().unwrap()).unwrap(),
        usize::try_from(metrics.maximum_outbound.as_integer().unwrap()).unwrap(),
    )
}

#[tokio::test]
async fn live_peer_policy_reaches_running_network_without_replacing_connections() {
    for persist in [false, true] {
        for kind in ["on_demand", "pow_cuckoo"] {
            let lab = Lab::new(kind, true);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            lab.write("node.json", &config);
            let running = launch(&stage(&lab).unwrap()).await;
            let source = running.storage().configuration();
            let connection = running.handle().pow().unwrap().connections().unwrap();
            let generation = connection.current().unwrap().number;
            let before = running.storage().database().view().unwrap().status();
            let retained = source.read(false).unwrap();
            patch(
                &running,
                json!({"sync":{"max_inbound":0,"max_outbound":17,"ping_interval":180000,"single_outbound_per_group":false,"resolver_max_retries":0,"resolver_backoff_times":[1,5]}}),
            );
            assert_eq!(limits(&running).await, (0, 17));
            let live = source.read(false).unwrap();
            assert_eq!((live.ping_interval, live.resolver_retries), (180000, 0));
            assert_eq!(live.resolver_backoff, [1, 5]);
            assert!(!live.single_outbound_per_group);
            assert_eq!(source.read(true).unwrap().maximum_outbound, 17);
            assert_ne!(*retained, *live);
            let snapshot = source.snapshot().unwrap();
            assert!(
                source
                    .update(
                        Configuration::from_value(
                            json!({"sync":{"ping_interval":0},"mempool":{"tx_ttl":999}})
                        )
                        .unwrap(),
                        false,
                        None,
                        || true
                    )
                    .is_err()
            );
            assert_eq!(source.snapshot().unwrap().revision, snapshot.revision);
            assert_eq!(*source.read(false).unwrap(), *live);
            assert_eq!(
                source.snapshot().unwrap().configuration.user_map(),
                snapshot.configuration.user_map()
            );
            patch(
                &running,
                json!({"sync":{"max_inbound":usize::MAX,"max_outbound":usize::MAX}}),
            );
            assert_eq!(limits(&running).await, (usize::MAX, usize::MAX));
            assert_eq!(connection.current().unwrap().number, generation);
            assert_eq!(
                running.storage().database().view().unwrap().status(),
                before
            );
            stop(running).await;
            assert_eq!(source.read(false), Err(Unavailable));
        }
    }
}

#[tokio::test]
async fn peer_policy_file_changes_and_rollback_preserve_explicit_user_limit_provenance() {
    for persist in [false, true] {
        for changed in [false, true] {
            let lab = Lab::new("pow_cuckoo", true);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            config["sync"]["max_inbound"] = json!(5);
            config["sync"]["max_outbound"] = json!(6);
            lab.write("node.json", &config);
            let original = stage(&lab).unwrap();
            let running = launch(&original).await;
            let storage = running.storage().clone();
            let source = storage.configuration();
            patch(
                &running,
                json!({"sync":{"max_inbound":7,"ping_interval":240000}}),
            );
            let retained = source.read(false).unwrap();
            let mut guard = source.begin_transition().unwrap();
            config["mempool"] = json!({"tx_ttl":40});
            if changed {
                config["sync"]
                    .as_object_mut()
                    .unwrap()
                    .remove("max_inbound");
            }
            lab.write("node.json", &config);
            let candidate = stage(&lab).unwrap();
            let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
            stop(running).await;
            let mut running = bound.activate().unwrap().launch().unwrap();
            running.start_http().await.unwrap();
            assert_eq!(limits(&running).await, (7, 6));
            running
                .apply_reload(&original, &candidate, &mut guard)
                .await
                .unwrap();
            assert_eq!(limits(&running).await, (if changed { 100 } else { 7 }, 6));
            assert_eq!(
                source.read(true).unwrap().maximum_inbound,
                if changed { NATIVE_CONNECTION_LIMIT } else { 7 }
            );
            assert_eq!(source.read(false).unwrap().ping_interval, 240000);
            assert_eq!(retained.maximum_inbound, 7);
            assert_eq!(
                source
                    .snapshot()
                    .unwrap()
                    .configuration
                    .get(&["sync", "max_inbound"])
                    .is_none(),
                changed
            );
            stop(running).await;
            guard.prepare_rollback().unwrap();
            assert_eq!(*source.read(false).unwrap(), *retained);
            let mut recovered = original
                .clone()
                .bind_reload(&storage, &guard)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            recovered.start_http().await.unwrap();
            recovered.recover_reload(&mut guard).await.unwrap();
            guard.commit().unwrap();
            assert_eq!(limits(&recovered).await, (7, 6));
            stop(recovered).await;
            // Ordinary service reassembly retains the operational override.
            let mut rebound = original
                .clone()
                .bind(&storage)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            rebound.start_http().await.unwrap();
            assert_eq!(limits(&rebound).await, (7, 6));
            assert_eq!(source.read(true).unwrap().maximum_inbound, 7);
            stop(rebound).await;
            drop(storage);
            assert_eq!(source.read(false), Err(Unavailable));
        }
    }
}

#[tokio::test]
async fn signed_wide_limits_survive_live_metrics_analytics_and_rebinding() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", true);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
        config["sync"]["peer_analytics"] = json!(true);
        lab.write("node.json", &config);
        let plan = stage(&lab).unwrap();
        let running = launch(&plan).await;
        let storage = running.storage().clone();
        let huge: Value = serde_json::from_str("18446744073709551616").unwrap();
        patch(
            &running,
            json!({"sync":{"max_inbound":huge,"max_outbound":-1}}),
        );
        let check = |policy: &ae_p2p::registry::configuration::Operational| {
            assert_eq!(
                ae_sync::registry::limit::json(&policy.maximum_inbound),
                huge
            );
            assert_eq!(policy.maximum_outbound, -1);
            assert!(policy.maximum_inbound.allows(usize::MAX));
            assert!(!policy.maximum_outbound.allows(0));
        };
        for analytics in [false, true] {
            check(&storage.configuration().read(analytics).unwrap());
        }
        let metrics = running
            .handle()
            .pow()
            .unwrap()
            .connections()
            .unwrap()
            .current()
            .unwrap()
            .network
            .metrics()
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            ae_sync::registry::limit::json(&metrics.maximum_inbound),
            huge
        );
        assert_eq!(metrics.maximum_outbound, -1);
        stop(running).await;
        let mut rebound = plan
            .bind(&storage)
            .unwrap()
            .activate()
            .unwrap()
            .launch()
            .unwrap();
        rebound.start_http().await.unwrap();
        for analytics in [false, true] {
            check(&storage.configuration().read(analytics).unwrap());
        }
        let metrics = rebound
            .handle()
            .pow()
            .unwrap()
            .connections()
            .unwrap()
            .current()
            .unwrap()
            .network
            .metrics()
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            ae_sync::registry::limit::json(&metrics.maximum_inbound),
            huge
        );
        assert_eq!(metrics.maximum_outbound, -1);
        stop(rebound).await;
    }
}

#[path = "peer_configuration/operator.rs"]
mod operator;
