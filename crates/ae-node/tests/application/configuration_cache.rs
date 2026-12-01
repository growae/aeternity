use super::staging::{query, stage, stop};
use super::*;
use ae_node::configuration::{Configuration, updates::CacheError};
use ae_sync::{resilience, runtime::workers::Child as Worker};

fn patch(value: Value) -> Configuration {
    Configuration::from_value(value).unwrap()
}

#[tokio::test]
async fn cache_serializes_writers_retains_worker_state_and_closes_with_storage() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
        config["sync"]["sync_allowed_height_from_top"] = json!(3);
        config["sync"]["resist_forks_from_start"] = json!(false);
        lab.write("node.json", &config);
        let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
        let address = running.start_http().await.unwrap()[0].status().address;
        let storage = running.storage().clone();
        let client = storage.configuration();
        let source = storage.resilience();
        assert_eq!(client.snapshot().unwrap().revision, 0);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let jobs: Vec<_> = [
            json!({"mempool":{"tx_ttl":99}}),
            json!({"keys":{"peer_password":"cache-secret"}}),
        ]
        .into_iter()
        .map(|value| {
            let (client, barrier) = (client.clone(), barrier.clone());
            thread::spawn(move || {
                barrier.wait();
                client.update(patch(value), true, None, || true).unwrap()
            })
        })
        .collect();
        barrier.wait();
        for job in jobs {
            assert_eq!(job.join().unwrap().publication.delivery, None);
        }
        let snapshot = client.snapshot().unwrap();
        assert_eq!(snapshot.revision, 2);
        assert_eq!(snapshot.configuration.user_map()["mempool"]["tx_ttl"], 99);
        assert_eq!(
            snapshot.configuration.user_map()["keys"]["peer_password"],
            "cache-secret"
        );
        assert!(!format!("{snapshot:?}").contains("cache-secret"));
        assert_eq!(
            client.update(patch(json!({})), true, Some(0), || true),
            Err(CacheError::Conflict)
        );
        assert_eq!(
            client.update(patch(json!({})), true, Some(2), || false),
            Err(CacheError::Closed)
        );
        assert_eq!(client.snapshot().unwrap().revision, 2);
        assert_eq!(source.configuration().unwrap(), snapshot.source);
        // An embedding writer bypasses the cache. The next unrelated patch
        // must reflect that writer, not replace its policy with stale inputs.
        source
            .configure(ae_chain::resilience::Config {
                depth: 12,
                from_start: true,
            })
            .unwrap();
        let accepted = client
            .update(
                patch(json!({"mempool":{"tx_ttl":101}})),
                false,
                None,
                || true,
            )
            .unwrap();
        assert_eq!(accepted.revision, 4);
        assert_eq!(accepted.publication.configuration.value.depth, 12);
        assert!(accepted.publication.configuration.value.from_start);
        assert_eq!(accepted.publication.delivery, None);
        let workers = running.handle().pow().unwrap().workers().unwrap().clone();
        let binding = workers.bindings().resilience.unwrap();
        let old = binding.current().unwrap();
        old.snapshot().unwrap().await.unwrap();
        workers
            .restart(Worker::Resilience, workers.status().resilience_generation)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(old.snapshot().is_err());
        let snapshot = client.snapshot().unwrap();
        assert_eq!(snapshot.revision, 4);
        assert_eq!(snapshot.configuration.user_map()["mempool"]["tx_ttl"], 101);
        assert_eq!(
            snapshot.configuration.user_map()["keys"]["peer_password"],
            "cache-secret"
        );
        assert_eq!(
            snapshot.configuration.user_map()["sync"]["sync_allowed_height_from_top"],
            12
        );
        // The child restart acknowledgement precedes publication of the
        // enclosing application's readiness. Wait for that exact generation.
        let generation = workers.status().resilience_generation;
        let mut root = running.handle();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = root.pow().unwrap().status();
                if status.ready
                    && status
                        .workers
                        .as_ref()
                        .is_some_and(|w| w.resilience_generation == generation)
                {
                    break;
                }
                root.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(query(address, "/v3/status").await.0, 200);
        stop(running).await;
        assert!(client.snapshot().is_ok());
        // A transition guard also cannot extend the usable owner lifetime.
        let transition = client.begin_transition().unwrap();
        drop(storage);
        assert!(matches!(client.snapshot(), Err(CacheError::Closed)));
        assert_eq!(
            client.update(patch(json!({})), false, None, || true),
            Err(CacheError::Closed)
        );
        assert!(source.is_closed());
        drop(transition);
    }
}

#[tokio::test]
async fn reload_compensation_restores_complete_cache_without_rewinding_live_policy() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
        config["sync"]["sync_allowed_height_from_top"] = json!(3);
        config["sync"]["resist_forks_from_start"] = json!(false);
        lab.write("node.json", &config);
        let plan = stage(&lab).unwrap();
        let mut running = plan.clone().open().unwrap().launch().unwrap();
        running.start_http().await.unwrap();
        let storage = running.storage().clone();
        let source = storage.resilience();
        let client = storage.configuration();
        client
            .update(
                patch(json!({"mempool":{"tx_ttl":99},"keys":{"peer_password":"accepted-secret"}})),
                true,
                None,
                || true,
            )
            .unwrap();
        let original = client.snapshot().unwrap().configuration;
        let guard = client.begin_transition().unwrap();
        assert!(client.snapshot().unwrap().transitioning);
        assert!(matches!(client.begin_transition(), Err(CacheError::Busy)));
        assert_eq!(
            client.update(patch(json!({})), true, None, || true),
            Err(CacheError::Busy)
        );
        config["http"]["endpoints"]["chain"] = json!(false);
        lab.write("node.json", &config);
        let candidate = stage(&lab).unwrap();
        let bound = candidate.clone().bind(&storage).unwrap();
        stop(running).await;
        let mut running = bound.activate().unwrap().launch().unwrap();
        let address = running.start_http().await.unwrap()[0].status().address;
        assert_eq!(query(address, "/v3/key-blocks/current/height").await.0, 404);
        assert_eq!(
            client.snapshot().unwrap().configuration.user_map()["http"]["endpoints"]["chain"],
            false
        );
        assert!(client.snapshot().unwrap().transitioning);
        source
            .configure(ae_chain::resilience::Config {
                depth: 11,
                from_start: false,
            })
            .unwrap();
        assert_eq!(source.notify_sync_done(), resilience::Delivery::Accepted);
        let binding = running
            .handle()
            .pow()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .resilience
            .unwrap();
        let actual = binding
            .current()
            .unwrap()
            .snapshot()
            .unwrap()
            .await
            .unwrap();
        assert!(actual.policy.state.synchronized());
        assert_eq!(actual.policy.state.recorded_active(), Some(11));
        // Simulate failure after listener readiness. Recovery installs the old
        // plan, then restores all previously accepted cache fields.
        stop(running).await;
        let mut recovered = plan
            .bind(&storage)
            .unwrap()
            .activate()
            .unwrap()
            .launch()
            .unwrap();
        let address = recovered.start_http().await.unwrap()[0].status().address;
        guard.rollback().unwrap();
        let snapshot = client.snapshot().unwrap();
        let expected = original
            .update(
                patch(json!({"sync":{"sync_allowed_height_from_top":11}})),
                false,
            )
            .unwrap()
            .into_configuration();
        assert_eq!(snapshot.configuration.user_map(), expected.user_map());
        assert!(!snapshot.transitioning);
        assert_eq!(snapshot.source, actual.configuration);
        assert_eq!(snapshot.policy, actual.policy);
        assert_eq!(query(address, "/v3/key-blocks/current/height").await.0, 200);
        let guard = client.begin_transition().unwrap();
        let bound = candidate.bind(&storage).unwrap();
        stop(recovered).await;
        let mut final_run = bound.activate().unwrap().launch().unwrap();
        final_run.start_http().await.unwrap();
        guard.commit().unwrap();
        let snapshot = client.snapshot().unwrap();
        assert!(!snapshot.transitioning);
        assert_eq!(
            snapshot.configuration.user_map()["http"]["endpoints"]["chain"],
            false
        );
        assert_eq!(
            snapshot.configuration.user_map()["keys"]["peer_password"],
            "local-test"
        );
        assert_eq!(snapshot.source, actual.configuration);
        assert_eq!(snapshot.policy, actual.policy);
        let before = snapshot.revision;
        drop(client.begin_transition().unwrap());
        let snapshot = client.snapshot().unwrap();
        assert_eq!(snapshot.revision, before + 1);
        assert!(!snapshot.transitioning);
        stop(final_run).await;
    }
}
