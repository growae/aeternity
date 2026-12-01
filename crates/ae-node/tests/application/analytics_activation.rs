use super::peer_configuration::{limits, patch};
use super::staging::{stage, stop};
use super::*;
use ae_node::application;
use ae_p2p::registry::configuration::Source;
use ae_sync::{analytics, runtime::workers::Child};

fn client(running: &application::Running) -> analytics::Client {
    running
        .handle()
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .analytics
        .unwrap()
        .current()
        .unwrap()
}
async fn restart(running: &application::Running) -> analytics::Client {
    let workers = running.handle().pow().unwrap().workers().unwrap();
    workers
        .restart(Child::Analytics, workers.status().analytics_generation)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let generation = workers.status().analytics_generation;
    let mut root = running.handle();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = root.pow().unwrap().status();
            if status.ready
                && status
                    .workers
                    .as_ref()
                    .is_some_and(|w| w.analytics_generation == generation)
            {
                break;
            }
            root.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    client(running)
}
async fn collect(client: &analytics::Client, n: u8, count: usize) {
    client
        .log(
            analytics::Announcement {
                peer: ae_types::PeerPublicKey([n; 32]),
                host: analytics::Host::Binary(b"activation.peer".to_vec()),
                port: 3015.into(),
                genesis: vec![1; 32],
                top: vec![2; 32],
                difficulty: 1.into(),
                temporary: true,
            },
            None,
        )
        .unwrap()
        .await
        .unwrap();
    assert_eq!(client.snapshot().unwrap().await.unwrap().stats.len(), count);
}

#[tokio::test]
async fn analytics_activation_restarts_read_cache_and_update_existing_network_defaults() {
    for kind in ["on_demand", "pow_cuckoo"] {
        for persist in [false, true] {
            for initial in [false, true] {
                let lab = Lab::new(kind, true);
                let mut config = lab.config();
                config["chain"]["persist"] = json!(persist);
                config["sync"]["peer_analytics"] = json!(initial);
                config["sync"]
                    .as_object_mut()
                    .unwrap()
                    .remove("max_outbound");
                if persist {
                    config["sync"]["max_inbound"] = json!(7);
                }
                lab.write("node.json", &config);
                let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
                running.start_http().await.unwrap();
                let connection = running.handle().pow().unwrap().connections().unwrap();
                let generation = connection.current().unwrap().number;
                let cache = running.storage().configuration();
                let old = client(&running);
                assert_eq!(old.enabled(), initial);
                collect(&old, 1, usize::from(initial)).await;
                let initial_limits = (
                    if persist {
                        7
                    } else if initial {
                        1_000_000
                    } else {
                        100
                    },
                    if initial { 1_000_000 } else { 10 },
                );
                assert_eq!(limits(&running).await, initial_limits);
                patch(&running, json!({"sync":{"peer_analytics":!initial}}));
                assert_eq!(cache.read(false).unwrap().analytics, !initial);
                assert_eq!(old.enabled(), initial);
                assert_eq!(limits(&running).await, initial_limits);
                let next = restart(&running).await;
                assert!(!old.same_owner(&next));
                assert!(old.info().joined);
                assert_eq!(next.enabled(), !initial);
                collect(&next, 2, usize::from(!initial)).await;
                let sticky = (if persist { 7 } else { 1_000_000 }, 1_000_000);
                assert_eq!(limits(&running).await, sticky);
                patch(&running, json!({"sync":{"peer_analytics":initial}}));
                assert_eq!(next.enabled(), !initial);
                collect(&next, 3, if initial { 0 } else { 2 }).await;
                let last = restart(&running).await;
                assert_eq!(last.enabled(), initial);
                collect(&last, 4, usize::from(initial)).await;
                assert_eq!(limits(&running).await, sticky);
                assert_eq!(connection.current().unwrap().number, generation);
                stop(running).await;
                assert!(last.info().joined);
            }
        }
    }
}

#[tokio::test]
async fn analytics_activation_reload_reads_only_accepted_cache_and_recovers_overrides() {
    for persist in [false, true] {
        for changed in [false, true] {
            let lab = Lab::new("pow_cuckoo", true);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            lab.write("node.json", &config);
            let original = stage(&lab).unwrap();
            let mut running = original.clone().open().unwrap().launch().unwrap();
            running.start_http().await.unwrap();
            patch(&running, json!({"sync":{"peer_analytics":!changed}}));
            let storage = running.storage().clone();
            let source = storage.configuration();
            let mut transition = source.begin_transition().unwrap();
            config["sync"]["peer_analytics"] = json!(changed);
            lab.write("node.json", &config);
            let candidate = stage(&lab).unwrap();
            let bound = candidate
                .clone()
                .bind_reload(&storage, &transition)
                .unwrap();
            stop(running).await;
            let mut running = bound.activate().unwrap().launch().unwrap();
            running.start_http().await.unwrap();
            let staged = client(&running);
            assert_eq!(staged.enabled(), !changed);
            assert_eq!(source.read(false).unwrap().analytics, !changed);
            assert!(matches!(
                source.update(
                    ae_node::configuration::Configuration::from_value(
                        json!({"sync":{"peer_analytics":changed}})
                    )
                    .unwrap(),
                    false,
                    None,
                    || true,
                ),
                Err(ae_node::configuration::updates::CacheError::Busy)
            ));
            running
                .apply_reload(&original, &candidate, &mut transition)
                .await
                .unwrap();
            assert!(source.read(false).unwrap().analytics);
            assert_eq!(staged.enabled(), !changed);
            assert!(restart(&running).await.enabled());
            stop(running).await;
            transition.prepare_rollback().unwrap();
            assert_eq!(source.read(false).unwrap().analytics, !changed);
            let mut recovered = original
                .clone()
                .bind_reload(&storage, &transition)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            recovered.start_http().await.unwrap();
            assert_eq!(client(&recovered).enabled(), !changed);
            recovered.recover_reload(&mut transition).await.unwrap();
            transition.commit().unwrap();
            stop(recovered).await;
            let mut rebound = original
                .clone()
                .bind(&storage)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            rebound.start_http().await.unwrap();
            assert_eq!(client(&rebound).enabled(), !changed);
            stop(rebound).await;
        }
    }
}
