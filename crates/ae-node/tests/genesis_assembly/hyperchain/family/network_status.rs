use super::*;
use ae_chain::repository::Read;
use ae_node::application;
use ae_sync::{analytics, runtime::workers::Child};
use ae_types::PeerPublicKey;

#[tokio::test]
async fn network_status_uses_hyperchain_analytics_and_live_cache_in_both_stores() {
    let parent = Parent::start();
    for persist in [false, true] {
        for initial in [false, true] {
            for networked in [false, true] {
                let mode = if networked {
                    json!({"dev_mode":false})
                } else {
                    json!({"dev_mode":false,"offline_mode":true})
                };
                let lab = Hc::new(8, mode, &parent);
                let (configuration, options) = application_inputs(&lab, persist);
                let mut value = configuration.user_map().clone();
                value["sync"]["peer_analytics"] = json!(initial);
                value["mining"] = json!({"autostart":false});
                value["http"]["internal"]["debug_endpoints"] = json!(true);
                value["http"]["endpoints"] = json!({"debug":true});
                let config = Configuration::from_value(value).unwrap();
                let prepared = application::Prepared::load(
                    &config,
                    Arc::new(lab.temp.context()),
                    &lab.profile,
                    options,
                )
                .unwrap();
                let storage = prepared.storage().clone();
                let mut running = prepared.launch().unwrap();
                let servers = running.start_http().await.unwrap();
                let server = &servers[1];
                let h = running.handle();
                let workers = h.hyperchain().unwrap().workers().unwrap();
                let binding = workers.bindings().analytics.unwrap();
                let old = binding.current().unwrap();
                assert_eq!(old.enabled(), initial);
                let connection = h.hyperchain().unwrap().connections();
                assert_eq!(connection.is_some(), networked);
                let connection_generation =
                    connection.as_ref().map(|c| c.current().unwrap().number);
                let before = storage
                    .database()
                    .view()
                    .unwrap()
                    .source()
                    .prefix(&[], 100_000)
                    .unwrap();
                old.log(
                    analytics::Announcement {
                        peer: PeerPublicKey([9; 32]),
                        host: analytics::Host::Binary(b"hyperchain.peer".to_vec()),
                        port: 3015.into(),
                        genesis: vec![3; 32],
                        top: vec![4; 32],
                        difficulty: 123.into(),
                        temporary: true,
                    },
                    None,
                )
                .unwrap()
                .await
                .unwrap();
                for version in ["v2", "v3"] {
                    let (code, body) =
                        http_checks::block_get(server, &format!("/{version}/debug/network")).await;
                    assert_eq!(code, if initial { 200 } else { 404 });
                    if initial {
                        assert_eq!(body.as_object().unwrap().len(), 1);
                        assert_eq!(
                            body.as_object().unwrap().values().next().unwrap()["host"],
                            "hyperchain.peer"
                        );
                    }
                }
                storage
                    .configuration()
                    .update(
                        Configuration::from_value(json!({"sync":{"peer_analytics":!initial}}))
                            .unwrap(),
                        false,
                        None,
                        || true,
                    )
                    .unwrap();
                assert_eq!(
                    http_checks::block_get(server, "/v3/debug/network").await.0,
                    if initial { 404 } else { 200 }
                );
                assert_eq!(old.enabled(), initial);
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
                        let status = root.hyperchain().unwrap().status();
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
                let replacement = binding.current().unwrap();
                assert!(!old.same_owner(&replacement));
                assert_eq!(replacement.enabled(), !initial);
                assert_eq!(
                    http_checks::block_get(server, "/v3/debug/network").await.0,
                    if initial { 404 } else { 200 }
                );
                replacement
                    .log(
                        analytics::Announcement {
                            peer: PeerPublicKey([10; 32]),
                            host: analytics::Host::Binary(b"replacement.peer".to_vec()),
                            port: 3015.into(),
                            genesis: vec![3; 32],
                            top: vec![4; 32],
                            difficulty: 123.into(),
                            temporary: true,
                        },
                        None,
                    )
                    .unwrap()
                    .await
                    .unwrap();
                assert_eq!(
                    replacement.snapshot().unwrap().await.unwrap().stats.len(),
                    usize::from(!initial)
                );
                if let Some(connection) = connection {
                    let current = connection.current().unwrap();
                    assert_eq!(Some(current.number), connection_generation);
                    let metrics = current.network.metrics().unwrap().wait().await.unwrap();
                    assert_eq!(metrics.maximum_inbound, 1_000_000);
                }
                assert_eq!(
                    storage
                        .database()
                        .view()
                        .unwrap()
                        .source()
                        .prefix(&[], 100_000)
                        .unwrap(),
                    before
                );
                assert!(running.shutdown().await.unwrap().status().joined);
            }
        }
    }
}
