use super::staging::{query, stage, stop};
use super::*;
use ae_chain::repository::Read;
use ae_node::configuration::Configuration;
use ae_sync::{analytics, runtime::workers::Child};
use ae_types::PeerPublicKey;

#[tokio::test]
async fn network_status_uses_live_configuration_and_actual_replaced_analytics_without_writes() {
    for kind in ["on_demand", "pow_cuckoo"] {
        for persist in [false, true] {
            for initially in [false, true] {
                let lab = Lab::new(kind, false);
                let mut config = lab.config();
                config["system"]["dev_mode"] = json!(false);
                config["system"]["offline_mode"] = json!(true);
                config["mining"]["strictly_follow_top"] = json!(true);
                config["chain"]["persist"] = json!(persist);
                config["sync"]["peer_analytics"] = json!(initially);
                config["http"]["internal"]["debug_endpoints"] = json!(true);
                config["http"]["endpoints"]["debug"] = json!(true);
                lab.write("node.json", &config);
                let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
                let listeners = running.start_http().await.unwrap();
                let address = listeners[1].status().address;
                let handle = running.handle();
                let workers = handle.pow().unwrap().workers().unwrap();
                let binding = workers.bindings().analytics.unwrap();
                let old = binding.current().unwrap();
                let storage = running.storage().clone();
                let cache = storage.configuration();
                let before = storage
                    .database()
                    .view()
                    .unwrap()
                    .source()
                    .prefix(&[], 100_000)
                    .unwrap();
                old.log(
                    analytics::Announcement {
                        peer: PeerPublicKey([7; 32]),
                        host: analytics::Host::Binary(b"example.org".to_vec()),
                        port: 3015.into(),
                        genesis: vec![1; 32],
                        top: vec![2; 32],
                        difficulty: 123.into(),
                        temporary: true,
                    },
                    None,
                )
                .unwrap()
                .await
                .unwrap();
                for enabled in [false, true, false, true] {
                    cache
                        .update(
                            Configuration::from_value(json!({"sync":{"peer_analytics":enabled}}))
                                .unwrap(),
                            false,
                            None,
                            || true,
                        )
                        .unwrap();
                    assert_eq!(old.enabled(), initially);
                    assert!(old.same_owner(&binding.current().unwrap()));
                    let submitted = old.info().submitted;
                    for version in ["v2", "v3"] {
                        let (code, body) = query(
                            address,
                            &format!("/{version}/debug/network?int-as-string=true"),
                        )
                        .await;
                        assert_eq!(code, if enabled { 200 } else { 404 }, "{body}");
                        if enabled {
                            assert_eq!(body.as_object().unwrap().len(), usize::from(initially));
                            if initially {
                                let stat = body.as_object().unwrap().values().next().unwrap();
                                assert_eq!(stat["host"], "example.org");
                                assert_eq!(
                                    stat["port"],
                                    if version == "v3" {
                                        json!("3015")
                                    } else {
                                        json!(3015)
                                    }
                                );
                            }
                        } else {
                            assert_eq!(
                                body,
                                json!({"reason":"Network analytics disabled in node config"})
                            );
                        }
                    }
                    if !enabled {
                        assert_eq!(old.info().submitted, submitted);
                    }
                }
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
                let replacement = binding.current().unwrap();
                assert!(replacement.enabled());
                assert!(!old.same_owner(&replacement));
                assert_eq!(query(address, "/v3/debug/network").await, (200, json!({})));
                let held = replacement
                    .snapshot_bounded(4096, 16 << 20)
                    .unwrap()
                    .await
                    .unwrap();
                assert_eq!(query(address, "/v3/debug/network").await.0, 503);
                drop(held);
                assert_eq!(query(address, "/v3/debug/network").await, (200, json!({})));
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
                assert!(old.info().joined);
                stop(running).await;
                assert!(replacement.info().joined);
            }
        }
    }
}
