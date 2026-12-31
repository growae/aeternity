use super::staging::{query, stage, stop};
use super::*;
use ae_node::configuration::{
    Configuration,
    resolution::{Context, Directories},
    updates::PublishError,
};
use ae_sync::{resilience, runtime::workers::Child};

fn context() -> Context {
    Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap()
}
fn compare(snapshot: &resilience::Snapshot, expected: &Value) {
    assert_eq!(
        snapshot.configuration.value.depth,
        expected["depth"].as_i64().unwrap().max(0) as u64
    );
    assert_eq!(
        snapshot.configuration.value.from_start,
        expected["from_start"].as_bool().unwrap()
    );
    let state = snapshot.policy.state;
    assert_eq!(
        state.configured_depth().unwrap_or(0),
        expected["cached"].as_u64().unwrap()
    );
    assert_eq!(state.recorded_active(), expected["active"].as_u64());
    assert_eq!(state.synchronized(), expected["synced"].as_bool().unwrap());
    assert_eq!(
        snapshot.sync_subscribed,
        expected["subscribed"].as_bool().unwrap()
    );
}

#[tokio::test]
async fn native_patch_publication_reaches_retained_runtime_policy_in_both_storage_modes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../fixtures/erlang_configuration_publication.json"
    ))
    .unwrap();
    for persist in [false, true] {
        for scenario in fixture["scenarios"].as_array().unwrap() {
            let lab = Lab::new("on_demand", false);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            config["sync"]["sync_allowed_height_from_top"] = json!(3);
            config["sync"]["resist_forks_from_start"] =
                scenario["base"]["sync"]["resist_forks_from_start"].clone();
            lab.write("node.json", &config);
            let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
            let http = running.start_http().await.unwrap();
            let address = http[0].status().address;
            let storage = running.storage().clone();
            let source = storage.resilience();
            let workers = running.handle().pow().unwrap().workers().unwrap().clone();
            let binding = workers.bindings().resilience.unwrap();
            let mut cache = Configuration::from_value(scenario["base"].clone()).unwrap();
            compare(
                &binding
                    .current()
                    .unwrap()
                    .snapshot()
                    .unwrap()
                    .await
                    .unwrap(),
                &scenario["initial"],
            );
            for row in scenario["rows"].as_array().unwrap() {
                let before = source.configuration().unwrap();
                match row["op"].as_str().unwrap() {
                    "sync" => {
                        assert_eq!(source.notify_sync_done(), resilience::Delivery::Accepted);
                    }
                    "restart" => {
                        let generation = workers.status().resilience_generation;
                        let old = binding.current().unwrap();
                        workers
                            .restart(Child::Resilience, generation)
                            .unwrap()
                            .wait()
                            .await
                            .unwrap();
                        assert!(old.snapshot().is_err());
                        assert_eq!(source.configuration().unwrap(), before);

                        // Restart acknowledges the child before the root publishes
                        // its generation. Status requires that publication to be ready.
                        let replacement = workers.status().resilience_generation;
                        assert_ne!(replacement, generation);
                        let mut root = running.handle().pow().unwrap();
                        tokio::time::timeout(Duration::from_secs(10), async {
                            loop {
                                let status = root.status();
                                if status.ready
                                    && status
                                        .workers
                                        .is_some_and(|w| w.resilience_generation == replacement)
                                {
                                    break;
                                }
                                root.changed().await.unwrap();
                            }
                        })
                        .await
                        .expect("restarted resilience worker did not become ready");
                    }
                    op => {
                        let result =
                            Configuration::from_value(row["value"].clone()).and_then(|input| {
                                let notify = row["notify"].as_bool().unwrap();
                                if op == "patch" {
                                    cache.update(input, notify)
                                } else {
                                    Ok(input.replacement(notify))
                                }
                            });
                        assert_eq!(result.is_ok(), row["ok"], "{}", row["name"]);
                        if let Ok(update) = result {
                            let published = update
                                .publish_resilience(&context(), &source, before)
                                .unwrap();
                            assert_eq!(published.configuration.revision, before.revision + 1);
                            let notified = row["notice"]
                                .get("sync")
                                .and_then(|s| s.get("sync_allowed_height_from_top"))
                                .is_some();
                            assert_eq!(published.delivery.is_some(), notified);
                            if notified {
                                assert_eq!(
                                    published.delivery,
                                    Some(resilience::Delivery::Accepted)
                                );
                            }
                            cache = update.into_configuration();
                        } else {
                            assert_eq!(source.configuration().unwrap(), before);
                        }
                    }
                }
                compare(
                    &binding
                        .current()
                        .unwrap()
                        .snapshot()
                        .unwrap()
                        .await
                        .unwrap(),
                    &row["state"],
                );
                assert_eq!(cache.user_map(), &row["state"]["cache"]);
                assert_eq!(query(address, "/v3/status").await.0, 200);
            }
            stop(running).await;
            drop(storage);
            assert!(source.is_closed());
        }
    }
}

#[tokio::test]
async fn prepared_patches_reject_newer_source_writers_and_unrepresentable_policy_before_publication()
 {
    let lab = Lab::new("on_demand", false);
    let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
    running.start_http().await.unwrap();
    let source = running.storage().resilience();
    let before = source.configuration().unwrap();
    let base = Configuration::from_value(lab.config()).unwrap();
    let update = base
        .update(
            Configuration::from_value(json!({"sync":{"sync_allowed_height_from_top":7}})).unwrap(),
            true,
        )
        .unwrap();
    source
        .configure(ae_chain::resilience::Config {
            depth: 12,
            from_start: false,
        })
        .unwrap();
    let newer = source.configuration().unwrap();
    assert_eq!(
        update.publish_resilience(&context(), &source, before),
        Err(PublishError::Source(resilience::Error::Conflict))
    );
    // Passing a newer revision cannot hide a patch prepared from an older cache.
    assert_eq!(
        update.publish_resilience(&context(), &source, newer),
        Err(PublishError::Source(resilience::Error::Conflict))
    );
    let large = Configuration::parse(
        br#"{"sync":{"sync_allowed_height_from_top":18446744073709551616}}"#,
        ae_node::configuration::Format::Json,
    )
    .unwrap()
    .replacement(true);
    assert!(matches!(
        large.publish_resilience(&context(), &source, newer),
        Err(PublishError::Policy(_))
    ));
    assert_eq!(source.configuration().unwrap(), newer);
    stop(running).await;
}
