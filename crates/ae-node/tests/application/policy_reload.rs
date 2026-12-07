use super::staging::{query, stage, stop};
use super::*;
use ae_chain::resilience::Config as Policy;
use ae_node::{application, configuration::Configuration};
use ae_sync::resilience::Delivery;

async fn launch(prepared: application::Prepared) -> application::Running {
    let mut running = prepared.launch().unwrap();
    running.start_http().await.unwrap();
    running
}
fn check(storage: &application::Storage, expected: &Value) {
    let source = storage.resilience();
    let config = source.configuration().unwrap();
    let actual = source.snapshot().unwrap().state;
    assert_eq!(config.value.depth, expected["depth"].as_u64().unwrap());
    assert_eq!(
        config.value.from_start,
        expected["from_start"].as_bool().unwrap()
    );
    assert_eq!(
        actual.configured_depth().unwrap_or(0),
        expected["cached"].as_u64().unwrap()
    );
    assert_eq!(actual.recorded_active(), expected["active"].as_u64());
    assert_eq!(actual.synchronized(), expected["synced"].as_bool().unwrap());
    assert_eq!(
        storage
            .database()
            .view()
            .unwrap()
            .finalized_height()
            .unwrap(),
        expected["finalized"].as_u64()
    );
}
fn row<'a>(case: &'a Value, name: &str) -> &'a Value {
    &case["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == name)
        .unwrap()["state"]
}

#[tokio::test]
async fn policy_recovery_matches_native_nonzero_finalization_and_preserves_newer_writers() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_policy_reload.json")).unwrap();
    for persist in [false, true] {
        for case in fixture["scenarios"].as_array().unwrap() {
            let lab = Lab::new("on_demand", false);
            let mut config = lab.config();
            config["system"]["dev_mode"] = json!(false);
            config["system"]["offline_mode"] = json!(true);
            config["mining"]["strictly_follow_top"] = json!(true);
            config["chain"]["persist"] = json!(persist);
            config["sync"]["sync_allowed_height_from_top"] = json!(3);
            config["sync"]["resist_forks_from_start"] = json!(false);
            lab.write("node.json", &config);
            let original = stage(&lab).unwrap();
            let running = launch(original.clone().open().unwrap()).await;
            let storage = running.storage().clone();
            let source = storage.resilience();
            let cache = storage.configuration();
            for _ in 0..20 {
                let deadline = Instant::now() + Duration::from_secs(5);
                let ticket = loop {
                    // The foreground loop consumes completed outputs. Keeping
                    // them would intentionally retain command queue credits.
                    while running.handle().try_output().is_some() {}
                    match running
                        .handle()
                        .commands()
                        .unwrap()
                        .client
                        .submit(ae_sync::chain::on_demand::control::Command::Key)
                    {
                        Ok(ticket) => break ticket,
                        Err(rejected)
                            if rejected.error
                                == ae_sync::chain::on_demand::service::Error::Busy =>
                        {
                            assert!(Instant::now() < deadline);
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                        Err(rejected) => panic!("{rejected:?}"),
                    }
                };
                let result = ticket.wait().await.unwrap();
                assert!(result.result.as_ref().unwrap().command.result.is_ok());
            }
            check(&storage, &case["initial"]);
            if case["synced"] == true {
                assert_eq!(source.notify_sync_done(), Delivery::Accepted);
                running.settle_configuration().await.unwrap();
                check(&storage, row(case, "initial_sync"));
            }
            cache.update(Configuration::from_value(json!({"mempool":{"tx_ttl":99},"keys":{"peer_password":"prior-secret"},"sync":{"sync_allowed_height_from_top":11}})).unwrap(), true, None, || true).unwrap();
            running.settle_configuration().await.unwrap();
            check(&storage, row(case, "override"));
            let old_cache = cache.snapshot().unwrap().configuration;
            let chain = storage.database().view().unwrap().status();
            let mut guard = cache.begin_transition().unwrap();
            config["sync"]["sync_allowed_height_from_top"] = json!(7);
            config["sync"]["resist_forks_from_start"] = json!(true);
            config["http"]["endpoints"]["chain"] = json!(false);
            lab.write("node.json", &config);
            let candidate = stage(&lab).unwrap();
            let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
            stop(running).await;
            let running = launch(bound.activate().unwrap()).await;
            check(&storage, row(case, "candidate_ready"));
            assert_eq!(
                cache.snapshot().unwrap().configuration.user_map(),
                old_cache.user_map()
            );
            running
                .apply_reload(&original, &candidate, &mut guard)
                .await
                .unwrap();
            check(&storage, row(case, "candidate_published"));
            if case["synced"] == false {
                assert_eq!(source.notify_sync_done(), Delivery::Accepted);
                running.settle_configuration().await.unwrap();
                check(&storage, row(case, "candidate_sync"));
            }
            let winner = case["winner"].as_str().unwrap();
            if winner != "none" {
                source
                    .configure(Policy {
                        depth: if winner == "newer" { 13 } else { 7 },
                        from_start: winner == "same",
                    })
                    .unwrap();
                running.settle_configuration().await.unwrap();
                check(&storage, row(case, "newer"));
            }
            stop(running).await;
            guard.prepare_rollback().unwrap();
            if winner == "none" {
                check(&storage, row(case, "source_restored"));
            }
            let running = launch(
                original
                    .clone()
                    .bind_reload(&storage, &guard)
                    .unwrap()
                    .activate()
                    .unwrap(),
            )
            .await;
            check(&storage, row(case, "recovery_ready"));
            running.recover_reload(&mut guard).await.unwrap();
            assert!(cache.snapshot().unwrap().transitioning);
            check(
                &storage,
                row(
                    case,
                    if winner == "none" {
                        "compensated"
                    } else {
                        "recovery_ready"
                    },
                ),
            );
            guard.commit().unwrap();
            let restored = cache.snapshot().unwrap();
            assert!(!restored.transitioning);
            assert_eq!(restored.configuration.user_map()["mempool"]["tx_ttl"], 99);
            assert_eq!(
                restored.configuration.user_map()["keys"]["peer_password"],
                "prior-secret"
            );
            assert_eq!(storage.database().view().unwrap().status(), chain);
            let address = running.handle().http().unwrap().status().address;
            assert_eq!(
                query(address, "/v3/key-blocks/current/height").await,
                (200, json!({"height":20}))
            );
            stop(running).await;
        }
    }
}

#[tokio::test]
async fn changed_file_fields_apply_across_network_reloads_without_erasing_other_overrides() {
    for persist in [false, true] {
        for (kind, normal) in [("on_demand", false), ("pow_cuckoo", true)] {
            let lab = Lab::new(kind, normal);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            config["sync"]["sync_allowed_height_from_top"] = json!(3);
            config["sync"]["resist_forks_from_start"] = json!(false);
            lab.write("node.json", &config);
            let mut previous = stage(&lab).unwrap();
            let mut running = launch(previous.clone().open().unwrap()).await;
            let storage = running.storage().clone();
            let source = storage.resilience();
            source
                .configure(Policy {
                    depth: 11,
                    from_start: false,
                })
                .unwrap();
            assert_eq!(source.notify_sync_done(), Delivery::Accepted);
            running.settle_configuration().await.unwrap();
            for (depth, start, expected) in [(3, true, 11), (7, true, 7), (-9, true, 0)] {
                let mut guard = storage.configuration().begin_transition().unwrap();
                config["sync"]["sync_allowed_height_from_top"] = json!(depth);
                config["sync"]["resist_forks_from_start"] = json!(start);
                lab.write("node.json", &config);
                let candidate = stage(&lab).unwrap();
                let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
                stop(running).await;
                running = launch(bound.activate().unwrap()).await;
                running
                    .apply_reload(&previous, &candidate, &mut guard)
                    .await
                    .unwrap();
                guard.commit().unwrap();
                assert_eq!(
                    source.configuration().unwrap().value,
                    Policy {
                        depth: expected,
                        from_start: start
                    }
                );
                let actual = source.snapshot().unwrap().state;
                assert!(actual.synchronized());
                assert_eq!(actual.recorded_active(), Some(expected));
                if depth < 0 {
                    assert_eq!(
                        storage
                            .configuration()
                            .snapshot()
                            .unwrap()
                            .configuration
                            .user_map()["sync"]["sync_allowed_height_from_top"],
                        -9
                    );
                }
                previous = candidate;
            }
            stop(running).await;
        }
    }
}

#[tokio::test]
async fn publication_rejects_a_source_race_and_a_foreign_cache_guard() {
    let lab = Lab::new("on_demand", false);
    let plan = stage(&lab).unwrap();
    let running = launch(plan.clone().open().unwrap()).await;
    let storage = running.storage().clone();
    let source = storage.resilience();
    let other = Lab::new("on_demand", false);
    let other_prepared = stage(&other).unwrap().open().unwrap();
    let foreign = other_prepared
        .storage()
        .configuration()
        .begin_transition()
        .unwrap();
    assert_eq!(
        plan.clone()
            .bind_reload(&storage, &foreign)
            .err()
            .unwrap()
            .phase,
        "configuration binding"
    );
    let mut guard = storage.configuration().begin_transition().unwrap();
    let mut config = lab.config();
    config["sync"]["sync_allowed_height_from_top"] = json!(7);
    lab.write("node.json", &config);
    let candidate = stage(&lab).unwrap();
    let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
    source
        .configure(Policy {
            depth: 13,
            from_start: true,
        })
        .unwrap();
    let newer = source.configuration().unwrap();
    stop(running).await;
    let running = launch(bound.activate().unwrap()).await;
    assert_eq!(
        running
            .apply_reload(&plan, &candidate, &mut guard)
            .await
            .unwrap_err()
            .phase,
        "configuration publication"
    );
    assert_eq!(source.configuration().unwrap(), newer);
    stop(running).await;
    guard.prepare_rollback().unwrap();
    let running = launch(
        plan.bind_reload(&storage, &guard)
            .unwrap()
            .activate()
            .unwrap(),
    )
    .await;
    running.recover_reload(&mut guard).await.unwrap();
    guard.commit().unwrap();
    assert_eq!(source.configuration().unwrap(), newer);
    assert_eq!(
        storage
            .configuration()
            .snapshot()
            .unwrap()
            .configuration
            .user_map()["sync"]["sync_allowed_height_from_top"],
        13
    );
    stop(running).await;
}
