use super::*;

async fn fail(client: &worker::Client, tx: &ae_mempool::pool::Signed) -> bool {
    client
        .record_failure(tx.hash(), "unknown".into(), false)
        .unwrap()
        .await
        .unwrap()
}
async fn check(
    running: &application::Running,
    payer: &ae_crypto::Ed25519SecretKey,
    nonce: u64,
    limit: u64,
) {
    let client = pool(running);
    let tx = transaction(payer, nonce);
    client
        .push(tx.clone(), Event::Received, false)
        .unwrap()
        .await
        .unwrap();
    for n in 1..=limit {
        assert_eq!(fail(&client, &tx).await, n == limit);
        if n < limit {
            assert_eq!(
                client
                    .inspect(tx.hash())
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .failures,
                n
            );
        }
    }
}
async fn restart(running: &application::Running) {
    let handle = running.handle();
    let workers = handle.pow().unwrap().workers().unwrap();
    workers
        .restart(
            ae_sync::runtime::workers::Child::Admission,
            workers.status().admission_generation,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
}

#[tokio::test]
async fn application_owned_failure_snapshot_survives_workers_reload_rollback_and_rebinding() {
    let native: Value =
        serde_json::from_str(include_str!("../../fixtures/erlang_pool_failures.json")).unwrap();
    let native = &native["lifecycle"];
    assert_eq!(native["warm_before_worker"], true);
    assert_eq!(native["owner_survived_workers"], true);
    assert_eq!(native["table_gone_after_application_stop"], true);
    for persist in [false, true] {
        for (kind, normal) in [("on_demand", false), ("pow_cuckoo", true)] {
            let lab = Lab::new(kind, normal);
            let payer = ae_crypto::Ed25519SecretKey::from_seed(&[91; 32]);
            let account =
                ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &payer.public_key().0);
            lab.write("alloc.json", &json!({account:1_000_000_000_000_000_000u64}));
            let mut config = lab.config();
            if !normal {
                config["system"]["dev_mode"] = json!(false);
                config["system"]["offline_mode"] = json!(true);
                config["mining"]["strictly_follow_top"] = json!(true);
            }
            config["chain"]["persist"] = json!(persist);
            config["mining"]["min_miner_gas_price"] = json!(1_000_000);
            config["mempool"] = json!({"nonce_offset":100,"tx_failures":{"spend_tx":{"fallback":native["after_patch"]}}});
            lab.write("node.json", &config);
            let original = stage(&lab).unwrap();
            // The original utility application warms this table before any
            // admission worker exists. A discarded preparation must release it.
            let abandoned = original.clone().open().unwrap();
            let stale = abandoned.storage().configuration();
            let first_snapshot = stale.failure_settings().unwrap().unwrap();
            drop(abandoned);
            assert_eq!(stale.failure_settings(), Err(ConfigurationError::Closed));

            let prepared = original.clone().open().unwrap();
            let source = prepared.storage().configuration();
            let snapshot = source.failure_settings().unwrap().unwrap();
            assert!(!Arc::ptr_eq(&first_snapshot, &snapshot));
            assert_eq!(first_snapshot, snapshot);
            let mut running = prepared.launch().unwrap();
            running.start_http().await.unwrap();
            let storage = running.storage().clone();
            assert!(Arc::ptr_eq(
                &snapshot,
                &storage.configuration().failure_settings().unwrap().unwrap()
            ));
            assert_eq!(stale.failure_settings(), Err(ConfigurationError::Closed));
            let before = storage.database().view().unwrap().status();
            let first = transaction(&payer, 1);
            let client = pool(&running);
            client
                .push(first.clone(), Event::Received, false)
                .unwrap()
                .await
                .unwrap();
            assert!(!fail(&client, &first).await);
            patch(
                &running,
                json!({"mempool":{"tx_failures":{"spend_tx":{"fallback":native["after_application_restart"]}}}}),
            );
            assert!(fail(&client, &first).await);
            assert!(Arc::ptr_eq(
                &snapshot,
                &source.failure_settings().unwrap().unwrap()
            ));
            restart(&running).await;
            assert!(!pool(&running).same_worker(&client));
            check(
                &running,
                &payer,
                2,
                native["after_worker_replacement"].as_u64().unwrap(),
            )
            .await;
            let mut transition = storage.configuration().begin_transition().unwrap();
            config["mempool"]["tx_failures"]["spend_tx"]["fallback"] =
                native["after_application_restart"].clone();
            lab.write("node.json", &config);
            let candidate = stage(&lab).unwrap();
            let bound = candidate
                .clone()
                .bind_reload(&storage, &transition)
                .unwrap();
            stop(running).await;
            let mut running = bound.activate().unwrap().launch().unwrap();
            running.start_http().await.unwrap();
            check(&running, &payer, 3, 2).await;
            running
                .apply_reload(&original, &candidate, &mut transition)
                .await
                .unwrap();
            check(&running, &payer, 4, 2).await;
            assert!(Arc::ptr_eq(
                &snapshot,
                &source.failure_settings().unwrap().unwrap()
            ));
            assert_eq!(
                storage
                    .configuration()
                    .snapshot()
                    .unwrap()
                    .configuration
                    .user_map()["mempool"]["tx_failures"]["spend_tx"]["fallback"],
                native["after_application_restart"]
            );
            stop(running).await;
            transition.prepare_rollback().unwrap();
            let mut recovered = original
                .clone()
                .bind_reload(&storage, &transition)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            recovered.start_http().await.unwrap();
            recovered.recover_reload(&mut transition).await.unwrap();
            transition.commit().unwrap();
            check(&recovered, &payer, 5, 2).await;
            stop(recovered).await;
            let mut rebound = candidate
                .clone()
                .bind(&storage)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            rebound.start_http().await.unwrap();
            check(&rebound, &payer, 6, 2).await;
            assert_eq!(storage.database().view().unwrap().status(), before);
            stop(rebound).await;
            drop((client, storage));
            assert_eq!(source.failure_settings(), Err(ConfigurationError::Closed));
            // A new application owner reads the new startup settings, whereas
            // stopping services while retaining Storage preserves the owner.
            let running = launch(&candidate).await;
            check(&running, &payer, 7, 1).await;
            stop(running).await;
            config["mempool"]["tx_failures"]["spend_tx"]["fallback"] =
                native["after_unload_reload"].clone();
            lab.write("node.json", &config);
            let running = launch(&stage(&lab).unwrap()).await;
            let tx = transaction(&payer, 8);
            let client = pool(&running);
            client
                .push(tx.clone(), Event::Received, false)
                .unwrap()
                .await
                .unwrap();
            assert!(!fail(&client, &tx).await);
            assert!(!fail(&client, &tx).await);
            assert_eq!(
                client
                    .inspect(tx.hash())
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .failures,
                2
            );
            stop(running).await;
        }
    }
}
