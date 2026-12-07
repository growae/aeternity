use super::*;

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
fn setup(persist: bool) -> (Lab, ae_crypto::Ed25519SecretKey, Value) {
    let lab = Lab::new("on_demand", false);
    let payer = ae_crypto::Ed25519SecretKey::from_seed(&[91; 32]);
    let address =
        ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &payer.public_key().0);
    lab.write("alloc.json", &json!({address:1_000_000_000_000_000_000u64}));
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(persist);
    config["mining"]["min_miner_gas_price"] = json!(1_000_000);
    config["http"]["endpoints"]["node_settings"] = json!(true);
    (lab, payer, config)
}

#[tokio::test]
async fn signed_nonce_updates_reach_admission_expiry_http_reload_and_replay() {
    for persist in [false, true] {
        let (lab, payer, mut config) = setup(persist);
        config["mempool"] =
            json!({"tx_ttl":20,"future_nonce_tx_ttl":3,"nonce_baseline":2,"nonce_offset":2});
        lab.write("node.json", &config);
        let original = stage(&lab).unwrap();
        let running = launch(&original).await;
        let storage = running.storage().clone();
        let before = storage.database().view().unwrap().status();
        let client = pool(&running);
        let first = transaction(&payer, 1);
        client
            .push(first.clone(), Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(
            client
                .inspect(first.hash())
                .unwrap()
                .await
                .unwrap()
                .value
                .expires,
            20.into()
        );
        let wide = (num_bigint::BigInt::from(1) << 256usize).to_string();
        let values = [format!("-{wide}"), wide, format!("-{}", "9".repeat(4095))];
        for (i, decimal) in values.iter().enumerate() {
            let number: serde_json::Number = decimal.parse().unwrap();
            patch(
                &running,
                json!({"mempool":{"nonce_baseline":number,"nonce_offset":number}}),
            );
            let source = ConfigurationSource::read(&storage.configuration()).unwrap();
            assert_eq!(source.nonce_baseline.to_string(), *decimal);
            assert_eq!(source.nonce_offset.to_string(), *decimal);
            let tx = transaction(&payer, i as u64 + 2);
            let negative = decimal.starts_with('-');
            let created = client
                .push(tx.clone(), Event::Created, false)
                .unwrap()
                .await;
            if negative {
                assert_eq!(
                    created,
                    Err(worker::Error::Service(Failure::Policy(
                        PolicyError::NonceTooHigh
                    )))
                );
                client
                    .push(tx.clone(), Event::Received, false)
                    .unwrap()
                    .await
                    .unwrap();
            } else {
                created.unwrap();
            }
            assert_eq!(
                client
                    .inspect(tx.hash())
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .expires,
                if negative { 3.into() } else { 20.into() }
            );
            assert_eq!(
                client
                    .inspect(first.hash())
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .expires,
                20.into()
            );
            assert_eq!(
                client
                    .policy_settings(4096)
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .nonce_offset
                    .to_string(),
                *decimal
            );
            let address = running.handle().http().unwrap().status().address;
            assert_eq!(query(address, "/v3/node-settings").await.0, 500);
            let (code, body) = query(address, "/v3/node-settings?int-as-string=true").await;
            assert_eq!(code, 200);
            assert_eq!(body["mempool_nonce_offset"], *decimal);
        }
        assert!(matches!(
            client.policy_settings(512).unwrap().await,
            Err(worker::Error::Service(Failure::Policy(
                PolicyError::ResourceLimit
            )))
        ));
        restart(&running).await;
        assert_eq!(
            pool(&running)
                .inspect(first.hash())
                .unwrap()
                .await
                .unwrap()
                .value
                .expires,
            3.into()
        );
        let mut guard = storage.configuration().begin_transition().unwrap();
        config["mempool"]["nonce_baseline"] = json!(-4);
        config["mempool"]["nonce_offset"] = json!(-7);
        lab.write("node.json", &config);
        let candidate = stage(&lab).unwrap();
        let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
        stop(running).await;
        let mut running = bound.activate().unwrap().launch().unwrap();
        running.start_http().await.unwrap();
        running
            .apply_reload(&original, &candidate, &mut guard)
            .await
            .unwrap();
        assert_eq!(
            ConfigurationSource::read(&storage.configuration())
                .unwrap()
                .nonce_offset,
            (-7).into()
        );
        stop(running).await;
        guard.prepare_rollback().unwrap();
        let mut running = original
            .clone()
            .bind_reload(&storage, &guard)
            .unwrap()
            .activate()
            .unwrap()
            .launch()
            .unwrap();
        running.start_http().await.unwrap();
        running.recover_reload(&mut guard).await.unwrap();
        guard.commit().unwrap();
        assert_eq!(
            ConfigurationSource::read(&storage.configuration())
                .unwrap()
                .nonce_offset
                .to_string(),
            values[2]
        );
        assert_eq!(
            pool(&running)
                .inspect(first.hash())
                .unwrap()
                .await
                .unwrap()
                .value
                .expires,
            3.into()
        );
        assert_eq!(storage.database().view().unwrap().status(), before);
        stop(running).await;
    }
}

async fn failures(
    running: &application::Running,
    payer: &ae_crypto::Ed25519SecretKey,
    nonce: u64,
    numeric: bool,
) {
    let tx = transaction(payer, nonce);
    let client = pool(running);
    client
        .push(tx.clone(), Event::Received, false)
        .unwrap()
        .await
        .unwrap();
    for count in 1..=if numeric { 2 } else { 3 } {
        assert_eq!(
            client
                .record_failure(tx.hash(), "custom".into(), false)
                .unwrap()
                .await
                .unwrap(),
            numeric && count == 2
        );
    }
}

#[tokio::test]
async fn custom_failure_values_preserve_raw_configuration_and_application_lifetime() {
    for persist in [false, true] {
        for value in [json!(1.0000000000000002), json!({"value":3})] {
            let (lab, payer, mut config) = setup(persist);
            config["mempool"] = json!({"tx_failures":{"common":{"custom":value}}});
            lab.write("node.json", &config);
            let original = stage(&lab).unwrap();
            let running = launch(&original).await;
            let before = running.storage().database().view().unwrap().status();
            assert_eq!(
                running
                    .storage()
                    .configuration()
                    .snapshot()
                    .unwrap()
                    .configuration
                    .user_map()["mempool"]["tx_failures"]["common"]["custom"],
                value
            );
            failures(&running, &payer, 1, value.is_number()).await;
            let replacement = if value.is_object() {
                json!({"value":-1})
            } else {
                json!(-1)
            };
            patch(
                &running,
                json!({"mempool":{"tx_failures":{"common":{"custom":replacement}}}}),
            );
            failures(&running, &payer, 2, value.is_number()).await;
            restart(&running).await;
            failures(&running, &payer, 3, value.is_number()).await;
            assert_eq!(
                running.storage().database().view().unwrap().status(),
                before
            );
            stop(running).await;
            config["mempool"]["tx_failures"]["common"]["custom"] = json!(-1);
            lab.write("node.json", &config);
            let running = launch(&stage(&lab).unwrap()).await;
            let tx = transaction(&payer, 4);
            let client = pool(&running);
            client
                .push(tx.clone(), Event::Received, false)
                .unwrap()
                .await
                .unwrap();
            assert!(
                client
                    .record_failure(tx.hash(), "custom".into(), false)
                    .unwrap()
                    .await
                    .unwrap()
            );
            stop(running).await;
        }
    }
}
