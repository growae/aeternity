use super::staging::{query, stage, stop};
use super::*;
use ae_mempool::pool::{Error as PolicyError, Event};
use ae_node::{
    application,
    configuration::{Configuration, updates::CacheError},
};
use ae_storage::pool::{ConfigurationError, ConfigurationSource, Failure, worker};
use ae_tx::CanonicalTransaction;
use std::sync::Arc;
#[path = "pool_configuration/failures.rs"]
mod failures;
#[path = "pool_configuration/gossip.rs"]
mod gossip;
#[path = "pool_configuration/gossip_operator.rs"]
mod gossip_operator;
#[path = "pool_configuration/numeric.rs"]
mod numeric;

fn pool(running: &application::Running) -> worker::Client {
    running
        .handle()
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
}
fn patch(running: &application::Running, value: Value) {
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
fn transaction(payer: &ae_crypto::Ed25519SecretKey, nonce: u64) -> Arc<ae_mempool::pool::Signed> {
    let mut tx = ae_tx::Spend::new(
        payer.public_key(),
        ae_types::Id::new(ae_types::IdTag::Account, [92; 32]),
    )
    .unwrap();
    tx.set_nonce(nonce.into());
    tx.set_amount(7.into());
    tx.set_fee(1_000_000_000_000u64.into());
    let mut message = b"ae_application_tests".to_vec();
    message.extend(tx.encode());
    Arc::new(ae_tx::SignedTransaction::new(
        ae_tx::Transaction::new(ae_tx::TransactionLeaf::Spend(tx)),
        vec![payer.sign(&message)],
    ))
}
async fn launch(plan: &application::Plan) -> application::Running {
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    running.start_http().await.unwrap();
    running
}

#[tokio::test]
async fn live_pool_policy_changes_admission_expiry_reentry_and_http_without_chain_writes() {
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
            config["http"]["endpoints"]["node_settings"] = json!(true);
            lab.write("node.json", &config);
            let plan = stage(&lab).unwrap();
            let running = launch(&plan).await;
            let client = pool(&running);
            let cache = running.storage().configuration();
            let before = running.storage().database().view().unwrap().status();
            patch(
                &running,
                json!({"mempool":{"tx_ttl":40,"future_nonce_tx_ttl":5,"invalid_tx_ttl":3,"nonce_offset":2},"mining":{"min_miner_gas_price":1000000}}),
            );
            for (nonce, event, expiry) in [(1, Event::Created, 40), (8, Event::Received, 5)] {
                let tx = transaction(&payer, nonce);
                client
                    .push(tx.clone(), event, false)
                    .unwrap()
                    .await
                    .unwrap();
                assert_eq!(
                    client
                        .inspect(tx.hash())
                        .unwrap()
                        .await
                        .unwrap()
                        .value
                        .expires,
                    num_bigint::BigInt::from(expiry)
                );
            }
            patch(
                &running,
                json!({"mempool":{"tx_ttl":9,"future_nonce_tx_ttl":2,"nonce_offset":1},"mining":{"max_auth_fun_gas":999}}),
            );
            assert_eq!(
                client
                    .inspect(transaction(&payer, 1).hash())
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .expires,
                40.into()
            );
            let far = transaction(&payer, 10);
            client
                .push(far.clone(), Event::Received, false)
                .unwrap()
                .await
                .unwrap();
            assert_eq!(
                client
                    .inspect(far.hash())
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .expires,
                2.into()
            );
            let second = transaction(&payer, 2);
            assert_eq!(
                client
                    .push(second.clone(), Event::Created, false)
                    .unwrap()
                    .await,
                Err(worker::Error::Service(Failure::Policy(
                    PolicyError::NonceTooHigh
                )))
            );
            patch(&running, json!({"mempool":{"nonce_offset":3}}));
            client
                .push(second, Event::Created, false)
                .unwrap()
                .await
                .unwrap();
            let revision = cache.snapshot().unwrap().revision;
            assert_eq!(
                client
                    .set_minimum_miner_gas_price(200_000_000u64.into())
                    .unwrap()
                    .await
                    .unwrap(),
                revision + 1
            );
            assert_eq!(
                cache.snapshot().unwrap().configuration.user_map()["mining"]["min_miner_gas_price"],
                200_000_000
            );
            let third = transaction(&payer, 3);
            assert!(
                client
                    .push(third.clone(), Event::Created, false)
                    .unwrap()
                    .await
                    .is_err()
            );
            patch(&running, json!({"mining":{"min_miner_gas_price":1000000}}));
            client
                .push(third.clone(), Event::Created, false)
                .unwrap()
                .await
                .unwrap();
            client.delete(third.hash()).unwrap().await.unwrap();
            assert_eq!(
                client
                    .push(third.clone(), Event::Created, false)
                    .unwrap()
                    .await,
                Err(worker::Error::Service(Failure::Policy(
                    PolicyError::AlreadyKnown
                )))
            );
            patch(&running, json!({"mempool":{"allow_reentry_of_txs":true}}));
            client
                .push(third, Event::Created, false)
                .unwrap()
                .await
                .unwrap();
            let invalid = transaction(&payer, 0);
            client.force_push(invalid.clone()).unwrap().await.unwrap();
            patch(&running, json!({"mempool":{"invalid_tx_ttl":1}}));
            client
                .candidate(6_000_000, Default::default(), Default::default())
                .unwrap()
                .await
                .unwrap();
            assert_eq!(
                client
                    .inspect(invalid.hash())
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .expires,
                1.into()
            );
            let address = running.handle().http().unwrap().status().address;
            let (code, settings) = query(address, "/v3/node-settings").await;
            assert_eq!(code, 200);
            assert_eq!(settings["min_miner_gas_price"], "1000000");
            assert_eq!(settings["max_auth_fun_gas"], 999);
            assert_eq!(settings["mempool_nonce_offset"], 3);
            assert_eq!(settings["mempool_tx_ttl"], 9);
            assert_eq!(
                running.storage().database().view().unwrap().status(),
                before
            );
            patch(
                &running,
                json!({"mempool":{"tx_failures":{"common":{"custom":{"value":3}}}}}),
            );
            let prior = cache.snapshot().unwrap();
            // Native recursive updates cannot replace an existing map with a
            // scalar, even when both values independently satisfy the schema.
            assert!(cache.update(Configuration::from_value(json!({"mempool":{"tx_failures":{"common":{"custom":-1}}},"sync":{"sync_allowed_height_from_top":7}})).unwrap(),true,None,||true).is_err());
            let after = cache.snapshot().unwrap();
            assert_eq!(after.revision, prior.revision);
            assert_eq!(after.source, prior.source);
            assert_eq!(
                after.configuration.user_map(),
                prior.configuration.user_map()
            );
            let workers = running
                .handle()
                .pow()
                .unwrap()
                .workers()
                .unwrap()
                .bindings();
            let binding = workers.admission.clone();
            running
                .handle()
                .pow()
                .unwrap()
                .workers()
                .unwrap()
                .restart(
                    ae_sync::runtime::workers::Child::Admission,
                    running
                        .handle()
                        .pow()
                        .unwrap()
                        .workers()
                        .unwrap()
                        .status()
                        .admission_generation,
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            let replacement = binding.current().unwrap().client;
            assert!(!replacement.same_worker(&client));
            assert_eq!(
                replacement
                    .policy_settings(1024)
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .tx_ttl,
                9.into()
            );
            // Replay uses current policy, unlike an in-place patch of old entries.
            assert_eq!(
                replacement
                    .inspect(transaction(&payer, 1).hash())
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .expires,
                9.into()
            );
            stop(running).await;
            assert_eq!(
                ConfigurationSource::read(&cache).err(),
                Some(ConfigurationError::Closed)
            );
        }
    }
}

#[tokio::test]
async fn pool_configuration_reload_preserves_overrides_and_recovers_one_authority() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let payer = ae_crypto::Ed25519SecretKey::from_seed(&[91; 32]);
        let account =
            ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &payer.public_key().0);
        lab.write("alloc.json", &json!({account:1_000_000_000_000_000_000u64}));
        let mut config = lab.config();
        config["system"]["dev_mode"] = json!(false);
        config["system"]["offline_mode"] = json!(true);
        config["mining"]["strictly_follow_top"] = json!(true);
        config["chain"]["persist"] = json!(persist);
        lab.write("node.json", &config);
        let original = stage(&lab).unwrap();
        let running = launch(&original).await;
        let storage = running.storage().clone();
        let cache = storage.configuration();
        assert_eq!(
            storage
                .database()
                .bind_pool_configuration(Arc::new(cache.clone())),
            Err(Failure::AlreadyRunning)
        );
        assert_eq!(
            pool(&running)
                .reconfigure(Default::default(), Default::default())
                .unwrap()
                .await,
            Err(worker::Error::Service(Failure::Configuration(
                ConfigurationError::Conflict
            )))
        );
        patch(
            &running,
            json!({"mempool":{"tx_ttl":99,"nonce_baseline":7},"mining":{"max_auth_fun_gas":777}}),
        );
        pool(&running)
            .set_minimum_miner_gas_price(3_000_000u64.into())
            .unwrap()
            .await
            .unwrap();
        let tx = transaction(&payer, 1);
        pool(&running)
            .push(tx.clone(), Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(
            pool(&running)
                .inspect(tx.hash())
                .unwrap()
                .await
                .unwrap()
                .value
                .expires,
            99.into()
        );
        let mut guard = cache.begin_transition().unwrap();
        assert_eq!(
            pool(&running)
                .set_minimum_miner_gas_price(4_000_000u64.into())
                .unwrap()
                .await,
            Err(worker::Error::Service(Failure::Configuration(
                ConfigurationError::Busy
            )))
        );
        config["mempool"]["tx_ttl"] = json!(50);
        lab.write("node.json", &config);
        let candidate = stage(&lab).unwrap();
        assert_eq!(
            candidate.clone().bind(&storage).err().unwrap().phase,
            "pool policy binding"
        );
        let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
        stop(running).await;
        let mut running = bound.activate().unwrap().launch().unwrap();
        running.start_http().await.unwrap();
        assert_eq!(
            pool(&running)
                .policy_settings(1024)
                .unwrap()
                .await
                .unwrap()
                .value
                .tx_ttl,
            99.into()
        );
        running
            .apply_reload(&original, &candidate, &mut guard)
            .await
            .unwrap();
        let active = ConfigurationSource::read(&cache).unwrap();
        assert_eq!(active.tx_ttl, 50.into());
        assert_eq!(active.nonce_baseline, 7.into());
        assert_eq!(active.maximum_auth_gas, 777.into());
        assert_eq!(active.minimum_miner_gas_price, 3_000_000u64.into());
        stop(running).await;
        guard.prepare_rollback().unwrap();
        assert_eq!(ConfigurationSource::read(&cache).unwrap().tx_ttl, 99.into());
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
        assert_eq!(
            pool(&recovered)
                .inspect(tx.hash())
                .unwrap()
                .await
                .unwrap()
                .value
                .expires,
            99.into()
        );
        assert_eq!(
            pool(&recovered)
                .policy_settings(1024)
                .unwrap()
                .await
                .unwrap()
                .value
                .tx_ttl,
            99.into()
        );
        assert_eq!(
            pool(&recovered)
                .minimum_miner_gas_price()
                .unwrap()
                .await
                .unwrap(),
            3_000_000u64.into()
        );
        let revision = cache.snapshot().unwrap().revision;
        assert_eq!(
            cache.update(
                Configuration::from_value(json!({})).unwrap(),
                false,
                Some(revision - 1),
                || true
            ),
            Err(CacheError::Conflict)
        );
        stop(recovered).await;
        drop(storage);
        assert_eq!(
            ConfigurationSource::read(&cache).err(),
            Some(ConfigurationError::Closed)
        );
    }
}

#[tokio::test]
async fn signed_and_wide_pool_ttls_survive_live_updates_http_and_worker_replay() {
    for persist in [false, true] {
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
        config["http"]["endpoints"]["node_settings"] = json!(true);
        lab.write("node.json", &config);
        let plan = stage(&lab).unwrap();
        let running = launch(&plan).await;
        let client = pool(&running);
        let before = running.storage().database().view().unwrap().status();
        let wide = (num_bigint::BigInt::from(1) << 256usize).to_string();
        let values = [wide.clone(), format!("-{wide}"), "9".repeat(4096)];
        for (i, decimal) in values.iter().enumerate() {
            let number: serde_json::Number = decimal.parse().unwrap();
            let future = if decimal.starts_with('-') {
                json!(0)
            } else {
                json!(number)
            };
            patch(
                &running,
                json!({"mempool":{"tx_ttl":number,"future_nonce_tx_ttl":future,"invalid_tx_ttl":number},"mining":{"min_miner_gas_price":1000000}}),
            );
            let tx = transaction(&payer, i as u64 + 1);
            client
                .push(tx.clone(), Event::Created, false)
                .unwrap()
                .await
                .unwrap();
            let info = client.inspect(tx.hash()).unwrap().await.unwrap();
            assert_eq!(info.value.expires.to_string(), *decimal);
            assert!(
                ae_node::cli::format::inspection(0, false, &info.value.expires)
                    .unwrap()
                    .contains(decimal)
            );
            drop(info);
            assert_eq!(
                client
                    .policy_settings(4096)
                    .unwrap()
                    .await
                    .unwrap()
                    .value
                    .tx_ttl
                    .to_string(),
                *decimal
            );
            let address = running.handle().http().unwrap().status().address;
            assert_eq!(query(address, "/v3/node-settings").await.0, 500);
            let (code, body) = query(address, "/v3/node-settings?int-as-string=true").await;
            assert_eq!(code, 200);
            assert_eq!(body["mempool_tx_ttl"], *decimal);
        }
        assert_eq!(
            running.storage().database().view().unwrap().status(),
            before
        );
        let pow = running.handle().pow().unwrap();
        let workers = pow.workers().unwrap();
        workers
            .restart(
                ae_sync::runtime::workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        let replacement = pool(&running);
        assert!(!replacement.same_worker(&client));
        assert_eq!(
            replacement
                .inspect(transaction(&payer, 3).hash())
                .unwrap()
                .await
                .unwrap()
                .value
                .expires
                .to_string(),
            values[2]
        );
        stop(running).await;
    }
}

#[path = "pool_configuration/operator.rs"]
mod operator;

#[path = "pool_configuration/gossip_quota.rs"]
mod gossip_quota;

#[path = "pool_configuration/gossip_height.rs"]
mod gossip_height;

#[path = "pool_configuration/interval.rs"]
mod interval;
