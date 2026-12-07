use super::staging::{query, stage, stop};
use super::*;
use ae_node::application::{self, Plan};
use ae_tx::CanonicalTransaction;
use std::sync::Arc;

async fn launch(prepared: application::Prepared) -> (application::Running, SocketAddr) {
    let mut running = prepared.launch().unwrap();
    let http = tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .unwrap();
    (running, http[0].status().address)
}
fn pool(running: &application::Running) -> ae_storage::pool::worker::Client {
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
fn resilience(running: &application::Running) -> ae_sync::resilience::Client {
    running
        .handle()
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .resilience
        .unwrap()
        .current()
        .unwrap()
}
fn identity(plan: &Plan) -> ae_chain::repository::Identity {
    plan.genesis()
        .settings()
        .identity(
            plan.genesis().trees().roots().hash(),
            plan.execution().fingerprint(),
        )
        .unwrap()
}

#[test]
fn binding_checks_rules_beyond_persisted_identity_and_preserves_the_storage_lock() {
    let lab = Lab::new("pow_cuckoo", true);
    let original = lab.config();
    let plan = stage(&lab).unwrap();
    let prepared = plan.clone().open().unwrap();
    let storage = prepared.storage().clone();
    drop(prepared);
    assert_eq!(
        plan.clone().open().err().expect("retained lock").phase,
        "database"
    );
    for (name, config, same_identity) in [
        (
            "micro cycle",
            {
                let mut c = original.clone();
                c["mining"]["micro_block_cycle"] = json!(17);
                c
            },
            true,
        ),
        (
            "retarget",
            {
                let mut c = original.clone();
                c["mining"]["expected_mine_rate"] = json!(190_000);
                c
            },
            true,
        ),
        (
            "graph",
            {
                let mut c = original.clone();
                c["mining"]["cuckoo"]["edge_bits"] = json!(15);
                c
            },
            true,
        ),
        (
            "consensus parameters",
            {
                let mut c = original.clone();
                c["chain"]["consensus"]["0"]["config"] = json!({"captured":1});
                c
            },
            true,
        ),
        (
            "network",
            {
                let mut c = original.clone();
                c["fork_management"]["network_id"] = json!("ae_different");
                c
            },
            false,
        ),
        (
            "protocol schedule",
            {
                let mut c = original.clone();
                c["chain"]["hard_forks"]["6"] = json!(2);
                c
            },
            false,
        ),
        (
            "algorithm schedule",
            {
                let mut c = original.clone();
                c["chain"]["consensus"]["2"] = json!({"type":"on_demand"});
                c
            },
            false,
        ),
        (
            "persistence",
            {
                let mut c = original.clone();
                c["chain"]["persist"] = json!(false);
                c
            },
            true,
        ),
    ] {
        lab.write("node.json", &config);
        let candidate = stage(&lab).unwrap();
        assert_eq!(
            &identity(&candidate) == storage.identity(),
            same_identity,
            "{name}"
        );
        assert_eq!(
            candidate.bind(&storage).err().expect(name).phase,
            "database binding"
        );
    }
    lab.write("node.json", &original);
    let mut profile = profile::default_value();
    profile["diagnostic"] = json!("test");
    lab.write("profile.json", &profile);
    assert_eq!(
        stage(&lab).unwrap().bind(&storage).err().unwrap().phase,
        "database binding"
    );
    lab.write("profile.json", &profile::default_value());
    let command = lab.command();
    let ae_node::application::command::Command::Run(mut args) =
        ae_node::application::command::Command::parse(command.get_args().map(ToOwned::to_owned))
            .unwrap()
    else {
        panic!()
    };
    args.database = Some("different-chain".into());
    let other = args
        .stage(
            &lab.0,
            &[("HOME".into(), lab.0.as_os_str().into())].into(),
            std::path::Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap();
    assert_eq!(
        other.bind(&storage).err().unwrap().phase,
        "database binding"
    );
    assert!(!lab.0.join("different-chain").exists());
    let prepared = plan.bind(&storage).unwrap().activate().unwrap();
    assert!(Arc::ptr_eq(
        prepared.storage().database(),
        storage.database()
    ));
    assert_eq!(prepared.configured().chain().identity(), storage.identity());
    drop(prepared);
    drop(storage);
    drop(stage(&lab).unwrap().open().unwrap());
}

#[tokio::test]
async fn retained_storage_keeps_blocks_pending_transactions_and_gas_policy_in_both_modes() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let payer = ae_crypto::Ed25519SecretKey::from_seed(&[91; 32]);
        let account =
            ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &payer.public_key().0);
        lab.write(
            "alloc.json",
            &json!({account.clone():1_000_000_000_000_000_000u64}),
        );
        let mut config = lab.config();
        config["system"]["dev_mode"] = json!(false);
        config["system"]["offline_mode"] = json!(true);
        config["mining"]["strictly_follow_top"] = json!(true);
        config["chain"]["persist"] = json!(persist);
        lab.write("node.json", &config);
        let original = stage(&lab).unwrap();
        let (running, address) = launch(original.clone().open().unwrap()).await;
        let storage = running.storage().clone();
        let before_identity = storage.identity().clone();
        lab.write(
            "alloc.json",
            &json!({account.clone():2_000_000_000_000_000_000u64}),
        );
        assert_eq!(
            stage(&lab).unwrap().bind(&storage).err().unwrap().phase,
            "database binding"
        );
        lab.write(
            "alloc.json",
            &json!({account.clone():1_000_000_000_000_000_000u64}),
        );
        let old_pool = pool(&running);
        old_pool
            .set_minimum_miner_gas_price(1_234_567_890u64.into())
            .unwrap()
            .await
            .unwrap();
        for _ in 0..3 {
            let result = running
                .handle()
                .commands()
                .unwrap()
                .client
                .submit(ae_sync::chain::on_demand::control::Command::Key)
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(result.result.as_ref().unwrap().command.result.is_ok());
        }
        let before = storage.database().view().unwrap().status();
        assert_eq!(
            query(address, "/v3/key-blocks/current/height").await,
            (200, json!({"height":3}))
        );
        let mut spend = ae_tx::Spend::new(
            payer.public_key(),
            ae_types::Id::new(ae_types::IdTag::Account, [92; 32]),
        )
        .unwrap();
        spend.set_nonce(1.into());
        spend.set_amount(7.into());
        spend.set_fee(100_000_000_000_000u64.into());
        let mut message = b"ae_application_tests".to_vec();
        message.extend(spend.encode());
        let tx = ae_tx::SignedTransaction::new(
            ae_tx::Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
            vec![payer.sign(&message)],
        );
        let hash = ae_codec::api::encode(ae_codec::api::ApiType::TxHash, tx.hash().as_ref());
        let body =
            json!({"tx":ae_codec::api::encode(ae_codec::api::ApiType::Transaction,&tx.encode())})
                .to_string();
        let submitted=tokio::task::spawn_blocking(move||request(address,&format!(
            "POST /v3/transactions HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()
        ))).await.unwrap();
        assert_eq!(submitted, (200, json!({"tx_hash":hash})));
        let inspection = old_pool.inspect(tx.hash()).unwrap().await.unwrap().value;
        let peer = query(address, "/v3/peers/pubkey").await;
        config["http"]["endpoints"]["chain"] = json!(false);
        lab.write("node.json", &config);
        let candidate = stage(&lab).unwrap();
        let rebound = candidate.clone().bind(&storage).unwrap();
        assert!(candidate.bind(&storage).unwrap().activate().is_err());
        assert_eq!(query(address, "/v3/key-blocks/current/height").await.0, 200);
        stop(running).await;
        assert!(old_pool.minimum_miner_gas_price().is_err());
        assert_eq!(storage.database().view().unwrap().status(), before);
        assert_eq!(lab.0.join("chain").exists(), persist);
        // The validated candidate owns its configuration and execution inputs.
        for file in ["profile.json", "node.json", "alloc.json"] {
            std::fs::write(lab.0.join(file), b"invalid replacement").unwrap();
        }
        let prepared = rebound.activate().unwrap();
        assert!(Arc::ptr_eq(
            prepared.configured().chain().database(),
            storage.database()
        ));
        let (running, address) = launch(prepared).await;
        assert_eq!(running.storage().identity(), &before_identity);
        assert_eq!(query(address, "/v3/key-blocks/current/height").await.0, 404);
        assert_eq!(query(address, "/v3/peers/pubkey").await, peer);
        let new_pool = pool(&running);
        assert_eq!(
            new_pool.inspect(tx.hash()).unwrap().await.unwrap().value,
            inspection
        );
        assert_eq!(
            new_pool.minimum_miner_gas_price().unwrap().await.unwrap(),
            1_234_567_890u64.into()
        );
        assert_eq!(storage.database().view().unwrap().status(), before);
        stop(running).await;
        // A retained previous plan can use exactly the same store again.
        let (running, address) = launch(original.bind(&storage).unwrap().activate().unwrap()).await;
        assert_eq!(
            query(address, "/v3/key-blocks/current/height").await,
            (200, json!({"height":3}))
        );
        assert_eq!(
            pool(&running)
                .inspect(tx.hash())
                .unwrap()
                .await
                .unwrap()
                .value,
            inspection
        );
        stop(running).await;
    }
}

#[tokio::test]
async fn failed_listener_rebind_keeps_the_store_for_explicit_old_plan_recovery() {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    lab.write("node.json", &config);
    let original = stage(&lab).unwrap();
    let (running, _) = launch(original.clone().open().unwrap()).await;
    let storage = running.storage().clone();
    let policy = resilience(&running);
    let source = storage.resilience();
    source
        .configure(ae_chain::resilience::Config {
            depth: 3,
            from_start: true,
        })
        .unwrap();
    assert_eq!(
        source.notify_sync_done(),
        ae_sync::resilience::Delivery::Accepted
    );
    let before = policy.snapshot().unwrap().await.unwrap();
    assert_eq!(before.policy.state.active_depth(), Some(3));
    pool(&running)
        .set_minimum_miner_gas_price(3_000_000_000u64.into())
        .unwrap()
        .await
        .unwrap();
    // The gas command now uses the revisioned configuration cache. It records
    // a publication without changing resilience state or emitting its callback.
    let after_gas = policy.snapshot().unwrap().await.unwrap();
    assert_eq!(after_gas.configuration.value, before.configuration.value);
    assert_eq!(
        after_gas.configuration.revision,
        before.configuration.revision + 1
    );
    assert_eq!(after_gas.policy, before.policy);
    assert_eq!(
        after_gas.configuration_callbacks,
        before.configuration_callbacks
    );
    let before = after_gas;
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    lab.write("node.json", &config);
    let candidate = stage(&lab).unwrap().bind(&storage).unwrap();
    stop(running).await;
    let mut failed = candidate.activate().unwrap().launch().unwrap();
    assert_eq!(failed.start_http().await.err().unwrap().phase, "HTTP bind");
    stop(failed).await;
    assert_eq!(source.snapshot().unwrap().state, before.policy.state);
    let (running, address) = launch(original.bind(&storage).unwrap().activate().unwrap()).await;
    assert_eq!(query(address, "/v3/status").await.0, 200);
    let recovered = resilience(&running).snapshot().unwrap().await.unwrap();
    assert_eq!(recovered.configuration, before.configuration);
    assert_eq!(recovered.policy.state, before.policy.state);
    assert_eq!(recovered.sync_callbacks, 0);
    assert_eq!(
        pool(&running)
            .minimum_miner_gas_price()
            .unwrap()
            .await
            .unwrap(),
        3_000_000_000u64.into()
    );
    stop(running).await;
    assert!(!lab.0.join("chain").exists());
}

#[tokio::test]
async fn runtime_reassembly_retains_live_resilience_without_replaying_sync() {
    use ae_chain::resilience::Config as Policy;
    use ae_sync::resilience::Delivery;
    for persist in [false, true] {
        for from_start in [false, true] {
            let lab = Lab::new("on_demand", false);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            config["sync"]["sync_allowed_height_from_top"] = json!(7);
            config["sync"]["resist_forks_from_start"] = json!(from_start);
            lab.write("node.json", &config);
            let original = stage(&lab).unwrap();
            let (running, address) = launch(original.clone().open().unwrap()).await;
            let storage = running.storage().clone();
            let source = storage.resilience();
            let old = resilience(&running);
            let initial = old.snapshot().unwrap().await.unwrap();
            assert_eq!(initial.policy.state.active_depth(), from_start.then_some(7));
            assert!(!initial.policy.state.synchronized());
            source
                .configure(Policy {
                    depth: 9,
                    from_start,
                })
                .unwrap();
            let unsynced = old.snapshot().unwrap().await.unwrap();
            assert_eq!(unsynced.policy.state.configured_depth(), Some(7));
            // Validation cannot change the live parent or its external config.
            config["sync"]["sync_allowed_height_from_top"] = json!(11);
            lab.write("node.json", &config);
            assert_eq!(
                stage(&lab).unwrap().bind(&storage).err().unwrap().phase,
                "policy binding"
            );
            assert_eq!(source.snapshot().unwrap(), unsynced.policy);
            assert_eq!(source.configuration().unwrap(), unsynced.configuration);
            assert_eq!(query(address, "/v3/status").await.0, 200);
            let candidate = original.clone().bind(&storage).unwrap();
            stop(running).await;
            assert!(old.snapshot().is_err());
            assert_eq!(source.snapshot().unwrap(), unsynced.policy);
            assert_eq!(source.notify_sync_done(), Delivery::Unavailable);
            let (running, _) = launch(candidate.activate().unwrap()).await;
            let client = resilience(&running);
            let next = client.snapshot().unwrap().await.unwrap();
            assert_eq!(next.configuration, unsynced.configuration);
            assert_eq!(next.policy.state.active_depth(), from_start.then_some(7));
            assert_eq!(next.policy.state.configured_depth(), Some(9));
            assert!(!next.policy.state.synchronized());
            assert_eq!(next.sync_callbacks, 0);
            // An actual completion and later disable survive another generation.
            let candidate = original.bind(&storage).unwrap();
            assert_eq!(source.notify_sync_done(), Delivery::Accepted);
            assert_eq!(
                client
                    .snapshot()
                    .unwrap()
                    .await
                    .unwrap()
                    .policy
                    .state
                    .active_depth(),
                Some(9)
            );
            source
                .configure(Policy {
                    depth: 0,
                    from_start: true,
                })
                .unwrap();
            let disabled = client.snapshot().unwrap().await.unwrap();
            assert_eq!(disabled.policy.state.recorded_active(), Some(0));
            assert!(disabled.policy.state.synchronized());
            stop(running).await;
            assert_eq!(source.snapshot().unwrap(), disabled.policy);
            let (running, _) = launch(candidate.activate().unwrap()).await;
            let next = resilience(&running).snapshot().unwrap().await.unwrap();
            assert_eq!(next.policy.state, disabled.policy.state);
            assert_eq!(next.configuration, disabled.configuration);
            assert_eq!(next.sync_callbacks, 0);
            // The new worker still listens for a new real sync completion.
            assert!(next.sync_subscribed);
            stop(running).await;
            assert!(!source.is_closed());
            let db = storage.database().clone();
            drop(storage);
            assert!(source.is_closed());
            assert_eq!(db.view().unwrap().resilience().state, Default::default());
        }
    }
}

#[tokio::test]
async fn normal_network_reassembly_preserves_live_policy_and_fences_retired_clients() {
    use ae_chain::resilience::Config as Policy;
    for family in ["on_demand", "pow_cuckoo"] {
        for persist in [false, true] {
            let lab = Lab::new(family, true);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            lab.write("node.json", &config);
            let plan = stage(&lab).unwrap();
            let (running, _) = launch(plan.clone().open().unwrap()).await;
            let storage = running.storage().clone();
            let source = storage.resilience();
            let old_importer = running.handle().importer().unwrap();
            let connections = running.handle().connections().unwrap();
            let old_network = connections.current().unwrap();
            assert!(old_network.network.status().listening.is_some());
            let configured = Policy {
                depth: 13,
                from_start: true,
            };
            old_network.sync.set_resilience(configured).unwrap();
            assert_eq!(
                source.notify_sync_done(),
                ae_sync::resilience::Delivery::Accepted
            );
            let before = resilience(&running).snapshot().unwrap().await.unwrap();
            assert_eq!(before.configuration.value, configured);
            assert_eq!(before.policy.state.active_depth(), Some(13));
            let next = plan.bind(&storage).unwrap();
            stop(running).await;
            assert_eq!(
                old_network.sync.set_resilience(Policy::default()),
                Err(ae_sync::chain::sync::Error::Closed)
            );
            assert!(matches!(
                old_importer.import_block(vec![], 0),
                Err(ae_sync::chain::Error::Closed)
            ));
            assert_eq!(source.snapshot().unwrap(), before.policy);
            let (running, address) = launch(next.activate().unwrap()).await;
            let connections = running.handle().connections().unwrap();
            assert!(connections.status().ready);
            assert!(
                connections
                    .current()
                    .unwrap()
                    .network
                    .status()
                    .listening
                    .is_some()
            );
            assert_eq!(query(address, "/v3/status").await.0, 200);
            let after = resilience(&running).snapshot().unwrap().await.unwrap();
            assert_eq!(after.configuration, before.configuration);
            assert_eq!(after.policy.state, before.policy.state);
            assert_eq!(after.sync_callbacks, 0);
            assert!(matches!(
                old_importer.import_block(vec![], 0),
                Err(ae_sync::chain::Error::Closed)
            ));
            assert_eq!(
                old_network.sync.set_resilience(Policy::default()),
                Err(ae_sync::chain::sync::Error::Closed)
            );
            stop(running).await;
            drop(storage);
            assert!(source.is_closed());
        }
    }
}
