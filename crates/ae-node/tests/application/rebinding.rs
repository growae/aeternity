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
        let inspection = old_pool.inspect(tx.hash()).unwrap().await.unwrap();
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
            new_pool.inspect(tx.hash()).unwrap().await.unwrap(),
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
            pool(&running).inspect(tx.hash()).unwrap().await.unwrap(),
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
    pool(&running)
        .set_minimum_miner_gas_price(3_000_000_000u64.into())
        .unwrap()
        .await
        .unwrap();
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    lab.write("node.json", &config);
    let candidate = stage(&lab).unwrap().bind(&storage).unwrap();
    stop(running).await;
    let mut failed = candidate.activate().unwrap().launch().unwrap();
    assert_eq!(failed.start_http().await.err().unwrap().phase, "HTTP bind");
    stop(failed).await;
    let (running, address) = launch(original.bind(&storage).unwrap().activate().unwrap()).await;
    assert_eq!(query(address, "/v3/status").await.0, 200);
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
