use super::*;
use ae_node::application::command::Command as OperatorCommand;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let payer = ae_crypto::Ed25519SecretKey::from_seed(&[91; 32]);
    let account =
        ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &payer.public_key().0);
    lab.write("alloc.json", &json!({account:1_000_000_000_000_000_000u64}));
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["http"]["endpoints"]["node_settings"] = json!(true);
    // The Lab disables mining, bootstrap peers, outbound connections,
    // analytics and UPnP; only owned localhost listeners are activated.
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("pool.config"),r#"[{aecore,[{ttl,40},{mempool_tx_ttl,{'$value',"$env(ttl)"}},{mempool_invalid_tx_ttl,3},{mempool_future_nonce_tx_ttl,5},{mempool_nonce_baseline,1},{mempool_nonce_offset,2},{mempool_allow_reentry,true},{mining_min_miner_gas_price,1000000},{mining_max_auth_fun_gas,999}]}]."#).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("pool")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(values).unwrap() else {
        panic!("run expected")
    };
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
    let plan = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let original =
        ae_node::configuration::runtime::pool_policy(&plan.configuration().resolved()).unwrap();
    assert_eq!(
        (
            original.tx_ttl.clone(),
            original.future_nonce_ttl.clone(),
            original.allow_reentry
        ),
        (40.into(), 5.into(), true)
    );
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    std::fs::write(
        lab.0.join("pool.config"),
        "[{aecore,[{mempool_tx_ttl,77},{mempool_allow_reentry,false}]}].",
    )
    .unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    assert_eq!(
        ae_node::configuration::runtime::pool_policy(&retained.configuration().resolved()).unwrap(),
        original
    );
    let next = args.capture_operator(&lab.0, &env, executable).unwrap();
    let next = args
        .stage_with_operator(&lab.0, &env, executable, &next)
        .unwrap();
    let next =
        ae_node::configuration::runtime::pool_policy(&next.configuration().resolved()).unwrap();
    assert_eq!((next.tx_ttl, next.allow_reentry), (77.into(), false));
    let mut running = plan.open().unwrap().launch().unwrap();
    let http = running.start_http().await.unwrap();
    let handle = running.handle();
    let client = pool(&running);
    let cache = running.storage().configuration();
    let before = running.storage().database().view().unwrap().status();
    assert_eq!(*ConfigurationSource::read(&cache).unwrap(), original);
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
            expiry.into()
        );
    }
    let near = transaction(&payer, 1);
    client.delete(near.hash()).unwrap().await.unwrap();
    client
        .push(near, Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    // An ordinary JSON patch reprojects against the captured generation,
    // even though the operator file now contains a different policy.
    patch(&running, json!({"mining":{"max_auth_fun_gas":888}}));
    let active = ConfigurationSource::read(&cache).unwrap();
    assert_eq!(active.tx_ttl, 40.into());
    assert_eq!(active.maximum_auth_gas, 888.into());
    assert!(active.allow_reentry);
    let address = handle.http().unwrap().status().address;
    let (code, settings) = query(address, "/v3/node-settings").await;
    assert_eq!(code, 200);
    assert_eq!(settings["min_miner_gas_price"], "1000000");
    assert_eq!(settings["max_auth_fun_gas"], 888);
    assert_eq!(settings["mempool_nonce_offset"], 2);
    assert_eq!(settings["mempool_tx_ttl"], 40);
    let workers = handle.pow().unwrap().workers().unwrap();
    let binding = workers.bindings().admission.clone();
    workers
        .restart(
            ae_sync::runtime::workers::Child::Admission,
            workers.status().admission_generation,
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
        40.into()
    );
    assert_eq!(
        running.storage().database().view().unwrap().status(),
        before
    );
    stop(running).await;
    assert!(handle.status().joined);
    assert_eq!(
        ConfigurationSource::read(&cache).err(),
        Some(ConfigurationError::Closed)
    );
    for listener in http {
        assert!(listener.status().joined);
    }
}

#[tokio::test]
async fn captured_pool_policy_drives_local_admission_reentry_replacement_and_join() {
    tokio::time::timeout(Duration::from_secs(30), lifecycle())
        .await
        .unwrap();
}
