use super::*;
use ae_node::application::command::Command as OperatorCommand;
use ae_sync::pool::interval::ReadError;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let payer = ae_crypto::Ed25519SecretKey::from_seed(&[91; 32]);
    let account =
        ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &payer.public_key().0);
    lab.write("alloc.json", &json!({account:1_000_000_000_000_000_000u64}));
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["sync"]["max_outbound"] = json!(0);
    lab.write("node.json", &config);
    let file = lab.0.join("interval.config");
    std::fs::write(&file,r#"[{aecore,[{sync_max_tcp_probes,0},{mempool_sync_interval,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}]}]."#).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("interval")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(values).unwrap() else {
        panic!("run expected")
    };
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
    let original = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    std::fs::write(
        &file,
        "[{aecore,[{sync_max_tcp_probes,0},{mempool_sync_interval,2}]}].",
    )
    .unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let running = launch(&retained).await;
    let parent = running.handle();
    let storage = running.storage().clone();
    let source = storage.configuration();
    let connection = parent.pow().unwrap().connections().unwrap();
    let first = connection.current().unwrap();
    assert!(first.network.peers().status().interval_source);
    assert_eq!(first.network.peers().status().counts.interval_reads, 0);
    assert_eq!(source.pool_interval().read(), Err(ReadError::Expansion));
    patch(&running, json!({"mempool":{"tx_ttl":40}}));
    assert_eq!(source.pool_interval().read(), Err(ReadError::Expansion));
    assert_eq!(connection.status().restart_attempts, 0);
    // No Finish is fabricated at startup. The live override affects the next
    // reached callback; the standalone pair tests own selected timer timing.
    let reader = source.pool_interval();
    patch(&running, json!({"mempool":{"sync_interval":-1}}));
    assert_eq!(reader.read(), Err(ReadError::Value));
    assert_eq!(first.network.peers().status().counts.interval_reads, 0);
    assert_eq!(connection.status().restart_attempts, 0);
    patch(&running, json!({"mempool":{"sync_interval":0}}));
    assert_eq!(reader.read().unwrap().millis(), 0);
    stop(running).await;
    assert!(parent.status().joined);
    // Unrelated file edits retain the live override; a changed interval replaces
    // it. Rollback restores that override through the real publication path.
    for (changed, expected) in [
        (None, Ok(0)),
        (Some(3), Ok(3)),
        (Some(-1), Err(ReadError::Value)),
    ] {
        let mut file_config = config.clone();
        file_config["mempool"]["tx_ttl"] = json!(41);
        if let Some(value) = changed {
            file_config["mempool"]["sync_interval"] = json!(value);
        }
        lab.write("node.json", &file_config);
        let candidate = args
            .clone()
            .stage_with_operator(&lab.0, &env, executable, &snapshot)
            .unwrap();
        let mut guard = source.begin_transition().unwrap();
        let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
        let mut reloaded = bound.activate().unwrap().launch().unwrap();
        reloaded.start_http().await.unwrap();
        assert_eq!(source.pool_interval().read().unwrap().millis(), 0);
        reloaded
            .apply_reload(&original, &candidate, &mut guard)
            .await
            .unwrap();
        assert_eq!(reader.read().map(|v| v.millis()), expected);
        let h = reloaded.handle();
        stop(reloaded).await;
        assert!(h.status().joined);
        guard.prepare_rollback().unwrap();
        assert_eq!(source.pool_interval().read().unwrap().millis(), 0);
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
        assert_eq!(source.pool_interval().read().unwrap().millis(), 0);
        let h = recovered.handle();
        stop(recovered).await;
        assert!(h.status().joined);
    }
    lab.write("node.json", &config);
    drop(storage);

    // A fresh coherent snapshot retains its typed interval. An unrelated rebind
    // cannot silently stringify that retained captured value into JSON.
    let selected_interval = 60_000;
    std::fs::write(
        &file,
        format!("[{{aecore,[{{sync_max_tcp_probes,0}},{{mempool_sync_interval,{selected_interval}}}]}}]."),
    )
    .unwrap();
    let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
    let wide = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let running = launch(&wide).await;
    let storage = running.storage().clone();
    let source = storage.configuration();
    assert_eq!(
        source.pool_interval().read().unwrap().millis(),
        selected_interval
    );
    let before = source.snapshot().unwrap();
    let parent = running.handle();
    stop(running).await;
    assert!(parent.status().joined);
    std::fs::write(
        &file,
        "[{aecore,[{sync_max_tcp_probes,0},{mempool_sync_interval,2}]}].",
    )
    .unwrap();
    let fresh = args.capture_operator(&lab.0, &env, executable).unwrap();
    let candidate = args
        .stage_with_operator(&lab.0, &env, executable, &fresh)
        .unwrap();
    let mut failed = candidate
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let h = failed.handle();
    let error = failed.start_http().await.err().unwrap();
    assert_eq!(error.phase, "configuration publication");
    assert!(
        error
            .detail()
            .contains("pool interval requires coherent context replacement")
    );
    let after = source.snapshot().unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(
        after.configuration.user_map(),
        before.configuration.user_map()
    );
    assert_eq!(
        source.pool_interval().read().unwrap().millis(),
        selected_interval
    );
    stop(failed).await;
    assert!(h.status().joined);
    let mut recovered = wide
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let listeners = recovered.start_http().await.unwrap();
    patch(&recovered, json!({"mempool":{"sync_interval":0}}));
    assert_eq!(source.pool_interval().read().unwrap().millis(), 0);
    let h = recovered.handle();
    stop(recovered).await;
    assert!(h.status().joined);
    assert!(listeners.iter().all(|l| l.status().joined));
    drop(storage);
    assert_eq!(source.pool_interval().read(), Err(ReadError::Unavailable));
    drop(original);
}
#[tokio::test]
async fn captured_pool_interval_is_deferred_retained_and_atomically_reflected() {
    tokio::time::timeout(Duration::from_secs(60), lifecycle())
        .await
        .unwrap();
}
