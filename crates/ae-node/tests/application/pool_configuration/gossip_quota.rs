use super::*;
use ae_node::application::command::Command as OperatorCommand;
use ae_sync::quota::{ReadError, Source};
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
    let file = lab.0.join("quota.config");
    std::fs::write(&file,r#"[{aecore,[{sync_max_tcp_probes,0},{sync_max_gossip,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}]}]."#).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("quota")])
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
        "[{aecore,[{sync_max_tcp_probes,0},{sync_max_gossip,2}]}].",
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
    let client = pool(&running);
    let database = storage.database().view().unwrap().status();
    let connection = parent.pow().unwrap().connections().unwrap();
    let first = connection.current().unwrap();
    assert!(first.gossip.status().quota_source);
    assert_eq!(Source::read(&source), Err(ReadError::Expansion));
    assert_eq!(connection.status().restart_attempts, 0);
    patch(&running, json!({"mempool":{"tx_ttl":40}}));
    assert_eq!(Source::read(&source), Err(ReadError::Expansion));
    client
        .force_push(transaction(&payer, 1))
        .unwrap()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let s = connection.status();
            assert!(s.running && s.error.is_none(), "{s:?}");
            if s.ready && s.generation > first.number {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        connection.status().last_failure.as_ref().unwrap().selection,
        Some(ReadError::Expansion)
    );
    assert_eq!(connection.status().restart_attempts, 1);
    let second = connection.current().unwrap();
    assert_eq!(second.gossip.status().counts.fanout_events, 0);
    assert!(pool(&running).same_worker(&client));
    // A user zero remains successful suppression over a captured invalid value.
    patch(&running, json!({"sync":{"max_gossip":0}}));
    assert!(Source::read(&source).unwrap().is_legacy_zero());
    client
        .force_push(transaction(&payer, 2))
        .unwrap()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while second.gossip.status().counts.fanout_events != 1 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(second.gossip.status().counts.sent, 0);
    assert_eq!(connection.status().generation, second.number);
    assert_eq!(storage.database().view().unwrap().status(), database);
    stop(running).await;
    assert!(parent.status().joined);
    // Unrelated file edits retain the live override; a changed quota replaces
    // it. Rollback restores that override through the real publication path.
    for changed in [false, true] {
        let mut file_config = config.clone();
        file_config["mempool"]["tx_ttl"] = json!(41);
        if changed {
            file_config["sync"]["max_gossip"] = json!(3);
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
        assert!(Source::read(&source).unwrap().is_legacy_zero());
        reloaded
            .apply_reload(&original, &candidate, &mut guard)
            .await
            .unwrap();
        assert_eq!(
            Source::read(&source).unwrap().count_for(8),
            if changed { 3 } else { 0 }
        );
        let h = reloaded.handle();
        stop(reloaded).await;
        assert!(h.status().joined);
        guard.prepare_rollback().unwrap();
        assert!(Source::read(&source).unwrap().is_legacy_zero());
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
        assert!(Source::read(&source).unwrap().is_legacy_zero());
        let h = recovered.handle();
        stop(recovered).await;
        assert!(h.status().joined);
    }
    lab.write("node.json", &config);
    drop(storage);

    // A fresh coherent snapshot can contain a wide quota. An unrelated rebind
    // cannot silently stringify that retained captured value into JSON.
    let huge = (num_bigint::BigInt::from(1u8) << 256usize).to_string();
    std::fs::write(
        &file,
        format!("[{{aecore,[{{sync_max_tcp_probes,0}},{{sync_max_gossip,{huge}}}]}}]."),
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
    assert_eq!(Source::read(&source).unwrap().count_for(17), 17);
    let before = source.snapshot().unwrap();
    let parent = running.handle();
    stop(running).await;
    assert!(parent.status().joined);
    std::fs::write(
        &file,
        "[{aecore,[{sync_max_tcp_probes,0},{sync_max_gossip,2}]}].",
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
            .contains("gossip quota requires coherent context replacement")
    );
    let after = source.snapshot().unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(
        after.configuration.user_map(),
        before.configuration.user_map()
    );
    assert_eq!(Source::read(&source).unwrap().count_for(17), 17);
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
    patch(&recovered, json!({"sync":{"max_gossip":0}}));
    assert!(Source::read(&source).unwrap().is_legacy_zero());
    let h = recovered.handle();
    stop(recovered).await;
    assert!(h.status().joined);
    assert!(listeners.iter().all(|l| l.status().joined));
    drop(storage);
    assert_eq!(Source::read(&source), Err(ReadError::Unavailable));
    drop(original);
}
#[tokio::test]
async fn captured_gossip_quota_is_deferred_restarted_and_atomically_reflected() {
    tokio::time::timeout(Duration::from_secs(60), lifecycle())
        .await
        .unwrap();
}
