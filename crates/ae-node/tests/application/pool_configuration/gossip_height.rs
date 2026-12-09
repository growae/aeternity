use super::*;
use ae_chain::gossip::height::{Binding, ReadError};
use ae_node::application::command::Command as OperatorCommand;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["sync"]["max_outbound"] = json!(0);
    lab.write("node.json", &config);
    let file = lab.0.join("height.config");
    std::fs::write(&file, r#"[{aecore,[{sync_max_tcp_probes,0},{gossip_allowed_height_from_top,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}]}]."#).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("height")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(values).unwrap() else {
        panic!()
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
        "[{aecore,[{sync_max_tcp_probes,0},{gossip_allowed_height_from_top,2}]}].",
    )
    .unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let running = launch(&retained).await;
    let parent = running.handle();
    let storage = running.storage().clone();
    let client = storage.configuration();
    let source = client.gossip_height().unwrap();
    let other_reader = client.gossip_height().unwrap();
    assert!(Binding::same(Some(&source), Some(&other_reader)));
    let importer = parent.importer().unwrap();
    assert!(Binding::same(Some(&source), importer.gossip_height()));
    assert!(matches!(
        source.allows(10, 10),
        Err(ReadError::Expansion(_))
    ));
    let before = storage.database().view().unwrap().status();
    patch(
        &running,
        json!({"sync":{"gossip_allowed_height_from_top":5}}),
    );
    assert!(importer.gossip_height().unwrap().allows(6, 10).unwrap());
    assert_eq!(storage.database().view().unwrap().status(), before);
    drop(importer);
    stop(running).await;
    assert!(parent.status().joined);

    // Actual reload publication preserves an override when its file field is
    // unchanged; a changed file field replaces it. Rollback restores the same
    // cache owner and both independently constructed readers.
    for changed in [false, true] {
        let mut file_config = config.clone();
        file_config["mempool"]["tx_ttl"] = json!(41);
        if changed {
            file_config["sync"]["gossip_allowed_height_from_top"] = json!(3);
        }
        lab.write("node.json", &file_config);
        let candidate = args
            .clone()
            .stage_with_operator(&lab.0, &env, executable, &snapshot)
            .unwrap();
        let mut guard = client.begin_transition().unwrap();
        let mut running = candidate
            .clone()
            .bind_reload(&storage, &guard)
            .unwrap()
            .activate()
            .unwrap()
            .launch()
            .unwrap();
        running.start_http().await.unwrap();
        assert!(source.allows(6, 10).unwrap());
        running
            .apply_reload(&original, &candidate, &mut guard)
            .await
            .unwrap();
        assert_eq!(source.allows(6, 10), Ok(!changed));
        assert_eq!(other_reader.allows(6, 10), Ok(!changed));
        assert!(Binding::same(
            Some(&source),
            running.handle().importer().unwrap().gossip_height()
        ));
        let h = running.handle();
        stop(running).await;
        assert!(h.status().joined);
        guard.prepare_rollback().unwrap();
        assert!(source.allows(6, 10).unwrap());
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
        let h = recovered.handle();
        stop(recovered).await;
        assert!(h.status().joined);
    }
    drop(storage);
    assert_eq!(source.allows(0, 0), Err(ReadError::Unavailable));
    lab.write("node.json", &config);

    // Root recapture sees a new wide input. Rebinding a different context
    // cannot coerce the retained captured term into an ordinary JSON override.
    let wide = (num_bigint::BigInt::from(1u8) << 256usize).to_string();
    std::fs::write(
        &file,
        format!(
            "[{{aecore,[{{sync_max_tcp_probes,0}},{{gossip_allowed_height_from_top,{wide}}}]}}]."
        ),
    )
    .unwrap();
    let fresh = args.capture_operator(&lab.0, &env, executable).unwrap();
    let wide = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &fresh)
        .unwrap();
    let running = launch(&wide).await;
    let storage = running.storage().clone();
    let client = storage.configuration();
    let source = client.gossip_height().unwrap();
    assert!(source.allows(0, u64::MAX).unwrap());
    let before = client.snapshot().unwrap();
    let parent = running.handle();
    stop(running).await;
    assert!(parent.status().joined);
    std::fs::write(
        &file,
        "[{aecore,[{sync_max_tcp_probes,0},{gossip_allowed_height_from_top,-0.5}]}].",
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
            .contains("gossip height requires coherent context replacement")
    );
    let after = client.snapshot().unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(
        after.configuration.user_map(),
        before.configuration.user_map()
    );
    assert!(source.allows(0, u64::MAX).unwrap());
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
    patch(
        &recovered,
        json!({"sync":{"gossip_allowed_height_from_top":0}}),
    );
    assert!(!source.allows(9, 10).unwrap());
    let h = recovered.handle();
    stop(recovered).await;
    assert!(h.status().joined && listeners.iter().all(|l| l.status().joined));
    drop(storage);
    assert_eq!(source.allows(0, 0), Err(ReadError::Unavailable));
}

#[tokio::test]
async fn captured_height_reader_survives_reload_reflects_atomically_and_closes_with_owner() {
    tokio::time::timeout(Duration::from_secs(60), lifecycle())
        .await
        .unwrap();
}
