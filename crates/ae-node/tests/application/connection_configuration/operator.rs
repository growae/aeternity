use super::*;
use ae_node::application::command::Command as OperatorCommand;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    // No peers, outbound attempts or background probes are selected.
    config["sync"]["max_outbound"] = json!(0);
    lab.write("node.json", &config);
    let text = r#"[{aecore,[{sync_max_tcp_probes,0},{delay,33},{loop,{'$value',"$env(loop)"}},{sync_connect_timeout,{'$value',"$env(delay)"}},{sync_noise_hs_timeout,37},{sync_first_ping_timeout,41},{sync_close_timeout,not_a_timeout},{gossiped_peers_count,0},{sync_ping_connected_peer_percentage,{'$value',"$env(loop)"}},{log_peer_connection_count_interval,10000}]}]."#;
    std::fs::write(lab.0.join("connection.config"), text).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("connection")])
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
    // Selected static input stays pinned even when the file changes.
    std::fs::write(
        lab.0.join("connection.config"),
        "[{aecore,[{sync_max_tcp_probes,0}]}].",
    )
    .unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let mut running = retained.open().unwrap().launch().unwrap();
    let http = running.start_http().await.unwrap();
    let parent = running.handle();
    let storage = running.storage().clone();
    let source = storage.configuration();
    let connection = parent.pow().unwrap().connections().unwrap();
    let generation = connection.current().unwrap().number;
    assert_eq!(
        source.timeout(Timeout::Connect),
        Ok(Duration::from_millis(33))
    );
    assert_eq!(
        source.timeout(Timeout::Handshake),
        Ok(Duration::from_millis(37))
    );
    assert_eq!(
        source.timeout(Timeout::FirstPing),
        Ok(Duration::from_millis(41))
    );
    assert_eq!(source.timeout(Timeout::Close), Err(PolicyError::Value));
    assert_eq!(source.share().unwrap(), 0.into());
    assert_eq!(source.connected_percent(), Err(PolicyError::Expansion));
    assert_eq!(
        source.timeout(Timeout::PeerCount),
        Ok(Duration::from_secs(10))
    );
    patch(&running, json!({"sync":{"connect_timeout":44}}));
    assert_eq!(
        source.timeout(Timeout::Connect),
        Ok(Duration::from_millis(44))
    );
    assert_eq!(source.timeout(Timeout::Close), Err(PolicyError::Value));
    let workers = parent.pow().unwrap().workers().unwrap();
    workers
        .restart(
            ae_sync::runtime::workers::Child::Admission,
            workers.status().admission_generation,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(connection.current().unwrap().number, generation);
    assert_eq!(source.connected_percent(), Err(PolicyError::Expansion));
    let before = source.snapshot().unwrap();
    stop(running).await;
    assert!(parent.status().joined);
    for listener in http {
        assert!(listener.status().joined);
    }
    let next = args.capture_operator(&lab.0, &env, executable).unwrap();
    let candidate = args
        .stage_with_operator(&lab.0, &env, executable, &next)
        .unwrap();
    // Activation prepares the candidate. Retained operational inputs are
    // reflected only after its owned services reach readiness in start_http.
    let mut failed = candidate
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let failed_parent = failed.handle();
    let refusal = failed.start_http().await.err().unwrap();
    assert_eq!(refusal.phase, "configuration publication");
    assert!(
        refusal
            .detail()
            .contains("connection input requires coherent context replacement")
    );
    let after = source.snapshot().unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(
        after.configuration.user_map(),
        before.configuration.user_map()
    );
    assert_eq!(
        source.timeout(Timeout::Connect),
        Ok(Duration::from_millis(44))
    );
    assert_eq!(source.timeout(Timeout::Close), Err(PolicyError::Value));
    assert_eq!(source.connected_percent(), Err(PolicyError::Expansion));
    // start_http already bound owned listeners before publication refused.
    // Join that candidate before starting the coherent recovery generation.
    stop(failed).await;
    assert!(failed_parent.status().joined);
    // The coherent captured context can rebind, retaining the live JSON override.
    let mut recovered = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let http = recovered.start_http().await.unwrap();
    assert_eq!(
        source.timeout(Timeout::Connect),
        Ok(Duration::from_millis(44))
    );
    assert_eq!(source.timeout(Timeout::Close), Err(PolicyError::Value));
    stop(recovered).await;
    for listener in http {
        assert!(listener.status().joined);
    }
    drop(storage);
    assert_eq!(
        source.timeout(Timeout::Close),
        Err(PolicyError::Unavailable)
    );
}
#[tokio::test]
async fn captured_connection_generation_survives_updates_and_atomic_reflection_refusal() {
    tokio::time::timeout(Duration::from_secs(30), lifecycle())
        .await
        .unwrap();
}
