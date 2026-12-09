use super::*;
use ae_node::{application::command::Command as OperatorCommand, configuration::network::Network};
use ae_p2p::connection_policy::Wait;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["sync"]["max_outbound"] = json!(0);
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("infinity.config"),"[{aecore,[{sync_max_tcp_probes,0},{sync_connect_timeout,infinity},{sync_noise_hs_timeout,infinity}]}].").unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("infinity")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(values).unwrap() else {
        panic!("run")
    };
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
    let original = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    assert_eq!(
        Network::resolve(&original.configuration().resolved())
            .unwrap()
            .transport()
            .connect_timeout,
        Wait::Infinity
    );
    std::fs::write(
        lab.0.join("infinity.config"),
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
    assert_eq!(source.wait(Timeout::Connect), Ok(Wait::Infinity));
    assert_eq!(source.wait(Timeout::Handshake), Ok(Wait::Infinity));
    assert_eq!(source.timeout(Timeout::Handshake), Err(PolicyError::Value));
    patch(&running, json!({"sync":{"connect_timeout":41}}));
    assert_eq!(
        source.wait(Timeout::Connect),
        Ok(Duration::from_millis(41).into())
    );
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
    assert_eq!(source.wait(Timeout::Handshake), Ok(Wait::Infinity));
    let before = source.snapshot().unwrap();
    stop(running).await;
    assert!(parent.status().joined);
    for h in http {
        assert!(h.status().joined);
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
    assert_eq!(source.wait(Timeout::Handshake), Ok(Wait::Infinity));
    // start_http already bound owned listeners before publication refused.
    // Join that candidate before starting the coherent recovery generation.
    stop(failed).await;
    assert!(failed_parent.status().joined);
    let mut recovered = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let http = recovered.start_http().await.unwrap();
    assert_eq!(
        source.wait(Timeout::Connect),
        Ok(Duration::from_millis(41).into())
    );
    assert_eq!(source.wait(Timeout::Handshake), Ok(Wait::Infinity));
    stop(recovered).await;
    for h in http {
        assert!(h.status().joined);
    }
    drop(storage);
    assert_eq!(
        source.wait(Timeout::Handshake),
        Err(PolicyError::Unavailable)
    );
}
#[tokio::test]
async fn captured_infinity_generation_retains_atom_and_refuses_lossy_rebind_atomically() {
    tokio::time::timeout(Duration::from_secs(30), lifecycle())
        .await
        .unwrap();
}
