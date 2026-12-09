use super::*;
use ae_node::application::command::Command as OperatorCommand;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    // No peers or outbound/probe activity; the user zero remains distinguishable
    // from the captured inbound application default under analytics setup.
    config["sync"]["peer_analytics"] = json!(true);
    config["sync"]["max_outbound"] = json!(0);
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("registry.config"),r#"[{aecore,[{ping,6000},{ping_interval,{'$value',"$env(ping)"}},{sync_max_inbound,4},{sync_max_outbound,9},{sync_max_tcp_probes,0},{sync_single_outbound_per_group,false},{sync_resolver_max_retries,0},{sync_resolver_backoff_times,[1,5]},{peer_unblock_interval,0.0}]}]."#).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("registry")])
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
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    std::fs::write(
        lab.0.join("registry.config"),
        "[{aecore,[{ping_interval,9000},{sync_max_inbound,99}]}].",
    )
    .unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    assert_eq!(
        ae_node::configuration::network::Network::resolve(&retained.configuration().resolved())
            .unwrap()
            .peers()
            .ping_interval,
        6000
    );
    let fresh = args.capture_operator(&lab.0, &env, executable).unwrap();
    let fresh = args
        .stage_with_operator(&lab.0, &env, executable, &fresh)
        .unwrap();
    assert_eq!(
        ae_node::configuration::network::Network::resolve(&fresh.configuration().resolved())
            .unwrap()
            .peers()
            .ping_interval,
        9000
    );
    let mut running = plan.open().unwrap().launch().unwrap();
    let http = running.start_http().await.unwrap();
    let parent = running.handle();
    let source = running.storage().configuration();
    let connection = parent.pow().unwrap().connections().unwrap();
    let generation = connection.current().unwrap().number;
    let before = running.storage().database().view().unwrap().status();
    let normal = source.read(false).unwrap();
    assert_eq!(normal.maximum_inbound, 4);
    assert_eq!(normal.maximum_outbound, 0);
    assert_eq!(normal.maximum_probes, 0);
    assert_eq!((normal.ping_interval, normal.resolver_retries), (6000, 0));
    assert_eq!(normal.resolver_backoff, [1, 5]);
    assert!(!normal.single_outbound_per_group);
    assert_eq!(
        normal.unblock_interval,
        ae_p2p::registry::unblock::Interval::float(0.0).unwrap()
    );
    let analytics = source.read(true).unwrap();
    assert_eq!(analytics.maximum_inbound, NATIVE_CONNECTION_LIMIT);
    assert_eq!(analytics.maximum_outbound, 0);
    // Wait for the existing analytics owner to publish its normal initialization
    // effect; this checks exact eventual values without a scheduling assumption.
    tokio::time::timeout(Duration::from_secs(5), async {
        while limits(&running).await != (NATIVE_CONNECTION_LIMIT, 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    patch(&running, json!({"sync":{"max_inbound":7}}));
    assert_eq!(limits(&running).await, (7, 0));
    assert_eq!(source.read(true).unwrap().maximum_inbound, 7);
    let updated = source.read(false).unwrap();
    assert_eq!(updated.ping_interval, 6000);
    assert_eq!(updated.resolver_backoff, [1, 5]);
    assert_eq!(updated.maximum_probes, 0);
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
    assert_eq!(*source.read(false).unwrap(), *updated);
    assert_eq!(connection.current().unwrap().number, generation);
    assert_eq!(
        running.storage().database().view().unwrap().status(),
        before
    );
    stop(running).await;
    assert!(parent.status().joined);
    assert_eq!(source.read(false), Err(Unavailable));
    for listener in http {
        assert!(listener.status().joined);
    }
}
#[tokio::test]
async fn captured_registry_policy_reaches_local_owner_preserves_analytics_and_joins() {
    tokio::time::timeout(Duration::from_secs(30), lifecycle())
        .await
        .unwrap();
}
