use super::*;
use ae_node::{
    application::command::Command as OperatorCommand, configuration::discovery::Discovery,
};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    // Connection ownership exists only in Normal mode. The fixture has no
    // configured/default peers, outbound attempts or TCP probes.
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["sync"]["max_outbound"] = json!(0);
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("pool.config"),"[{aecore,[{sync_max_tcp_probes,0},{peer_pool,[{verif_bcount,2},{verif_bsize,3},{unver_bcount,2},{unver_bsize,3},{max_rejections,2},{standby_times,[10,20]}]}]}].").unwrap();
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
    let selected = Discovery::resolve(&plan.configuration().resolved()).unwrap();
    assert_eq!(
        (
            selected.pool().verified_buckets,
            selected.pool().verified_size
        ),
        (2, 3)
    );
    assert_eq!(selected.pool().maximum_rejections, 2);
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    std::fs::write(
        lab.0.join("pool.config"),
        "[{aecore,[{sync_max_tcp_probes,0},{peer_pool,[{max_rejections,4}]}]}].",
    )
    .unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    assert_eq!(
        Discovery::resolve(&retained.configuration().resolved())
            .unwrap()
            .pool()
            .maximum_rejections,
        2
    );
    let fresh = args.capture_operator(&lab.0, &env, executable).unwrap();
    let fresh = args
        .stage_with_operator(&lab.0, &env, executable, &fresh)
        .unwrap();
    assert_eq!(
        Discovery::resolve(&fresh.configuration().resolved())
            .unwrap()
            .pool()
            .maximum_rejections,
        4
    );
    let mut running = retained.open().unwrap().launch().unwrap();
    let http = running.start_http().await.unwrap();
    let parent = running.handle();
    let connection = parent.pow().unwrap().connections().unwrap();
    let current = connection.current().unwrap();
    let metrics = current.network.metrics().unwrap().wait().await.unwrap();
    assert_eq!(
        (metrics.verified, metrics.unverified, metrics.standby),
        (0, 0, 0)
    );
    let counts = current.network.status().counts;
    assert_eq!(
        (counts.dialed, counts.probe_alive, counts.probe_dead),
        (0, 0, 0)
    );
    assert_eq!(
        (
            metrics.registry.counts.outbound,
            metrics.registry.counts.probes
        ),
        (0, 0)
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
    assert_eq!(connection.current().unwrap().number, current.number);
    assert_eq!(
        Discovery::resolve(&plan.configuration().resolved())
            .unwrap()
            .pool()
            .maximum_rejections,
        2
    );
    super::staging::stop(running).await;
    assert!(parent.status().joined);
    for listener in http {
        assert!(listener.status().joined);
    }
}
#[tokio::test]
async fn captured_pool_root_uses_retained_input_and_joins_without_peer_activity() {
    tokio::time::timeout(Duration::from_secs(30), lifecycle())
        .await
        .unwrap();
}
