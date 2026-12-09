use super::*;
use ae_node::{application::command::Command as OperatorCommand, configuration::network::Network};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

fn address(seed: u8) -> String {
    format!(
        "aenode://{}@127.0.0.1:3015",
        ae_codec::api::encode(ae_codec::api::ApiType::PeerPubkey, &[seed; 32])
    )
}
fn input(address: &str) -> String {
    // The same identity is blocked before it can enter startup's trusted queue.
    format!(
        "[{{aecore,[{{sync_max_tcp_probes,0}},{{peers,[<<\"{address}\">>]}},{{blocked_peers,[<<\"{address}\">>]}}]}}]."
    )
}
async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["include_default_peers"] = json!(true);
    config["sync"]["max_outbound"] = json!(0);
    lab.write("node.json", &config);
    let old = address(81);
    let new = address(82);
    std::fs::write(lab.0.join("peers.config"), input(&old)).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("peers")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(values).unwrap() else {
        panic!("run expected")
    };
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
    std::fs::write(lab.0.join("peers.config"), input(&new)).unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let fresh = args.capture_operator(&lab.0, &env, executable).unwrap();
    let fresh = args
        .stage_with_operator(&lab.0, &env, executable, &fresh)
        .unwrap();
    for (plan, expected) in [(&retained, &old), (&fresh, &new)] {
        let selected =
            Network::resolve_for_network(&plan.configuration().resolved(), b"ae_application_tests")
                .unwrap();
        let mut config = ae_sync::runtime::connection::Config::default();
        selected.apply(&mut config);
        assert_eq!(
            config.network.startup.defaults,
            Some(vec![expected.as_bytes().to_vec()])
        );
        assert_eq!(
            config.network.startup.blocked_peers,
            vec![expected.as_bytes().to_vec()]
        );
    }
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    let mut running = retained.open().unwrap().launch().unwrap();
    let http = running.start_http().await.unwrap();
    let parent = running.handle();
    let connection = parent.pow().unwrap().connections().unwrap();
    let generation = connection.current().unwrap();
    let network = generation.network.clone();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = network.status();
            if status.startup.is_some_and(|s| s.ready) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let status = network.status();
    let progress = status.startup.unwrap();
    assert_eq!(progress.input_entries, 2);
    assert_eq!(progress.queued, 0);
    assert_eq!(progress.trusted_admitted, 0);
    assert_eq!((status.sockets, status.resolutions), (0, 0));
    assert_eq!(
        (
            status.counts.dialed,
            status.counts.probe_alive,
            status.counts.probe_dead
        ),
        (0, 0, 0)
    );
    let metrics = network.metrics().unwrap().wait().await.unwrap();
    assert_eq!(metrics.registry.counts.blocked, 1);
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
    assert_eq!(connection.current().unwrap().number, generation.number);
    assert_eq!(
        network
            .metrics()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .registry
            .counts
            .blocked,
        1
    );
    super::staging::stop(running).await;
    assert!(parent.status().joined);
    assert!(network.status().joined);
    for listener in http {
        assert!(listener.status().joined);
    }
}
#[tokio::test]
async fn captured_startup_peers_keep_generation_and_join_without_dialing() {
    tokio::time::timeout(Duration::from_secs(30), lifecycle())
        .await
        .unwrap();
}
