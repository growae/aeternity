use super::*;
use ae_node::{application::command::Command as OperatorCommand, configuration::metrics::Metrics};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

#[tokio::test]
async fn captured_metrics_settings_reach_owned_loopback_udp_and_join() {
    let receiver = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = receiver.local_addr().unwrap();
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    for key in ["host", "port", "reconnect_interval"] {
        config["metrics"].as_object_mut().unwrap().remove(key);
    }
    // Existing Lab settings keep peers, outbound connections, UPnP, analytics
    // and mining disabled. Its metric rules suppress automatic reports.
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("metrics.config"), format!(r#"[{{aecore,[{{host_value,"127.0.0.1"}},{{port_value,{}}},{{metrics_host,{{'$binary',"$env(host_value)"}}}},{{metrics_port,{{'$value',"$env(port_value)"}}}},{{metrics_reconnect_interval,7}}]}}]."#,address.port())).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("metrics")])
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
    let metrics = Metrics::resolve(&plan.configuration().resolved()).unwrap();
    assert_eq!(
        metrics.host,
        ae_sync::observe::statsd::Host::Name("127.0.0.1".into())
    );
    assert_eq!(metrics.port, u64::from(address.port()));
    assert_eq!(metrics.reconnect_ms, 7);
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    std::fs::write(lab.0.join("metrics.config"), "invalid").unwrap();
    assert!(
        args.clone()
            .stage_with_operator(&lab.0, &env, executable, &snapshot)
            .is_ok()
    );
    assert!(args.capture_operator(&lab.0, &env, executable).is_err());
    let mut running = plan.open().unwrap().launch().unwrap();
    let http = tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .unwrap();
    let parent = running.handle();
    let mut client = parent.metrics().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !client.info().ready {
            assert!(client.info().running);
            client.changed().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(client.info().target, Some(address));
    assert!(client.info().connected);
    let line = b"ae.operator.bridge:42|g";
    assert!(client.submit(vec![line.to_vec()]));
    let mut bytes = [0; 128];
    let (count, sender) =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv_from(&mut bytes))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(&bytes[..count], line);
    assert!(sender.ip().is_loopback());
    super::staging::stop(running).await;
    assert!(parent.status().joined);
    assert!(client.info().joined && !client.info().running && !client.info().connected);
    assert!(!client.submit(vec![line.to_vec()]));
    for handle in http {
        assert!(handle.status().joined);
    }
}
