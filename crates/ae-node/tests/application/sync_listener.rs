use super::*;
use ae_node::{application::command::Command as OperatorCommand, configuration::network::Network};
use ae_p2p::registry::limit::Value as Native;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

#[tokio::test]
async fn captured_listener_settings_bind_loopback_without_peers_and_join() {
    for maximum in ["infinity", "{[1|tail],<<1:1>>,fun erlang:length/1}"] {
        let lab = Lab::new("on_demand", true);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(false);
        for key in [
            "port",
            "external_port",
            "listen_address",
            "acceptors",
            "max_inbound_hard",
        ] {
            config["sync"].as_object_mut().unwrap().remove(key);
        }
        // Retain the Lab's max_outbound=0, no defaults, no UPnP, no analytics and
        // miner autostart=false. This case does not dial or exchange any peer data.
        lab.write("node.json", &config);
        std::fs::write(lab.0.join("listener.config"),r#"[{aecore,[{port_value,0},{address,"127.0.0.1"},{sync_port,{'$value',"$env(port_value)"}},{sync_listen_address,{'$binary',"$env(address)"}},{sync_acceptors,2},{sync_max_inbound_hard,MAXIMUM}]}]."#.replace("MAXIMUM",maximum)).unwrap();
        let values = lab
            .command()
            .get_args()
            .map(ToOwned::to_owned)
            .chain([OsString::from("-config"), OsString::from("listener")])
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
        let network = Network::resolve(&plan.configuration().resolved()).unwrap();
        assert_eq!(network.listen().to_string(), "127.0.0.1:0");
        assert_eq!(network.advertised_port(), 0);
        assert_eq!(network.listener().acceptors, 2);
        let expected = network.listener().maximum_connections;
        if maximum == "infinity" {
            assert_eq!(expected.value(), &Native::Atom("infinity".into()));
        } else {
            assert!(
                matches!(expected.value(), Native::Tuple(fields) if fields.len() == 3 && matches!(&fields[0],Native::Improper(..)) && matches!(&fields[1],Native::Bits {length:1,..}) && matches!(&fields[2],Native::ExternalFun {arity:1,..}))
            );
        }
        assert_eq!(network.peers().maximum_outbound, 0);
        assert!(!lab.0.join("chain").exists());
        assert!(!lab.0.join("keys").exists());
        std::fs::write(lab.0.join("listener.config"), "invalid").unwrap();
        assert!(
            args.stage_with_operator(&lab.0, &env, executable, &snapshot)
                .is_ok()
        );
        let mut running = plan.open().unwrap().launch().unwrap();
        let http = tokio::time::timeout(Duration::from_secs(10), running.start_http())
            .await
            .unwrap()
            .unwrap();
        let parent = running.handle();
        let connections = parent.pow().unwrap().connections().unwrap();
        let generation = connections.current().unwrap();
        let status = generation.network.status();
        let address = status.listening.unwrap();
        assert!(address.ip().is_loopback());
        assert_ne!(address.port(), 0);
        let listener = status.listener.unwrap();
        assert_eq!(listener.acceptors, 2);
        assert_eq!(listener.maximum_connections, expected);
        assert_eq!((listener.active, listener.sleeping), (0, 0));
        assert_eq!(status.counts.accepted, 0);
        assert_eq!(status.counts.dialed, 0);
        super::staging::stop(running).await;
        assert!(parent.status().joined);
        assert!(generation.network.status().joined);
        for handle in http {
            assert!(handle.status().joined);
        }
        drop(TcpListener::bind(address).unwrap());
    }
}
