use super::*;
use ae_node::configuration::http::startup;

fn input(acceptors: u64) -> String {
    format!(
        r#"[{{aehttp,[
        {{selected_port,0}}, {{loopback,"127.0.0.1"}},
        {{external,[{{port,{{'$value',"$env(selected_port)"}}}},{{acceptors,{acceptors}}}]}},
        {{internal,[{{port,0}},{{acceptors,1}}]}},
        {{rosetta,[{{port,0}},{{acceptors,1}}]}},
        {{rosetta_offline,[{{port,0}},{{acceptors,1}}]}},
        {{http,[{{websocket,[{{listen_address,{{'$binary',"$env(loopback)"}}}}]}}]}},
        {{channel,[{{websocket,[{{port,0}},{{handlers,1}},{{listen_address,<<"127.0.0.1">>}}]}}]}},
        {{protocol_options,[{{max_skip_body_length,4096}}]}}
    ]}}]."#
    )
}
#[tokio::test]
async fn captured_http_settings_reach_real_listeners_and_survive_reload_staging() {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(false);
    // Remove the test Lab's explicit JSON listener fields so the captured
    // operator environment is what determines each actual bind.
    for key in ["external", "internal", "rosetta", "rosetta_offline"] {
        config["http"].as_object_mut().unwrap().remove(key);
    }
    config["websocket"]["channel"]
        .as_object_mut()
        .unwrap()
        .remove("port");
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("http.config"), input(1)).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("http")])
        .collect::<Vec<_>>();
    let Command::Run(args) = Command::parse(values).unwrap() else {
        panic!("runtime command expected")
    };
    let environment = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let snapshot = args
        .capture_operator(&lab.0, &environment, executable)
        .unwrap();
    let plan = args
        .clone()
        .stage_with_operator(&lab.0, &environment, executable, &snapshot)
        .unwrap();
    let initial = startup::Startup::resolve(&plan.configuration().resolved()).unwrap();
    assert_eq!(initial.endpoints.len(), 4);
    for endpoint in &initial.endpoints {
        assert_eq!(endpoint.address.to_string(), "127.0.0.1");
        assert_eq!(endpoint.port, 0);
        assert_eq!(endpoint.acceptors, 1);
    }
    assert_eq!(initial.max_skip_body_length, 4096);
    let channel = startup::channel::Startup::resolve(&plan.configuration().resolved()).unwrap();
    assert_eq!((channel.port, channel.acceptors), (json!(0), json!(1)));
    std::fs::write(lab.0.join("http.config"), input(2)).unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &environment, executable, &snapshot)
        .unwrap();
    let refreshed = args
        .clone()
        .stage(&lab.0, &environment, executable)
        .unwrap();
    assert_eq!(
        startup::Startup::resolve(&retained.configuration().resolved())
            .unwrap()
            .endpoints[0]
            .acceptors,
        1
    );
    assert_eq!(
        startup::Startup::resolve(&refreshed.configuration().resolved())
            .unwrap()
            .endpoints[0]
            .acceptors,
        2
    );
    std::fs::write(lab.0.join("http.config"), b"invalid").unwrap();
    assert!(
        args.clone()
            .stage_with_operator(&lab.0, &environment, executable, &snapshot)
            .is_ok()
    );
    assert!(args.stage(&lab.0, &environment, executable).is_err());
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    let mut running = plan.open().unwrap().launch().unwrap();
    let handles = tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .unwrap();
    // Four HTTP endpoints plus the separately configured channel WebSocket listener.
    assert_eq!(handles.len(), 5);
    let addresses = handles
        .iter()
        .map(|h| h.status().address)
        .collect::<Vec<_>>();
    for address in &addresses {
        assert!(address.ip().is_loopback());
        assert_ne!(address.port(), 0);
    }
    assert_eq!(
        staging::query(addresses[0], "/v3/key-blocks/current/height").await,
        (200, json!({"height":0}))
    );
    let observer = running.handle();
    staging::stop(running).await;
    assert!(observer.status().joined);
    for handle in handles {
        assert!(handle.status().joined);
    }
    for address in addresses {
        drop(TcpListener::bind(address).unwrap());
    }
}

#[test]
fn application_groups_reach_http_and_channel_options_before_json_precedence() {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(false);
    config["websocket"]["channel"]
        .as_object_mut()
        .unwrap()
        .remove("port");
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("http.config"), input(1)).unwrap();
    let argv=lab.command().get_args().map(ToOwned::to_owned).chain([
        "-aehttp","selected_port","23","protocol_options","[{max_skip_body_length,1789}]",
        "-jobs","sample_interval","81","-config","http",
        "-aehttp","channel",r#"[{websocket,[{port,{'$value',"$env(selected_port)"}},{handlers,4},{listen_address,<<"127.0.0.1">>}]}]"#,
    ].map(OsString::from)).collect::<Vec<_>>();
    let Command::Run(args) = Command::parse(argv).unwrap() else {
        panic!()
    };
    let home = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let exe = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let snapshot = args.capture_operator(&lab.0, &home, exe).unwrap();
    std::fs::write(lab.0.join("http.config"), "malformed").unwrap();
    let plan = args
        .stage_with_operator(&lab.0, &home, exe, &snapshot)
        .unwrap();
    let resolved = plan.configuration().resolved();
    let http = startup::Startup::resolve(&resolved).unwrap();
    assert_eq!(http.max_skip_body_length, 1789);
    // Explicit JSON wins for external.port. Channel port still uses the
    // argument replacing selected_port inside the captured application.
    assert_eq!(http.endpoints[0].port, 0);
    let websocket = startup::channel::Startup::resolve(&resolved).unwrap();
    assert_eq!((websocket.port, websocket.acceptors), (json!(23), json!(4)));
    assert!(!lab.0.join("chain").exists());
}
