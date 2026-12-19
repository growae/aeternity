use super::*;

#[tokio::test]
async fn activated_logs_both_opted_in_components_only_at_debug_level() {
    let fixture = Fixture::new();
    let receiver = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (account, _) = identity(95);
    fixture.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    fixture.write("profile.json", &profile::default_value());
    let config = json!({
        "fork_management":{"network_id":"ae_application_tests"},
        "system":{"dev_mode":false,"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "mining":{"strictly_follow_top":true,"autostart":false,"beneficiary":account,"cuckoo":{"miners":[]}},
        "keys":{"dir":"keys","peer_password":"local-test"},"include_default_peers":false,
        "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false},
        "metrics":{"host":"127.0.0.1","port":receiver.local_addr().unwrap().port(),"rules":[{"name":"ae.**","actions":"none"}]},
        "websocket":{"channel":{"port":0}},
        "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0}},
        "logging":{"level":"debug"}
    });
    fixture.write("node.json", &config);
    let executable = std::env::current_exe().unwrap();
    let application::command::Command::Run(arguments) = application::command::Command::parse(
        [
            "--config",
            "node.json",
            "--execution-profile",
            "profile.json",
            "--database",
            "chain",
            "--resource-dir",
            "resources",
            "--release-home",
            ".",
        ]
        .map(OsString::from)
        .into_iter()
        .chain([
            OsString::from("--dry-run-worker"),
            executable.as_os_str().into(),
        ]),
    )
    .unwrap() else {
        panic!("runtime arguments")
    };
    let launch = Launch {
        arguments: *arguments,
        cwd: fixture.0.clone(),
        environment: BTreeMap::from([
            (OsString::from("HOME"), fixture.0.as_os_str().into()),
            (OsString::from("AE_APP_CTRL_DEBUG"), OsString::from("true")),
            (
                OsString::from("AE_EXOMETER_CORE_DEBUG"),
                OsString::from("true"),
            ),
        ]),
        executable,
        logging: Default::default(),
    };
    let plan = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    let mut logger = None;
    logging::prepare(&launch, &mut logger, &plan).unwrap();
    let log = launch.logging.get().unwrap().clone();
    let root = log.settings().root;
    assert_eq!(root, fixture.0.join("./log"));
    let mut prepared = plan.open().unwrap();
    logging::bind(&launch, &mut prepared).unwrap();
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();

    let handle = running.handle();
    let metrics = handle.metrics().unwrap();
    within(async {
        while !metrics.info().ready {
            tokio::task::yield_now().await;
        }
    })
    .await;
    logging::activated(&launch, &handle, "node generation ready");
    // Removing the primary level restores the file's Debug default, while
    // application debug remains off even with both environment switches set.
    let mut settings = log.settings();
    settings.level = None;
    log.configure(settings).unwrap();
    logging::activated(&launch, &handle, "reload applied");
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && status.failure.is_none());
    let rows: Vec<Value> = std::fs::read_to_string(root.join("aeternity.log"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|v| v["origin"]["file"] == "logging_activation_tests.rs")
        .collect();
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(rows[0]["message"], "node generation ready");
    assert_eq!(rows[1]["origin"]["application"], "app_ctrl");
    assert_eq!(rows[1]["level"], "debug");
    assert!(
        rows[1]["message"]
            .as_str()
            .unwrap()
            .starts_with("application running=true ready=")
    );
    assert_eq!(rows[2]["origin"]["application"], "exometer_core");
    assert_eq!(rows[2]["level"], "debug");
    assert_eq!(rows[2]["message"], "metrics client ready=true");
    assert_eq!(rows[3]["message"], "reload applied");
    assert!(
        rows.iter()
            .all(|row| row["origin"]["pid"] == std::process::id())
    );
}

#[tokio::test]
async fn public_beneficiary_overrides_log_once_per_explicit_list() {
    use ae_node::operational_log::{Limits, Owner, Settings, Sink};
    let fixture = Fixture::new();
    let root = fixture.0.join("log");
    let owner = Owner::open(
        Settings {
            root: root.clone(),
            level: None,
            hwm: None,
            history_layout: None,
        },
        Limits::default(),
    )
    .unwrap();
    let log = owner.handle();
    let mut expected = Vec::new();
    for (network, warning) in [
        (
            "ae_mainnet",
            Some(r#"Protocol beneficiaries cannot be set for <<"ae_mainnet">>"#),
        ),
        (
            "ae_uat",
            Some(r#"Protocol beneficiaries cannot be set for <<"ae_uat">>"#),
        ),
        ("custom", None),
    ] {
        for chain in [
            json!({}),
            json!({"protocol_beneficiaries_enabled":false}),
            json!({"protocol_beneficiaries_enabled":true}),
            json!({"protocol_beneficiaries":[]}),
            json!({"protocol_beneficiaries_enabled":false,"protocol_beneficiaries":[]}),
            json!({"protocol_beneficiaries_enabled":false,"protocol_beneficiaries":["recipient:700::"]}),
            json!({"protocol_beneficiaries_enabled":true,"protocol_beneficiaries":["recipient:700::"]}),
        ] {
            let before = log.status().accepted;
            logging::warn_immutable_beneficiaries(
                &log,
                network.as_bytes(),
                &json!({"chain":chain}),
            );
            let message = warning.filter(|_| chain.get("protocol_beneficiaries").is_some());
            assert_eq!(log.status().accepted - before, u64::from(message.is_some()));
            expected.extend(message);
        }
    }
    let status = within(owner.shutdown()).await.unwrap();
    assert!(status.joined && status.failure.is_none());
    let rows: Vec<Value> = std::fs::read_to_string(root.join(Sink::General.filename()))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 8);
    assert_eq!(rows.len(), expected.len());
    for (row, message) in rows.iter().zip(expected) {
        assert_eq!(row["level"], "warning");
        assert_eq!(row["message"], message);
    }
}
