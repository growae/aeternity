use super::*;
use ae_node::operational_log::{Handle as Log, Level, Sink};

fn observer(active: &Active) -> ae_sync::observe::Handle {
    active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .connections()
        .unwrap()
        .current()
        .unwrap()
        .observer
}
fn messages(log: &Log) -> Vec<String> {
    std::fs::read_to_string(log.settings().root.join(Sink::General.filename()))
        .unwrap()
        .lines()
        .filter_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            let message = row["message"].as_str().unwrap();
            if !message.starts_with("Peer connections outbound:") {
                return None;
            }
            assert_eq!(row["sink"], Sink::General.filename());
            assert_eq!(row["level"], "info");
            Some(message.to_owned())
        })
        .collect()
}
async fn sample(observed: &mut ae_sync::observe::Handle) -> u64 {
    let before = observed.status();
    assert!(before.running && before.last_error.is_none(), "{before:?}");
    let mut feed = observed.subscribe(None).unwrap();
    within(async {
        let mut peers = 0;
        while peers < 3 {
            let Some(ae_sync::observe::Delivery::Record(record)) = feed.recv().await else {
                panic!("retained ordinary peer sample");
            };
            if record.category != "peers" { continue; }
            let row: Value = serde_json::from_slice(record.json_line()).unwrap();
            assert_eq!(row["data"]["message"], "Peer connections outbound: 0/0, inbound: 0/100, verified 0, unverified 0, standby 0");
            peers += 1;
        }
    }).await;
    let after = observed.status();
    assert_eq!(after.peer_count_errors, 0);
    assert_eq!(after.rejected_records, before.rejected_records);
    assert!(after.running && after.last_error.is_none(), "{after:?}");
    let count = after.peer_count_samples - before.peer_count_samples;
    assert!(count >= 3);
    count
}

#[tokio::test]
async fn release_peer_logs_follow_real_samples_reload_recovery_and_closed_output() {
    let fixture = Fixture::new();
    let receiver = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (account, _) = identity(96);
    fixture.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    fixture.write("profile.json", &profile::default_value());
    let mut config = json!({
        "fork_management":{"network_id":"ae_application_tests"},
        "system":{"dev_mode":false,"offline_mode":false,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "mining":{"strictly_follow_top":true,"autostart":false,"beneficiary":account,"cuckoo":{"miners":[]}},
        "keys":{"dir":"keys","peer_password":"local-test"},"include_default_peers":false,
        "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false,"log_peer_connection_count_interval":20},
        "metrics":{"host":"127.0.0.1","port":receiver.local_addr().unwrap().port(),"rules":[{"name":"ae.**","actions":"none"}]},
        "websocket":{"channel":{"port":0}},
        "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0}},
        "logging":{"level":"info","hwm":1000}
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
        environment: BTreeMap::from([(OsString::from("HOME"), fixture.0.as_os_str().into())]),
        executable,
        logging: Default::default(),
    };
    let mut plan = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    let mut logger = None;
    logging::prepare(&launch, &mut logger, &plan).unwrap();
    let log = launch.logging.get().unwrap().clone();
    let root = log.settings().root;
    assert_eq!(root, fixture.0.join("./log"));
    let mut prepared = plan.clone().open().unwrap();
    logging::bind(&launch, &mut prepared).unwrap();
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();
    let mut active = Active::new(running);
    active.accepted(&launch);
    let mut owner = control::Owner::new();
    owner.ready().unwrap();
    let progress = Progress::default();
    let shutdown = std::future::pending::<()>();
    tokio::pin!(shutdown);
    let mut transition = Transition {
        launch: &launch,
        owner: &mut owner,
        control: None,
        progress: &progress,
        shutdown: shutdown.as_mut(),
    };

    let database = active
        .running
        .as_ref()
        .unwrap()
        .storage()
        .database()
        .clone();
    let mut observed = observer(&active);
    sample(&mut observed).await;
    within(log.flush()).await.unwrap();
    let initial = messages(&log);
    assert!(initial.len() >= 3);

    let old = observed.clone();
    config["logging"] = json!({"level":"error","hwm":70});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(old.status().joined && !old.status().running);
    assert_eq!(log.settings().level, Some(Level::Error));
    assert!(std::sync::Arc::ptr_eq(
        &database,
        active.running.as_ref().unwrap().storage().database()
    ));
    within(log.flush()).await.unwrap();
    let retained = messages(&log);
    assert!(retained.starts_with(&initial));
    observed = observer(&active);
    let filtered = log.status().filtered;
    let count = sample(&mut observed).await;
    assert_eq!(log.status().filtered, filtered + count);
    within(log.flush()).await.unwrap();
    assert_eq!(messages(&log), retained);
    let applied = log.settings();

    // The candidate is valid but its ordinary HTTP endpoint is occupied.
    // Recovery must bind the original logger into the reconstructed observer.
    let old = observed.clone();
    let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    config["logging"] = json!({"level":"debug","hwm":1000});
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(old.status().joined && !old.status().running);
    assert_eq!(log.settings(), applied);
    assert_eq!(plan.logging().unwrap(), applied);
    assert!(std::sync::Arc::ptr_eq(
        &database,
        active.running.as_ref().unwrap().storage().database()
    ));
    within(log.flush()).await.unwrap();
    let recovered_prefix = messages(&log);
    assert!(recovered_prefix.starts_with(&retained));
    observed = observer(&active);
    let filtered = log.status().filtered;
    let count = sample(&mut observed).await;
    assert_eq!(log.status().filtered, filtered + count);
    within(log.flush()).await.unwrap();
    assert_eq!(messages(&log), recovered_prefix);
    drop(occupied);

    let old = observed.clone();
    config["http"]["external"]["port"] = json!(0);
    config["logging"] = json!({"hwm":1000});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(old.status().joined && !old.status().running);
    assert_eq!(log.settings().root, root);
    assert_eq!(log.settings().level, None);
    observed = observer(&active);
    sample(&mut observed).await;
    within(log.flush()).await.unwrap();
    let restored = messages(&log);
    assert!(restored.starts_with(&recovered_prefix));
    assert!(restored.len() >= recovered_prefix.len() + 3);
    assert!(restored.iter().all(|message| message
        == "Peer connections outbound: 0/0, inbound: 0/100, verified 0, unverified 0, standby 0"));

    // Closing this original Handle's owner fences every generation's callback;
    // real peer samples and their feed still progress until the runtime joins.
    let done = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(done.joined && !done.running && !done.accepting);
    let accepted = done.accepted;
    let closed_prefix = messages(&log);
    sample(&mut observed).await;
    assert_eq!(log.status().accepted, accepted);
    assert_eq!(messages(&log), closed_prefix);
    let old = observed.clone();
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(old.status().joined && !old.status().running);
    assert!(active.runtime_joined);
    owner.close();
}
