use super::*;
use ae_node::operational_log::{Handle as Log, Level};
use ae_storage::gc::events::Kind;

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
fn sequences(log: &Log) -> Vec<u64> {
    std::fs::read_to_string(log.settings().root.join("aeternity_db_gc.log"))
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            assert_eq!(row["sink"], "aeternity_db_gc.log");
            assert_eq!(row["level"], "info");
            row["message"]
                .as_str()
                .unwrap()
                .split_whitespace()
                .find_map(|field| field.strip_prefix("sequence="))
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}
async fn cycle(active: &Active) -> Vec<u64> {
    let running = active.running.as_ref().unwrap();
    let db = running.storage().database();
    let reader = db.gc_events();
    let cursor = reader.cursor();
    let mut observed = observer(active);
    let before = observed.status();
    assert!(before.running && before.ready);
    assert!(db.begin_gc(Default::default()).unwrap());
    for page in 0..256 {
        if !db.gc_state().unwrap().active() {
            break;
        }
        assert!(page < 255, "bounded small collection");
        db.gc_step(Default::default()).unwrap();
    }
    assert!(!db.gc_state().unwrap().active());
    let batch = reader.after(&cursor, 16).unwrap();
    assert_eq!(
        batch.records.iter().map(|r| r.kind).collect::<Vec<_>>(),
        [Kind::Switch, Kind::ScansComplete, Kind::CollectionComplete]
    );
    assert_eq!(batch.records.last().unwrap().state, db.gc_state().unwrap());
    // Existing configured peer-count observations wake this same owner. Wait on
    // its published consumption count, never on a fabricated event or delay.
    within(async {
        loop {
            let status = observed.status();
            assert!(status.running && status.last_error.is_none(), "{status:?}");
            if status.gc_events == before.gc_events + 3 {
                break;
            }
            observed.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(observed.status().gc_missed, before.gc_missed);
    batch.records.iter().map(|record| record.sequence).collect()
}

#[tokio::test]
async fn release_gc_logs_follow_acknowledged_events_through_reload_recovery_and_closed_output() {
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
        "logging":{"level":"info","hwm":50}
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
    let mut expected = cycle(&active).await;
    within(log.flush()).await.unwrap();
    assert_eq!(sequences(&log), expected);

    let old = observer(&active);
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
    // This current-thread fixture observes a coherent published owner state:
    // peer callback/feed and GC callbacks run without an await before publish.
    // General peer samples share the filtered counter, not Database's hwm.
    let peer_before = observer(&active).status();
    assert_eq!(peer_before.peer_count_errors, 0);
    let filtered = log.status().filtered;
    cycle(&active).await;
    let peer_after = observer(&active).status();
    assert_eq!(peer_after.peer_count_errors, 0);
    assert_eq!(
        log.status().filtered,
        filtered + 3 + peer_after.peer_count_samples - peer_before.peer_count_samples
    );
    let applied = log.settings();

    config["logging"]["level"] = json!("unsupported");
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings(), applied);
    cycle(&active).await;

    let old = observer(&active);
    let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    config["logging"] = json!({"level":"debug"});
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
    cycle(&active).await;
    drop(occupied);

    let old = observer(&active);
    config["http"]["external"]["port"] = json!(0);
    config["logging"] = json!({});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(old.status().joined);
    assert_eq!(log.settings().level, None);
    assert_eq!(log.settings().root, root);
    expected.extend(cycle(&active).await);
    within(log.flush()).await.unwrap();
    assert_eq!(sequences(&log), expected);
    assert_eq!(expected, [1, 2, 3, 13, 14, 15]);

    // A closed diagnostic output does not stop storage or the observer. The
    // normal runtime join still remains owned by the release transition.
    let done = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(done.joined && !done.running && !done.accepting);
    let accepted = done.accepted;
    assert_eq!(cycle(&active).await, [16, 17, 18]);
    assert_eq!(log.status().accepted, accepted);
    assert_eq!(sequences(&log), expected);
    let old = observer(&active);
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(old.status().joined && !old.status().running);
    assert!(active.runtime_joined);
    owner.close();
    assert_eq!(database.gc_events().info().sequence, 18);
}
