use super::*;
use ae_node::{configuration::resolution::ApplicationMode, operational_log::Handle as Log};
use tokio::net::UnixStream;

const STOP: &str = "Stopping aedevmode_app";

fn setup() -> (Fixture, Launch, Value) {
    let fixture = Fixture::new();
    let (account, _) = identity(99);
    fixture.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    fixture.write("profile.json", &profile::default_value());
    let config = json!({
        "fork_management":{"network_id":"ae_application_tests"},
        "system":{"dev_mode":true,"offline_mode":false,"custom_prefunded_accs_file":"alloc.json"},
        "dev_mode":{"keyblock_interval":0,"microblock_interval":0,"auto_emit_microblocks":false},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "mining":{"autostart":false,"strictly_follow_top":true,"beneficiary":account,"cuckoo":{"miners":[]}},
        "keys":{"dir":"keys","peer_password":"local-test"},"include_default_peers":false,
        "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false},
        "metrics":{"host":"127.0.0.1","rules":[{"name":"ae.**","actions":"none"}]},
        "websocket":{"channel":{"port":0}},
        "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0}},
        "logging":{"level":"info","hwm":100}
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
    (fixture, launch, config)
}
fn stage(launch: &Launch) -> application::Plan {
    launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap()
}
fn messages(log: &Log) -> Vec<String> {
    std::fs::read_to_string(log.settings().root.join("aeternity.log"))
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            if row["message"] == STOP {
                assert_eq!(row["level"], "info");
                assert_eq!(row["sink"], "aeternity.log");
            }
            row["message"].as_str().unwrap().to_owned()
        })
        .collect()
}
async fn stops(log: &Log) -> usize {
    within(log.flush()).await.unwrap();
    messages(log)
        .iter()
        .filter(|message| message.as_str() == STOP)
        .count()
}
async fn request(path: &std::path::Path, action: &str) -> Value {
    let mut socket = UnixStream::connect(path).await.unwrap();
    let bytes = serde_json::to_vec(&json!([1, action])).unwrap();
    socket.write_u32(bytes.len() as u32).await.unwrap();
    socket.write_all(&bytes).await.unwrap();
    let length = socket.read_u32().await.unwrap();
    assert!(length <= 512);
    let mut bytes = vec![0; length as usize];
    socket.read_exact(&mut bytes).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}
async fn initialized(active: &Active) {
    let running = active.running.as_ref().unwrap();
    let handle = running.handle();
    assert_eq!(handle.mode(), ApplicationMode::Development);
    let emitter = handle.development_emitter().unwrap();
    within(async {
        loop {
            while handle.try_output().is_some() {}
            let status = emitter.status();
            assert!(status.failure.is_none(), "{status:?}");
            let view = running.storage().database().view().unwrap();
            let height = view
                .require_header(view.status().tip.unwrap())
                .unwrap()
                .common()
                .height;
            if status.initialized
                && !status.command_in_flight
                && height == 1
                && status.publication == ae_node::dev_mode::PublicationState::Active
            {
                break;
            }
            drop(view);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn release_restart_and_stop_log_each_joined_development_application_once() {
    let (_fixture, launch, _) = setup();
    let mut logger = None;
    let mut owner = control::Owner::new();
    // The runtime fixture can be below a long TMPDIR. Keep the socket
    // in the same short private directory used by other release tests.
    let socket_dir = admin_socket::Directory::new();
    let path = socket_dir.path();
    let server = control::Server::bind(&path, owner.handle()).unwrap();
    let progress = Progress::default();
    let mut notification = None;
    let shutdown = std::future::pending::<()>();
    tokio::pin!(shutdown);
    for (index, action) in ["restart", "stop"].into_iter().enumerate() {
        let run = generation(
            &launch,
            &mut logger,
            &mut owner,
            Some(&server),
            &mut notification,
            &progress,
            shutdown.as_mut(),
        );
        let command = async {
            // A real ready reply plus the actual consumed bootstrap top event
            // precedes the control request; no synthetic completion counter.
            loop {
                if request(&path, "ping").await["phase"] == "ready"
                    && let Some(log) = launch.logging.get()
                {
                    log.flush().await.unwrap();
                    if messages(log)
                        .iter()
                        .filter(|m| m.as_str() == "New key block - height: 1")
                        .count()
                        == index + 1
                    {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert_eq!(request(&path, action).await["ok"], true);
        };
        let (restart, ()) = within(async { tokio::join!(run, command) }).await;
        assert_eq!(restart.unwrap(), action == "restart");
        let log = launch.logging.get().unwrap();
        assert_eq!(stops(log).await, index + 1);
        let messages = messages(log);
        let joined = messages
            .iter()
            .rposition(|m| m == "node generation joined")
            .unwrap();
        let stopped = messages.iter().rposition(|m| m == STOP).unwrap();
        assert!(joined < stopped);
    }
    owner.close();
    within(server.join()).await.unwrap();
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && !status.accepting && !status.running);
    assert!(status.failure.is_none());
}

#[tokio::test]
async fn committed_mode_changes_own_stop_logs_while_replacement_and_recovery_stay_quiet() {
    let (fixture, launch, mut config) = setup();
    let mut plan = stage(&launch);
    let mut logger = None;
    logging::prepare(&launch, &mut logger, &plan).unwrap();
    let log = launch.logging.get().unwrap().clone();
    let mut prepared = plan.clone().open().unwrap();
    logging::bind(&launch, &mut prepared).unwrap();
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();
    let mut active = Active::new(running);
    active.accepted(&launch);
    initialized(&active).await;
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
    let initial = active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .development_emitter()
        .unwrap();
    assert_eq!(stops(&log).await, 0);

    config["logging"]["hwm"] = json!(120);
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(initial.status().joined);
    initialized(&active).await;
    assert_eq!(stops(&log).await, 0);

    let replaced = active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .development_emitter()
        .unwrap();
    config["logging"]["level"] = json!("unsupported");
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(!replaced.status().joined && replaced.status().running);
    assert_eq!(stops(&log).await, 0);

    // This disable candidate fails actual HTTP binding. Recovery retains the
    // accepted Development lifetime despite both outgoing/candidate teardown.
    let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    config["logging"]["level"] = json!("info");
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(replaced.status().joined);
    initialized(&active).await;
    assert_eq!(stops(&log).await, 0);
    assert!(
        messages(&log)
            .iter()
            .any(|m| m == "reload recovered previous configuration")
    );
    drop(occupied);

    let recovered = active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .development_emitter()
        .unwrap();
    config["http"]["external"]["port"] = json!(0);
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(recovered.status().joined);
    let handle = active.running.as_ref().unwrap().handle();
    assert_eq!(handle.mode(), ApplicationMode::Offline);
    assert!(handle.development_emitter().is_none());
    assert_eq!(stops(&log).await, 1);

    config["system"]["dev_mode"] = json!(true);
    config["system"]["offline_mode"] = json!(false);
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    initialized(&active).await;
    assert_eq!(stops(&log).await, 1);
    let final_emitter = active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .development_emitter()
        .unwrap();
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(final_emitter.status().joined);
    assert_eq!(stops(&log).await, 2);
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert_eq!(stops(&log).await, 2);
    owner.close();
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && status.failure.is_none());
}

#[tokio::test]
async fn unaccepted_application_cleanup_and_prepared_drop_do_not_log_stopping() {
    let (_fixture, launch, _) = setup();
    let plan = stage(&launch);
    let mut logger = None;
    logging::prepare(&launch, &mut logger, &plan).unwrap();
    let log = launch.logging.get().unwrap().clone();
    let mut prepared = plan.clone().open().unwrap();
    logging::bind(&launch, &mut prepared).unwrap();
    let running = prepared.launch().unwrap();
    let emitter = running.handle().development_emitter().unwrap();
    // Direct Plan::open uses an immediate publication permit. Acceptance of
    // the release application lifetime is separate and has not happened.
    assert_eq!(
        emitter.status().publication,
        ae_node::dev_mode::PublicationState::Active
    );
    let mut active = Active::new(running);
    assert!(!active.development && !active.runtime_joined);
    let mut owner = control::Owner::new();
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
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(emitter.status().joined);
    assert!(active.runtime_joined && active.running.is_none());
    assert!(!active.development);
    assert_eq!(stops(&log).await, 0);
    let mut prepared = plan.open().unwrap();
    logging::bind(&launch, &mut prepared).unwrap();
    drop(prepared);
    assert_eq!(stops(&log).await, 0);
    owner.close();
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && status.failure.is_none());
}
