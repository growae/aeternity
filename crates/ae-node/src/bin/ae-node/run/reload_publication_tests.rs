use super::*;
use serde_json::{Value, json};
use std::{
    os::unix::fs::DirBuilderExt,
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
};
#[path = "../../../../tests/common/admin_socket.rs"]
mod admin_socket;
#[path = "../../../../tests/common/execution_profile.rs"]
mod profile;

async fn console_filter(path: &std::path::Path, selector: &str) -> String {
    let arguments = ae_node::admin::Arguments::parse(
        [OsString::from("--socket"), path.as_os_str().into()]
            .into_iter()
            .chain(["logging", "console", selector].map(OsString::from)),
    )
    .unwrap();
    let response = within(ae_node::admin::execute(arguments)).await.unwrap();
    assert!(response.success, "{}", response.text);
    response.text
}

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ae-monitor-announce-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        std::fs::create_dir_all(dir.join("resources/aecore")).unwrap();
        Self(dir)
    }
    fn write(&self, name: &str, value: &Value) {
        std::fs::write(self.0.join(name), serde_json::to_vec(value).unwrap()).unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn identity(seed: u8) -> (String, String) {
    let key = ae_crypto::Ed25519SecretKey::from_seed(&[seed; 32]);
    let mut bytes = vec![seed; 32];
    bytes.extend(key.public_key().0);
    (
        ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &key.public_key().0),
        ae_codec::api::encode(ae_codec::api::ApiType::Signature, &bytes),
    )
}
async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}

#[tokio::test]
async fn failed_final_announcement_cannot_activate_monitor_publication() {
    use ae_node::monitor::{Error as MonitorError, PublicationState};
    let fixture = Fixture::new();
    let (a, secret_a) = identity(93);
    let (b, secret_b) = identity(94);
    fixture.write(
        "alloc.json",
        &json!({a.clone():1_000_000_000_000_000_000u64,b.clone():1_000_000_000_000_000_000u64}),
    );
    fixture.write("profile.json", &profile::default_value());
    let mut config = json!({
        "fork_management":{"network_id":"ae_application_tests"},
        "system":{"dev_mode":true,"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "mining":{"autostart":false,"beneficiary":a.clone(),"cuckoo":{"miners":[]}},
        "keys":{"dir":"keys","peer_password":"local-test"},"include_default_peers":false,
        "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false},
        "metrics":{"host":"127.0.0.1","rules":[{"name":"ae.**","actions":"none"}]},
        "websocket":{"channel":{"port":0}},
        "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0}},
        "monitoring":{"active":true,"publisher":{"pubkey":a.clone(),"privkey":secret_a,"autostart":false,"fee":100_000_000_000_000u64,"interval":3_600_000}}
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
    let original = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    let mut running = original.clone().open().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
    let storage = running.storage().clone();
    let mut guard = storage.configuration().begin_transition().unwrap();
    config["monitoring"]["publisher"]["pubkey"] = json!(b);
    config["monitoring"]["publisher"]["privkey"] = json!(secret_b);
    config["monitoring"]["publisher"]["autostart"] = json!(true);
    fixture.write("node.json", &config);
    let candidate = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    let mut running = bound.activate().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
    within(running.apply_reload(&original, &candidate, &mut guard))
        .await
        .unwrap();
    let monitor = running.handle().monitoring().unwrap();
    assert_eq!(monitor.status().publication, PublicationState::Ready);
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(MonitorError::Unavailable)
    );

    // Exercise the actual announcement's ordinary notification-write failure.
    // The owned local peer performs the normal handshake, then disconnects.
    // The host temporary directory may exceed the Unix socket path limit.
    let notify_dir = admin_socket::Directory::new();
    let socket_path = notify_dir.path();
    let listener = UnixListener::bind(&socket_path).unwrap();
    let accept = async {
        let (mut peer, _) = listener.accept().await.unwrap();
        let mut frame = [0; 72];
        peer.read_exact(&mut frame).await.unwrap();
        peer.write_u8(1).await.unwrap();
        peer
    };
    let connect = ae_node::release::supervision::Node::connect(&socket_path);
    let (peer, node) = tokio::join!(accept, connect);
    let node = node.unwrap();
    let mut lost = node.loss();
    drop(peer);
    within(async {
        while !*lost.borrow() {
            lost.changed().await.unwrap();
        }
    })
    .await;
    let mut progress = Progress {
        monitor: Some(node),
    };
    let mut owner = control::Owner::new();
    let shutdown = std::future::pending::<()>();
    tokio::pin!(shutdown);
    let mut transition = Transition {
        launch: &launch,
        owner: &mut owner,
        control: None,
        progress: &progress,
        shutdown: shutdown.as_mut(),
    };
    assert!(
        within(transition.announce(json!({"event":"monitor-test-readiness"})))
            .await
            .is_err()
    );
    assert_eq!(monitor.status().publication, PublicationState::Ready);
    assert_eq!(monitor.status().publication_attempts, 0);
    let pool = running
        .handle()
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    assert!(
        within(pool.peek(16, None, None).unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    // Same uncommitted guard disposition as foreground failure/unwind. No
    // fabricated pool result and no acceptance call follows the failed announce.
    drop(guard);
    assert_eq!(monitor.status().publication, PublicationState::Discarded);
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(MonitorError::Closed)
    );
    assert_eq!(
        storage
            .configuration()
            .snapshot()
            .unwrap()
            .configuration
            .user_map()["monitoring"]["publisher"]["pubkey"],
        json!(a)
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert_eq!(monitor.status().publication_attempts, 0);
    within(progress.monitor.take().unwrap().finish(false))
        .await
        .unwrap();
}

fn operator_launch(fixture: &Fixture, admin_path: &std::path::Path) -> (Launch, Value) {
    let (account, _) = identity(95);
    fixture.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    fixture.write("profile.json", &profile::default_value());
    let config = json!({
        "fork_management":{"network_id":"ae_application_tests"},
        "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "mining":{"autostart":false,"beneficiary":account,"cuckoo":{"miners":[]}},
        "keys":{"dir":"keys","peer_password":"local-test"},"include_default_peers":false,
        "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false},
        "metrics":{"host":"127.0.0.1","rules":[{"name":"ae.**","actions":"none"}]},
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
            OsString::from("--admin-socket"),
            admin_path.as_os_str().into(),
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
    (launch, config)
}

#[tokio::test]
async fn operational_logging_policy_is_published_after_real_reload_and_preserved_on_rejection_or_recovery()
 {
    use ae_node::operational_log::{Admission, ConsoleFilter, Error as LogError, Level, Sink};
    let fixture = Fixture::new();
    let admin_directory = admin_socket::Directory::new();
    let admin_path = admin_directory.path();
    let (launch, mut config) = operator_launch(&fixture, &admin_path);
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
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
    let mut active = Active::new(running);
    active.accepted(&launch);
    active.admin = Some(logging::start_admin(
        &launch,
        ae_node::admin::Listener::bind(&admin_path).unwrap(),
        active.running.as_ref().unwrap(),
    ));
    assert_eq!(console_filter(&admin_path, "=debug").await, "info\n");
    assert!(log.enabled(Sink::General, Level::Debug));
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
    assert_eq!(
        log.record(Sink::General, Level::Info, "before reload"),
        Ok(Admission::Accepted)
    );
    config["logging"] = json!({"level":"error","hwm":70});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings().level, Some(Level::Error));
    assert_eq!(log.settings().hwm, Some(70));
    assert_eq!(log.settings().root, root);
    assert!(!log.enabled(Sink::General, Level::Debug));
    assert_eq!(console_filter(&admin_path, "!=info").await, "error\n");
    assert!(log.enabled(Sink::General, Level::Debug));
    assert!(log.enabled(Sink::Sync, Level::Debug));
    assert!(!log.enabled(Sink::Database, Level::Debug));
    assert_eq!(
        log.record(Sink::General, Level::Info, "info after reload"),
        Ok(Admission::Filtered)
    );
    assert_eq!(
        log.record(Sink::General, Level::Error, "after reload"),
        Ok(Admission::Accepted)
    );
    let applied = log.settings();
    // History layout is selected once per owned logger; even an otherwise
    // valid request cannot publish a different selection during reload.
    config["logging"]["history_layout"] = json!("native");
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings(), applied);
    assert_eq!(plan.logging().unwrap(), applied);
    assert!(log.enabled(Sink::General, Level::Debug));
    assert!(active.running.as_ref().unwrap().handle().status().ready);
    assert_eq!(console_filter(&admin_path, "!=info").await, "debug\n");
    config["logging"]
        .as_object_mut()
        .unwrap()
        .remove("history_layout");
    // Invalid user configuration is rejected before old runtime ownership moves.
    config["logging"]["level"] = json!("unsupported");
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings(), applied);
    assert!(active.running.as_ref().unwrap().handle().status().ready);
    assert!(log.enabled(Sink::General, Level::Debug));
    assert_eq!(console_filter(&admin_path, "!=info").await, "debug\n");
    // A normal occupied HTTP endpoint fails activation after old services join.
    // Recovery uses the previous captured Plan and keeps its logging policy.
    let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    config["logging"] = json!({"level":"debug","hwm":90});
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings(), applied);
    assert_eq!(plan.logging().unwrap(), applied);
    assert!(active.running.as_ref().unwrap().handle().status().ready);
    assert!(log.enabled(Sink::General, Level::Debug));
    assert_eq!(console_filter(&admin_path, "!=info").await, "debug\n");
    drop(occupied);
    // Rust reload publishes one complete captured policy. Removing overrides
    // restores declared defaults instead of retaining Lager's old app env.
    assert_eq!(
        log.record(Sink::General, Level::Debug, "debug before removal"),
        Ok(Admission::Accepted)
    );
    config["http"]["external"]["port"] = json!(0);
    config["logging"] = json!({});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings().level, None);
    assert_eq!(log.settings().hwm, None);
    assert_eq!(log.settings().root, root);
    assert_eq!(plan.logging().unwrap(), log.settings());
    assert_eq!(console_filter(&admin_path, "info").await, "info\n");
    assert_eq!(
        log.record(Sink::General, Level::Debug, "debug restored default"),
        Ok(Admission::Accepted)
    );
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(!admin_path.exists());
    owner.close();
    within(log.flush()).await.unwrap();
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && !status.running);
    assert_eq!(
        log.set_console_log_filter(ConsoleFilter::parse("=debug").unwrap()),
        Err(LogError::Closed)
    );
    let records: Vec<Value> = std::fs::read_to_string(root.join("aeternity.log"))
        .unwrap()
        .lines()
        .map(|v| serde_json::from_str(v).unwrap())
        .collect();
    let messages: Vec<_> = records
        .iter()
        .filter_map(|v| v["message"].as_str())
        .collect();
    for expected in [
        "before reload",
        "after reload",
        "reload activation failed",
        "debug restored default",
    ] {
        assert!(
            messages.contains(&expected),
            "missing {expected}: {messages:?}"
        );
    }
    assert!(!messages.contains(&"info after reload"));
    assert!(!messages.contains(&"debug before removal"));
    assert_eq!(status.failure, None);
}

#[path = "logging_activation_tests.rs"]
mod logging_activation;

#[path = "metrics_output_tests.rs"]
mod metrics_output;

#[path = "development_logging_tests.rs"]
mod development_logging;

#[path = "development_stop_tests.rs"]
mod development_stop;

#[path = "gc_logging_tests.rs"]
mod gc_logging;

#[path = "sync_logging_tests.rs"]
mod sync_logging_tests;

#[path = "peer_logging_tests.rs"]
mod peer_logging;

#[cfg(feature = "test-support")]
#[path = "mode_waiter_tests.rs"]
mod mode_waiters;
