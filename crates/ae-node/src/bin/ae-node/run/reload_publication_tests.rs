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
#[path = "../../../../tests/common/execution_profile.rs"]
mod profile;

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
        "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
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
    let socket_path = fixture.0.join("notify");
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
