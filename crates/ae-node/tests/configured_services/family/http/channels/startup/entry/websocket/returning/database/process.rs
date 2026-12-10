use super::*;
use std::{fs, path::Path, process::Command as Process};

const ROOT_ENV: &str = "AE_CHANNEL_PROCESS_ROOT";
const STAGE_ENV: &str = "AE_CHANNEL_PROCESS_STAGE";
const RETIRED_ENV: &str = "AE_CHANNEL_PROCESS_RETIRED";
const LINGER_ENV: &str = "AE_CHANNEL_PROCESS_LINGER";

#[cfg(unix)]
#[path = "process/enabled_linger.rs"]
mod enabled_linger;

#[test]
fn live_channel_recovers_in_two_successive_new_processes() {
    run_processes(false, None);
}

#[test]
fn retired_channel_recovers_in_two_successive_new_processes() {
    run_processes(true, None);
}

struct Child(std::process::Child);
impl Drop for Child {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

fn run_processes(retired: bool, linger: Option<u64>) {
    let lab = Lab::new();
    let root = lab.0.canonicalize().unwrap();
    let test = format!(
        "{}::process_stage",
        module_path!().split_once("::").unwrap().1
    );
    let mut prior: Option<Value> = None;
    for stage in 0..3 {
        let log_path = root.join(format!("stage-{stage}.log"));
        let log = fs::File::create(&log_path).unwrap();
        let mut child = Child(
            Process::new(std::env::current_exe().unwrap())
                .args([
                    &test,
                    "--exact",
                    "--ignored",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env(ROOT_ENV, &root)
                .env(STAGE_ENV, stage.to_string())
                .env(RETIRED_ENV, retired.to_string())
                .env(LINGER_ENV, serde_json::to_string(&linger).unwrap())
                .env("TMPDIR", &root)
                .env("TMP", &root)
                .env("TEMP", &root)
                .stdin(std::process::Stdio::null())
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
        let pid = child.0.id();
        let limit = std::time::Instant::now() + Duration::from_secs(45);
        let status = loop {
            assert!(fs::metadata(&log_path).unwrap().len() <= 1024 * 1024);
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                std::time::Instant::now() < limit,
                "child stage {stage} timed out"
            );
            std::thread::sleep(Duration::from_millis(5));
        };
        let log = fs::read_to_string(&log_path).unwrap();
        assert!(status.success(), "stage {stage}: {log}");
        assert!(
            log.contains("test result: ok. 1 passed; 0 failed;"),
            "{log}"
        );
        let saved: Value =
            serde_json::from_slice(&fs::read(root.join(format!("stage-{stage}.json"))).unwrap())
                .unwrap();
        assert_eq!(saved["pid"], pid);
        assert_ne!(pid, std::process::id());
        assert_eq!(saved["stage"], stage);
        assert_eq!(saved["retired"], retired);
        assert_eq!(saved["linger"], json!(linger));
        assert_eq!(saved["connection"].is_null(), linger.is_none());
        assert_eq!(saved["joined"], true);
        assert!(Path::new(saved["directory"].as_str().unwrap()).starts_with(&root));
        assert_eq!(round(&saved["state"]), stage + 2);
        if let Some(prior) = prior {
            for field in ["directory", "channel", "chain_status", "connection"] {
                assert_eq!(saved[field], prior[field], "{field}");
            }
            for field in ["a_token", "b_token", "state"] {
                assert_ne!(saved[field], prior[field], "{field}");
            }
        }
        println!(
            "Channel process stage {stage}: pid {pid}, signed round {}",
            stage + 2
        );
        prior = Some(saved);
    }
    println!(
        "Channel recovery: 3 joined processes, 2 disk restorations, retired={retired}, linger={linger:?}"
    );
}

#[tokio::test]
#[ignore = "child stage invoked only by the bounded process recovery tests"]
async fn process_stage() {
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("parent-owned directory"));
    let stage: u64 = std::env::var(STAGE_ENV).unwrap().parse().unwrap();
    let retired: bool = std::env::var(RETIRED_ENV).unwrap().parse().unwrap();
    let linger: Option<u64> = serde_json::from_str(&std::env::var(LINGER_ENV).unwrap()).unwrap();
    assert!(stage < 3);
    let mut world = if stage == 0 {
        let mut world = World::new(false).await;
        world.update().await;
        world
    } else {
        let saved: Value = serde_json::from_slice(
            &fs::read(root.join(format!("stage-{}.json", stage - 1))).unwrap(),
        )
        .unwrap();
        assert_eq!(saved["stage"], stage - 1);
        assert_eq!(saved["retired"], retired);
        assert_eq!(saved["linger"], json!(linger));
        let mut world = restore(&root, &saved).await;
        messages::exchange(&mut world).await;
        transfer(&mut world).await;
        world
    };
    let saved = state(&mut world.a).await;
    assert_eq!(state(&mut world.b).await, saved);
    assert_eq!(round(&saved), stage + 2);
    let connection = if let Some(value) = linger {
        #[cfg(unix)]
        {
            Some(enabled_linger::checkpoint(&mut world, value, stage, &saved).await)
        }
        #[cfg(not(unix))]
        panic!("enabled linger {value} requires Unix")
    } else {
        None::<Vec<u8>>
    };
    if retired {
        world.leave().await;
    }
    let mut checkpoint = preserve(world, saved, stage, retired).await;
    checkpoint["linger"] = json!(linger);
    checkpoint["connection"] = json!(connection);
    fs::write(
        root.join(format!("stage-{stage}.json")),
        serde_json::to_vec(&checkpoint).unwrap(),
    )
    .unwrap();
}

async fn restore(root: &Path, saved: &Value) -> World {
    let path = PathBuf::from(saved["directory"].as_str().unwrap());
    assert!(path.starts_with(root) && path.join("chain/CURRENT").is_file());
    let lab = Lab(path);
    let prepared = crate::family::http::startup::prepared(
        &lab,
        crate::family::http::startup::settings(),
        false,
    )
    .0;
    let chain = prepared.configured().chain();
    assert!(chain.database().is_persistent());
    assert_eq!(
        format!("{:?}", chain.database().view().unwrap().status()),
        saved["chain_status"].as_str().unwrap()
    );
    let profile = chain.settings().profile().clone();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let handle = running.handle();
    ready(&mut handle.clone()).await;
    let channel = saved["channel"].as_str().unwrap().to_owned();
    let key = api::decode_as(ApiType::Channel, &channel)
        .unwrap()
        .try_into()
        .unwrap();
    let cache = handle.channel_cache_status(key, deadline()).await.unwrap();
    assert!(cache.state.in_ram.is_empty());
    assert_eq!(cache.state.on_disk.len(), 2);
    assert_eq!(handle.channels().unwrap().admitted, 0);
    #[cfg(unix)]
    if let Some(value) = saved["linger"].as_u64() {
        let bytes =
            enabled_linger::connection(&handle, key, saved["a_token"].as_str().unwrap(), value)
                .await;
        assert_eq!(json!(bytes), saved["connection"]);
    }
    let address = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap()[4]
        .status()
        .address;
    let mut b = connect(
        address,
        &returning(&channel, "responder", saved["b_token"].as_str().unwrap()),
    )
    .await;
    let b_token = token(&next(&mut b).await);
    assert_ne!(b_token, saved["b_token"].as_str().unwrap());
    let mut a = connect(
        address,
        &returning(&channel, "initiator", saved["a_token"].as_str().unwrap()),
    )
    .await;
    let a_token = token(&next(&mut a).await);
    assert_ne!(a_token, saved["a_token"].as_str().unwrap());
    event(&mut a, "channels.update").await;
    event(&mut b, "channels.update").await;
    assert_eq!(state(&mut a).await, saved["state"]);
    assert_eq!(state(&mut b).await, saved["state"]);
    World {
        _lab: lab,
        running,
        profile,
        address,
        a,
        b,
        a_token,
        b_token,
        channel,
    }
}

async fn preserve(world: World, state: Value, stage: u64, retired: bool) -> Value {
    let World {
        _lab: lab,
        running,
        a,
        b,
        a_token,
        b_token,
        channel,
        ..
    } = world;
    let handle = running.handle();
    let exit = running.shutdown().await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    let channels = handle.channels().unwrap();
    assert!(channels.joined && channels.socket_cleanup.joined);
    assert_eq!(
        (channels.admitted, channels.websockets, channels.jobs.active),
        (0, 0, 0)
    );
    assert_eq!(
        (
            channels.socket_cleanup.active,
            channels.socket_cleanup.retiring,
            channels.socket_cleanup.workers
        ),
        (0, 0, 0)
    );
    drop((a, b));
    let database = exit.configured().unwrap().chain().database();
    let chain_status = format!("{:?}", database.view().unwrap().status());
    let released = Arc::downgrade(database);
    drop(handle);
    drop(exit);
    assert!(released.upgrade().is_none());
    let checkpoint = json!({
        "stage":stage,"pid":std::process::id(),"retired":retired,"joined":true,
        "directory":lab.0,"channel":channel,"a_token":a_token,"b_token":b_token,
        "state":state,"chain_status":chain_status
    });
    // The parent owns this directory and removes it after all children exit.
    // Retain only its path across process exit, after joining every node owner.
    let _owned_by_parent = std::mem::ManuallyDrop::new(lab);
    checkpoint
}
