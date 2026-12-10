use super::super::super::{
    closing_force as lifecycle, contracts as operations, force_progress, unilateral,
};
use super::*;

const FIRST_ENV: &str = "AE_GA_CLOSING_FIRST";

fn row(abi: u64, responder_abi: u64, first: u64) -> J {
    let native: J = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_ga_closing_force.json"
    )))
    .unwrap();
    native["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["initiator_abi"] == abi
                && r["responder_abi"] == responder_abi
                && r["first_owner"] == first
        })
        .unwrap()
        .clone()
}

fn run(abi: u64, responder_abi: u64, first: u64) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = Root(std::env::temp_dir().join(format!(
        "ae-ga-closing-process-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir(&root.0).unwrap();
    let path = root.0.canonicalize().unwrap();
    let test = format!(
        "{}::closing_stage",
        module_path!().split_once("::").unwrap().1
    );
    let native = row(abi, responder_abi, first);
    let mut previous: Option<J> = None;
    for stage in 0..3 {
        let log_path = path.join(format!("stage-{stage}.log"));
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
                .env(ROOT_ENV, &path)
                .env(STAGE_ENV, stage.to_string())
                .env(ABI_ENV, abi.to_string())
                .env(RESPONDER_ABI_ENV, responder_abi.to_string())
                .env(FIRST_ENV, first.to_string())
                .env("TMPDIR", &path)
                .env("TMP", &path)
                .env("TEMP", &path)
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
                "closing child stage {stage} timed out"
            );
            std::thread::sleep(Duration::from_millis(5));
        };
        let log = fs::read_to_string(&log_path).unwrap();
        assert!(status.success(), "closing stage {stage}: {log}");
        assert!(
            log.contains("test result: ok. 1 passed; 0 failed;"),
            "{log}"
        );
        print!("{log}");
        let saved: J =
            serde_json::from_slice(&fs::read(path.join(format!("stage-{stage}.json"))).unwrap())
                .unwrap();
        assert_eq!(saved["pid"], pid);
        assert_ne!(pid, std::process::id());
        assert_eq!(saved["stage"], stage);
        assert_eq!(saved["abi"], abi);
        assert_eq!(saved["responder_abi"], responder_abi);
        assert_eq!(saved["first"], first);
        assert_eq!(saved["joined"], true);
        assert_eq!(saved["settled"], stage == 2);
        assert_eq!(saved["height"], [3, 4, 11][stage as usize]);
        assert!(Path::new(saved["directory"].as_str().unwrap()).starts_with(&path));
        let index = if stage == 0 { 1 } else { 2 };
        assert_eq!(saved["state"], native["steps"][index]["state"]["client"]);
        let signed = transaction(&saved["state"]["signed_tx"]);
        assert_eq!(signed.encode(), bytes(&native["steps"][index]["signed"]));
        assert_eq!(signed.transaction().layers().len(), 1);
        assert_eq!(
            saved["lock"],
            if stage == 2 {
                J::Null
            } else {
                json!(8 + stage)
            }
        );
        if let Some(previous) = previous {
            assert_ne!(saved["pid"], previous["pid"]);
            for field in [
                "directory",
                "channel",
                "fixture",
                "pending",
                "initiator",
                "responder",
            ] {
                assert_eq!(saved[field], previous[field], "{field}");
            }
            for field in ["a_token", "b_token", "chain_status", "clock"] {
                assert_ne!(saved[field], previous[field], "{field}");
            }
        }
        println!(
            "GA closing process stage {stage}: pid {pid}, height {}, settled {}",
            saved["height"], saved["settled"]
        );
        previous = Some(saved);
    }
    println!(
        "GA closing recovery: 3 joined processes, 2 disk restorations, 2 pending-settle client replacements, ABI {abi}/{responder_abi}, first {first}"
    );
}

async fn replace_clients(world: &mut Established, settle: &Signed) {
    let stable = world.state().await;
    for responder in [false, true] {
        let owner = if responder {
            world.owner(Role::Responder)
        } else {
            world.world.owner.clone()
        };
        let expected_token = if responder {
            world.world.b_token.clone()
        } else {
            world.world.a_token.clone()
        };
        let mut replacement = returning(world, responder).await;
        assert_eq!(token(&next(&mut replacement).await), expected_token);
        let old = if responder {
            &mut world.world.b
        } else {
            &mut world.world.a
        };
        closed(old).await;
        *old = replacement;
        let current = if responder {
            world.owner(Role::Responder)
        } else {
            world.world.owner.clone()
        };
        assert_eq!(current.id(), owner.id());
        assert!(matches!(current.status(), registry::Status::Running));
        assert!(current.handle().updates().unwrap().status().connected);
        assert_eq!(
            request(
                unilateral::socket(world, if responder { 2 } else { 1 }),
                "channels.get.offchain_state",
                json!({})
            )
            .await["result"],
            stable
        );
        assert!(!unilateral::pooled(world, settle).await);
        println!("GA closing pending-settle client replaced: responder={responder}");
    }
}

#[tokio::test]
#[ignore = "child stage invoked only by bounded GA closing recovery tests"]
async fn closing_stage() {
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("parent-owned directory"));
    let stage: u64 = std::env::var(STAGE_ENV).unwrap().parse().unwrap();
    let abi: u64 = std::env::var(ABI_ENV).unwrap().parse().unwrap();
    let responder_abi: u64 = std::env::var(RESPONDER_ABI_ENV).unwrap().parse().unwrap();
    let first: u64 = std::env::var(FIRST_ENV).unwrap().parse().unwrap();
    assert!(
        stage < 3
            && [1, 3].contains(&abi)
            && [1, 3].contains(&responder_abi)
            && [1, 2].contains(&first)
    );
    let native = row(abi, responder_abi, first);
    let mut world = if stage == 0 {
        // Cached options retain the factor, but omit the depth strategy. Use
        // native txfee factor zero: one confirmation before and after restart.
        lifecycle::start_with_depth(&native, ("txfee", 0)).await
    } else {
        let saved: J = serde_json::from_slice(
            &fs::read(root.join(format!("stage-{}.json", stage - 1))).unwrap(),
        )
        .unwrap();
        assert_eq!(saved["stage"], stage - 1);
        assert_eq!(saved["first"], first);
        let steps = native["steps"].as_array().unwrap();
        let replay = if stage == 1 {
            &steps[..2]
        } else {
            &steps[2..3]
        }
        .iter()
        .map(|step| Signed::decode(&bytes(&step["signed"])).unwrap())
        .collect::<Vec<_>>();
        checkpoint::restore_with_history(&root, &saved, abi, responder_abi, true, &replay).await
    };
    if stage > 0 {
        operations::state_matches(&mut world, &native["steps"][stage as usize]["state"]).await;
        for owner in [world.world.owner.clone(), world.owner(Role::Responder)] {
            assert_eq!(
                owner.handle().updates().unwrap().status().phase,
                crate::channels::update_session::Phase::Closing
            );
        }
        println!("GA closing recovery lifecycle: both participants closing, stage {stage}");
    }
    let state = if stage < 2 {
        unilateral::key(&world).await;
        force_progress::force(&mut world, &native["steps"][stage as usize + 1], true).await;
        world.state().await
    } else {
        let state = world.state().await;
        let settle = unilateral::sign(&mut world, &native["steps"][3]).await;
        replace_clients(&mut world, &settle).await;
        lifecycle::finish(&mut world, &native, &settle).await;
        timeout_at(deadline(), async {
            loop {
                let status = world.world.fixture.node.handle.channels().unwrap();
                if status.admitted == 0 && status.websockets == 0 && status.jobs.active == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        state
    };
    let (height, lock) = {
        let database = world.world.fixture.database();
        let view = database.view().unwrap();
        let top = world.world.fixture.top();
        let trees = view.trees(top, Default::default()).unwrap();
        let channel_key = api::decode_as(ApiType::Channel, &world.channel)
            .unwrap()
            .try_into()
            .unwrap();
        let channel = trees.channels.lookup(channel_key).unwrap();
        (
            view.require_header(top).unwrap().common().height,
            channel.map(|c| c.locked_until.to_u64().unwrap()),
        )
    };
    let mut saved = checkpoint::preserve(world, state, abi, stage, stage == 2).await;
    saved["responder_abi"] = json!(responder_abi);
    saved["first"] = json!(first);
    saved["height"] = json!(height);
    saved["lock"] = json!(lock);
    saved["settled"] = json!(stage == 2);
    fs::write(
        root.join(format!("stage-{stage}.json")),
        serde_json::to_vec(&saved).unwrap(),
    )
    .unwrap();
}

#[test]
fn dual_aevm_first_initiator_restores_forced_closing_state_and_pending_settle_clients() {
    run(1, 1, 1);
}
#[test]
fn dual_aevm_first_responder_restores_forced_closing_state_and_pending_settle_clients() {
    run(1, 1, 2);
}
#[test]
fn dual_fate_first_initiator_restores_forced_closing_state_and_pending_settle_clients() {
    run(3, 3, 1);
}
#[test]
fn dual_fate_first_responder_restores_forced_closing_state_and_pending_settle_clients() {
    run(3, 3, 2);
}
#[test]
fn mixed_aevm_fate_first_initiator_restores_forced_closing_state_and_pending_settle_clients() {
    run(1, 3, 1);
}
#[test]
fn mixed_aevm_fate_first_responder_restores_forced_closing_state_and_pending_settle_clients() {
    run(1, 3, 2);
}
#[test]
fn mixed_fate_aevm_first_initiator_restores_forced_closing_state_and_pending_settle_clients() {
    run(3, 1, 1);
}
#[test]
fn mixed_fate_aevm_first_responder_restores_forced_closing_state_and_pending_settle_clients() {
    run(3, 1, 2);
}
