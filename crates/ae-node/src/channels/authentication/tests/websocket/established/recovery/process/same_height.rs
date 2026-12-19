use super::super::super::{
    contracts as operations,
    force_progress::{
        self,
        same_height::{reconnect, signed_pair},
    },
};
use super::*;

const FIRST_ENV: &str = "AE_GA_OFFLINE_FIRST";

fn row(abi: u64, responder_abi: u64, first: u64) -> J {
    let native = force_progress::open_cases();
    let mut cases = native["cases"].as_array().unwrap().iter().filter(|r| {
        r["initiator_abi"] == abi
            && r["responder_abi"] == responder_abi
            && r["first_owner"] == first
    });
    let selected = cases.next().unwrap();
    assert!(cases.next().is_none());
    selected.clone()
}

fn run(abi: u64, responder_abi: u64, first: u64) {
    let directory = std::env::temp_dir().join(format!(
        "ae-ga-offline-{}-{abi}-{responder_abi}-{first}",
        std::process::id()
    ));
    fs::create_dir(&directory).unwrap();
    let root = Root(directory);
    let path = root.0.canonicalize().unwrap();
    let test = format!(
        "{}::offline_stage",
        module_path!().split_once("::").unwrap().1
    );
    let native = row(abi, responder_abi, first);
    let mut pids = std::collections::BTreeSet::new();
    let mut previous: Option<J> = None;
    for stage in 0..4_u64 {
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
        assert_ne!(pid, std::process::id());
        assert!(pids.insert(pid));
        let limit = std::time::Instant::now() + Duration::from_secs(45);
        let status = loop {
            assert!(fs::metadata(&log_path).unwrap().len() <= 1024 * 1024);
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                std::time::Instant::now() < limit,
                "offline stage {stage} timed out"
            );
            std::thread::sleep(Duration::from_millis(5));
        };
        assert!(fs::metadata(&log_path).unwrap().len() <= 1024 * 1024);
        let log = fs::read_to_string(&log_path).unwrap();
        assert!(status.success(), "stage {stage}: {log}");
        assert!(
            log.contains("test result: ok. 1 passed; 0 failed;"),
            "{log}"
        );
        let saved: J =
            serde_json::from_slice(&fs::read(path.join(format!("stage-{stage}.json"))).unwrap())
                .unwrap();
        assert_eq!(saved["pid"], pid);
        assert_eq!(saved["stage"], stage);
        assert_eq!(saved["abi"], abi);
        assert_eq!(saved["responder_abi"], responder_abi);
        assert_eq!(saved["first"], first);
        assert_eq!(saved["joined"], true);
        assert_eq!(saved["retired"], stage == 0 || stage == 2);
        assert!(Path::new(saved["directory"].as_str().unwrap()).starts_with(&path));
        let expected = match stage {
            0 => &native["create"]["state"],
            1 => &native["steps"][1]["state"],
            _ => &native["continuation"]["state"],
        };
        assert_eq!(saved["state"], expected["client"]);
        if let Some(previous) = &previous {
            for field in [
                "directory",
                "channel",
                "chain_status",
                "record",
                "blocks",
                "pending",
                "fixture",
                "initiator",
                "responder",
                "clock",
            ] {
                assert_eq!(saved[field], previous[field], "{field}");
            }
            for field in ["a_token", "b_token"] {
                assert_ne!(saved[field], previous[field], "{field}");
            }
        }
        println!(
            "GA offline stage {stage} joined pid {pid}, ABI {abi}/{responder_abi}, first owner {first}, blocks {}",
            saved["blocks"]
        );
        previous = Some(saved);
    }
}

fn locations(world: &Established, pair: &[Signed; 2]) -> J {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let blocks = pair.each_ref().map(|signed| {
        let block = view.location(signed.hash()).unwrap().unwrap();
        assert_eq!(view.transaction(signed.hash()).unwrap().unwrap(), *signed);
        block
    });
    assert_eq!(blocks[1], world.world.fixture.top());
    let tops =
        blocks.map(|block| ae_chain::channel::report::replay::metadata(&view, block).unwrap());
    assert_eq!(tops[1].previous, blocks[0]);
    assert_eq!(tops[1].height, tops[0].height);
    json!(blocks.map(|block| hex::encode(block.0)))
}

async fn check_owners(world: &Established, state: &J, last: &Signed) {
    let mut marker = vec![1];
    marker.extend_from_slice(&last.hash().0);
    let tip = world.world.fixture.database().view().unwrap().status();
    let until = deadline();
    for role in [Role::Initiator, Role::Responder] {
        let owner = world.owner(role);
        let updates = owner.handle().updates().unwrap();
        timeout_at(until, async {
            loop {
                let snapshot = updates.inspect_pending(until).await.unwrap();
                if snapshot.drained() {
                    assert!(snapshot.solo.is_none());
                    assert_eq!(snapshot.phase, crate::channels::update_session::Phase::Open);
                    assert_eq!(snapshot.observed, tip);
                    assert_eq!(
                        snapshot.cached_options.get("last_channel_change"),
                        Some(&marker)
                    );
                    assert_eq!(json!(snapshot.cached_state), state["client"]);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
#[ignore = "child stage invoked only by the bounded offline recovery tests"]
async fn offline_stage() {
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("parent-owned directory"));
    let stage: u64 = std::env::var(STAGE_ENV).unwrap().parse().unwrap();
    let abi: u64 = std::env::var(ABI_ENV).unwrap().parse().unwrap();
    let responder_abi: u64 = std::env::var(RESPONDER_ABI_ENV).unwrap().parse().unwrap();
    let first: u64 = std::env::var(FIRST_ENV).unwrap().parse().unwrap();
    assert!(stage < 4);
    let row = row(abi, responder_abi, first);
    let pair = signed_pair(&row);
    let (world, state) = if stage == 0 {
        let mut world = Box::pin(Established::with_row(
            Established::row_for_pair(abi, responder_abi, true),
            Duration::from_secs(10),
            false,
        ))
        .await;
        operations::state_matches(&mut world, &row["initial"]).await;
        Box::pin(operations::update(&mut world, &row["create"])).await;
        let cached = world.state().await;
        leave(&mut world).await;
        reconnect::offline_pair(&world, &row, &pair).await;
        (world, cached)
    } else {
        let saved: J = serde_json::from_slice(
            &fs::read(root.join(format!("stage-{}.json", stage - 1))).unwrap(),
        )
        .unwrap();
        assert_eq!(saved["stage"], stage - 1);
        assert_eq!(saved["abi"], abi);
        assert_eq!(saved["responder_abi"], responder_abi);
        assert_eq!(saved["first"], first);
        let forced = &row["steps"][1]["state"];
        let continued = &row["continuation"]["state"];
        let expected = if stage == 3 { continued } else { forced };
        let replay: &[Signed] = if stage == 1 { &pair } else { &[] };
        let mut world = Box::pin(checkpoint::restore_forced(
            &root,
            &saved,
            [abi, responder_abi],
            replay,
            &expected["client"],
        ))
        .await;
        assert_eq!(locations(&world, &pair), saved["blocks"]);
        check_owners(&world, expected, &pair[1]).await;
        reconnect::state_and_receipts(&mut world, &row, expected).await;
        // Shut the first reader down live before any cooperative update.
        // The next reader must already have round 4 and its replay marker.
        if stage == 2 {
            Box::pin(force_progress::cooperate(&mut world, &row["continuation"])).await;
            check_owners(&world, continued, &pair[1]).await;
        }
        let state = world.state().await;
        if stage == 2 {
            leave(&mut world).await;
        }
        (world, state)
    };
    let blocks = locations(&world, &pair);
    let mut saved = checkpoint::preserve(world, state, abi, stage, stage == 0 || stage == 2).await;
    saved["responder_abi"] = json!(responder_abi);
    saved["first"] = json!(first);
    saved["blocks"] = blocks;
    fs::write(
        root.join(format!("stage-{stage}.json")),
        serde_json::to_vec(&saved).unwrap(),
    )
    .unwrap();
}

#[test]
fn aevm_aevm_first_initiator_replays_offline_pair_once_across_three_restarts() {
    run(1, 1, 1);
}

#[test]
fn aevm_aevm_first_responder_replays_offline_pair_once_across_three_restarts() {
    run(1, 1, 2);
}

#[test]
fn aevm_fate_first_initiator_replays_offline_pair_once_across_three_restarts() {
    run(1, 3, 1);
}

#[test]
fn aevm_fate_first_responder_replays_offline_pair_once_across_three_restarts() {
    run(1, 3, 2);
}

#[test]
fn fate_aevm_first_initiator_replays_offline_pair_once_across_three_restarts() {
    run(3, 1, 1);
}

#[test]
fn fate_aevm_first_responder_replays_offline_pair_once_across_three_restarts() {
    run(3, 1, 2);
}

#[test]
fn fate_fate_first_initiator_replays_offline_pair_once_across_three_restarts() {
    run(3, 3, 1);
}

#[test]
fn fate_fate_first_responder_replays_offline_pair_once_across_three_restarts() {
    run(3, 3, 2);
}
