use super::super::super::{
    closing_force as lifecycle, contracts as operations, force_progress, unilateral,
};
use super::*;

const FIRST_ENV: &str = "AE_GA_CLOSING_FIRST";
const LINGER_ENV: &str = "AE_GA_CLOSING_LINGER";

pub(super) fn row(abi: u64, responder_abi: u64, first: u64) -> J {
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

// A cold responder has only replayed reports and has yet to receive a
// closing event. Preserve the original forced history and use the native
// initiator settlement captured against those exact accounts.
pub(super) fn initiator_settlement(abi: u64, responder_abi: u64, first: u64) -> J {
    let mut native = row(abi, responder_abi, first);
    if first == 1 {
        let alternatives: Vec<J> = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../ae-execution/tests/fixtures/erlang_channel_ga_initiator_settle.json"
        )))
        .unwrap();
        let mut alternative = alternatives
            .into_iter()
            .find(|r| r["initiator_abi"] == abi && r["responder_abi"] == responder_abi)
            .unwrap();
        assert_eq!(native["channel_key"], alternative["channel_key"]);
        assert_eq!(
            native["steps"][2]["state"]["hash"],
            alternative["forced_hash"]
        );
        assert_eq!(native["steps"][3]["owner"], 2);
        native["steps"][3] = alternative["settlement"].take();
    }
    assert_eq!(native["steps"][3]["owner"], 1);
    native
}

pub(super) async fn reject_cold_settlement(world: &mut Established) {
    for (id, method) in [(7, "channels.settle"), (8, "channels.slash")] {
        let query = json!({"jsonrpc": "2.0", "method": method, "id": id, "params": {}});
        send(&mut world.world.b, query.clone()).await;
        assert_eq!(
            next(&mut world.world.b).await,
            json!({
                "jsonrpc": "2.0", "version": 1, "channel_id": world.channel, "id": id,
                "error": {"code": -32603, "message": "Internal error", "request": query}
            })
        );
        let snapshot = world
            .owner(Role::Responder)
            .handle()
            .updates()
            .unwrap()
            .inspect_pending(deadline())
            .await
            .unwrap();
        assert_eq!(snapshot.phase, crate::channels::update_session::Phase::Open);
        assert!(snapshot.solo.is_none());
    }
}

fn run(abi: u64, responder_abi: u64, first: u64) {
    run_with_linger(abi, responder_abi, first, None);
}

pub(super) fn run_with_linger(abi: u64, responder_abi: u64, first: u64, linger: Option<u64>) {
    assert!(linger.is_none_or(|value| value <= 1));
    let child_linger = linger.map_or_else(|| "none".to_owned(), |value| value.to_string());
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
                .env(LINGER_ENV, &child_linger)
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
        let waiting = stage == 2 || (stage == 1 && first == 1);
        assert_eq!(
            log.matches("GA closing resumed with pending settlement after parked client loss:")
                .count(),
            usize::from(waiting)
        );
        assert_eq!(
            log.matches("GA closing pending-settle client replaced:")
                .count(),
            2 * usize::from(waiting)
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
        assert_eq!(saved["linger"], json!(linger));
        if linger.is_some() {
            assert_eq!(
                saved["expected_cached_state"],
                expected_cached_state(&native, stage)
            );
            assert_eq!(saved["delayed_peer"], stage == 1);
            assert!(saved["connections"]["port"].as_u64().unwrap() > 0);
            assert_eq!(saved["connections"]["raw"].as_array().unwrap().len(), 2);
            assert_eq!(saved["socket_cleanup_joined"], true);
            assert_eq!(saved["socket_cleanup_closed"], true);
            assert_eq!(saved["socket_cleanup_failed"], false);
        }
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
                "connections",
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
        "GA closing recovery: 3 joined processes, 2 disk restorations, {} pending-settle client replacements, ABI {abi}/{responder_abi}, first {first}",
        if first == 1 { 4 } else { 2 }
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
        let trailing = closed(old).await;
        assert!(trailing.is_empty(), "{trailing:?}");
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

// A restored closing owner must keep the signed transaction and unlock
// watch even when the old frontend is already gone before resume.
async fn resume_waiting_settlement(world: &mut Established, actor: u64, settle: &Signed) {
    let role = match actor {
        1 => Role::Initiator,
        2 => Role::Responder,
        _ => panic!("invalid settlement owner"),
    };
    let mut owner = world.owner(role);
    let updates = owner.handle().updates().unwrap();
    let stable = world.state().await;
    let until = deadline();
    updates.handoff(until).unwrap().wait(until).await.unwrap();
    while matches!(owner.status(), registry::Status::Running) {
        owner.changed(until).await.unwrap();
    }
    assert!(matches!(owner.status(), registry::Status::Handoff));

    timeout_at(until, unilateral::socket(world, actor).close(None))
        .await
        .unwrap()
        .unwrap();
    let parent = &world.world.fixture.node.handle;
    // The handler drops the receiver before removing its WebSocket registration.
    timeout_at(until, async {
        while parent.channels().unwrap().websockets != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    owner.resume(parent, Default::default()).unwrap();
    while matches!(owner.status(), registry::Status::Handoff) {
        owner.changed(until).await.unwrap();
    }
    assert!(matches!(owner.status(), registry::Status::Running));
    let resumed = owner.handle().updates().unwrap();
    let snapshot = resumed.inspect_pending(until).await.unwrap();
    assert_eq!(
        snapshot.phase,
        crate::channels::update_session::Phase::Closing
    );
    assert!(!resumed.status().connected && resumed.status().peer_connected);
    let pending = snapshot.solo.expect("settlement waiting for unlock");
    assert!(pending.waiting_unlock && pending.watched && !pending.active);
    assert!(!pending.push && !pending.pushed);
    assert_eq!(pending.signed.as_deref(), Some(settle.encode().as_slice()));
    assert!(!unilateral::pooled(world, settle).await);

    let mut replacement = returning(world, role == Role::Responder).await;
    let expected = if role == Role::Responder {
        &world.world.b_token
    } else {
        &world.world.a_token
    };
    assert_eq!(&token(&next(&mut replacement).await), expected);
    assert_eq!(
        request(&mut replacement, "channels.get.offchain_state", json!({})).await["result"],
        stable
    );
    *unilateral::socket(world, actor) = replacement;
    assert_eq!(world.owner(role).id(), owner.id());
    assert!(resumed.status().connected);
    println!("GA closing resumed with pending settlement after parked client loss: {role:?}");
}

fn expected_cached_state(native: &J, stage: u64) -> J {
    // Consumed force progress advances the live state without another cache
    // publication. Reestablishment replays it and publishes that recovered
    // state before the next force progress; the final stage removes the cache.
    match stage {
        0 => native["create"]["state"]["client"].clone(),
        1 => native["steps"][1]["state"]["client"].clone(),
        2 => J::Null,
        _ => panic!("unexpected closing checkpoint stage: {stage}"),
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
    let linger = match std::env::var(LINGER_ENV).unwrap().as_str() {
        "none" => None,
        "0" => Some(0),
        "1" => Some(1),
        value => panic!("unexpected parent-selected linger: {value}"),
    };
    assert!(
        stage < 3
            && [1, 3].contains(&abi)
            && [1, 3].contains(&responder_abi)
            && [1, 2].contains(&first)
    );
    let native = if stage == 2 {
        initiator_settlement(abi, responder_abi, first)
    } else {
        row(abi, responder_abi, first)
    };
    let mut connections = J::Null;
    let mut world = if stage == 0 {
        // Cached options retain the factor, but omit the depth strategy. Use
        // native txfee factor zero: one confirmation before and after restart.
        if let Some(value) = linger {
            let mut world = lifecycle::prepare_with_depth(&native, ("txfee", 0)).await;
            connections = enabled_linger::install(&mut world, value).await;
            operations::state_matches(&mut world, &native["create"]["state"]).await;
            lifecycle::close_prepared(&mut world, &native).await;
            world
        } else {
            lifecycle::start_with_depth(&native, ("txfee", 0)).await
        }
    } else {
        let saved: J = serde_json::from_slice(
            &fs::read(root.join(format!("stage-{}.json", stage - 1))).unwrap(),
        )
        .unwrap();
        assert_eq!(saved["stage"], stage - 1);
        assert_eq!(saved["first"], first);
        assert_eq!(saved["linger"], json!(linger));
        connections = saved["connections"].clone();
        let steps = native["steps"].as_array().unwrap();
        let replay = if stage == 1 {
            &steps[..2]
        } else {
            &steps[2..3]
        }
        .iter()
        .map(|step| Signed::decode(&bytes(&step["signed"])).unwrap())
        .collect::<Vec<_>>();
        checkpoint::restore_with_history_checked(
            &root,
            &saved,
            abi,
            responder_abi,
            true,
            &replay,
            linger.map(|value| (value, stage == 1)),
        )
        .await
    };
    if linger.is_some() {
        enabled_linger::ready(&mut world).await;
    }
    if stage > 0 {
        use crate::channels::update_session::Phase;
        for (role, phase) in [
            (Role::Initiator, Phase::Closing),
            (Role::Responder, Phase::Open),
        ] {
            let owner = world.owner(role);
            let updates = owner.handle().updates().unwrap();
            assert_eq!(updates.status().phase, phase);
            let snapshot = updates.inspect_pending(deadline()).await.unwrap();
            assert_eq!(snapshot.phase, phase);
            assert!(snapshot.solo.is_none());
        }
        reject_cold_settlement(&mut world).await;
        operations::state_matches(&mut world, &native["steps"][stage as usize]["state"]).await;
        if stage == 2 && first == 1 {
            let prior = row(abi, responder_abi, first);
            let forgotten = Signed::decode(&bytes(&prior["steps"][3]["signed"])).unwrap();
            assert!(!unilateral::pooled(&world, &forgotten).await);
        }
    }
    let state = if stage < 2 {
        unilateral::key(&world).await;
        let phase = if stage == 0 {
            force_progress::Phase::Closing
        } else {
            force_progress::Phase::RestoredClosing
        };
        force_progress::force(&mut world, &native["steps"][stage as usize + 1], phase).await;
        if stage == 1 {
            // The new forced round, unlike the replayed history, moves the
            // responder into closing. Test its live wait before retiring it.
            for role in [Role::Initiator, Role::Responder] {
                assert_eq!(
                    world.owner(role).handle().updates().unwrap().status().phase,
                    crate::channels::update_session::Phase::Closing
                );
            }
            if first == 1 {
                assert_eq!(native["steps"][3]["owner"], 2);
                let settle = unilateral::sign(&mut world, &native["steps"][3]).await;
                operations::state_matches(&mut world, &native["steps"][2]["state"]).await;
                replace_clients(&mut world, &settle).await;
                Box::pin(resume_waiting_settlement(&mut world, 2, &settle)).await;
            }
        }
        world.state().await
    } else {
        let state = world.state().await;
        let settle = unilateral::sign(&mut world, &native["steps"][3]).await;
        operations::state_matches(&mut world, &native["steps"][2]["state"]).await;
        replace_clients(&mut world, &settle).await;
        let actor = native["steps"][3]["owner"].as_u64().unwrap();
        Box::pin(resume_waiting_settlement(&mut world, actor, &settle)).await;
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
    // Retain only socket cleanup observation. A full runtime Handle would keep
    // the importer/database owner alive across preserve's release assertion.
    let handle = linger.map(|_| {
        world
            .world
            .fixture
            .node
            .handle
            .information
            .channel_services
            .socket_cleanup()
    });
    let mut saved = checkpoint::preserve(world, state, abi, stage, stage == 2).await;
    if let Some(handle) = handle {
        let cleanup = handle.status();
        assert!(
            cleanup.joined && cleanup.closed && !cleanup.failed,
            "{cleanup:?}"
        );
        assert_eq!(
            (cleanup.active, cleanup.retiring, cleanup.workers),
            (0, 0, 0)
        );
        saved["socket_cleanup_joined"] = json!(cleanup.joined);
        saved["socket_cleanup_closed"] = json!(cleanup.closed);
        saved["socket_cleanup_failed"] = json!(cleanup.failed);
    }
    saved["responder_abi"] = json!(responder_abi);
    saved["first"] = json!(first);
    saved["height"] = json!(height);
    saved["lock"] = json!(lock);
    saved["settled"] = json!(stage == 2);
    saved["linger"] = json!(linger);
    if linger.is_some() {
        saved["expected_cached_state"] = expected_cached_state(&native, stage);
    }
    saved["connections"] = connections;
    saved["delayed_peer"] = json!(linger.is_some() && stage == 1);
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
