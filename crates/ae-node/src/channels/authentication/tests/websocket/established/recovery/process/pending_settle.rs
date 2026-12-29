use super::super::super::{closing_force as lifecycle, contracts, force_progress, unilateral};
use super::*;
use crate::channels::{
    cache::{Id, Token},
    update_service::inspection::Snapshot,
};
use ae_chain::repository::Status;
use ae_channels::{
    opening::{Depth, Strategy},
    options::Cached,
};

const FIRST_ENV: &str = "AE_GA_PENDING_SETTLE_FIRST";
const RETRY_HEIGHT_ENV: &str = "AE_GA_PENDING_SETTLE_RETRY_HEIGHT";

#[test]
fn mixed_aevm_fate_pending_settle_is_lost_on_process_restart_and_can_be_requested_again() {
    run(1, 3, 1, 10);
}

#[test]
fn dual_fate_pending_settle_is_lost_on_process_restart_and_can_be_requested_again() {
    run(3, 3, 2, 10);
}

#[test]
fn mixed_aevm_initiator_retries_settle_at_lock_height_after_process_restart() {
    run(1, 3, 2, 9);
}

#[test]
fn dual_aevm_responder_retries_settle_at_lock_height_after_process_restart() {
    run(1, 1, 1, 9);
}

fn run(abi: u64, responder_abi: u64, first: u64, retry_height: u64) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = Root(std::env::temp_dir().join(format!(
        "ae-ga-settle-process-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir(&root.0).unwrap();
    let path = root.0.canonicalize().unwrap();
    let test = format!(
        "{}::pending_settle_stage",
        module_path!().split_once("::").unwrap().1
    );
    let native = closing::row(abi, responder_abi, first);
    let expected = Signed::decode(&bytes(&native["steps"][3]["signed"])).unwrap();
    let mut previous: Option<J> = None;
    for stage in 0..2 {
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
                .env(RETRY_HEIGHT_ENV, retry_height.to_string())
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
                "pending settle stage {stage} timed out"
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
        assert_ne!(pid, std::process::id());
        assert_eq!(saved["stage"], stage);
        assert_eq!(saved["abi"], abi);
        assert_eq!(saved["responder_abi"], responder_abi);
        assert_eq!(saved["first"], first);
        assert_eq!(saved["retry_height"], retry_height);
        assert_eq!(saved["joined"], true);
        assert_eq!(saved["state"], native["steps"][2]["state"]["client"]);
        assert_eq!(
            transaction(&saved["volatile_settle"]).encode(),
            expected.encode()
        );
        assert!(Path::new(saved["directory"].as_str().unwrap()).starts_with(&path));
        if let Some(previous) = &previous {
            assert_ne!(saved["pid"], previous["pid"]);
            for field in [
                "directory",
                "channel",
                "initiator",
                "responder",
                "volatile_settle",
                "cached",
            ] {
                assert_eq!(saved[field], previous[field], "{field}");
            }
            for field in ["a_token", "b_token"] {
                assert_ne!(saved[field], previous[field]);
            }
            assert_eq!(saved["height"], 11);
            assert_eq!(saved["settled"], true);
            assert_eq!(saved["pending_absent_after_restart"], true);
        } else {
            assert_eq!(saved["height"], 4);
            assert_eq!(saved["settled"], false);
            assert_eq!(saved["waiting_unlock_before_restart"], true);
            for cached in saved["cached"].as_array().unwrap() {
                assert_eq!(cached["state"], native["create"]["state"]["client"]);
            }
        }
        println!("GA pending settlement stage {stage}: joined process {pid}");
        previous = Some(saved);
    }
}

fn depth() -> Depth {
    Depth {
        strategy: Strategy::TxFee,
        value: 0.into(),
    }
}

fn cache_depth(options: &ae_channels::cache::Options, role: Role) {
    let cached = Cached::from_cache(options).unwrap();
    assert_eq!(cached.role, role);
    assert_eq!(cached.minimum_depth, Some(0.into()));
    assert!(!options.contains_key("minimum_depth_strategy"));
    assert_eq!(cached.restored_depth(), Some(depth()));
}

fn cache_value(snapshot: &Snapshot) -> J {
    json!({
        "state": snapshot.cached_state,
        "options": snapshot.cached_options.iter().map(|(key, value)| (key.clone(), hex::encode(value))).collect::<std::collections::BTreeMap<_, _>>()
    })
}

fn source(world: &Established) -> Status {
    world.world.fixture.database().view().unwrap().status()
}

async fn owners(
    world: &Established,
    expected: Status,
    waiting: Option<(u64, &Signed)>,
    until: Instant,
) -> [Snapshot; 2] {
    let mut last = String::new();
    let result = timeout_at(until, async {
        loop {
            let mut snapshots = Vec::new();
            for (role, actor, account) in [(Role::Initiator, 1, world.initiator), (Role::Responder, 2, world.responder)] {
                let owner = world.owner(role);
                let channel = api::decode_as(ApiType::Channel, &world.channel).unwrap().try_into().unwrap();
                let parent = &world.world.fixture.node.handle;
                assert_eq!(parent.channel_owner_by_role(channel, role).unwrap().unwrap().id, owner.id());
                assert_eq!(parent.channel_owner_by_account(channel, account.0).unwrap().unwrap().id, owner.id());
                assert!(matches!(owner.status(), registry::Status::Running));
                let snapshot = owner.handle().updates().unwrap().inspect_pending(until).await.unwrap();
                assert_eq!(snapshot.observed, expected);
                assert_eq!(snapshot.depth, Some(depth()));
                cache_depth(&snapshot.cached_options, role);
                if snapshot.phase != crate::channels::update_session::Phase::Closing || !snapshot.drained() {
                    last = format!(
                        "actor {actor}, phase {:?}, watcher {}, chain {}, frames {}/{}, established {}, driver {}/{}, rejection {}, operations {:?}",
                        snapshot.phase, snapshot.watcher_inputs, snapshot.retained_chain,
                        snapshot.frames, snapshot.early_frames, snapshot.established_inputs,
                        snapshot.driver_events, snapshot.driver_commands, snapshot.driver_rejection,
                        snapshot.other_operations
                    );
                    break;
                }
                if let Some((waiting_actor, signed)) = waiting.filter(|(waiting_actor, _)| *waiting_actor == actor) {
                    let pending = snapshot.solo.as_ref().expect("accepted settlement waiting for unlock");
                    assert!(pending.waiting_unlock && !pending.active && pending.watched, "actor {waiting_actor}: {pending:?}");
                    assert!(!pending.push && !pending.pushed, "{pending:?}");
                    assert_eq!(pending.signed.as_deref(), Some(signed.encode().as_slice()));
                } else {
                    assert!(snapshot.solo.is_none(), "unexpected restored operation: {snapshot:?}");
                }
                snapshots.push(snapshot);
            }
            assert_eq!(source(world), expected);
            if snapshots.len() == 2 { return snapshots.try_into().unwrap(); }
            // Inspection does not drain inputs. Yield to the ordinary owner
            // driver, then require its complete queues/continuations empty.
            tokio::task::yield_now().await;
        }
    }).await;
    result.unwrap_or_else(|_| panic!("pending-settlement owner fence timed out: {last}"))
}

async fn fence(world: &Established, settle: &Signed, waiting_actor: Option<u64>) -> [Snapshot; 2] {
    let expected = source(world);
    let until = deadline();
    let waiting = waiting_actor.map(|actor| (actor, settle));
    drop(owners(world, expected, waiting, until).await);
    let client = world
        .world
        .fixture
        .node
        .handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let refreshed = timeout_at(until, client.refresh().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(refreshed.chain, expected);
    let observed = timeout_at(until, client.inspection().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observed.chain, expected);
    match timeout_at(until, client.inspect(settle.hash()).unwrap())
        .await
        .unwrap()
    {
        Err(ae_storage::pool::worker::Error::Service(ae_storage::pool::Failure::Policy(
            ae_mempool::pool::Error::NotFound,
        ))) => (),
        Err(error) => panic!("unexpected settlement absence disposition: {error:?}"),
        Ok(_) => panic!("old settlement entered the pool"),
    }
    let snapshots = owners(world, expected, waiting, until).await;
    assert_eq!(source(world), expected);
    snapshots
}

fn channel(world: &Established, height: u64, native: &J) {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let top = world.world.fixture.top();
    assert_eq!(view.require_header(top).unwrap().common().height, height);
    let trees = view.trees(top, Default::default()).unwrap();
    let key = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let actual = trees.channels.lookup(key).unwrap().unwrap();
    assert_eq!(actual.locked_until.to_u64().unwrap(), 9);
    let expected = ae_state::channels::Channel::deserialize(
        key,
        &hex::decode(native["steps"][2]["channel"]["bytes"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(actual, expected);
}

async fn persisted(
    parent: &crate::runtime::Handle,
    channel: [u8; 32],
    mut accounts: [AccountPublicKey; 2],
) {
    accounts.sort();
    timeout_at(deadline(), async {
        loop {
            let status = parent
                .channel_cache_status(channel, deadline())
                .await
                .unwrap();
            assert!(status.last_failure.is_none(), "{status:?}");
            let mut disk = status.state.on_disk;
            disk.sort();
            if status.state.in_ram.is_empty() && disk == accounts {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn inspect_disk<'a>(
    parent: &'a crate::runtime::Handle,
    saved: &'a J,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>> {
    Box::pin(async move {
        let channel = api::decode_as(ApiType::Channel, saved["channel"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let accounts = [account(&saved["initiator"]), account(&saved["responder"])];
        persisted(parent, channel, accounts).await;
        for (index, (role, token)) in [(Role::Initiator, "a_token"), (Role::Responder, "b_token")]
            .into_iter()
            .enumerate()
        {
            let (lease, fetched) = parent
                .restore_channel(
                    Id {
                        channel,
                        account: accounts[index],
                    },
                    Token::from_client(saved[token].as_str().unwrap()).unwrap(),
                    deadline(),
                )
                .await
                .unwrap();
            cache_depth(&fetched.options, role);
            assert_eq!(
                serde_json::to_value(
                    fetched
                        .state
                        .serialize_for_client(Default::default())
                        .unwrap()
                )
                .unwrap(),
                saved["cached"][index]["state"]
            );
            let raw = fetched
                .options
                .iter()
                .map(|(key, value)| (key.clone(), hex::encode(value)))
                .collect::<std::collections::BTreeMap<_, _>>();
            assert_eq!(json!(raw), saved["cached"][index]["options"]);
            drop(fetched);
            drop(lease);
            persisted(parent, channel, accounts).await;
        }
        assert_eq!(parent.channels().unwrap().admitted, 0);
    })
}

#[tokio::test]
#[ignore = "invoked in two bounded child processes by the parent cases"]
async fn pending_settle_stage() {
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("parent-owned directory"));
    let stage: u64 = std::env::var(STAGE_ENV).unwrap().parse().unwrap();
    let abi: u64 = std::env::var(ABI_ENV).unwrap().parse().unwrap();
    let responder_abi: u64 = std::env::var(RESPONDER_ABI_ENV).unwrap().parse().unwrap();
    let first: u64 = std::env::var(FIRST_ENV).unwrap().parse().unwrap();
    let retry_height: u64 = std::env::var(RETRY_HEIGHT_ENV).unwrap().parse().unwrap();
    assert!(stage < 2);
    assert!(matches!(
        (abi, responder_abi, first, retry_height),
        (1, 3, 1, 10) | (3, 3, 2, 10) | (1, 3, 2, 9) | (1, 1, 1, 9)
    ));
    let native = closing::row(abi, responder_abi, first);
    let expected = Signed::decode(&bytes(&native["steps"][3]["signed"])).unwrap();
    let actor = native["steps"][3]["owner"].as_u64().unwrap();
    assert_eq!(actor, 3 - first);
    let (world, cached, state) = if stage == 0 {
        let mut world = lifecycle::start_with_depth(&native, ("txfee", 0)).await;
        for step in &native["steps"].as_array().unwrap()[1..3] {
            unilateral::key(&world).await;
            force_progress::force(&mut world, step, force_progress::Phase::Closing).await;
        }
        contracts::state_matches(&mut world, &native["steps"][2]["state"]).await;
        channel(&world, 4, &native);
        let signed = unilateral::sign(&mut world, &native["steps"][3]).await;
        assert_eq!(signed.encode(), expected.encode());
        let snapshots = fence(&world, &signed, Some(actor)).await;
        let cached = json!(snapshots.iter().map(cache_value).collect::<Vec<_>>());
        for entry in cached.as_array().unwrap() {
            assert_eq!(entry["state"], native["create"]["state"]["client"]);
        }
        let state = world.state().await;
        assert_eq!(state, native["steps"][2]["state"]["client"]);
        (world, cached, state)
    } else {
        let saved: J =
            serde_json::from_slice(&fs::read(root.join("stage-0.json")).unwrap()).unwrap();
        assert_eq!(saved["stage"], 0);
        assert_eq!(saved["abi"], abi);
        assert_eq!(saved["responder_abi"], responder_abi);
        assert_eq!(saved["first"], first);
        assert_eq!(saved["retry_height"], retry_height);
        assert_eq!(saved["waiting_unlock_before_restart"], true);
        assert_eq!(
            transaction(&saved["volatile_settle"]).encode(),
            expected.encode()
        );
        let replay = native["steps"].as_array().unwrap()[..3]
            .iter()
            .map(|step| Signed::decode(&bytes(&step["signed"])).unwrap())
            .collect::<Vec<_>>();
        let mut world = checkpoint::restore_with_inspection(
            &root,
            &saved,
            [abi, responder_abi],
            true,
            &replay,
            inspect_disk,
        )
        .await;
        contracts::state_matches(&mut world, &native["steps"][2]["state"]).await;
        channel(&world, 4, &native);
        let snapshots = fence(&world, &expected, None).await;
        for snapshot in snapshots {
            assert_eq!(
                json!(snapshot.cached_state),
                native["steps"][2]["state"]["client"]
            );
        }
        for height in 5..=retry_height {
            unilateral::key(&world).await;
            if height >= 8 {
                channel(&world, height, &native);
                drop(fence(&world, &expected, None).await);
                contracts::state_matches(&mut world, &native["steps"][2]["state"]).await;
            }
        }
        let state = world.state().await;
        assert_eq!(state, native["steps"][2]["state"]["client"]);
        let before = unilateral::accounts(&world);
        let locked_before = lifecycle::locked_balance(&world);
        // A new WebSocket request/signing response is essential: never inject
        // the old signed transaction directly into the admission worker.
        let fresh = unilateral::sign(&mut world, &native["steps"][3]).await;
        assert_eq!(fresh.encode(), expected.encode());
        // Only the responder announced open on restart. Its fresh settle
        // enters closing after the signing reply, even while still locked.
        if actor == 2 {
            assert_eq!(
                next(&mut world.world.b).await,
                json!({
                    "jsonrpc": "2.0", "version": 1, "method": "channels.info",
                    "params": {"channel_id": world.channel, "data": {"event": "closing"}}
                })
            );
        }
        if retry_height == 9 {
            // Equality is still locked. The restored owner must watch this
            // new request without admitting the settlement until key 10.
            contracts::state_matches(&mut world, &native["steps"][2]["state"]).await;
            let snapshots = fence(&world, &fresh, Some(actor)).await;
            for snapshot in snapshots {
                assert_eq!(json!(snapshot.cached_state), state);
            }
            channel(&world, 9, &native);
            assert_eq!(unilateral::accounts(&world), before);
            assert_eq!(lifecycle::locked_balance(&world), locked_before);
            unilateral::key(&world).await;
            channel(&world, 10, &native);
        }
        lifecycle::finish_unlocked(&mut world, &native, &fresh, &before, locked_before).await;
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
        (world, saved["cached"].clone(), state)
    };
    assert_eq!(state, native["steps"][2]["state"]["client"]);
    let height = {
        let database = world.world.fixture.database();
        database
            .view()
            .unwrap()
            .require_header(world.world.fixture.top())
            .unwrap()
            .common()
            .height
    };
    assert_eq!(height, if stage == 0 { 4 } else { 11 });
    let mut saved = checkpoint::preserve(world, state, abi, stage, stage == 1).await;
    saved["responder_abi"] = json!(responder_abi);
    saved["first"] = json!(first);
    saved["retry_height"] = json!(retry_height);
    saved["height"] = json!(height);
    saved["settled"] = json!(stage == 1);
    saved["waiting_unlock_before_restart"] = json!(stage == 0);
    saved["pending_absent_after_restart"] = json!(stage == 1);
    saved["volatile_settle"] = json!(api::encode(ApiType::Transaction, &expected.encode()));
    saved["cached"] = cached;
    fs::write(
        root.join(format!("stage-{stage}.json")),
        serde_json::to_vec(&saved).unwrap(),
    )
    .unwrap();
}
