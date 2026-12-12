//! Requires the isolated original ledger/peer coordinator; no public peers.
#[path = "common/execution_profile.rs"]
mod profile;
use ae_chain::repository::Roots;
use ae_codec::api::{self, ApiType};
use ae_mempool::pool::{Event, Location};
use ae_node::{
    bootstrap::configured,
    configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
    },
    pow as root, runtime as node,
};
use ae_p2p::{
    message::{Kind, Message},
    noise,
};
use ae_state::Trees;
use ae_sync::{
    chain::pow::generator,
    keys,
    runtime::{connection, workers},
};
use ae_trie::{NodeReader, Trie, Value as Leaf};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use futures_util::FutureExt;
use serde_json::{Value as J, json};
use std::{
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

fn bytes(v: &J) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn hash(v: &J) -> Hash256 {
    Hash256(bytes(v).try_into().unwrap())
}
fn number(v: &J) -> Unsigned {
    Unsigned::from_decimal(v.to_string().trim_matches('"')).unwrap()
}
async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(20), f)
        .await
        .expect("bounded peer recovery")
}
fn signal(control: &Path, name: &str, value: &J) {
    let target = control.join(name);
    let temporary = control.join(format!("{name}.tmp"));
    assert!(!target.exists() && !temporary.exists());
    std::fs::write(&temporary, serde_json::to_vec(value).unwrap()).unwrap();
    std::fs::rename(temporary, target).unwrap();
}
async fn observation(control: &Path, name: &str) -> J {
    within(async {
        loop {
            match std::fs::read(control.join(name)) {
                Ok(raw) => {
                    assert!(raw.len() <= 1024 * 1024);
                    return serde_json::from_slice(&raw).unwrap();
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => panic!("{name}: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}
struct Lab(PathBuf);
impl Lab {
    fn new(data: &J) -> Self {
        let path =
            std::env::temp_dir().join(format!("ae-native-peer-recovery-{}", std::process::id()));
        assert!(!path.exists());
        std::fs::create_dir_all(path.join("data/aecore/.genesis")).unwrap();
        let allocations = json!({api::encode(ApiType::AccountPubkey,&hash(&data["signer"]).0):1_000_000_000_000_000_000u64});
        std::fs::write(
            path.join("data/aecore/.genesis/accounts_test.json"),
            serde_json::to_vec(&allocations).unwrap(),
        )
        .unwrap();
        Self(path)
    }
}
impl Drop for Lab {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
struct Clock;
impl generator::Clock for Clock {
    fn unix_millis(&self) -> i128 {
        1_000_000
    }
}
fn prepared(lab: &Lab) -> (node::Prepared, node::Settings) {
    let configuration=Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_peer_recovery"},
        "system":{"offline_mode":false}, "include_default_peers":false,
        "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false},
        "mining":{"autostart":false,"min_miner_gas_price":1},
        "keys":{"dir":"keys","peer_password":"isolated peer test"},
        "chain":{"persist":true,"hard_forks":{"1":0},"consensus":{"0":{"type":"on_demand"}}}
    })).unwrap();
    let mut context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    context
        .set("aecore".into(), "sync_max_tcp_probes".into(), json!(0))
        .unwrap();
    let resolved = configuration.resolve(&context).unwrap();
    let initial = Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let loaded = configured::Prepared::load(
        &resolved,
        None,
        &lab.0,
        &initial,
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    assert!(loaded.custom_forks().is_empty() && loaded.preset_forks().is_empty());
    let ready = node::Prepared::new(
        loaded.open("chain", Default::default()).unwrap(),
        Default::default(),
    )
    .unwrap();
    let mut config = root::Config::with_production(root::Commands::new(AccountPublicKey([42; 32])));
    config.workers = workers::Config {
        keys: Some(keys::Config::new(
            lab.0.join("keys"),
            b"isolated peer test".to_vec(),
        )),
        admission: ae_storage::pool::worker::Settings {
            origins_interval: None,
            ..Default::default()
        },
        poll: Duration::from_millis(5),
        ..Default::default()
    };
    let mut connections = connection::Config::default();
    connections.network.listen = Some(std::net::SocketAddrV4::new(
        std::net::Ipv4Addr::LOCALHOST,
        0,
    ));
    connections.network.startup.include_default_peers = false;
    connections.network.registry.policy.maximum_outbound = 0.into();
    connections.network.registry.policy.maximum_probes = 0.into();
    connections.health_interval = Duration::from_millis(5);
    config.connections = connections;
    config.poll = Duration::from_millis(2);
    let mut settings = node::Settings::OnDemand(Box::new(node::OnDemand {
        config,
        clock: Arc::new(Clock),
    }));
    ready.configure_core(&resolved, &mut settings).unwrap();
    (ready, settings)
}
fn entries<S: NodeReader>(tree: &Trie<S>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows: Vec<_> = tree
        .iter()
        .map(|r| {
            let (key, value) = r.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<u8> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Leaf::Bytes(value) = value else {
                panic!("raw leaf")
            };
            (key, value)
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}
fn state<S: NodeReader>(trees: &Trees<S, S>, expected: &J) {
    let roots = Roots::of(trees);
    assert_eq!(roots.state.hash(), hash(&expected["root"]));
    assert_eq!(
        json!(
            roots
                .array()
                .map(|h| h.map_or_else(String::new, |h| hex::encode(h.0)))
        ),
        expected["roots"]
    );
    for (name, tree) in [
        ("accounts", trees.accounts.tree()),
        ("calls", trees.calls.tree()),
        ("channels", trees.channels.tree()),
        ("contracts", trees.contracts.tree()),
        ("names", trees.names.tree()),
        ("oracles", trees.oracles.tree()),
        ("name_expiry", trees.names.cache()),
        ("oracle_expiry", trees.oracles.cache()),
    ] {
        let pairs: Vec<_> = expected["collections"][name]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| (bytes(&r["key"]), bytes(&r["value"])))
            .collect();
        assert_eq!(entries(tree), pairs, "{name}");
    }
}
fn record(db: &ae_storage::Database, row: &J, canonical: Option<bool>) {
    let view = db.view().unwrap();
    let id = hash(&row["hash"]);
    let actual = view.require_block(id).unwrap();
    assert_eq!(actual.encode().unwrap(), bytes(&row["block"]));
    assert_eq!(actual.header().encode().unwrap(), bytes(&row["header"]));
    let stored = view.require_record(id).unwrap();
    assert_eq!(stored.fees, number(&row["fees"]));
    assert_eq!(stored.difficulty, number(&row["cumulative_work"]));
    assert_eq!(stored.fork, hash(&row["fork"]));
    assert_eq!(stored.fraud, row["fraud"].as_bool().unwrap());
    state(
        &view.trees(id, Default::default()).unwrap(),
        &row["snapshot"],
    );
    if let Some(expected) = canonical {
        assert_eq!(view.is_canonical(id).unwrap(), expected);
    }
}
fn stage(db: &ae_storage::Database, data: &J, step: &J) {
    let view = db.view().unwrap();
    let tip = hash(&step["top"]["hash"]);
    assert_eq!(view.status().tip, Some(tip));
    view.verify_tip().unwrap();
    let trees = view.trees(tip, Default::default()).unwrap();
    state(&trees, &step["state"]);
    assert_eq!(
        view.require_record(tip).unwrap().fees,
        number(&step["fees"])
    );
    let account = trees
        .accounts
        .lookup(AccountPublicKey(hash(&data["signer"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(
        account.serialize().unwrap(),
        bytes(&step["account"]["encoded"])
    );
    assert_eq!(account.nonce(), &number(&step["account"]["nonce"]));
    assert_eq!(account.balance(), &number(&step["account"]["balance"]));
    let members: Vec<_> = step["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(hash)
        .collect();
    assert_eq!(db.pool_view().unwrap().members(2).unwrap(), members);
    let tx = hash(&data["transaction_hash"]);
    if members.is_empty() {
        let expected = if step["lookup"]["status"] == 404 {
            None
        } else {
            let raw = api::decode_as(
                ApiType::MicroBlockHash,
                step["lookup"]["body"]["block_hash"].as_str().unwrap(),
            )
            .unwrap();
            Some(Hash256(raw.try_into().unwrap()))
        };
        assert_eq!(view.location(tx).unwrap(), expected);
        assert_eq!(
            db.pool_view().unwrap().location(tx).unwrap(),
            expected.map_or(Location::Unknown, Location::Block)
        );
    } else {
        assert_eq!(members, vec![tx]);
        assert!(view.location(tx).unwrap().is_none());
        assert_eq!(
            db.pool_view().unwrap().location(tx).unwrap(),
            Location::Pool
        );
        assert_eq!(
            db.pool_view()
                .unwrap()
                .transaction(tx)
                .unwrap()
                .unwrap()
                .encode(),
            bytes(&data["signed_wire"])
        );
    }
}

#[tokio::test]
#[ignore = "requires the pinned original ledger and localhost peer coordinator"]
async fn original_peer_spend_survives_inclusion_reorg_reconnect_and_reinclusion() {
    let control = PathBuf::from(std::env::var_os("AE_NATIVE_PEER_CONTROL").unwrap());
    assert!(control.is_dir());
    let raw = include_bytes!("fixtures/native_peer_recovery.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw).0),
        "21d1c39fc60f312699681f6d83c0511c920cb0f637ce959cc821d248ba8f7575"
    );
    let data: J = serde_json::from_slice(raw).unwrap();
    assert_eq!(data["schema"], 1);
    assert_eq!(data["network_id"], "ae_peer_recovery");
    let steps = data["steps"].as_array().unwrap();
    let rows = data["records"].as_array().unwrap();
    assert_eq!((steps.len(), rows.len()), (10, 8));
    let lab = Lab::new(&data);
    let peer = noise::Identity::from_secret([1; 32]).public_key();
    let mut old_identity = None;
    let mut old_generation = None;
    let mut previous_status = None;
    let mut changes = Vec::new();
    let mut revision = 1;
    let mut observations = Vec::new();
    for session in 1..=2 {
        let (prepared, settings) = prepared(&lab);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        assert_eq!(
            db.view().unwrap().identity().genesis,
            hash(&data["genesis"])
        );
        if let Some(expected) = previous_status {
            assert_eq!(db.view().unwrap().status(), expected);
            stage(&db, &data, &steps[6]);
        }
        assert_eq!(db.events().info().records, usize::from(session == 1));
        let running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let execution = async {
            within(async {
                while !handle.status().ready {
                    assert!(handle.status().failure.is_none(), "{:?}", handle.status());
                    handle.changed().await.unwrap();
                }
            })
            .await;
            let connections = handle.connections().unwrap().current().unwrap();
            let workers = handle.pow().unwrap().workers().unwrap().bindings();
            let pool = workers.admission.current().unwrap().client;
            let cursor = pool.event_cursor();
            let identity = within(
                workers
                    .keys
                    .unwrap()
                    .current()
                    .unwrap()
                    .peer_identity()
                    .unwrap(),
            )
            .await
            .unwrap();
            if let Some(old) = old_identity {
                assert_eq!(identity.public_key(), old);
            }
            old_identity = Some(identity.public_key());
            let address = connections.network.status().listening.unwrap();
            assert!(address.ip().is_loopback());
            signal(
                &control,
                &format!("rust-ready-{session}.json"),
                &json!({"session":session,"port":address.port(),"peer":hex::encode(identity.public_key().0),"genesis":data["genesis"]}),
            );
            let client = within(async {
                loop {
                    let peers = connections
                        .network
                        .peers()
                        .peers()
                        .unwrap()
                        .wait()
                        .await
                        .unwrap();
                    assert!(peers.len() <= 1);
                    if let Some(client) = peers.into_iter().find(|p| p.peer() == peer) {
                        break client;
                    }
                    assert!(connections.network.status().failure.is_none());
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await;
            if let Some(old) = &old_generation {
                assert_ne!(client.generation(), old);
            }
            old_generation = Some(client.generation().clone());
            if session == 2 {
                stage(&db, &data, &steps[6]);
                let selected = within(pool.peek(2, None, None).unwrap()).await.unwrap();
                assert_eq!(selected.len(), 1);
                assert_eq!(selected[0].hash(), hash(&data["transaction_hash"]));
                assert!(pool.events_after(&cursor, 2).unwrap().events.is_empty());
                signal(
                    &control,
                    "rust-resumed.json",
                    &json!({"top":steps[6]["top"]["hash"],"pool_retained":true,"received_events":0}),
                );
            }
            let range = if session == 1 { 0..7 } else { 7..10 };
            for index in range {
                let step = &steps[index];
                let label = step["label"].as_str().unwrap();
                eprintln!("session {session}: {label}");
                let notice = observation(&control, &format!("native-stage-{label}.json")).await;
                assert_eq!(notice["label"], label);
                assert_eq!(notice["top"], step["top"]["hash"]);
                let inserted = step["insertion"].get("block").map(|b| hash(&b["hash"]));
                let expected: Vec<_> = step["members"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(hash)
                    .collect();
                within(async {
                    loop {
                        let view = db.view().unwrap();
                        let stored = inserted.map_or(true, |h| view.block(h).unwrap().is_some());
                        if stored
                            && view.status().tip == Some(hash(&step["top"]["hash"]))
                            && db.pool_view().unwrap().members(2).unwrap() == expected
                        {
                            break;
                        }
                        assert!(
                            connections.sync.status().running
                                && connections.sync.status().last_error.is_none(),
                            "{:?}",
                            connections.sync.status()
                        );
                        drop(view);
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                })
                .await;
                stage(&db, &data, step);
                if let Some(inserted) = inserted {
                    revision += 1;
                    let row = rows.iter().find(|r| hash(&r["hash"]) == inserted).unwrap();
                    record(&db, row, None);
                    let change = db.view().unwrap().event(revision).unwrap().unwrap();
                    assert_eq!(change.inserted, Some(inserted));
                    assert_eq!(change.new_tip, hash(&step["top"]["hash"]));
                    if label == "requeued" {
                        assert_eq!(change.requeue, vec![hash(&data["transaction_hash"])]);
                        assert_eq!(
                            change.detached,
                            vec![hash(&rows[3]["hash"]), hash(&rows[2]["hash"])]
                        );
                        assert_eq!(
                            change.attached,
                            vec![hash(&rows[4]["hash"]), hash(&rows[5]["hash"])]
                        );
                    }
                    if matches!(label, "included" | "reincluded") {
                        assert_eq!(
                            change.confirm,
                            vec![(hash(&data["transaction_hash"]), inserted)]
                        );
                    }
                    changes.push((revision, change));
                }
                assert_eq!(db.view().unwrap().status().revision, revision);
                if label == "pending" {
                    let received = pool.events_after(&cursor, 2).unwrap();
                    assert_eq!(received.events.len(), 1);
                    assert_eq!(received.events[0].event, Event::Received);
                    assert_eq!(
                        received.events[0].transaction.encode(),
                        bytes(&data["signed_wire"])
                    );
                }
                observations.push(json!({"session":session,"label":label,"revision":revision,"top":step["top"]["hash"]}));
                signal(
                    &control,
                    &format!("rust-stage-{label}.json"),
                    &json!({"label":label,"top":step["top"]["hash"],"revision":revision}),
                );
            }
            let close =
                Message::new(Kind::Close, 1, Default::default(), Default::default()).unwrap();
            within(client.send(&close).unwrap()).await.unwrap();
            previous_status = Some(db.view().unwrap().status());
            assert_eq!(connections.network.status().counts.dialed, 0);
        };
        let result = AssertUnwindSafe(execution).catch_unwind().await;
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        drop((handle, exit, db));
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        assert!(
            weak.upgrade().is_none(),
            "all database owners released before reopen"
        );
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
        signal(
            &control,
            &format!("rust-closed-{session}.json"),
            &json!({"joined":true,"database_owner_gone":true}),
        );
    }
    let (final_open, _) = prepared(&lab);
    let db = final_open.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), previous_status.unwrap());
    assert_eq!(db.events().info().records, 0);
    for row in rows {
        record(db, row, Some(row["canonical"].as_bool().unwrap()));
    }
    for (revision, change) in changes {
        assert_eq!(db.view().unwrap().event(revision).unwrap(), Some(change));
    }
    stage(db, &data, &steps[9]);
    assert_eq!(revision, 8);
    let weak = Arc::downgrade(db);
    drop(final_open);
    assert!(weak.upgrade().is_none());
    signal(
        &control,
        "rust-complete.json",
        &json!({"stages":observations,"joined_reopens":2,"final_owner_gone":true,"same_peer_reconnected":true}),
    );
}
