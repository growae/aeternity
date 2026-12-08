use super::*;
use ae_codec::api::{ApiType, decode_as};
use ae_mempool::pool::{Event, PushOutcome};
use ae_node::operational_log::{Handle as Log, Level};
use ae_tx::CanonicalTransaction;
use ae_types::Hash256;
use std::sync::Arc;

fn hashes(log: &Log) -> Vec<Hash256> {
    std::fs::read_to_string(log.settings().root.join("aeternity.log"))
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            let Some(payload) = row["message"]
                .as_str()
                .and_then(|s| s.strip_prefix("Tx pool events hashes: "))
            else {
                return Vec::new();
            };
            assert_eq!(row["level"], "info");
            assert_eq!(row["sink"], "aeternity.log");
            let hashes: Vec<String> = serde_json::from_str(payload).unwrap();
            hashes
                .into_iter()
                .map(|hash| {
                    Hash256(
                        decode_as(ApiType::TxHash, &hash)
                            .unwrap()
                            .try_into()
                            .unwrap(),
                    )
                })
                .collect()
        })
        .collect()
}
async fn consume(active: &Active, log: &Log, nonce: u64, event: Event) -> Hash256 {
    let running = active.running.as_ref().unwrap();
    let h = running.handle();
    let emitter = h.development_emitter().unwrap();
    let mut observed = None;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            while h.try_output().is_some() {}
            let status = emitter.status();
            assert!(status.failure.is_none(), "{status:?}");
            let view = running.storage().database().view().unwrap();
            let height = view
                .require_header(view.status().tip.unwrap())
                .unwrap()
                .common()
                .height;
            observed = Some((status.clone(), height));
            if status.initialized
                && height == 1
                && status.publication == ae_node::dev_mode::PublicationState::Active
            {
                break;
            }
            drop(view);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|error| {
        panic!(
            "active emitter baseline for nonce {nonce}: {error}; last status/height: {observed:?}"
        )
    });
    assert!(!emitter.status().settings.auto_emit_microblocks);
    let before = emitter.status();
    let tip = running.storage().database().view().unwrap().status().tip;
    let key = ae_crypto::Ed25519SecretKey::from_seed(&[98; 32]);
    let mut spend = ae_tx::Spend::new(
        key.public_key(),
        ae_types::Id::new(ae_types::IdTag::Account, key.public_key().0),
    )
    .unwrap();
    spend.set_nonce(nonce.into());
    spend.set_amount(7.into());
    spend.set_fee(100_000_000_000_000u64.into());
    let mut signing = b"ae_application_tests".to_vec();
    signing.extend(spend.encode());
    let tx = Arc::new(ae_tx::SignedTransaction::new(
        ae_tx::Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
        vec![key.sign(&signing)],
    ));
    let pool = h
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    assert!(matches!(
        within(pool.push(tx.clone(), event, false).unwrap())
            .await
            .unwrap()
            .outcome,
        PushOutcome::Accepted { .. }
    ));
    within(async {
        while emitter.status().pool_events != before.pool_events + 1 {
            while h.try_output().is_some() {}
            assert!(emitter.status().failure.is_none());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    within(log.flush()).await.unwrap();
    assert_eq!(emitter.status().admitted_commands, before.admitted_commands);
    assert_eq!(emitter.status().transaction_commands, 0);
    let view = running.storage().database().view().unwrap();
    assert_eq!(view.status().tip, tip);
    assert_eq!(view.location(tx.hash()).unwrap(), None);
    drop(view);
    let pending = within(pool.peek(10, None, None).unwrap()).await.unwrap();
    assert_eq!(
        pending
            .iter()
            .find(|p| p.hash() == tx.hash())
            .unwrap()
            .encode(),
        tx.encode()
    );
    tx.hash()
}

#[tokio::test]
async fn release_development_pool_logs_follow_initial_committed_rejected_and_recovered_bindings() {
    let fixture = Fixture::new();
    let (account, _) = identity(98);
    fixture.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    fixture.write("profile.json", &profile::default_value());
    let mut config = json!({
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

    let first = consume(&active, &log, 1, Event::Created).await;
    assert_eq!(hashes(&log), vec![first]);
    let initial_emitter = active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .development_emitter()
        .unwrap();
    config["logging"] = json!({"level":"warning","hwm":70});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(initial_emitter.status().joined);
    assert_eq!(log.settings().level, Some(Level::Warning));
    let applied = log.settings();
    consume(&active, &log, 2, Event::Received).await;
    assert_eq!(hashes(&log), vec![first]);
    config["logging"]["level"] = json!("unsupported");
    fixture.write("node.json", &config);
    let retained = active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .development_emitter()
        .unwrap();
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(!retained.status().joined && retained.status().running);
    assert_eq!(log.settings(), applied);
    consume(&active, &log, 3, Event::Created).await;
    assert_eq!(hashes(&log), vec![first]);
    let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    config["logging"] = json!({"level":"debug"});
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(retained.status().joined);
    assert_eq!(log.settings(), applied);
    assert_eq!(plan.logging().unwrap(), applied);
    consume(&active, &log, 4, Event::Received).await;
    assert_eq!(hashes(&log), vec![first]);
    drop(occupied);
    config["http"]["external"]["port"] = json!(0);
    config["logging"] = json!({});
    fixture.write("node.json", &config);
    let recovered = active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .development_emitter()
        .unwrap();
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(recovered.status().joined);
    assert_eq!(log.settings().level, None);
    assert_eq!(log.settings().root, root);
    let last = consume(&active, &log, 5, Event::Created).await;
    assert_eq!(hashes(&log), vec![first, last]);
    let final_emitter = active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .development_emitter()
        .unwrap();
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(final_emitter.status().joined);
    owner.close();
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && !status.running && !status.accepting);
    assert!(status.failure.is_none());
    assert_eq!(hashes(&log), vec![first, last]);
}
