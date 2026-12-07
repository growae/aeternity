use super::*;
use ae_node::application::{self, Plan, command};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

pub(super) fn stage(lab: &Lab) -> Result<Plan, application::Error> {
    let command::Command::Run(arguments) =
        command::Command::parse(lab.command().get_args().map(ToOwned::to_owned)).unwrap()
    else {
        panic!("runtime arguments expected")
    };
    arguments.stage(
        &lab.0,
        &BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]),
        Path::new(env!("CARGO_BIN_EXE_ae-node")),
    )
}

pub(super) async fn query(address: SocketAddr, path: &str) -> (u16, Value) {
    let text = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    tokio::task::spawn_blocking(move || request(address, &text))
        .await
        .unwrap()
}

async fn start(plan: Plan) -> (application::Running, SocketAddr) {
    let mut running = plan.open().unwrap().launch().unwrap();
    let http = tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .unwrap();
    (running, http[0].status().address)
}

pub(super) async fn stop(running: application::Running) {
    let exit = tokio::time::timeout(Duration::from_secs(10), running.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(!exit.status().running);
}

#[tokio::test]
async fn http_status_observers_settle_after_requests_and_join_on_shutdown() {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    lab.write("node.json", &config);
    let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
    // Observers created before listener ownership is published must attach to
    // it, and cloned observers must each consume their own status updates.
    let before = running.handle();
    let cloned = before.clone();
    let address = running.start_http().await.unwrap()[0].status().address;
    let mut observers = [before, cloned, running.handle()];
    for completed in 1..=3 {
        assert_eq!(
            query(address, "/v3/key-blocks/current/height").await,
            (200, json!({"height":0}))
        );
        for observer in &mut observers {
            tokio::time::timeout(Duration::from_secs(5), async {
                while observer.http().unwrap().status().completed < completed {
                    observer.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            // Drain immediately available updates. The HTTP group republishes
            // every 10 ms, so a timed quiet period would be incorrect. Disable
            // cooperative forced yields here: one could otherwise hide an
            // always-ready cursor behind the executor's poll budget.
            let mut updates = 0;
            loop {
                tokio::select! {
                    biased;
                    result = tokio::task::unconstrained(observer.changed()) => {
                        assert!(result.unwrap().ready);
                    },
                    () = std::future::ready(()) => break,
                }
                updates += 1;
                assert!(updates < 1024, "status updates did not settle");
            }
            assert_eq!(observer.http().unwrap().status().completed, completed);
        }
    }
    stop(running).await;
    for observer in observers {
        assert!(observer.status().joined);
        assert!(observer.http().unwrap().status().joined);
    }
    drop(TcpListener::bind(address).unwrap());
}

#[tokio::test]
async fn staged_inputs_survive_replacement_and_reopen_with_the_bound_execution() {
    let lab = Lab::new("on_demand", false);
    let account = ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &[71; 32]);
    let checkpoint = ae_types::Hash256([91; 32]);
    lab.write("alloc.json", &json!({account.clone():12345}));
    lab.write(
        "resources/aecore/.block_whitelist_test.json",
        &json!({"100":ae_codec::api::encode(ae_codec::api::ApiType::KeyBlockHash, checkpoint.as_ref())}),
    );
    lab.write(
        "resources/aecore/.pre_iris_map_ordering_test.json",
        &json!({}),
    );
    let plan = stage(&lab).unwrap();
    let fingerprint = plan.execution().fingerprint();
    let canonical = plan.execution().canonical().to_vec();
    let roots = plan.genesis().trees().roots();
    let inputs = plan
        .auxiliary()
        .inputs()
        .iter()
        .map(|input| input.hash.unwrap())
        .collect::<Vec<_>>();
    assert_eq!(plan.database(), lab.0.join("chain"));
    assert!(!plan.database().exists());
    assert!(!lab.0.join("keys").exists());
    assert!(!lab.0.join("resources/aestratum").exists());
    assert_eq!(
        plan.configuration()
            .resolved()
            .get(&["fork_management", "network_id"])
            .unwrap(),
        Some(&json!("ae_application_tests"))
    );
    // Neither the cloned plan nor activation may reread any of these inputs.
    for name in [
        "profile.json",
        "node.json",
        "alloc.json",
        "resources/aecore/.block_whitelist_test.json",
        "resources/aecore/.pre_iris_map_ordering_test.json",
    ] {
        std::fs::write(lab.0.join(name), b"invalid replacement").unwrap();
    }
    let mut identity = None;
    for _ in 0..2 {
        let prepared = plan.clone().open().unwrap();
        let configured = prepared.configured();
        assert_eq!(configured.execution().fingerprint(), fingerprint);
        assert_eq!(configured.execution().canonical(), canonical);
        assert_eq!(
            configured.chain().genesis().common.state_hash,
            roots.hash().0
        );
        assert_eq!(
            configured.checkpoints(),
            BTreeMap::from([(100, checkpoint)])
        );
        assert_eq!(
            configured
                .auxiliary()
                .inputs()
                .iter()
                .map(|i| i.hash.unwrap())
                .collect::<Vec<_>>(),
            inputs
        );
        let genesis = configured.chain().identity().genesis;
        let mut running = prepared.launch().unwrap();
        let address = tokio::time::timeout(Duration::from_secs(10), running.start_http())
            .await
            .unwrap()
            .unwrap()[0]
            .status()
            .address;
        let status = query(address, "/v3/status").await;
        assert_eq!(status.0, 200);
        assert_eq!(status.1["network_id"], "ae_application_tests");
        let balance = query(address, &format!("/v3/accounts/{account}")).await;
        assert_eq!(balance.0, 200);
        assert_eq!(balance.1["balance"], 12345);
        let dry_run = tokio::task::spawn_blocking(move || request(address,
            "POST /v3/dry-run HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"txs\":[]}"))
            .await.unwrap();
        assert_eq!(dry_run, (200, json!({"results":[]})));
        let peer = query(address, "/v3/peers/pubkey").await;
        assert_eq!(peer.0, 200);
        let current = (genesis, peer.1);
        if let Some(previous) = &identity {
            assert_eq!(previous, &current);
        } else {
            identity = Some(current);
        }
        stop(running).await;
        drop(TcpListener::bind(address).unwrap());
    }
}

#[tokio::test]
async fn staging_beside_a_live_database_preserves_it_and_rejects_changed_identity() {
    let lab = Lab::new("on_demand", false);
    let original = stage(&lab).unwrap();
    let (running, address) = start(original.clone()).await;
    let before = query(address, "/v3/status").await;
    assert_eq!(before.0, 200);
    assert!(before.1["genesis_key_block_hash"].as_str().is_some());
    let concurrent = stage(&lab).unwrap();
    assert_eq!(
        concurrent.execution().fingerprint(),
        original.execution().fingerprint()
    );
    assert_eq!(
        concurrent.open().err().expect("database lock").phase,
        "database"
    );

    std::fs::write(lab.0.join("profile.json"), b"broken").unwrap();
    assert_eq!(
        stage(&lab).err().expect("invalid candidate").phase,
        "execution profile JSON"
    );
    let mut profile = profile::default_value();
    profile["diagnostic"] = json!("test");
    lab.write("profile.json", &profile);
    let changed = stage(&lab).unwrap();
    assert_ne!(
        changed.execution().fingerprint(),
        original.execution().fingerprint()
    );
    let status = query(address, "/v3/status").await;
    assert_eq!(status.0, 200);
    assert_eq!(
        status.1["genesis_key_block_hash"],
        before.1["genesis_key_block_hash"]
    );
    stop(running).await;

    let error = changed.open().err().expect("persisted identity mismatch");
    assert_eq!(error.phase, "database");
    assert!(error.detail().contains("Identity"), "{error:?}");
    let (running, address) = start(original).await;
    let after = query(address, "/v3/status").await;
    assert_eq!(after.0, 200);
    assert_eq!(
        after.1["genesis_key_block_hash"],
        before.1["genesis_key_block_hash"]
    );
    stop(running).await;
}

#[test]
fn activation_rechecks_native_markers_but_memory_plans_ignore_the_disk_path() {
    for marker in ["schema.DAT", "mnesia"] {
        for persist in [true, false] {
            let lab = Lab::new("on_demand", false);
            let mut configuration = lab.config();
            configuration["chain"]["persist"] = json!(persist);
            lab.write("node.json", &configuration);
            let plan = stage(&lab).unwrap();
            assert!(!lab.0.join("chain").exists());
            std::fs::create_dir(lab.0.join("chain")).unwrap();
            let path = lab.0.join("chain").join(marker);
            std::fs::write(&path, b"preserved native data").unwrap();
            if persist {
                assert_eq!(
                    plan.open().err().expect("native marker").phase,
                    "database format"
                );
                assert_eq!(
                    stage(&lab).err().expect("native marker").phase,
                    "database format"
                );
            } else {
                drop(plan.open().unwrap());
                drop(stage(&lab).unwrap().open().unwrap());
            }
            assert_eq!(std::fs::read(path).unwrap(), b"preserved native data");
            assert_eq!(std::fs::read_dir(lab.0.join("chain")).unwrap().count(), 1);
        }
    }
}

#[tokio::test]
async fn staging_does_not_reserve_listener_ports_and_failed_activation_can_be_joined() {
    let lab = Lab::new("pow_cuckoo", true);
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap();
    let mut configuration = lab.config();
    configuration["http"]["external"]["port"] = json!(address.port());
    lab.write("node.json", &configuration);
    let plan = stage(&lab).unwrap();
    assert!(!plan.database().exists());
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    let error = tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .err()
        .expect("occupied listener");
    assert_eq!(error.phase, "HTTP bind");
    stop(running).await;
    drop(occupied);
    let (running, actual) = start(plan).await;
    assert_eq!(actual, address);
    assert_eq!(query(actual, "/v3/status").await.0, 200);
    stop(running).await;
    drop(TcpListener::bind(address).unwrap());
}
