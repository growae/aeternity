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
    for kind in ["on_demand", "pow_cuckoo"] {
        check_staged_inputs(kind).await;
    }
}

async fn check_staged_inputs(kind: &str) {
    // The development producer only supports on-demand consensus.
    let lab = Lab::new(kind, kind == "pow_cuckoo");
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
        .map(|input| input.hash)
        .collect::<Vec<_>>();
    assert_eq!(inputs[0].is_some(), kind == "pow_cuckoo");
    assert!(inputs[1].is_some());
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
    for first_open in [true, false] {
        let prepared = plan.clone().open().unwrap();
        let configured = prepared.configured();
        assert_eq!(configured.execution().fingerprint(), fingerprint);
        assert_eq!(configured.execution().canonical(), canonical);
        assert_eq!(
            configured.chain().genesis().common.state_hash,
            roots.hash().0
        );
        if kind == "pow_cuckoo" {
            assert_eq!(
                configured.checkpoints(),
                BTreeMap::from([(100, checkpoint)])
            );
        } else {
            assert!(configured.checkpoints().is_empty());
        }
        assert_eq!(
            configured
                .auxiliary()
                .inputs()
                .iter()
                .map(|i| i.hash)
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
        // The development emitter imports its first key after HTTP starts.
        // Its reservation and the account read cannot fit in the importer
        // budget together. Reopening above genesis starts no bootstrap.
        if kind == "on_demand" && first_open {
            let mut emitter = running.handle().development_emitter().unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let status = emitter.status();
                    assert!(status.running && status.failure.is_none(), "{status:?}");
                    if status.bootstrap_commands > 0
                        && status.completed_commands > status.unsuccessful_commands
                        && !status.command_in_flight
                    {
                        break;
                    }
                    emitter.changed().await.unwrap();
                }
            })
            .await
            .expect("development bootstrap did not finish");
            let view = running.storage().database().view().unwrap();
            let tip = view.require_header(view.status().tip.unwrap()).unwrap();
            assert_eq!(tip.common().height, 1);
        }
        let status = query(address, "/v3/status").await;
        assert_eq!(status.0, 200);
        assert_eq!(status.1["network_id"], "ae_application_tests");
        let balance = query(address, &format!("/v3/accounts/{account}")).await;
        assert_eq!(
            balance.0, 200,
            "{kind} account lookup failed: {:?}",
            balance.1
        );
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

#[tokio::test]
async fn explicit_cpu_plan_preflight_defers_acquisition_until_each_real_launch() {
    use ae_node::configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
    };
    use ae_sync::{
        jobs::{sampler::cpu, scalar::Bounds},
        tx_pool_feedback::CpuConfig,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let lab = Lab::new("on_demand", false);
    let mut value = lab.config();
    value["system"]["dev_mode"] = json!(false);
    value["system"]["offline_mode"] = json!(true);
    value["mining"]["strictly_follow_top"] = json!(true);
    let configuration = Configuration::from_value(value).unwrap();
    let context = Arc::new(
        Context::new(Directories {
            home: lab.0.to_str().unwrap().into(),
            data: lab.0.join("data").to_str().unwrap().into(),
            log: lab.0.join("logs").to_str().unwrap().into(),
        })
        .unwrap(),
    );
    let profile = Specification::from_value(&profile::default_value()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let cpu = CpuConfig::native_fallback({
        let calls = calls.clone();
        let reads = reads.clone();
        Arc::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            let reads = reads.clone();
            Ok(Box::new(move || {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(80.into())]))
            }) as Box<dyn cpu::Source>)
        })
    });
    let mut options = application::Options::new(
        lab.0.clone(),
        lab.0.join("chain"),
        ae_node::http::DryRunConfig::new(
            PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
            lab.0.join("dry-run"),
        ),
    );
    assert!(options.cpu_sampler.is_none());
    options.cpu_sampler = Some(CpuConfig {
        levels: vec![(cpu::Number::Integer(0.into()), 1.into()); Bounds::default().entries + 1],
        ..cpu.clone()
    });
    assert_eq!(
        Plan::load(&configuration, context.clone(), &profile, options.clone())
            .err()
            .unwrap()
            .phase,
        "CPU sampler configuration"
    );
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (0, 0)
    );
    options.cpu_sampler = Some(cpu);
    let plan = Plan::load(&configuration, context, &profile, options).unwrap();
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (0, 0)
    );
    for activation in 1..=2 {
        let prepared = plan.clone().open().unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            activation - 1,
            "open is still acquisition-free"
        );
        let running = prepared.launch().unwrap();
        let mut handle = running.handle();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !handle.status().ready {
                assert!(
                    handle.status().running && handle.status().failure.is_none(),
                    "{:?}",
                    handle.status()
                );
                handle.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        let workers = handle.pow().unwrap().workers().unwrap();
        let feedback = workers.status().tx_pool_push.unwrap();
        assert!(feedback.sampler.is_none());
        assert_eq!(feedback.group.unwrap().samples, 0);
        assert_eq!(
            (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
            (activation, activation)
        );
        stop(running).await;
        let status = workers.status();
        assert!(status.joined && !status.running);
        assert!(status.tx_pool_push.unwrap().group.unwrap().joined);
    }
}

#[test]
fn sync_ping_plan_preflight_rejects_local_range_before_storage_or_cpu_acquisition() {
    use ae_node::configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
    };
    use ae_sync::{jobs::sampler::cpu, tx_pool_feedback::CpuConfig};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    assert!(tokio::runtime::Handle::try_current().is_err());
    let lab = Lab::new("on_demand", false);
    let mut value = lab.config();
    value["system"]["dev_mode"] = json!(false);
    value["system"]["offline_mode"] = json!(true);
    value["mining"]["strictly_follow_top"] = json!(true);
    let context = Arc::new(
        Context::new(Directories {
            home: lab.0.to_str().unwrap().into(),
            data: lab.0.join("data").to_str().unwrap().into(),
            log: lab.0.join("logs").to_str().unwrap().into(),
        })
        .unwrap(),
    );
    let profile = Specification::from_value(&profile::default_value()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut options = application::Options::new(
        lab.0.clone(),
        lab.0.join("chain"),
        ae_node::http::DryRunConfig::new(
            PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
            lab.0.join("dry-run"),
        ),
    );
    options.cpu_sampler = Some(CpuConfig::native_fallback({
        let calls = calls.clone();
        Arc::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(cpu::ReadError::Read)
        })
    }));
    // Schema permits this ordinary integer; local duration conversion does not.
    value["regulators"] = json!({"sync_ping":{"max_time":9223372036854775807_i64}});
    let invalid = Configuration::from_value(value.clone()).unwrap();
    assert_eq!(
        Plan::load(&invalid, context.clone(), &profile, options.clone())
            .err()
            .unwrap()
            .phase,
        "sync ping regulator"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    assert!(!lab.0.join("dry-run").exists());
    value["regulators"] = json!({"sync_ping":{"counter":1,"rate":0,"max_time":9}});
    let valid = Configuration::from_value(value)
        .unwrap()
        .with_environment(&BTreeMap::from([(
            "AE__REGULATORS__SYNC_PING__COUNTER".into(),
            "2".into(),
        )]))
        .unwrap();
    let plan = Plan::load(&valid, context, &profile, options).unwrap();
    assert_eq!(
        plan.configuration()
            .resolved()
            .get(&["regulators", "sync_ping", "counter"])
            .unwrap(),
        Some(&json!(2))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(!plan.database().exists());
    assert!(!lab.0.join("keys").exists());
    assert!(!lab.0.join("dry-run").exists());
    assert!(tokio::runtime::Handle::try_current().is_err());
}

#[test]
fn raw_sampler_timing_preflight_is_pure_and_rejects_before_storage_or_cpu_acquisition() {
    use ae_node::configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
    };
    use ae_sync::{jobs::sampler::cpu, tx_pool_feedback::CpuConfig};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    assert!(tokio::runtime::Handle::try_current().is_err());
    let lab = Lab::new("on_demand", false);
    let mut value = lab.config();
    value["system"]["dev_mode"] = json!(false);
    value["system"]["offline_mode"] = json!(true);
    value["mining"]["strictly_follow_top"] = json!(true);
    let configuration = Configuration::from_value(value).unwrap();
    let mut context = Context::new(Directories {
        home: lab.0.to_str().unwrap().into(),
        data: lab.0.join("data").to_str().unwrap().into(),
        log: lab.0.join("logs").to_str().unwrap().into(),
    })
    .unwrap();
    let profile = Specification::from_value(&profile::default_value()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut options = application::Options::new(
        lab.0.clone(),
        lab.0.join("chain"),
        ae_node::http::DryRunConfig::new(
            PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
            lab.0.join("dry-run"),
        ),
    );
    options.cpu_sampler = Some(CpuConfig::native_fallback({
        let calls = calls.clone();
        Arc::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(cpu::ReadError::Read)
        })
    }));
    context
        .set("jobs".into(), "sample_interval".into(), json!(0))
        .unwrap();
    assert_eq!(
        Plan::load(
            &configuration,
            Arc::new(context.clone()),
            &profile,
            options.clone()
        )
        .err()
        .unwrap()
        .phase,
        "sampler timing configuration"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    context
        .set("jobs".into(), "sample_interval".into(), json!(80))
        .unwrap();
    context
        .set("jobs".into(), "sample_update_delay".into(), json!(20))
        .unwrap();
    let plan = Plan::load(&configuration, Arc::new(context), &profile, options).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(!plan.database().exists());
    assert!(!lab.0.join("keys").exists());
    assert!(!lab.0.join("dry-run").exists());
    assert!(tokio::runtime::Handle::try_current().is_err());
}
