use super::*;
use ae_node::{
    application,
    configuration::{self, Configuration},
    plugins::{self, Phase},
};
use std::{collections::BTreeMap, sync::Arc};

fn lab() -> Lab {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["system"]["plugin_path"] = json!("$HOME/plugins");
    config["system"]["plugins"] = json!([]);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(true);
    lab.write("node.json", &config);
    lab
}
fn package(lab: &Lab, name: &str, version: &str, runnable: bool, dependencies: Value) {
    let dir = lab.0.join("plugins").join(format!("{name}-{version}"));
    std::fs::create_dir_all(&dir).unwrap();
    let mut manifest = json!({"format":"aeternity-rust-plugin-v1","name":name,"version":version,"dependencies":dependencies,"configuration":{"schema":"schema.json","environment_prefix":name.to_uppercase()}});
    std::fs::write(dir.join("schema.json"),serde_json::to_vec(&json!({"type":"object","properties":{"value":{"type":"integer","default":7},"journal":{"type":"string"},"mode":{"type":"string"}}})).unwrap()).unwrap();
    if runnable {
        let executable = if cfg!(windows) {
            "worker.exe"
        } else {
            "worker"
        };
        std::fs::copy(
            env!("CARGO_BIN_EXE_ae-plugin-test-worker"),
            dir.join(executable),
        )
        .unwrap();
        manifest["runtime"] = json!({"kind":"process-v1","executable":executable});
    }
    std::fs::write(
        dir.join("plugin.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
}
fn select(lab: &Lab, names: &[&str]) {
    let mut config = lab.config();
    config["system"]["plugins"]=json!(names.iter().map(|name|json!({"name":name,"config":{"value":1,"configured_path":"$DATA_DIR/main","journal":lab.0.join("events.txt").to_str().unwrap()}})).collect::<Vec<_>>());
    lab.write("node.json", &config);
}
fn plan(lab: &Lab, limits: plugins::Limits) -> application::Plan {
    let context = configuration::resolution::Context::new(configuration::resolution::Directories {
        home: lab.0.to_str().unwrap().into(),
        data: lab.0.join("plugin-data").to_str().unwrap().into(),
        log: lab.0.join("logs").to_str().unwrap().into(),
    })
    .unwrap();
    let mut options = application::Options::new(
        lab.0.clone(),
        lab.0.join("chain"),
        ae_node::http::DryRunConfig::new(
            PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
            lab.0.join("dry-run"),
        ),
    );
    options.plugin_limits = limits;
    options.plugin_environment = BTreeMap::from([("MAIN__VALUE".into(), "11".into())]);
    application::Plan::load(
        &Configuration::from_value(lab.config()).unwrap(),
        Arc::new(context),
        &configuration::execution::Specification::from_value(&profile::default_value()).unwrap(),
        options,
    )
    .unwrap()
}
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(15), future)
        .await
        .unwrap()
}
async fn until(mut condition: impl FnMut() -> bool) {
    within(async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}
async fn launch(mut prepared: application::Prepared) -> application::Running {
    // Configuration preparation creates no process; activation is observable
    // separately from core HTTP readiness.
    prepared.configure_plugin_logging(None);
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();
    running
}
async fn active(handle: &plugins::Handle, name: &str) {
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == name && p.phase == Phase::Active)
    })
    .await;
}
async fn call(handle: &plugins::Handle, name: &str, method: &str, args: Value) -> Value {
    within(handle.call(name, method, args).unwrap().wait())
        .await
        .unwrap()
        .result
        .unwrap()
}
async fn host(handle: &plugins::Handle, operation: &str, args: Value) -> Value {
    call(
        handle,
        "main",
        "host",
        json!({"operation":operation,"arguments":args}),
    )
    .await
}
fn events(lab: &Lab) -> Vec<String> {
    std::fs::read_to_string(lab.0.join("events.txt"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn installed_plugins_use_real_config_helpers_dependency_order_admin_and_owned_stop() {
    let lab = lab();
    package(&lab, "data", "1", false, json!([]));
    package(&lab, "dependency", "1", true, json!([{"name":"data"}]));
    package(&lab, "main", "1", true, json!([{"name":"dependency"}]));
    select(&lab, &["main", "dependency"]);
    let staged = plan(&lab, Default::default());
    assert!(events(&lab).is_empty());
    let logger = ae_node::operational_log::Owner::open(
        ae_node::operational_log::Settings {
            root: lab.0.join("output"),
            level: Some(ae_node::operational_log::Level::Info),
            hwm: None,
        },
        ae_node::operational_log::Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let mut prepared = staged.open().unwrap();
    prepared.configure_plugin_logging(Some(logger.handle()));
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();
    let handle = running.plugins();
    active(&handle, "main").await;
    let state = call(&handle, "main", "state", json!({})).await;
    assert_eq!(state["configuration"]["value"], 11);
    assert_eq!(
        state["configuration"]["configured_path"],
        lab.0.join("plugin-data/main").to_str().unwrap()
    );
    let cached = running
        .storage()
        .configuration()
        .snapshot()
        .unwrap()
        .configuration;
    assert_eq!(
        cached.get(&["system", "plugin_path"]),
        Some(&json!(lab.0.join("plugins").to_str().unwrap()))
    );
    assert_eq!(
        cached.user_map()["system"]["plugins"][0]["config"]["configured_path"],
        "$DATA_DIR/main"
    );
    assert_eq!(state["logged"]["accepted"], true);
    assert_eq!(
        events(&lab)
            .iter()
            .map(|s| s.split(':').take(2).collect::<Vec<_>>().join(":"))
            .collect::<Vec<_>>(),
        vec!["start:dependency", "start:main"]
    );
    assert!(
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "data" && p.phase == Phase::Data && p.process_id.is_none())
    );
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":["value"],"steps":["user","schema_default"]})
        )
        .await,
        json!({"found":true,"value":7})
    );
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":["value"],"steps":["schema_default","user"]})
        )
        .await,
        json!({"found":true,"value":7})
    );
    assert_eq!(host(&handle, "mode", json!({})).await, json!("offline"));
    assert_eq!(host(&handle, "node_status", json!({})).await["ready"], true);
    let pid = state["pid"].clone();
    running.storage().configuration().update(Configuration::from_value(json!({"system":{"plugins":[{"name":"main","config":{"value":4}},{"name":"dependency","config":{}}]}})).unwrap(),false,None,||true).unwrap();
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":["value"],"steps":["user"]})
        )
        .await,
        json!({"found":false})
    );
    // The live raw update remains visible independently of find_config(user).
    assert_eq!(
        running
            .storage()
            .configuration()
            .snapshot()
            .unwrap()
            .configuration
            .user_map()["system"]["plugins"][0]["config"]["value"],
        4
    );
    assert_eq!(host(&handle, "check_config", json!({})).await["value"], 11);
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":["value"],"steps":["user",{"value":41}]})
        )
        .await,
        json!({"found":true,"value":41})
    );
    assert_eq!(call(&handle, "main", "state", json!({})).await["pid"], pid);
    assert_eq!(
        host(
            &handle,
            "suggest_config",
            json!({"path":["mempool","tx_ttl"],"value":42})
        )
        .await,
        json!({"applied":true})
    );
    assert_eq!(
        host(
            &handle,
            "suggest_config",
            json!({"path":["mempool","tx_ttl"],"value":43})
        )
        .await,
        json!({"applied":false})
    );
    assert_eq!(
        running
            .storage()
            .configuration()
            .snapshot()
            .unwrap()
            .configuration
            .get(&["mempool", "tx_ttl"]),
        Some(&json!(42))
    );
    let directory = super::admin::socket::Directory::new();
    let socket = directory.path();
    let server = ae_node::admin::Listener::bind(&socket)
        .unwrap()
        .start_with_plugins(
            running.handle(),
            running.storage().configuration(),
            handle.clone(),
        );
    let arguments = ae_node::admin::Arguments::parse([
        "--socket".into(),
        socket.as_os_str().to_owned(),
        "plugins".into(),
        "call".into(),
        "main".into(),
        "increment".into(),
        "{\"amount\":2}".into(),
    ])
    .unwrap();
    let response = within(ae_node::admin::execute(arguments)).await.unwrap();
    assert!(response.success, "{}", response.text);
    assert_eq!(
        serde_json::from_str::<Value>(&response.text).unwrap()["result"]["counter"],
        2
    );
    assert_eq!(
        std::fs::read_to_string(lab.0.join("plugin-data/main/counter.json")).unwrap(),
        "2"
    );
    server.stop_accepting();
    within(server.join()).await.unwrap();
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(handle.status().joined);
    assert!(handle.status().packages.iter().all(|p| p.joined));
    let events = events(&lab);
    assert!(events[events.len() - 2].starts_with("stop:main:"));
    assert!(events[events.len() - 1].starts_with("stop:dependency:"));
    within(logger.shutdown()).await.unwrap();
    let logs = std::fs::read_to_string(lab.0.join("output/aeternity.log")).unwrap();
    assert!(logs.contains("plugin main: fixture started"));
}

#[tokio::test]
async fn accepted_plugin_call_and_bounded_fifo_survive_waiter_drop_without_replay() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let running = launch(
        plan(
            &lab,
            plugins::Limits {
                queued_calls: 2,
                frame_bytes: 4096,
                ..Default::default()
            },
        )
        .open()
        .unwrap(),
    )
    .await;
    let handle = running.plugins();
    active(&handle, "main").await;
    let gate = lab.0.join("release");
    let first = handle
        .call(
            "main",
            "hold_increment",
            json!({"gate":gate.to_str().unwrap()}),
        )
        .unwrap();
    let first_id = first.id();
    until(|| gate.with_extension("entered").exists()).await;
    assert_eq!(
        std::fs::read_to_string(gate.with_extension("entered")).unwrap(),
        first_id.to_string()
    );
    let abandoned = handle.call("main", "increment", json!({})).unwrap();
    let last = handle.call("main", "increment", json!({})).unwrap();
    assert_eq!(last.id(), first_id + 2);
    assert!(matches!(
        handle.call("main", "increment", json!({})),
        Err(plugins::Error::Busy)
    ));
    drop(abandoned);
    std::fs::write(&gate, b"release").unwrap();
    assert_eq!(
        within(first.wait()).await.unwrap().result.unwrap()["counter"],
        1
    );
    assert_eq!(
        within(last.wait()).await.unwrap().result.unwrap()["counter"],
        3
    );
    assert_eq!(
        std::fs::read_to_string(lab.0.join("plugin-data/main/counter.json")).unwrap(),
        "3"
    );
    assert_eq!(handle.status().packages[0].accepted, 3);
    assert_eq!(handle.status().packages[0].completed, 3);
    within(running.shutdown()).await.unwrap();
    assert!(handle.status().joined);
}

#[tokio::test]
async fn ordinary_plugin_refusal_and_exit_preserve_terminal_call_identity() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let parent = running.handle();
    let handle = running.plugins();
    active(&handle, "main").await;
    let refusal = within(handle.call("main", "reject", json!({})).unwrap().wait())
        .await
        .unwrap();
    assert!(matches!(refusal.result, Err(plugins::Error::Rejected(_))));
    drop(refusal);
    assert_eq!(handle.status().packages[0].phase, Phase::Active);
    let exit = handle.call("main", "exit", json!({})).unwrap();
    let id = exit.id();
    let reply = within(exit.wait()).await.unwrap();
    assert_eq!(reply.id, id);
    assert_eq!(reply.result, Err(plugins::Error::UnknownOutcome));
    drop(reply);
    until(|| handle.status().packages[0].joined).await;
    assert_eq!(handle.status().packages[0].phase, Phase::Failed);
    assert!(parent.status().ready);
    assert!(matches!(
        handle.call("main", "increment", json!({})),
        Err(plugins::Error::Unavailable)
    ));
    assert!(within(running.shutdown()).await.is_err());
    assert!(parent.status().joined);
    assert!(handle.status().joined);
}

#[tokio::test]
async fn failed_plugin_start_is_visible_and_dependencies_do_not_start() {
    let lab = lab();
    package(&lab, "dependency", "1", true, json!([]));
    package(&lab, "main", "1", true, json!([{"name":"dependency"}]));
    select(&lab, &["main", "dependency"]);
    let mut config = lab.config();
    config["system"]["plugins"][1]["config"]["mode"] = json!("start_failed");
    lab.write("node.json", &config);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let parent = running.handle();
    let handle = running.plugins();
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .all(|p| p.phase == Phase::Failed)
    })
    .await;
    let status = handle.status();
    assert!(
        status
            .packages
            .iter()
            .find(|p| p.name == "main")
            .unwrap()
            .process_id
            .is_none()
    );
    assert!(
        status
            .packages
            .iter()
            .find(|p| p.name == "dependency")
            .unwrap()
            .joined
    );
    assert!(events(&lab).is_empty());
    assert!(parent.status().ready);
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().joined);
    assert!(parent.status().joined);
}

#[tokio::test]
async fn candidate_plugin_commit_discard_recovery_and_disable_keep_distinct_lifetimes() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let original = plan(&lab, Default::default());
    let running = launch(original.clone().open().unwrap()).await;
    let old = running.plugins();
    active(&old, "main").await;
    assert_eq!(
        call(&old, "main", "increment", json!({})).await["counter"],
        1
    );
    let storage = running.storage().clone();
    let database = Arc::downgrade(storage.database());
    package(&lab, "main", "2", true, json!([]));
    let candidate = plan(&lab, Default::default());
    let mut transition = storage.configuration().begin_transition().unwrap();
    let bound = candidate
        .clone()
        .bind_reload(&storage, &transition)
        .unwrap();
    within(running.shutdown()).await.unwrap();
    assert!(old.status().joined);
    let before = events(&lab);
    let pending = launch(bound.activate().unwrap()).await;
    let gate = pending.plugins();
    assert!(matches!(
        gate.call("main", "increment", json!({})),
        Err(plugins::Error::Unavailable)
    ));
    within(pending.apply_reload(&original, &candidate, &mut transition))
        .await
        .unwrap();
    assert_eq!(gate.status().packages[0].phase, Phase::Prepared);
    assert_eq!(events(&lab), before);
    // Discard an installed-but-uncommitted candidate: no child can start.
    within(pending.shutdown()).await.unwrap();
    assert!(gate.status().joined);
    assert!(
        gate.status()
            .packages
            .iter()
            .all(|p| p.joined && p.phase == Phase::Joined && p.process_id.is_none())
    );
    assert_eq!(events(&lab), before);
    transition.prepare_rollback().unwrap();
    let restored = launch(
        original
            .clone()
            .bind_reload(&storage, &transition)
            .unwrap()
            .activate()
            .unwrap(),
    )
    .await;
    within(restored.recover_reload(&mut transition))
        .await
        .unwrap();
    transition.commit().unwrap();
    let recovered = restored.plugins();
    active(&recovered, "main").await;
    let state = call(&recovered, "main", "state", json!({})).await;
    assert_eq!(state["version"], "1");
    assert_eq!(state["counter"], 1);
    assert_eq!(state["calls"], 1);
    let mut transition = storage.configuration().begin_transition().unwrap();
    let bound = candidate
        .clone()
        .bind_reload(&storage, &transition)
        .unwrap();
    within(restored.shutdown()).await.unwrap();
    let updated = launch(bound.activate().unwrap()).await;
    within(updated.apply_reload(&original, &candidate, &mut transition))
        .await
        .unwrap();
    transition.commit().unwrap();
    let updated_handle = updated.plugins();
    active(&updated_handle, "main").await;
    let state = call(&updated_handle, "main", "state", json!({})).await;
    assert_eq!(state["version"], "2");
    assert_eq!(state["counter"], 1);
    assert_eq!(state["calls"], 1);
    assert_eq!(
        call(&updated_handle, "main", "increment", json!({})).await["counter"],
        2
    );
    select(&lab, &[]);
    let disabled = plan(&lab, Default::default());
    let mut transition = storage.configuration().begin_transition().unwrap();
    let bound = disabled.clone().bind_reload(&storage, &transition).unwrap();
    within(updated.shutdown()).await.unwrap();
    let current = launch(bound.activate().unwrap()).await;
    within(current.apply_reload(&candidate, &disabled, &mut transition))
        .await
        .unwrap();
    transition.commit().unwrap();
    assert!(current.plugins().status().packages.is_empty());
    within(current.shutdown()).await.unwrap();
    // Status handles retain the parent runtime and its database-backed services.
    drop((old, gate, recovered, updated_handle));
    drop(storage);
    assert!(
        database.upgrade().is_none(),
        "all database owners must drop"
    );
    select(&lab, &["main"]);
    let cold = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let cold_handle = cold.plugins();
    active(&cold_handle, "main").await;
    let state = call(&cold_handle, "main", "state", json!({})).await;
    assert_eq!(state["counter"], 2);
    assert_eq!(state["calls"], 1);
    within(cold.shutdown()).await.unwrap();
}

#[tokio::test]
async fn unpolled_application_shutdown_retains_real_plugin_call_until_join() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let parent = running.handle();
    let handle = running.plugins();
    active(&handle, "main").await;
    let gate = lab.0.join("release");
    let call = handle
        .call(
            "main",
            "hold_increment",
            json!({"gate":gate.to_str().unwrap()}),
        )
        .unwrap();
    until(|| gate.with_extension("entered").exists()).await;
    drop(running.shutdown());
    assert!(!handle.status().joined);
    assert!(matches!(
        handle.call("main", "increment", json!({})),
        Err(plugins::Error::Closed)
    ));
    std::fs::write(gate, b"release").unwrap();
    assert_eq!(
        within(call.wait()).await.unwrap().result.unwrap()["counter"],
        1
    );
    until(|| handle.status().joined && parent.status().joined).await;
    assert!(handle.status().packages[0].joined);
    assert_eq!(
        std::fs::read_to_string(lab.0.join("plugin-data/main/counter.json")).unwrap(),
        "1"
    );
}

fn command(socket: &std::path::Path, arguments: &[&str]) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .env_clear()
        .args(["admin", "--socket"])
        .arg(socket)
        .args(arguments)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    serde_json::from_slice(&output.stdout).unwrap()
}
fn active_cli(socket: &std::path::Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = command(socket, &["plugins", "status", "main"]);
        if status["packages"][0]["phase"] == "Active" {
            return;
        }
        assert!(Instant::now() < deadline, "{status}");
        thread::sleep(Duration::from_millis(5));
    }
}
#[test]
fn foreground_plugin_admin_binding_survives_joined_reload_and_cold_reopen() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let directory = super::admin::socket::Directory::new();
    let socket = directory.path();
    let control = socket.with_file_name("control");
    for round in 0..2 {
        let mut cmd = lab.command();
        cmd.arg("--release-home")
            .arg(&lab.0)
            .arg("--admin-socket")
            .arg(&socket)
            .arg("--control-socket")
            .arg(&control)
            .env("MAIN__VALUE", "11");
        let mut process = Process::spawn(&lab, cmd, "plugin-release");
        process.event("ready");
        active_cli(&socket);
        let response = command(&socket, &["plugins", "call", "main", "increment", "{}"]);
        assert_eq!(response["result"]["counter"], round + 1);
        if round == 0 {
            let old = command(&socket, &["plugins", "call", "main", "state", "{}"]);
            let mut config = lab.config();
            config["system"]["plugins"][0]["config"]["value"] = json!(9);
            lab.write("node.json", &config);
            assert_eq!(
                super::reload::control(&control, "reload")["result"],
                "applied"
            );
            super::reload::ready(&process);
            active_cli(&socket);
            let new = command(&socket, &["plugins", "call", "main", "state", "{}"]);
            assert_ne!(old["result"]["pid"], new["result"]["pid"]);
            assert_eq!(new["result"]["counter"], 1);
            assert_eq!(new["result"]["calls"], 1);
            assert_eq!(new["result"]["configuration"]["value"], 11);
            assert_eq!(
                command(
                    &socket,
                    &[
                        "plugins",
                        "call",
                        "main",
                        "host",
                        r#"{"operation":"find_config","arguments":{"path":["value"],"steps":["user"]}}"#
                    ]
                )["result"],
                json!({"found":false})
            );
        }
        process.signal(rustix::process::Signal::TERM);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);
    }
    assert_eq!(
        events(&lab)
            .iter()
            .filter(|e| e.starts_with("start:main:"))
            .count(),
        3
    );
    assert_eq!(
        events(&lab)
            .iter()
            .filter(|e| e.starts_with("stop:main:"))
            .count(),
        3
    );
}

#[tokio::test]
async fn disconnected_admin_call_keeps_its_effect_and_releases_reply_credit_after_settlement() {
    use tokio::io::AsyncWriteExt;
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let running = launch(
        plan(
            &lab,
            plugins::Limits {
                queued_calls: 1,
                frame_bytes: 4096,
                ..Default::default()
            },
        )
        .open()
        .unwrap(),
    )
    .await;
    let handle = running.plugins();
    active(&handle, "main").await;
    let directory = super::admin::socket::Directory::new();
    let socket = directory.path();
    let server = ae_node::admin::Listener::bind(&socket)
        .unwrap()
        .start_with_plugins(
            running.handle(),
            running.storage().configuration(),
            handle.clone(),
        );
    let gate = lab.0.join("admin-release");
    let arguments = serde_json::to_vec(&vec![
        "plugins".to_owned(),
        "call".into(),
        "main".into(),
        "hold_increment".into(),
        json!({"gate":gate.to_str().unwrap()}).to_string(),
    ])
    .unwrap();
    let mut client = tokio::net::UnixStream::connect(&socket).await.unwrap();
    client.write_u32(arguments.len() as u32).await.unwrap();
    client.write_all(&arguments).await.unwrap();
    until(|| gate.with_extension("entered").exists()).await;
    assert_eq!(
        std::fs::read_to_string(gate.with_extension("entered")).unwrap(),
        "1"
    );
    drop(client);
    server.stop_accepting();
    std::fs::write(&gate, b"release").unwrap();
    within(server.join()).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(lab.0.join("plugin-data/main/counter.json")).unwrap(),
        "1"
    );
    assert_eq!(handle.status().packages[0].completed, 1);
    // Both available count credits can now be accepted again. The disconnected
    // admin response did not leak its retained ticket or replay its operation.
    let gate = lab.0.join("local-release");
    let first = handle
        .call(
            "main",
            "hold_increment",
            json!({"gate":gate.to_str().unwrap()}),
        )
        .unwrap();
    until(|| gate.with_extension("entered").exists()).await;
    let second = handle.call("main", "increment", json!({})).unwrap();
    assert_eq!(first.id(), 2);
    assert_eq!(second.id(), 3);
    std::fs::write(&gate, b"release").unwrap();
    assert_eq!(
        within(first.wait()).await.unwrap().result.unwrap()["counter"],
        2
    );
    assert_eq!(
        within(second.wait()).await.unwrap().result.unwrap()["counter"],
        3
    );
    within(running.shutdown()).await.unwrap();
    assert!(handle.status().joined);
}
