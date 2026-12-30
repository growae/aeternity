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
    std::fs::write(dir.join("schema.json"),serde_json::to_vec(&json!({"$schema":"http://json-schema.org/draft-04/schema#","type":"object","properties":{"value":{"type":"integer","default":7},"journal":{"type":"string"},"mode":{"type":"string"}}})).unwrap()).unwrap();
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
    plan_with_environment(
        lab,
        limits,
        BTreeMap::from([("MAIN__VALUE".into(), "11".into())]),
        BTreeMap::new(),
    )
}
fn plan_with_environment(
    lab: &Lab,
    limits: plugins::Limits,
    environment: BTreeMap<String, String>,
    application_values: BTreeMap<String, Value>,
) -> application::Plan {
    let mut context =
        configuration::resolution::Context::new(configuration::resolution::Directories {
            home: lab.0.to_str().unwrap().into(),
            data: lab.0.join("plugin-data").to_str().unwrap().into(),
            log: lab.0.join("logs").to_str().unwrap().into(),
        })
        .unwrap();
    for (key, value) in application_values {
        context.set("main".into(), key, value).unwrap();
    }
    let mut options = application::Options::new(
        lab.0.clone(),
        lab.0.join("chain"),
        ae_node::http::DryRunConfig::new(
            PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
            lab.0.join("dry-run"),
        ),
    );
    options.plugin_limits = limits;
    options.plugin_environment = environment;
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
            history_layout: None,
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
        Some(&json!("$HOME/plugins"))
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
async fn deferred_plugin_failures_keep_independent_workers_available_until_shutdown() {
    let lab = lab();
    package(
        &lab,
        "blocked",
        "1",
        true,
        json!([{"name":"missing_fixture"}]),
    );
    package(&lab, "outer", "1", true, json!([{"name":"blocked"}]));
    package(&lab, "healthy", "1", true, json!([]));
    select(&lab, &["outer", "blocked", "missing_fixture", "healthy"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let parent = running.handle();
    let handle = running.plugins();
    active(&handle, "healthy").await;
    let snapshot = handle.status();
    assert_eq!(snapshot.packages.len(), 3);
    for name in ["blocked", "outer"] {
        let p = snapshot.packages.iter().find(|p| p.name == name).unwrap();
        assert_eq!(p.phase, Phase::Failed);
        assert_eq!(
            p.failure,
            Some(plugins::Error::DependencyFailed("missing_fixture".into()))
        );
        assert!(p.joined && p.process_id.is_none());
        assert_eq!((p.accepted, p.completed), (0, 0));
        assert!(matches!(
            handle.call(name, "state", json!({})),
            Err(plugins::Error::Unavailable)
        ));
    }
    assert!(
        matches!(handle.call("missing_fixture","state",json!({})),Err(plugins::Error::Missing(name)) if name=="missing_fixture")
    );
    assert!(parent.status().ready);
    assert_eq!(
        call(&handle, "healthy", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.is_err());
    let status = handle.status();
    assert!(status.joined && parent.status().joined && status.packages.iter().all(|p| p.joined));
    assert_eq!(
        status.failure,
        Some(plugins::Error::DependencyFailed("missing_fixture".into()))
    );
    let pid = snapshot
        .packages
        .iter()
        .find(|p| p.name == "healthy")
        .unwrap()
        .process_id
        .unwrap();
    assert_eq!(
        events(&lab),
        ["start", "call", "stop"].map(|event| format!("{event}:healthy:{pid}"))
    );
}

#[tokio::test]
async fn deferred_plugin_data_load_does_not_make_a_blocked_consumer_runnable() {
    let lab = lab();
    package(
        &lab,
        "data_only",
        "1",
        false,
        json!([{"name":"missing_fixture"}]),
    );
    package(&lab, "outer", "1", true, json!([{"name":"data_only"}]));
    select(&lab, &["data_only", "missing_fixture", "outer"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "outer" && p.phase == Phase::Failed)
    })
    .await;
    let status = handle.status();
    let data = status
        .packages
        .iter()
        .find(|p| p.name == "data_only")
        .unwrap();
    assert_eq!(data.phase, Phase::Data);
    assert!(data.process_id.is_none() && data.failure.is_none());
    let outer = status.packages.iter().find(|p| p.name == "outer").unwrap();
    assert_eq!(
        outer.failure,
        Some(plugins::Error::DependencyFailed("missing_fixture".into()))
    );
    assert!(outer.joined && outer.process_id.is_none() && running.handle().status().ready);
    assert!(within(running.shutdown()).await.is_err());
    assert!(events(&lab).is_empty());
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn deferred_plugin_replanning_after_installation_starts_in_dependency_order() {
    let lab = lab();
    package(
        &lab,
        "blocked",
        "1",
        true,
        json!([{"name":"missing_fixture"}]),
    );
    select(&lab, &["blocked", "missing_fixture"]);
    let pending = plan(&lab, Default::default());
    package(&lab, "missing_fixture", "1", true, json!([]));
    let running = launch(pending.open().unwrap()).await;
    let handle = running.plugins();
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "blocked" && p.phase == Phase::Failed)
    })
    .await;
    assert!(within(running.shutdown()).await.is_err());
    assert!(events(&lab).is_empty());
    drop(handle);

    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "blocked").await;
    assert_eq!(
        call(&handle, "missing_fixture", "state", json!({})).await["name"],
        "missing_fixture"
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    let journal = events(&lab);
    assert_eq!(journal.len(), 4);
    for (line, prefix) in journal.iter().zip([
        "start:missing_fixture:",
        "start:blocked:",
        "stop:blocked:",
        "stop:missing_fixture:",
    ]) {
        assert!(line.starts_with(prefix), "{line}");
    }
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

#[tokio::test]
async fn standalone_candidate_host_validation_keeps_checked_config_and_owner_lifetime() {
    async fn exchange(
        handle: &plugins::Handle,
        operation: &str,
        args: Value,
    ) -> Result<Value, plugins::Error> {
        let ticket = handle
            .call(
                "main",
                "host",
                json!({"operation":operation,"arguments":args}),
            )
            .unwrap();
        let id = ticket.id();
        let reply = within(ticket.wait()).await.unwrap();
        assert_eq!(reply.id, id);
        reply.result.clone()
    }
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let parent = running.handle();
    let handle = running.plugins();
    active(&handle, "main").await;
    let initial = call(&handle, "main", "state", json!({})).await;
    assert_eq!(initial["configuration"]["value"], 11);
    let pid = initial["pid"].clone();
    let cache = running.storage().configuration();
    // Ordinary accepted cache updates do not replace this worker. Candidate
    // validity must stay independent of a bad or absent configured raw map.
    for (round, configured) in [
        None,
        Some(json!([{"name":"main","config":{"value":"ordinary mismatch"}}])),
        Some(json!([])),
        Some(json!([{"name":"main","config":{"value":4}}])),
    ]
    .into_iter()
    .enumerate()
    {
        if let Some(configured) = configured {
            cache
                .update(
                    Configuration::from_value(json!({"system":{"plugins":configured}})).unwrap(),
                    false,
                    None,
                    || true,
                )
                .unwrap();
        }
        let before = cache.snapshot().unwrap();
        let checked = exchange(&handle, "check_config", json!({})).await;
        if matches!(round, 0 | 3) {
            assert_eq!(checked.unwrap()["value"], 11);
        } else {
            assert!(matches!(checked, Err(plugins::Error::Rejected(_))));
        }
        assert_eq!(
            host(
                &handle,
                "find_config",
                json!({"path":["value"],"steps":["schema_default"]})
            )
            .await,
            json!({"found":true,"value":7})
        );
        assert_eq!(
            host(
                &handle,
                "find_config",
                json!({"path":["value"],"steps":["user"]})
            )
            .await,
            json!({"found":false})
        );
        let candidate = json!({"value":5,"mode":"$HOME/candidate"});
        assert_eq!(
            exchange(
                &handle,
                "validate_config",
                json!({"candidate":candidate.clone()})
            )
            .await
            .unwrap(),
            candidate
        );
        assert_eq!(
            exchange(&handle, "validate_config", json!({"candidate":{}}))
                .await
                .unwrap(),
            json!({})
        );
        let invalid = exchange(
            &handle,
            "validate_config",
            json!({"candidate":{"value":"ordinary mismatch"}}),
        )
        .await;
        assert!(
            matches!(invalid, Err(plugins::Error::Rejected(ref message)) if message.contains("Configuration"))
        );
        let missing = exchange(&handle, "validate_config", json!({})).await;
        assert!(
            matches!(missing, Err(plugins::Error::Rejected(ref message)) if message.contains("Protocol"))
        );
        // The same real owner remains usable after both ordinary refusals.
        assert_eq!(
            exchange(&handle, "validate_config", json!({"candidate":{"value":6}}))
                .await
                .unwrap(),
            json!({"value":6})
        );
        assert_eq!(
            host(
                &handle,
                "find_config",
                json!({"path":["value"],"steps":["schema_default"]})
            )
            .await,
            json!({"found":true,"value":7})
        );
        let after = cache.snapshot().unwrap();
        assert_eq!(after.revision, before.revision);
        assert_eq!(
            after.configuration.user_map(),
            before.configuration.user_map()
        );
        let status = handle.status();
        assert_eq!(status.packages[0].phase, Phase::Active);
        assert_eq!(
            status.packages[0].process_id,
            pid.as_u64().map(|id| id as u32)
        );
    }
    let last = call(&handle, "main", "state", json!({})).await;
    assert_eq!(last["pid"], pid);
    assert_eq!(last["configuration"], initial["configuration"]);
    assert_eq!(last["counter"], 0);
    // Two state calls and four rounds of nine actual call/reply exchanges.
    assert_eq!(last["calls"], 38);
    let status = handle.status();
    assert_eq!(status.packages[0].accepted, 38);
    assert_eq!(status.packages[0].completed, 38);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(parent.status().joined);
    assert!(handle.status().joined);
    assert!(
        handle
            .status()
            .packages
            .iter()
            .all(|package| package.joined)
    );
    let journal = events(&lab);
    assert_eq!(journal.len(), 2);
    assert!(journal[0].starts_with("start:main:"));
    assert!(journal[1].starts_with("stop:main:"));
}

#[tokio::test]
async fn standalone_candidate_file_host_reconsults_without_replacing_worker_or_checked_state() {
    async fn exchange(handle: &plugins::Handle, args: Value) -> Result<Value, plugins::Error> {
        let ticket = handle
            .call(
                "main",
                "host",
                json!({"operation":"validate_config","arguments":args}),
            )
            .unwrap();
        let id = ticket.id();
        let reply = within(ticket.wait()).await.unwrap();
        assert_eq!(reply.id, id);
        reply.result.clone()
    }
    let fixture: Value = serde_json::from_str(include_str!(
        "../fixtures/erlang_plugin_candidate_validation.json"
    ))
    .unwrap();
    let optional = serde_json::to_vec(&fixture["schemas"]["optional"]).unwrap();
    let required = serde_json::to_vec(&fixture["schemas"]["required"]).unwrap();
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    let priv_dir = lab.0.join("plugins/main-1/priv");
    std::fs::create_dir(&priv_dir).unwrap();
    let selected = priv_dir.join("candidate.json");
    std::fs::write(&selected, &optional).unwrap();
    let absolute = lab.0.join("external.json");
    std::fs::write(&absolute, &required).unwrap();
    select(&lab, &["main"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let parent = running.handle();
    let handle = running.plugins();
    active(&handle, "main").await;
    let initial = call(&handle, "main", "state", json!({})).await;
    assert_eq!(initial["configuration"]["value"], 11);
    let pid = initial["pid"].clone();
    assert_eq!(host(&handle, "check_config", json!({})).await["value"], 11);
    let cache = running.storage().configuration();
    cache.update(Configuration::from_value(json!({"system":{"plugins":[{"name":"main","config":{"value":"ordinary mismatch"}}]}})).unwrap(), false, None, || true).unwrap();
    let before = cache.snapshot().unwrap();
    // File validation is independent of the configured raw map, environment11,
    // declared schema default7 and the existing checked-schema cache.
    assert_eq!(
        exchange(
            &handle,
            json!({"candidate":{},"schema_filename":"candidate.json"})
        )
        .await
        .unwrap(),
        json!({})
    );
    assert_eq!(
        exchange(
            &handle,
            json!({"candidate":{"number":5},"schema_filename":absolute.to_str().unwrap()})
        )
        .await
        .unwrap(),
        json!({"number":5})
    );
    std::fs::write(&selected, &required).unwrap();
    let missing_number = exchange(
        &handle,
        json!({"candidate":{},"schema_filename":"candidate.json"}),
    )
    .await;
    assert!(
        matches!(missing_number, Err(plugins::Error::Rejected(ref message)) if message.contains("Configuration"))
    );
    let literal = json!({"number":6,"label":"$HOME/candidate"});
    assert_eq!(
        exchange(
            &handle,
            json!({"candidate":literal.clone(),"schema_filename":"candidate.json"})
        )
        .await
        .unwrap(),
        literal
    );
    // Omitting a filename keeps the pre-existing declared-snapshot API.
    assert_eq!(
        exchange(&handle, json!({"candidate":{"value":5}}))
            .await
            .unwrap(),
        json!({"value":5})
    );
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":["value"],"steps":["schema_default"]})
        )
        .await,
        json!({"found":true,"value":7})
    );
    let missing_relative = exchange(
        &handle,
        json!({"candidate":{"number":5},"schema_filename":"missing.json"}),
    )
    .await;
    assert!(
        matches!(missing_relative, Err(plugins::Error::Rejected(ref message)) if message.contains("Io(NotFound)"))
    );
    let missing_absolute = exchange(&handle, json!({"candidate":{"number":5},"schema_filename":lab.0.join("missing.json").to_str().unwrap()})).await;
    assert!(
        matches!(missing_absolute, Err(plugins::Error::Rejected(ref message)) if message.contains("Io(NotFound)"))
    );
    std::fs::write(&selected, b"{").unwrap();
    let invalid_json = exchange(
        &handle,
        json!({"candidate":{},"schema_filename":"candidate.json"}),
    )
    .await;
    assert!(
        matches!(invalid_json, Err(plugins::Error::Rejected(ref message)) if message.contains("schema JSON"))
    );
    std::fs::write(&selected, &optional).unwrap();
    assert_eq!(
        exchange(
            &handle,
            json!({"candidate":{},"schema_filename":"candidate.json"})
        )
        .await
        .unwrap(),
        json!({})
    );
    let invalid_filename = exchange(&handle, json!({"candidate":{},"schema_filename":7})).await;
    assert!(
        matches!(invalid_filename, Err(plugins::Error::Rejected(ref message)) if message.contains("Protocol"))
    );
    let after = cache.snapshot().unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(
        after.configuration.user_map(),
        before.configuration.user_map()
    );
    let last = call(&handle, "main", "state", json!({})).await;
    assert_eq!(last["pid"], pid);
    assert_eq!(last["configuration"], initial["configuration"]);
    assert_eq!(last["counter"], 0);
    // Two state calls, check/find and ten candidate calls all use one owner.
    assert_eq!(last["calls"], 14);
    let status = handle.status();
    assert_eq!(status.packages[0].phase, Phase::Active);
    assert_eq!(
        status.packages[0].process_id,
        pid.as_u64().map(|id| id as u32)
    );
    assert_eq!(status.packages[0].accepted, 14);
    assert_eq!(status.packages[0].completed, 14);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(parent.status().joined);
    assert!(handle.status().joined);
    assert!(
        handle
            .status()
            .packages
            .iter()
            .all(|package| package.joined)
    );
    let journal = events(&lab);
    assert_eq!(journal.len(), 2);
    assert!(journal[0].starts_with("start:main:"));
    assert!(journal[1].starts_with("stop:main:"));
}
#[tokio::test]
async fn configured_file_host_publishes_only_successful_checks_and_preserves_worker() {
    async fn exchange(handle: &plugins::Handle, args: Value) -> Result<Value, plugins::Error> {
        request(handle, "check_config", args).await
    }
    async fn request(
        handle: &plugins::Handle,
        operation: &str,
        args: Value,
    ) -> Result<Value, plugins::Error> {
        let ticket = handle
            .call(
                "main",
                "host",
                json!({"operation":operation,"arguments":args}),
            )
            .unwrap();
        let id = ticket.id();
        let reply = within(ticket.wait()).await.unwrap();
        assert_eq!(reply.id, id);
        reply.result.clone()
    }
    async fn default(handle: &plugins::Handle, value: i64) {
        assert_eq!(
            host(
                handle,
                "find_config",
                json!({"path":["value"],"steps":["schema_default"]})
            )
            .await,
            json!({"found":true,"value":value})
        );
    }
    let schema = |value| json!({"$schema":"http://json-schema.org/draft-04/schema#","type":"object","properties":{"value":{"type":"integer","default":value}}});
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let priv_dir = lab.0.join("plugins/main-1/priv");
    std::fs::create_dir(&priv_dir).unwrap();
    let selected = priv_dir.join("checked.json");
    std::fs::write(&selected, serde_json::to_vec(&schema(99)).unwrap()).unwrap();
    let absolute = lab.0.join("external-check.json");
    std::fs::write(&absolute, serde_json::to_vec(&schema(222)).unwrap()).unwrap();
    let long_prefix = "P".repeat(129);
    let environment = BTreeMap::from([
        ("MAIN__VALUE".into(), "11".into()),
        ("__VALUE".into(), "21".into()),
        ("mixed_prefix__VALUE".into(), "22".into()),
        (format!("{long_prefix}__VALUE"), "23".into()),
    ]);
    let running = launch(
        plan_with_environment(
            &lab,
            Default::default(),
            environment,
            BTreeMap::from([("selected".into(), json!([["child", 31], ["", 32]]))]),
        )
        .open()
        .unwrap(),
    )
    .await;
    let parent = running.handle();
    let handle = running.plugins();
    active(&handle, "main").await;
    let initial = call(&handle, "main", "state", json!({})).await;
    assert_eq!(initial["configuration"]["value"], 11);
    let pid = initial["pid"].clone();
    let cache = running.storage().configuration();
    let original = cache.snapshot().unwrap();
    assert_eq!(exchange(&handle, json!({})).await.unwrap()["value"], 11);
    default(&handle, 7).await;
    let relative = |prefix| json!({"schema_filename":"checked.json","environment_prefix":prefix});
    // Caller prefix UNSET ignores the captured MAIN override; only a complete
    // successful check replaces the schema used by subsequent find_config.
    assert_eq!(
        exchange(&handle, relative("UNSET")).await.unwrap()["value"],
        1
    );
    default(&handle, 99).await;
    let mut limited = schema(101);
    limited["properties"]["value"]["maximum"] = json!(5);
    std::fs::write(&selected, serde_json::to_vec(&limited).unwrap()).unwrap();
    let environment_failure = exchange(&handle, relative("MAIN")).await;
    assert!(
        matches!(environment_failure, Err(plugins::Error::Rejected(ref s)) if s.contains("Configuration"))
    );
    default(&handle, 99).await;
    let missing = json!({"schema_filename":"missing.json","environment_prefix":"MAIN"});
    assert!(
        matches!(exchange(&handle, missing.clone()).await, Err(plugins::Error::Rejected(ref s)) if s.contains("Io(NotFound)"))
    );
    default(&handle, 99).await;
    std::fs::write(&selected, b"{").unwrap();
    assert!(
        matches!(exchange(&handle, relative("MAIN")).await, Err(plugins::Error::Rejected(ref s)) if s.contains("schema JSON"))
    );
    default(&handle, 99).await;
    let unchanged = cache.snapshot().unwrap();
    assert_eq!(unchanged.revision, original.revision);
    assert_eq!(
        unchanged.configuration.user_map(),
        original.configuration.user_map()
    );
    // Selection still precedes the missing file, and failed checks preserve
    // cache99. These are ordinary test-owned configuration updates.
    cache
        .update(
            Configuration::from_value(json!({"system":{"plugins":[]}})).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
    assert!(
        matches!(exchange(&handle, missing).await, Err(plugins::Error::Rejected(ref s)) if s.contains("NotConfigured"))
    );
    default(&handle, 99).await;
    cache.update(Configuration::from_value(json!({"system":{"plugins":[{"name":"main","config":{"value":"ordinary mismatch"}}]}})).unwrap(), false, None, || true).unwrap();
    std::fs::write(&selected, serde_json::to_vec(&schema(101)).unwrap()).unwrap();
    // MAIN's valid integer override must not repair an invalid raw user map.
    assert!(
        matches!(exchange(&handle, relative("MAIN")).await, Err(plugins::Error::Rejected(ref s)) if s.contains("Configuration"))
    );
    default(&handle, 99).await;
    cache
        .update(original.configuration.clone(), false, None, || true)
        .unwrap();
    let restored = cache.snapshot().unwrap();
    assert_eq!(
        exchange(&handle, relative("MAIN")).await.unwrap()["value"],
        11
    );
    default(&handle, 101).await;
    assert_eq!(
        exchange(
            &handle,
            json!({"schema_filename":absolute.to_str().unwrap(),"environment_prefix":"UNSET"})
        )
        .await
        .unwrap()["value"],
        1
    );
    default(&handle, 222).await;
    assert!(
        matches!(exchange(&handle, json!({"schema_filename":"checked.json"})).await, Err(plugins::Error::Rejected(ref s)) if s.contains("Protocol"))
    );
    assert!(
        matches!(exchange(&handle, json!({"schema_filename":"checked.json","environment_prefix":7})).await, Err(plugins::Error::Rejected(ref s)) if s.contains("Protocol"))
    );
    default(&handle, 222).await;
    for (prefix, value) in [("", 21), ("mixed-prefix", 22), (long_prefix.as_str(), 23)] {
        assert_eq!(
            exchange(&handle, relative(prefix)).await.unwrap()["value"],
            value
        );
        default(&handle, 101).await;
    }
    let mut untagged = schema(333);
    untagged.as_object_mut().unwrap().remove("$schema");
    untagged["properties"]["value"]["maximum"] = json!(5);
    std::fs::write(&selected, serde_json::to_vec(&untagged).unwrap()).unwrap();
    // The raw value passes, and MAIN=11 is ignored without root metadata.
    assert_eq!(
        exchange(&handle, relative("MAIN")).await.unwrap()["value"],
        1
    );
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":["value"],"steps":["schema_default"]})
        )
        .await,
        json!({"found":false})
    );
    // Direct root fallback remains available, including its appended default.
    untagged["value"] = json!({"properties":{"default":444},"default":555});
    std::fs::write(&selected, serde_json::to_vec(&untagged).unwrap()).unwrap();
    assert_eq!(
        exchange(&handle, relative("MAIN")).await.unwrap()["value"],
        1
    );
    default(&handle, 444).await;
    std::fs::write(&selected, b"{").unwrap();
    assert!(matches!(exchange(&handle, relative("MAIN")).await,
        Err(plugins::Error::Rejected(ref s)) if s.contains("schema JSON")));
    default(&handle, 444).await;
    let mut lookup_schema = schema(666);
    lookup_schema["default"] = json!(80);
    lookup_schema["properties"][""] = json!({"type":"object","default":82,
        "properties":{"leaf":{"type":"integer","default":81}}});
    std::fs::write(&selected, serde_json::to_vec(&lookup_schema).unwrap()).unwrap();
    assert_eq!(
        exchange(&handle, relative("UNSET")).await.unwrap()["value"],
        1
    );
    for (path, value) in [
        (json!([]), json!(80)),
        (json!([""]), json!(82)),
        (json!(["", "leaf"]), json!(81)),
    ] {
        assert_eq!(
            host(
                &handle,
                "find_config",
                json!({"path":path,"steps":["schema_default"]})
            )
            .await,
            json!({"found":true,"value":value})
        );
    }
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":[],"steps":["user",{"value":83}]})
        )
        .await,
        json!({"found":true,"value":83})
    );
    assert_eq!(
        host(&handle, "find_config", json!({"path":[],"steps":[]})).await,
        json!({"found":false})
    );
    let application = json!({"application":"main","path":["selected","child"]});
    for path in [json!([]), json!(["ignored"])] {
        assert_eq!(
            host(
                &handle,
                "find_config",
                json!({"path":path,"steps":[application.clone()]})
            )
            .await,
            json!({"found":true,"value":31})
        );
    }
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":[],"steps":[{"application":"main","path":["selected",""]}]})
        )
        .await,
        json!({"found":true,"value":32})
    );
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":["selected","child"],"steps":[{"application":"main"}]})
        )
        .await,
        json!({"found":true,"value":31})
    );
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":[],"steps":[{"value":84},application]})
        )
        .await,
        json!({"found":true,"value":84})
    );
    assert_eq!(
        host(
            &handle,
            "find_config",
            json!({"path":[],"steps":[{"application":"main","path":["absent"]},{"value":85}]})
        )
        .await,
        json!({"found":true,"value":85})
    );
    // Empty application keys remain a failed lookup, not whole-app access.
    assert!(
        matches!(request(&handle, "find_config", json!({"path":[],"steps":[{"application":"main","path":[]}]})).await,
        Err(plugins::Error::Rejected(ref s)) if s.contains("Resolution"))
    );
    assert!(
        matches!(request(&handle, "find_config", json!({"path":[],"steps":[{"application":"main","path":"selected"}]})).await,
        Err(plugins::Error::Rejected(ref s)) if s.contains("Protocol"))
    );
    for path in [json!([]), json!([""])] {
        assert!(
            matches!(request(&handle, "suggest_config", json!({"path":path,"value":1})).await,
            Err(plugins::Error::Rejected(ref s)) if s.contains("Protocol"))
        );
    }
    default(&handle, 666).await;
    // The old no-argument path still checks the declared snapshot and prefix.
    assert_eq!(exchange(&handle, json!({})).await.unwrap()["value"], 11);
    default(&handle, 7).await;
    let final_cache = cache.snapshot().unwrap();
    assert_eq!(final_cache.revision, restored.revision);
    assert_eq!(
        final_cache.configuration.user_map(),
        original.configuration.user_map()
    );
    let last = call(&handle, "main", "state", json!({})).await;
    assert_eq!(last["pid"], pid);
    assert_eq!(last["configuration"], initial["configuration"]);
    assert_eq!(last["counter"], 0);
    // Two state calls, nineteen checks, thirty-one lookups and two rejected suggestions.
    assert_eq!(last["calls"], 54);
    let status = handle.status();
    assert_eq!(status.packages[0].accepted, 54);
    assert_eq!(status.packages[0].completed, 54);
    assert_eq!(status.packages[0].phase, Phase::Active);
    assert_eq!(
        status.packages[0].process_id,
        pid.as_u64().map(|id| id as u32)
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(parent.status().joined);
    assert!(handle.status().joined);
    assert!(
        handle
            .status()
            .packages
            .iter()
            .all(|package| package.joined)
    );
    let journal = events(&lab);
    assert_eq!(journal.len(), 2);
    assert!(journal[0].starts_with("start:main:"));
    assert!(journal[1].starts_with("stop:main:"));
}

#[tokio::test]
async fn plugin_direct_scope_leaves_an_installed_grandchild_idle_until_selected() {
    let lab = lab();
    package(&lab, "outer", "1", true, json!([{"name":"bridge"}]));
    package(&lab, "bridge", "1", true, json!([{"name":"leaf"}]));
    package(&lab, "leaf", "1", true, json!([]));
    package(&lab, "healthy", "1", true, json!([]));
    select(&lab, &["outer", "healthy"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "healthy").await;
    let snapshot = handle.status();
    assert_eq!(snapshot.packages.len(), 3);
    for name in ["outer", "bridge"] {
        let item = snapshot.packages.iter().find(|p| p.name == name).unwrap();
        assert_eq!(item.phase, Phase::Failed);
        assert!(item.joined && item.process_id.is_none());
        assert_eq!(
            item.failure,
            Some(plugins::Error::DependencyFailed("leaf".into()))
        );
    }
    assert!(
        matches!(handle.call("leaf","state",json!({})),Err(plugins::Error::Missing(name)) if name=="leaf")
    );
    assert_eq!(
        call(&handle, "healthy", "increment", json!({})).await["counter"],
        1
    );
    assert!(running.handle().status().ready);
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().joined);
    drop(handle);

    // The same files can start when the bridge becomes an explicit root.
    select(&lab, &["outer", "bridge", "healthy"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "healthy").await;
    wait_for_plugin_start_results(&handle).await;
    for name in ["leaf", "bridge", "outer"] {
        assert_eq!(call(&handle, name, "state", json!({})).await["name"], name);
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn plugin_repeated_selection_keeps_one_worker_and_no_arbitrary_startup_map() {
    async fn ambiguous(handle: &plugins::Handle) {
        let ticket = handle
            .call(
                "main",
                "host",
                json!({"operation":"check_config","arguments":{}}),
            )
            .unwrap();
        let reply = within(ticket.wait()).await.unwrap();
        assert!(
            matches!(&reply.result,Err(plugins::Error::Rejected(reason)) if reason.contains("duplicate configured plugin"))
        );
    }
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    package(&lab, "healthy", "1", true, json!([{"name":"main"}]));
    let entries = json!([{"name":"main","config":{"value":1}},{"name":"healthy","config":{"value":9}},{"name":"main","config":{"value":2}}]);
    let mut config = lab.config();
    config["system"]["plugins"] = entries.clone();
    lab.write("node.json", &config);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "healthy").await;
    assert_eq!(handle.status().packages.len(), 2);
    let state = call(&handle, "main", "state", json!({})).await;
    assert_eq!(state["configuration"], json!({}));
    assert_eq!(
        call(&handle, "healthy", "state", json!({})).await["configuration"]["value"],
        9
    );
    let cache = running.storage().configuration();
    assert_eq!(
        cache
            .snapshot()
            .unwrap()
            .configuration
            .get(&["system", "plugins"]),
        Some(&entries)
    );
    let lookup = json!({"path":["value"],"steps":["schema_default"]});
    ambiguous(&handle).await;
    assert_eq!(
        host(&handle, "find_config", lookup.clone()).await,
        json!({"found":false})
    );
    // Repairing the raw list lets the explicit check publish its schema.
    // A later duplicate must leave the last successful schema intact.
    let replace = |entries: Value| {
        let patch = Configuration::from_value(json!({"system":{"plugins":entries}})).unwrap();
        cache.update(patch, false, None, || true).unwrap();
    };
    replace(json!([{"name":"main","config":{"value":3}},{"name":"healthy","config":{"value":9}}]));
    assert_eq!(host(&handle, "check_config", json!({})).await["value"], 11);
    replace(entries);
    ambiguous(&handle).await;
    assert_eq!(
        host(&handle, "find_config", lookup).await,
        json!({"found":true,"value":7})
    );
    assert_eq!(
        call(&handle, "main", "state", json!({})).await["pid"],
        state["pid"]
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_selected_version_starts_and_serves_with_invalid_inactive_packages() {
    let lab = lab();
    package(&lab, "main", "1.2", false, json!([]));
    std::fs::write(lab.0.join("plugins/main-1.2/schema.json"), b"{").unwrap();
    package(&lab, "main", "1.10", true, json!([]));
    package(&lab, "unused", "1", false, json!(false));
    select(&lab, &["main"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "main").await;
    let state = call(&handle, "main", "state", json!({})).await;
    assert_eq!(state["version"], "1.10");
    assert_eq!(state["configuration"]["value"], 11);
    assert_eq!(
        call(&handle, "main", "increment", json!({})).await["counter"],
        1
    );
    assert_eq!(handle.status().packages.len(), 1);
    assert!(
        matches!(handle.call("unused","state",json!({})),Err(plugins::Error::Missing(name)) if name=="unused")
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(handle.status().joined);
    let pid = state["pid"].as_u64().unwrap();
    assert_eq!(
        events(&lab),
        ["start", "call", "stop"].map(|event| format!("{event}:main:{pid}"))
    );
}

#[tokio::test]
async fn plugin_version_spelling_reaches_worker_and_status_unchanged() {
    let lab = lab();
    package(&lab, "main", "1.010", true, json!([]));
    package(
        &lab,
        "consumer",
        "1",
        true,
        json!([{"name":"main","version":"1.10"}]),
    );
    select(&lab, &["main", "consumer"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "consumer").await;
    let state = call(&handle, "main", "state", json!({})).await;
    assert_eq!(state["version"], "1.010");
    assert_eq!(state["configuration"]["value"], 11);
    let snapshot = handle.status();
    assert_eq!(snapshot.packages.len(), 2);
    let main = snapshot.packages.iter().find(|p| p.name == "main").unwrap();
    assert_eq!(main.version, "1.010");
    assert_eq!(
        call(&handle, "consumer", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(handle.status().packages.iter().all(|p| p.joined));
    let pid = state["pid"].as_u64().unwrap();
    let log = events(&lab);
    assert_eq!(
        log.iter()
            .filter(|entry| entry.ends_with(&format!(":main:{pid}")))
            .cloned()
            .collect::<Vec<_>>(),
        ["start", "stop"].map(|event| format!("{event}:main:{pid}"))
    );
}

fn select_with_declined_worker(lab: &Lab, names: &[&str]) {
    select(lab, names);
    let mut config = lab.config();
    let bad = names.iter().position(|name| *name == "bad").unwrap();
    config["system"]["plugins"][bad]["config"]["mode"] = json!("start_failed");
    lab.write("node.json", &config);
}

#[tokio::test]
async fn plugin_activation_path_preserves_loaded_data_and_failed_worker_cause() {
    let lab = lab();
    package(&lab, "bad", "1", true, json!([]));
    package(&lab, "worker", "1", true, json!([{"name":"bad"}]));
    package(&lab, "library", "1", false, json!([{"name":"worker"}]));
    package(&lab, "bridge", "1", false, json!([{"name":"library"}]));
    package(&lab, "main", "1", true, json!([{"name":"bridge"}]));
    package(&lab, "second", "1", true, json!([{"name":"library"}]));
    package(&lab, "healthy", "1", true, json!([]));
    select_with_declined_worker(&lab, &["main", "second", "library", "bad", "healthy"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "healthy").await;
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "bad" && p.joined)
    })
    .await;
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    assert_eq!(snapshot.packages.len(), 7);
    let status = |name: &str| snapshot.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(status("bad").failure, Some(plugins::Error::StartFailed));
    for name in ["library", "bridge"] {
        let data = status(name);
        assert_eq!(data.phase, Phase::Data);
        assert!(data.failure.is_none() && data.process_id.is_none() && !data.joined);
    }
    for name in ["worker", "main", "second"] {
        let blocked = status(name);
        assert_eq!(blocked.phase, Phase::Failed);
        assert_eq!(
            blocked.failure,
            Some(plugins::Error::DependencyFailed("bad".into()))
        );
        assert!(blocked.joined && blocked.process_id.is_none());
        assert!(matches!(
            handle.call(name, "state", json!({})),
            Err(plugins::Error::Unavailable)
        ));
    }
    assert!(running.handle().status().ready);
    assert_eq!(
        call(&handle, "healthy", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().packages.iter().all(|p| p.joined));
    let pid = status("healthy").process_id.unwrap();
    assert_eq!(
        events(&lab),
        ["start", "call", "stop"].map(|event| format!("{event}:healthy:{pid}"))
    );
}

#[tokio::test]
async fn plugin_activation_path_orders_runtime_and_missing_dependencies() {
    let lab = lab();
    package(&lab, "bad", "1", true, json!([]));
    package(&lab, "library", "1", false, json!([{"name":"bad"}]));
    package(
        &lab,
        "first",
        "1",
        true,
        json!([{"name":"library"},{"name":"missing"}]),
    );
    package(
        &lab,
        "second",
        "1",
        true,
        json!([{"name":"missing"},{"name":"library"}]),
    );
    select_with_declined_worker(&lab, &["first", "second", "bad", "missing"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "second" && p.joined)
    })
    .await;
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    for (name, cause) in [("first", "bad"), ("second", "missing")] {
        let p = snapshot.packages.iter().find(|p| p.name == name).unwrap();
        assert_eq!(p.phase, Phase::Failed);
        assert_eq!(
            p.failure,
            Some(plugins::Error::DependencyFailed(cause.into()))
        );
        assert!(p.joined && p.process_id.is_none());
    }
    assert!(within(running.shutdown()).await.is_err());
    assert!(events(&lab).is_empty());
}

#[tokio::test]
async fn plugin_activation_path_allows_consumers_with_healthy_data_dependencies() {
    let lab = lab();
    package(&lab, "healthy", "1", true, json!([]));
    package(&lab, "library", "1", false, json!([{"name":"healthy"}]));
    package(&lab, "main", "1", true, json!([{"name":"library"}]));
    select(&lab, &["main", "healthy"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "main").await;
    let snapshot = handle.status();
    assert_eq!(
        snapshot
            .packages
            .iter()
            .map(|p| (p.name.as_str(), p.phase))
            .collect::<Vec<_>>(),
        [
            ("healthy", Phase::Active),
            ("library", Phase::Data),
            ("main", Phase::Active)
        ]
    );
    assert_eq!(
        call(&handle, "main", "increment", json!({})).await["counter"],
        1
    );
    within(running.shutdown()).await.unwrap();
    assert!(
        handle
            .status()
            .packages
            .iter()
            .all(|p| p.joined && p.failure.is_none())
    );
}

async fn launch_reporting_plugins(
    lab: &Lab,
) -> (application::Running, ae_node::operational_log::Owner) {
    let logger = ae_node::operational_log::Owner::open(
        ae_node::operational_log::Settings {
            root: lab.0.join("output"),
            level: Some(ae_node::operational_log::Level::Info),
            hwm: None,
            history_layout: None,
        },
        ae_node::operational_log::Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let mut prepared = plan(lab, Default::default()).open().unwrap();
    prepared.configure_plugin_logging(Some(logger.handle()));
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();
    (running, logger)
}

async fn plugin_report_log(
    lab: &Lab,
    running: application::Running,
    logger: ae_node::operational_log::Owner,
) -> String {
    let handle = running.plugins();
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().joined && handle.status().packages.iter().all(|p| p.joined));
    within(logger.shutdown()).await.unwrap();
    std::fs::read_to_string(lab.0.join("output/aeternity.log")).unwrap()
}

#[tokio::test]
async fn plugin_lifecycle_report_missing_dependency_reaches_admin_and_log() {
    let lab = lab();
    package(&lab, "library", "1", false, json!([{"name":"missing"}]));
    package(&lab, "main", "1", true, json!([{"name":"library"}]));
    package(&lab, "healthy", "1", true, json!([]));
    select(&lab, &["main", "library", "missing", "healthy"]);
    let (running, logger) = launch_reporting_plugins(&lab).await;
    let handle = running.plugins();
    active(&handle, "healthy").await;
    let directory = super::admin::socket::Directory::new();
    let socket = directory.path();
    let server = ae_node::admin::Listener::bind(&socket)
        .unwrap()
        .start_with_plugins(
            running.handle(),
            running.storage().configuration(),
            handle.clone(),
        );
    let args = ae_node::admin::Arguments::parse([
        "--socket".into(),
        socket.as_os_str().to_owned(),
        "plugins".into(),
        "list".into(),
    ])
    .unwrap();
    let response = within(ae_node::admin::execute(args)).await.unwrap();
    assert!(response.success, "{}", response.text);
    let status: Value = serde_json::from_str(&response.text).unwrap();
    assert_eq!(
        status["failure"],
        plugins::Error::DependencyFailed("missing".into()).to_string()
    );
    assert_eq!(status["joined"], false);
    assert_eq!(status["closing"], false);
    assert_eq!(status["packages"][2]["failure"], status["failure"]);
    assert_eq!(status["packages"][1]["phase"], "Data");
    assert!(running.handle().status().ready);
    server.stop_accepting();
    within(server.join()).await.unwrap();
    let log = plugin_report_log(&lab, running, logger).await;
    assert_eq!(log.matches("plugin main failed:").count(), 1);
    assert!(
        log.lines()
            .any(|line| line.contains("plugin main failed:") && line.contains("missing"))
    );
    assert_eq!(log.matches("plugin healthy started").count(), 1);
    assert!(!log.contains("plugin library ") && !log.contains("plugin missing "));
}

#[tokio::test]
async fn plugin_lifecycle_report_declined_start_keeps_original_failure_and_logs_consumers() {
    let lab = lab();
    package(&lab, "bad", "1", true, json!([]));
    package(&lab, "worker", "1", true, json!([{"name":"bad"}]));
    package(&lab, "main", "1", true, json!([{"name":"worker"}]));
    select_with_declined_worker(&lab, &["main", "bad"]);
    let (running, logger) = launch_reporting_plugins(&lab).await;
    let handle = running.plugins();
    until(|| handle.status().packages.iter().all(|p| p.joined)).await;
    let status = handle.status();
    assert_eq!(status.failure, Some(plugins::Error::StartFailed));
    assert!(!status.joined && !status.closing && running.handle().status().ready);
    let log = plugin_report_log(&lab, running, logger).await;
    assert_eq!(handle.status().failure, status.failure);
    assert_eq!(log.matches("plugin bad failed:").count(), 1);
    for name in ["main", "worker"] {
        assert_eq!(
            log.lines()
                .filter(|line| line.contains(&format!("plugin {name} failed:"))
                    && line.contains("DependencyFailed")
                    && line.contains("bad"))
                .count(),
            1
        );
    }
    assert!(events(&lab).is_empty());
}

#[tokio::test]
async fn plugin_lifecycle_report_worker_exit_preserves_ready_consumer() {
    let lab = lab();
    package(&lab, "worker", "1", true, json!([]));
    package(&lab, "main", "1", true, json!([{"name":"worker"}]));
    select(&lab, &["main", "worker"]);
    let (running, logger) = launch_reporting_plugins(&lab).await;
    let handle = running.plugins();
    active(&handle, "main").await;
    assert!(handle.status().failure.is_none());
    let reply = within(handle.call("worker", "exit", json!({})).unwrap().wait())
        .await
        .unwrap();
    assert_eq!(reply.result, Err(plugins::Error::UnknownOutcome));
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "worker" && p.joined)
    })
    .await;
    let status = handle.status();
    assert!(status.failure.is_some() && !status.joined && !status.closing);
    assert_eq!(status.failure, status.packages[1].failure);
    assert_eq!(status.packages[0].phase, Phase::Active);
    assert_eq!(
        call(&handle, "main", "increment", json!({})).await["counter"],
        1
    );
    assert!(running.handle().status().ready);
    let log = plugin_report_log(&lab, running, logger).await;
    assert_eq!(log.matches("plugin worker started").count(), 1);
    assert_eq!(log.matches("plugin worker failed:").count(), 1);
    assert_eq!(log.matches("plugin main started").count(), 1);
    assert!(!log.contains("plugin main failed:"));
}

#[tokio::test]
async fn plugin_lifecycle_report_first_failure_survives_reverse_shutdown() {
    let lab = lab();
    package(&lab, "worker", "1", true, json!([]));
    package(&lab, "main", "1", true, json!([{"name":"worker"}]));
    select(&lab, &["main", "worker"]);
    let limits = plugins::Limits {
        call: Duration::from_secs(1),
        ..Default::default()
    };
    let running = launch(plan(&lab, limits).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "main").await;
    // The dependency fails first, but shutdown joins its consumer first.
    let gate = lab.0.join("never_released");
    let held = handle
        .call("worker", "hold_increment", json!({"gate":gate}))
        .unwrap();
    until(|| gate.with_extension("entered").exists()).await;
    assert_eq!(
        within(held.wait()).await.unwrap().result,
        Err(plugins::Error::UnknownOutcome)
    );
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "worker" && p.joined)
    })
    .await;
    let first = Some(plugins::Error::Timeout);
    assert_eq!(handle.status().failure, first);
    let later = handle.call("main", "exit", json!({})).unwrap();
    assert_eq!(
        within(later.wait()).await.unwrap().result,
        Err(plugins::Error::UnknownOutcome)
    );
    until(|| handle.status().packages.iter().all(|p| p.joined)).await;
    let status = handle.status();
    assert_eq!(status.failure, first);
    let consumer = status.packages.iter().find(|p| p.name == "main").unwrap();
    assert!(consumer.failure.is_some() && consumer.failure != first);
    let error = within(running.shutdown()).await.err().unwrap();
    assert_eq!(error.phase, "plugin shutdown");
    assert!(format!("{error:?}").contains("Timeout"), "{error}");
    let final_status = handle.status();
    assert!(final_status.joined && final_status.closing);
    assert_eq!(final_status.failure, first);
    assert_eq!(
        final_status
            .packages
            .iter()
            .find(|p| p.name == "main")
            .unwrap()
            .failure,
        consumer.failure
    );
}

async fn plugin_cache_headers(address: std::net::SocketAddr) -> (bool, bool) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    within(async {
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        stream.write_all(b"GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).await.unwrap();
        let mut headers = [httparse::EMPTY_HEADER; 64];
        let mut response = httparse::Response::new(&mut headers);
        let offset = response.parse(&bytes).unwrap().unwrap();
        assert_eq!(response.code, Some(200));
        assert_eq!(serde_json::from_slice::<Value>(&bytes[offset..]).unwrap()["height"], 0);
        let has = |name: &str| response.headers.iter().any(|header| header.name.eq_ignore_ascii_case(name));
        (has("etag"), has("expires"))
    }).await
}

async fn suggest_from_worker(
    handle: &plugins::Handle,
    path: Value,
    value: Value,
) -> Result<Value, plugins::Error> {
    let request = json!({"operation":"suggest_config","arguments":{"path":path,"value":value}});
    let ticket = handle.call("main", "host", request).unwrap();
    within(ticket.wait()).await.unwrap().result
}

#[tokio::test]
async fn plugin_runtime_config_live_http_cache_reaches_existing_listener() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let mut prepared = plan(&lab, Default::default()).open().unwrap();
    prepared.configure_plugin_logging(None);
    let mut running = prepared.launch().unwrap();
    let address = within(running.start_http()).await.unwrap()[0]
        .status()
        .address;
    let handle = running.plugins();
    active(&handle, "main").await;
    let worker = handle.status().packages[0].process_id.unwrap();
    let cache = running.storage().configuration();
    let before = cache.snapshot().unwrap();
    assert_eq!(plugin_cache_headers(address).await, (false, false));
    let path = json!(["http", "cache", "enabled"]);
    assert!(matches!(
        suggest_from_worker(&handle, path.clone(), json!("invalid")).await,
        Err(plugins::Error::Rejected(ref reason)) if reason.contains("Configuration")
    ));
    assert_eq!(cache.snapshot().unwrap().revision, before.revision);
    assert_eq!(plugin_cache_headers(address).await, (false, false));
    for (key, value) in [
        ("aged_blocks_time", json!(-1)),
        ("aged_blocks_cache_time", json!(23)),
        ("enabled", json!(true)),
    ] {
        assert_eq!(
            suggest_from_worker(&handle, json!(["http", "cache", key]), value)
                .await
                .unwrap(),
            json!({"applied":true})
        );
    }
    assert_eq!(plugin_cache_headers(address).await, (true, true));
    for (target, proposed) in [
        (path.clone(), json!(false)),
        (path, json!("invalid")),
        (json!(["http", "cache"]), json!(false)),
    ] {
        assert_eq!(
            suggest_from_worker(&handle, target, proposed)
                .await
                .unwrap(),
            json!({"applied":false})
        );
    }
    let after = cache.snapshot().unwrap();
    assert_eq!(after.revision, before.revision + 3);
    assert_eq!(
        after.configuration.user_map()["http"]["cache"],
        json!({"enabled":true,"aged_blocks_time":-1,"aged_blocks_cache_time":23})
    );
    assert_eq!(plugin_cache_headers(address).await, (true, true));
    assert_eq!(handle.status().packages[0].process_id, Some(worker));
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn plugin_runtime_config_existing_keys_precede_validation_and_restart_policy() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "main").await;
    let cache = running.storage().configuration();
    let before = cache.snapshot().unwrap();
    assert_eq!(
        suggest_from_worker(&handle, json!(["mempool", "tx_ttl"]), json!(42))
            .await
            .unwrap(),
        json!({"applied":true})
    );
    for path in [
        json!(["mempool", "tx_ttl"]),
        json!(["system", "dev_mode"]),
        json!(["http", "external", "port"]),
        json!(["chain", "persist"]),
    ] {
        assert_eq!(
            suggest_from_worker(&handle, path, json!("invalid"))
                .await
                .unwrap(),
            json!({"applied":false})
        );
    }
    assert!(matches!(
        suggest_from_worker(&handle,json!(["system","maintenance_mode"]),json!(true)).await,
        Err(plugins::Error::Rejected(ref reason)) if reason.contains("RestartRequired")
    ));
    let after = cache.snapshot().unwrap();
    assert_eq!(after.revision, before.revision + 1);
    assert_eq!(after.configuration.user_map()["mempool"]["tx_ttl"], 42);
    assert_eq!(
        after.configuration.user_map()["system"],
        before.configuration.user_map()["system"]
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn plugin_runtime_config_development_flag_is_independent_of_offline_mode() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let mut config = lab.config();
    config["system"].as_object_mut().unwrap().remove("dev_mode");
    lab.write("node.json", &config);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "main").await;
    let cache = running.storage().configuration();
    assert_eq!(host(&handle, "mode", json!({})).await, "offline");
    assert_eq!(host(&handle, "is_dev_mode", json!({})).await, false);
    for (patch, expected) in [
        (json!({"fork_management":{"network_id":"ae_dev"}}), true),
        (json!({"system":{"dev_mode":false}}), false),
        (json!({"system":{"dev_mode":true}}), true),
    ] {
        cache
            .update(
                Configuration::from_value(patch).unwrap(),
                false,
                None,
                || true,
            )
            .unwrap();
        assert_eq!(host(&handle, "is_dev_mode", json!({})).await, expected);
        assert_eq!(host(&handle, "mode", json!({})).await, "offline");
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn plugin_mixed_catalog_starts_selected_workers_alongside_legacy_bundles() {
    let lab = lab();
    package(&lab, "main", "01.10", true, json!([]));
    package(&lab, "worker", "1", true, json!([{"name":"main"}]));
    select(&lab, &["worker"]);
    let root = lab.0.join("plugins");
    for dir in ["unused-3/ebin", "main-1.2/ebin"] {
        std::fs::create_dir_all(root.join(dir)).unwrap();
    }
    for file in ["archived-4.ez", "main-1.10.ez"] {
        std::fs::write(root.join(file), b"opaque archive").unwrap();
    }
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "worker").await;
    let snapshot = handle.status();
    assert_eq!(snapshot.packages.len(), 2);
    assert!(snapshot.packages.iter().all(|p| p.phase == Phase::Active));
    assert_eq!(
        call(&handle, "main", "state", json!({})).await["version"],
        "01.10"
    );
    assert_eq!(
        call(&handle, "worker", "increment", json!({})).await["counter"],
        1
    );
    assert!(running.handle().status().ready);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(
        handle
            .status()
            .packages
            .iter()
            .all(|p| p.joined && p.failure.is_none())
    );
    let log = events(&lab);
    assert_eq!(log.len(), 3);
    for (line, event) in log
        .iter()
        .zip(["start:worker:", "call:worker:", "stop:worker:"])
    {
        assert!(line.starts_with(event));
    }
    assert_eq!(
        std::fs::read(root.join("main-1.10.ez")).unwrap(),
        b"opaque archive"
    );
}

fn alias_schema(default: i64) -> Value {
    json!({
        "$schema":"http://json-schema.org/draft-04/schema#","type":"object",
        "properties":{
            "log-level":{"type":"integer","default":default},
            "log_level":{"type":"string"}
        }
    })
}

#[tokio::test]
async fn plugin_environment_alias_worker_rechecks_preserve_raw_user_and_last_good_schema() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let dir = lab.0.join("plugins/main-1");
    std::fs::write(
        dir.join("schema.json"),
        serde_json::to_vec(&alias_schema(5)).unwrap(),
    )
    .unwrap();
    std::fs::create_dir(dir.join("priv")).unwrap();
    std::fs::write(
        dir.join("priv/check.json"),
        serde_json::to_vec(&alias_schema(101)).unwrap(),
    )
    .unwrap();
    let mut user = lab.config();
    user["system"]["plugins"][0]["config"]["log-level"] = json!(8);
    user["system"]["plugins"][0]["config"]["log_level"] = json!("old");
    lab.write("node.json", &user);
    let environment = BTreeMap::from([
        ("MAIN__LOG_LEVEL".into(), "007".into()),
        ("INVALID__LOG_LEVEL".into(), "invalid".into()),
        ("Mixed_Prefix__LOG_LEVEL".into(), "019".into()),
    ]);
    let running = launch(
        plan_with_environment(&lab, Default::default(), environment, BTreeMap::new())
            .open()
            .unwrap(),
    )
    .await;
    let handle = running.plugins();
    active(&handle, "main").await;
    let cache = running.storage().configuration();
    let before = cache.snapshot().unwrap();
    let initial = call(&handle, "main", "state", json!({})).await;
    assert_eq!(initial["configuration"]["log-level"], 7);
    assert_eq!(initial["configuration"]["log_level"], "007");
    let check = |prefix| json!({"operation":"check_config","arguments":{"schema_filename":"check.json","environment_prefix":prefix}});
    let invalid = handle.call("main", "host", check("INVALID")).unwrap();
    assert!(
        matches!(within(invalid.wait()).await.unwrap().result, Err(plugins::Error::Rejected(ref reason)) if reason.contains("Environment"))
    );
    let lookup = json!({"path":["log-level"],"steps":["schema_default"]});
    assert_eq!(
        host(&handle, "find_config", lookup.clone()).await,
        json!({"found":true,"value":5})
    );
    let updated = call(&handle, "main", "host", check("Mixed-Prefix")).await;
    assert_eq!(updated["log-level"], 19);
    assert_eq!(updated["log_level"], "019");
    assert_eq!(
        host(&handle, "find_config", lookup).await,
        json!({"found":true,"value":101})
    );
    let after = cache.snapshot().unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(
        after.configuration.user_map()["system"]["plugins"],
        user["system"]["plugins"]
    );
    assert_eq!(
        call(&handle, "main", "state", json!({})).await["pid"],
        initial["pid"]
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[test]
fn plugin_environment_alias_foreground_uses_declared_prefix_across_reload() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let dir = lab.0.join("plugins/main-1");
    let manifest = dir.join("plugin.json");
    let mut spec: Value = serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
    spec["configuration"]["environment_prefix"] = json!("Mixed-Prefix");
    std::fs::write(&manifest, serde_json::to_vec(&spec).unwrap()).unwrap();
    std::fs::write(
        dir.join("schema.json"),
        serde_json::to_vec(&alias_schema(5)).unwrap(),
    )
    .unwrap();
    let directory = super::admin::socket::Directory::new();
    let socket = directory.path();
    let control = socket.with_file_name("control");
    let mut cmd = lab.command();
    cmd.arg("--release-home")
        .arg(&lab.0)
        .arg("--admin-socket")
        .arg(&socket)
        .arg("--control-socket")
        .arg(&control)
        .env("Mixed_Prefix__LOG_LEVEL", "019")
        .env("MIXED_PREFIX__LOG_LEVEL", "4");
    let mut process = Process::spawn(&lab, cmd, "plugin-aliases");
    process.event("ready");
    active_cli(&socket);
    let state = || command(&socket, &["plugins", "call", "main", "state", "{}"])["result"].clone();
    let first = state();
    let mut config = lab.config();
    config["system"]["plugins"][0]["config"]["log-level"] = json!(8);
    config["system"]["plugins"][0]["config"]["log_level"] = json!("old");
    lab.write("node.json", &config);
    assert_eq!(
        super::reload::control(&control, "reload")["result"],
        "applied"
    );
    super::reload::ready(&process);
    active_cli(&socket);
    let second = state();
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
    process.wait(true);
    assert_ne!(first["pid"], second["pid"]);
    for worker in [first, second] {
        assert_eq!(worker["configuration"]["log-level"], 19);
        assert_eq!(worker["configuration"]["log_level"], "019");
    }
}

#[test]
fn plugin_operator_environment_foreground_retains_release_snapshot_until_reopen() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([]));
    select(&lab, &["main"]);
    let write_operator = |delay: u32| {
        std::fs::write(lab.0.join("startup.config"),
            r#"[{main,[{base_delay,DELAY},{policy,[{tick,{'$value',"$env(base_delay)"}},{tick,42}]},
             {enabled,false},{windows,[1,2,3]}]},
             {aecore,[{network_id,<<"ae_dev">>}]},{other,[{extra,9}]}]."#.replace("DELAY",&delay.to_string())).unwrap();
    };
    write_operator(13);
    let directory = super::admin::socket::Directory::new();
    let socket = directory.path();
    let control = socket.with_file_name("control");
    let read = |app: &str, path: &[&str]| {
        let input = json!({"operation":"find_config","arguments":{
            "path":["value"],"steps":["user",{"application":app,"path":path},{"value":88}]
        }});
        command(
            &socket,
            &["plugins", "call", "main", "host", &input.to_string()],
        )["result"]
            .clone()
    };
    let mut results = Vec::new();
    for round in 0..2 {
        let mut cmd = lab.command();
        cmd.arg("--release-home")
            .arg(&lab.0)
            .args(["-config", "startup", "--admin-socket"])
            .arg(&socket)
            .arg("--control-socket")
            .arg(&control);
        let mut process = Process::spawn(&lab, cmd, "plugin-operator");
        process.event("ready");
        active_cli(&socket);
        results.push(read("main", &["policy", "tick"]));
        if round == 0 {
            results.push(read("main", &["enabled"]));
            results.push(read("main", &["windows"]));
            results.push(read("main", &["missing"]));
            results.push(read("aecore", &["network_id"]));
            results.push(read("other", &["extra"]));
            write_operator(27);
            let mut config = lab.config();
            config["system"]["plugins"][0]["config"]["value"] = json!(9);
            lab.write("node.json", &config);
            assert_eq!(
                super::reload::control(&control, "reload")["result"],
                "applied"
            );
            super::reload::ready(&process);
            active_cli(&socket);
            results.push(read("main", &["policy", "tick"]));
        }
        process.signal(rustix::process::Signal::TERM);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);
    }
    let expected = [
        json!(13),
        json!(false),
        json!([1, 2, 3]),
        json!(88),
        json!("ae_dev"),
        json!(88),
        json!(13),
        json!(27),
    ];
    assert_eq!(
        results,
        expected.map(|value| json!({"found":true,"value":value}))
    );
}

#[tokio::test]
async fn plugin_descriptor_selection_activates_the_latest_dependency_and_serves_all_roots() {
    let lab = lab();
    package(&lab, "main", "1.10", true, json!([]));
    package(&lab, "worker", "1", true, json!([{"name":"main"}]));
    package(&lab, "other", "1", true, json!([]));
    select(&lab, &["worker", "other"]);
    let root = lab.0.join("plugins");
    let damaged = [("main-1.010", ""), ("main-1.2", "{"), ("unused-1", "{} {}")];
    for (name, bytes) in damaged {
        let directory = root.join(name);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("plugin.json"), bytes).unwrap();
    }
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    for name in ["worker", "other"] {
        active(&handle, name).await;
        assert_eq!(
            call(&handle, name, "increment", json!({})).await["counter"],
            1
        );
    }
    assert_eq!(
        call(&handle, "main", "state", json!({})).await["version"],
        "1.10"
    );
    assert_eq!(handle.status().packages.len(), 3);
    assert!(
        handle
            .status()
            .packages
            .iter()
            .all(|p| p.phase == Phase::Active)
    );
    assert!(
        matches!(handle.call("unused","state",json!({})),Err(plugins::Error::Missing(name)) if name=="unused")
    );
    assert!(running.handle().status().ready);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(
        handle
            .status()
            .packages
            .iter()
            .all(|p| p.joined && p.failure.is_none())
    );
    for (name, bytes) in damaged {
        assert_eq!(
            std::fs::read_to_string(root.join(name).join("plugin.json")).unwrap(),
            bytes
        );
    }
}

fn mark_optional_applications(lab: &Lab, package: &str, names: &[&str]) {
    let path = lab.0.join(format!("plugins/{package}-1/plugin.json"));
    let mut manifest: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    manifest["optional_applications"] = json!(names);
    std::fs::write(path, serde_json::to_vec(&manifest).unwrap()).unwrap();
}

#[tokio::test]
async fn plugin_optional_application_is_local_to_each_consumer() {
    let lab = lab();
    for name in ["main", "worker"] {
        package(&lab, name, "1", true, json!([{"name":"missing"}]));
    }
    mark_optional_applications(&lab, "worker", &["missing"]);
    package(&lab, "healthy", "1", true, json!([]));
    select(&lab, &["main", "worker", "missing", "healthy"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "healthy").await;
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    let status = |name: &str| snapshot.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(snapshot.packages.len(), 3);
    assert_eq!(
        status("main").failure,
        Some(plugins::Error::DependencyFailed("missing".into()))
    );
    assert!(status("main").joined && status("main").process_id.is_none());
    assert_eq!(status("worker").phase, Phase::Active);
    assert_eq!(
        call(&handle, "worker", "increment", json!({})).await["counter"],
        1
    );
    assert!(running.handle().status().ready);
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().packages.iter().all(|p| p.joined));
    assert!(events(&lab).iter().all(|event| !event.contains(":main:")));
}

#[tokio::test]
async fn plugin_optional_application_uses_the_active_set_for_auto_staged_dependencies() {
    for runnable in [false, true] {
        let lab = lab();
        package(&lab, "library", "1", runnable, json!([{"name":"extra"}]));
        mark_optional_applications(&lab, "library", &["extra"]);
        package(&lab, "main", "1", true, json!([{"name":"library"}]));
        // Present on disk but only a transitive dependency, outside the
        // loader's staged set. Neither its descriptor nor its worker is used.
        package(&lab, "extra", "1", false, json!(false));
        select(&lab, &["main"]);
        let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
        let handle = running.plugins();
        until(|| {
            handle
                .status()
                .packages
                .iter()
                .all(|p| matches!(p.phase, Phase::Active | Phase::Data | Phase::Failed))
        })
        .await;
        let snapshot = handle.status();
        assert_eq!(snapshot.packages.len(), 2);
        let library = snapshot
            .packages
            .iter()
            .find(|p| p.name == "library")
            .unwrap();
        assert_eq!(
            library.phase,
            if runnable { Phase::Active } else { Phase::Data }
        );
        assert!(snapshot.packages.iter().all(|p| p.failure.is_none()));
        assert_eq!(
            call(&handle, "main", "increment", json!({})).await["counter"],
            1
        );
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(handle.status().packages.iter().all(|p| p.joined));
    }
}

#[tokio::test]
async fn plugin_optional_application_keeps_the_first_actual_start_failure() {
    let lab = lab();
    package(&lab, "bad", "1", true, json!([]));
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"missing"},{"name":"bad"}]),
    );
    mark_optional_applications(&lab, "main", &["missing", "bad"]);
    package(
        &lab,
        "worker",
        "1",
        true,
        json!([{"name":"missing"},{"name":"absent"}]),
    );
    mark_optional_applications(&lab, "worker", &["missing"]);
    package(&lab, "healthy", "1", true, json!([]));
    select_with_declined_worker(
        &lab,
        &["main", "worker", "missing", "absent", "bad", "healthy"],
    );
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "healthy").await;
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    let status = |name: &str| snapshot.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(status("bad").failure, Some(plugins::Error::StartFailed));
    for (name, cause) in [("main", "bad"), ("worker", "absent")] {
        let p = status(name);
        assert_eq!(
            p.failure,
            Some(plugins::Error::DependencyFailed(cause.into()))
        );
        assert!(p.joined && p.process_id.is_none());
    }
    assert_eq!(
        call(&handle, "healthy", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_host_application_starts_workers_without_staging_runtime_bundles() {
    let lab = lab();
    for name in ["kernel", "stdlib"] {
        package(&lab, name, "1", false, json!(false));
    }
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"kernel"},{"name":"stdlib"},{"name":"worker"}]),
    );
    package(
        &lab,
        "worker",
        "1",
        true,
        json!([{"name":"stdlib"},{"name":"kernel"}]),
    );
    select(&lab, &["main"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "main").await;
    let snapshot = handle.status();
    assert_eq!(snapshot.packages.len(), 2);
    for name in ["main", "worker"] {
        let p = snapshot.packages.iter().find(|p| p.name == name).unwrap();
        assert_eq!(p.phase, Phase::Active);
        assert!(p.process_id.is_some() && p.failure.is_none());
        assert_eq!(
            call(&handle, name, "increment", json!({})).await["counter"],
            1
        );
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_host_application_supports_a_staged_data_dependency() {
    let lab = lab();
    package(&lab, "main", "1", true, json!([{"name":"library"}]));
    package(
        &lab,
        "library",
        "1",
        false,
        json!([{"name":"kernel"},{"name":"stdlib"}]),
    );
    select(&lab, &["main"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .all(|p| matches!(p.phase, Phase::Active | Phase::Data | Phase::Failed))
    })
    .await;
    let snapshot = handle.status();
    let status = |name: &str| snapshot.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(status("library").phase, Phase::Data);
    assert_eq!(status("main").phase, Phase::Active);
    assert_eq!(
        call(&handle, "main", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_host_application_retains_real_dependency_errors_and_optional_omissions() {
    let lab = lab();
    package(&lab, "bad", "1", true, json!([{"name":"stdlib"}]));
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"kernel"},{"name":"bad"},{"name":"stdlib"}]),
    );
    package(
        &lab,
        "worker",
        "1",
        true,
        json!([{"name":"kernel"},{"name":"missing"},{"name":"stdlib"}]),
    );
    mark_optional_applications(&lab, "worker", &["missing"]);
    select_with_declined_worker(&lab, &["main", "bad", "missing", "worker"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    active(&handle, "worker").await;
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    let status = |name: &str| snapshot.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(snapshot.packages.len(), 3);
    assert_eq!(status("bad").failure, Some(plugins::Error::StartFailed));
    assert_eq!(
        status("main").failure,
        Some(plugins::Error::DependencyFailed("bad".into()))
    );
    assert!(status("main").process_id.is_none() && status("main").joined);
    assert_eq!(
        call(&handle, "worker", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_missing_dependencies_reports_one_complete_plan_error_then_recovers() {
    let lab = lab();
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"library"},{"name":"zebra"},{"name":"alpha"}]),
    );
    package(
        &lab,
        "library",
        "1",
        false,
        json!([{"name":"hidden"},{"name":"zebra"}]),
    );
    package(
        &lab,
        "worker",
        "1",
        true,
        json!([{"name":"middling"},{"name":"alpha"}]),
    );
    let failed_plan = |names: &[&str], detail: &str| {
        select(&lab, names);
        let context =
            configuration::resolution::Context::new(configuration::resolution::Directories {
                home: lab.0.to_str().unwrap().into(),
                data: lab.0.join("plugin-data").to_str().unwrap().into(),
                log: lab.0.join("logs").to_str().unwrap().into(),
            })
            .unwrap();
        let options = application::Options::new(
            lab.0.clone(),
            lab.0.join("chain"),
            ae_node::http::DryRunConfig::new(
                PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
                lab.0.join("dry-run"),
            ),
        );
        let error = application::Plan::load(
            &Configuration::from_value(lab.config()).unwrap(),
            Arc::new(context),
            &configuration::execution::Specification::from_value(&profile::default_value())
                .unwrap(),
            options,
        )
        .err()
        .unwrap();
        assert_eq!(error.phase, "plugin planning");
        assert_eq!(error.detail(), detail);
        assert!(events(&lab).is_empty());
    };
    // The direct and transitive references to zebra coincide. The
    // library's other dependency is first reported when it is a root.
    let failed = r#"MissingDependencies(["alpha", "middling", "zebra"])"#;
    failed_plan(&["main", "worker"], failed);
    failed_plan(&["worker", "main"], failed);
    failed_plan(
        &["main", "worker", "library"],
        r#"MissingDependencies(["alpha", "hidden", "middling", "zebra"])"#,
    );
    package(&lab, "alpha", "1", false, json!([]));
    failed_plan(
        &["main", "worker"],
        r#"MissingDependencies(["middling", "zebra"])"#,
    );
    package(&lab, "middling", "1", false, json!([]));
    failed_plan(&["main", "worker"], r#"Missing("zebra")"#);
    package(&lab, "zebra", "1", false, json!([]));
    package(&lab, "hidden", "1", false, json!([]));
    select(&lab, &["main", "worker", "hidden"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    for name in ["main", "worker"] {
        active(&handle, name).await;
        assert_eq!(
            call(&handle, name, "increment", json!({})).await["counter"],
            1
        );
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

// Independent roots can publish readiness in either order. A test checking
// all siblings must observe each startup result before taking its snapshot.
async fn wait_for_plugin_start_results(handle: &plugins::Handle) {
    until(|| {
        handle.status().packages.iter().all(|p| {
            matches!(p.phase, Phase::Active | Phase::Data)
                || (matches!(p.phase, Phase::Failed | Phase::Joined) && p.joined)
        })
    })
    .await;
}

fn hold_plugin_starts(lab: &Lab, names: &[&str]) {
    let mut config = lab.config();
    for entry in config["system"]["plugins"].as_array_mut().unwrap() {
        if names.contains(&entry["name"].as_str().unwrap()) {
            entry["config"]["mode"] = json!("hold_start");
        }
    }
    lab.write("node.json", &config);
}

fn release_plugin(lab: &Lab, name: &str, decline: bool) {
    if decline {
        std::fs::write(lab.0.join(format!("{name}.decline")), b"decline").unwrap();
    }
    std::fs::write(lab.0.join(format!("{name}.release")), b"release").unwrap();
}

async fn while_plugin_starts_held(
    lab: &Lab,
    handle: &plugins::Handle,
    gates: &[&str],
    active_name: &str,
) {
    // The worker writes its marker before Ready and cannot proceed without
    // the release file. The deadline bounds a regression that would deadlock.
    let observed = tokio::time::timeout(Duration::from_secs(4), async {
        until(|| {
            gates
                .iter()
                .all(|name| lab.0.join(format!("{name}.entered")).exists())
        })
        .await;
        active(handle, active_name).await;
    })
    .await;
    if observed.is_err() {
        for name in gates {
            release_plugin(lab, name, false);
        }
        panic!("independent plugin {active_name} did not activate while {gates:?} were held");
    }
    let snapshot = handle.status();
    for name in gates {
        let status = snapshot.packages.iter().find(|p| p.name == *name).unwrap();
        assert_eq!(status.phase, Phase::Starting);
        assert!(status.process_id.is_some());
    }
}

#[tokio::test]
async fn plugin_parallel_activation_serves_other_branches_with_shared_and_optional_dependencies() {
    let lab = lab();
    for name in ["slow", "second", "fast"] {
        package(&lab, name, "1", true, json!([]));
    }
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"slow"},{"name":"second"}]),
    );
    mark_optional_applications(&lab, "main", &["slow"]);
    package(&lab, "other", "1", true, json!([{"name":"second"}]));
    package(&lab, "side", "1", true, json!([{"name":"fast"}]));
    select(&lab, &["main", "other", "slow", "second", "fast", "side"]);
    hold_plugin_starts(&lab, &["slow", "second"]);
    // Use the exact package and edge counts and one full frame per I/O
    // direction. Parallel startup shares the same global credit pools.
    let limits = plugins::Limits {
        active_packages: 6,
        dependency_edges: 4,
        frame_bytes: 32_768,
        total_frame_bytes: 4 * (32_768 + 4),
        queued_calls: 1,
        ..Default::default()
    };
    let running = launch(plan(&lab, limits).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(&lab, &handle, &["slow", "second"], "side").await;
    assert_eq!(
        call(&handle, "side", "increment", json!({})).await["counter"],
        1
    );
    for name in ["main", "other"] {
        assert!(matches!(
            handle.call(name, "state", json!({})),
            Err(plugins::Error::Unavailable)
        ));
    }
    release_plugin(&lab, "second", false);
    while_plugin_starts_held(&lab, &handle, &["slow"], "other").await;
    assert_eq!(
        call(&handle, "other", "increment", json!({})).await["counter"],
        1
    );
    let status = handle.status();
    let main = status.packages.iter().find(|p| p.name == "main").unwrap();
    assert_eq!(main.phase, Phase::Prepared);
    assert!(main.process_id.is_none() && main.failure.is_none());
    release_plugin(&lab, "slow", false);
    active(&handle, "main").await;
    assert_eq!(
        call(&handle, "main", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    let snapshot = handle.status();
    assert!(snapshot.joined && snapshot.failure.is_none());
    assert_eq!(snapshot.packages.len(), 6);
    assert!(snapshot.packages.iter().all(|p| p.joined));
    let rows = events(&lab);
    let index = |event: &str, name: &str| {
        let prefix = format!("{event}:{name}:");
        assert_eq!(
            rows.iter().filter(|row| row.starts_with(&prefix)).count(),
            1
        );
        rows.iter()
            .position(|row| row.starts_with(&prefix))
            .unwrap()
    };
    for (dependency, consumer) in [
        ("second", "main"),
        ("slow", "main"),
        ("second", "other"),
        ("fast", "side"),
    ] {
        assert!(index("start", dependency) < index("start", consumer));
        assert!(index("stop", consumer) < index("stop", dependency));
    }
}

#[tokio::test]
async fn plugin_parallel_activation_distinguishes_early_absence_from_nested_decline() {
    let lab = lab();
    package(&lab, "slow", "1", true, json!([]));
    package(&lab, "library", "1", false, json!([{"name":"slow"}]));
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"library"},{"name":"missing"}]),
    );
    package(
        &lab,
        "early",
        "1",
        true,
        json!([{"name":"missing"},{"name":"library"}]),
    );
    package(&lab, "fast", "1", true, json!([]));
    select(&lab, &["main", "early", "slow", "missing", "fast"]);
    hold_plugin_starts(&lab, &["slow"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(&lab, &handle, &["slow"], "fast").await;
    let before = handle.status();
    let early = before.packages.iter().find(|p| p.name == "early").unwrap();
    assert_eq!(
        early.failure,
        Some(plugins::Error::DependencyFailed("missing".into()))
    );
    assert!(early.joined && early.process_id.is_none());
    let main = before.packages.iter().find(|p| p.name == "main").unwrap();
    assert!(main.failure.is_none() && main.process_id.is_none() && main.phase == Phase::Prepared);
    release_plugin(&lab, "slow", true);
    wait_for_plugin_start_results(&handle).await;
    let after = handle.status();
    let status = |name: &str| after.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(status("slow").failure, Some(plugins::Error::StartFailed));
    assert_eq!(
        status("main").failure,
        Some(plugins::Error::DependencyFailed("slow".into()))
    );
    assert!(status("main").process_id.is_none());
    assert_eq!(status("library").phase, Phase::Data);
    assert_eq!(after.failure, early.failure);
    assert_eq!(
        call(&handle, "fast", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(handle.status().failure, early.failure);
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_parallel_activation_closes_admission_and_joins_without_starting_waiters() {
    let lab = lab();
    package(&lab, "slow", "1", true, json!([]));
    package(&lab, "main", "1", true, json!([{"name":"slow"}]));
    package(&lab, "fast", "1", true, json!([]));
    select(&lab, &["main", "slow", "fast"]);
    hold_plugin_starts(&lab, &["slow"]);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(&lab, &handle, &["slow"], "fast").await;
    let close = async {
        until(|| handle.status().closing).await;
        let call = handle.call("fast", "state", json!({}));
        release_plugin(&lab, "slow", false);
        assert!(matches!(call, Err(plugins::Error::Closed)));
    };
    let (result, ()) = within(async { tokio::join!(running.shutdown(), close) }).await;
    assert!(result.unwrap().status().joined);
    let status = handle.status();
    assert!(status.joined && status.packages.iter().all(|p| p.joined));
    assert!(
        status
            .packages
            .iter()
            .find(|p| p.name == "main")
            .unwrap()
            .process_id
            .is_none()
    );
    assert!(events(&lab).iter().all(|row| !row.contains(":main:")));
}

async fn late_plugin_demand(
    lab: &Lab,
    mode: &str,
    other_gate: Option<&str>,
) -> (application::Running, plugins::Handle) {
    for name in ["slow", "flaky", "fast"] {
        package(lab, name, "1", true, json!([]));
    }
    package(
        lab,
        "main",
        "1",
        true,
        json!([{"name":"slow"},{"name":"flaky"},{"name":"flaky"}]),
    );
    let mut roots = vec!["main", "fast", "slow", "flaky"];
    let mut gates = vec!["slow"];
    if let Some(gate) = other_gate {
        if gate != "slow" {
            package(lab, gate, "1", true, json!([]));
            roots.push(gate);
            gates.push(gate);
        }
        package(
            lab,
            "other",
            "1",
            true,
            json!([{"name":gate},{"name":"flaky"}]),
        );
        mark_optional_applications(lab, "other", &["flaky"]);
        roots.push("other");
    }
    select(lab, &roots);
    hold_plugin_starts(lab, &gates);
    let mut config = lab.config();
    config["system"]["plugins"][3]["config"]["mode"] = json!(mode);
    lab.write("node.json", &config);
    let limits = plugins::Limits {
        active_packages: roots.len(),
        dependency_edges: if other_gate.is_some() { 5 } else { 3 },
        queued_calls: 1,
        ..Default::default()
    };
    let running = launch(plan(lab, limits).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(lab, &handle, &gates, "fast").await;
    if mode.starts_with("decline") {
        until(|| {
            handle
                .status()
                .packages
                .iter()
                .any(|p| p.name == "flaky" && p.joined)
        })
        .await;
        assert_eq!(handle.status().failure, Some(plugins::Error::StartFailed));
        assert!(matches!(
            handle.call("flaky", "state", json!({})),
            Err(plugins::Error::Unavailable)
        ));
        assert_eq!(plugin_attempts(lab), 1);
    }
    (running, handle)
}

fn plugin_attempts(lab: &Lab) -> usize {
    events(lab)
        .iter()
        .filter(|line| line.starts_with("attempt:flaky:"))
        .count()
}

#[tokio::test]
async fn plugin_late_activation_shares_one_recovered_worker_and_original_call_queue() {
    let lab = lab();
    let (running, handle) = late_plugin_demand(&lab, "decline_once", Some("slow")).await;
    release_plugin(&lab, "slow", false);
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    assert_eq!(plugin_attempts(&lab), 2);
    assert!(
        snapshot
            .packages
            .iter()
            .all(|p| p.phase == Phase::Active && p.failure.is_none() && !p.joined)
    );
    // The initial independent start still reported a real failure.
    assert_eq!(snapshot.failure, Some(plugins::Error::StartFailed));
    for name in ["flaky", "main", "other", "fast"] {
        assert_eq!(
            call(&handle, name, "increment", json!({})).await["counter"],
            1
        );
    }
    let snapshot = handle.status();
    let worker = snapshot
        .packages
        .iter()
        .find(|p| p.name == "flaky")
        .unwrap();
    assert_eq!((worker.accepted, worker.completed), (1, 1));
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().packages.iter().all(|p| p.joined));
    let events = events(&lab);
    assert_eq!(
        events
            .iter()
            .filter(|row| row.starts_with("start:flaky:"))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|row| row.starts_with("call:flaky:"))
            .count(),
        1
    );
    let stop = |name: &str| {
        events
            .iter()
            .position(|row| row.starts_with(&format!("stop:{name}:")))
            .unwrap()
    };
    assert!(stop("main") < stop("flaky") && stop("other") < stop("flaky"));
}

#[tokio::test]
async fn plugin_late_activation_allows_a_distinct_delayed_consumer_after_a_second_decline() {
    let lab = lab();
    let (running, handle) = late_plugin_demand(&lab, "decline_twice", Some("second")).await;
    release_plugin(&lab, "slow", false);
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "main" && p.joined)
    })
    .await;
    let after_main = plugin_attempts(&lab);
    release_plugin(&lab, "second", false);
    wait_for_plugin_start_results(&handle).await;
    assert_eq!(after_main, 2);
    assert_eq!(plugin_attempts(&lab), 3);
    let snapshot = handle.status();
    let status = |name: &str| snapshot.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(
        status("main").failure,
        Some(plugins::Error::DependencyFailed("flaky".into()))
    );
    assert!(status("main").process_id.is_none());
    assert_eq!(status("flaky").phase, Phase::Active);
    assert!(status("flaky").failure.is_none());
    assert_eq!(
        call(&handle, "other", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(handle.status().failure, Some(plugins::Error::StartFailed));
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_late_activation_stops_at_the_first_decline_for_each_demand() {
    for block_first in [true, false] {
        let lab = lab();
        let (running, handle) = late_plugin_demand(&lab, "decline_always", None).await;
        release_plugin(&lab, "slow", block_first);
        wait_for_plugin_start_results(&handle).await;
        let snapshot = handle.status();
        let main = snapshot.packages.iter().find(|p| p.name == "main").unwrap();
        let cause = if block_first { "slow" } else { "flaky" };
        assert_eq!(
            main.failure,
            Some(plugins::Error::DependencyFailed(cause.into()))
        );
        assert!(main.joined && main.process_id.is_none());
        assert_eq!(
            call(&handle, "fast", "increment", json!({})).await["counter"],
            1
        );
        assert!(within(running.shutdown()).await.is_err());
        assert_eq!(plugin_attempts(&lab), if block_first { 1 } else { 2 });
        assert!(handle.status().packages.iter().all(|p| p.joined));
    }
}

#[tokio::test]
async fn plugin_late_activation_never_replays_a_worker_that_accepted_a_call() {
    let lab = lab();
    let (running, handle) = late_plugin_demand(&lab, "normal", None).await;
    active(&handle, "flaky").await;
    let reply = within(handle.call("flaky", "exit", json!({})).unwrap().wait())
        .await
        .unwrap();
    assert_eq!(reply.result, Err(plugins::Error::UnknownOutcome));
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "flaky" && p.joined)
    })
    .await;
    release_plugin(&lab, "slow", false);
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    let main = snapshot.packages.iter().find(|p| p.name == "main").unwrap();
    assert_eq!(
        main.failure,
        Some(plugins::Error::DependencyFailed("flaky".into()))
    );
    assert_eq!(
        events(&lab)
            .iter()
            .filter(|row| row.starts_with("start:flaky:"))
            .count(),
        1
    );
    assert!(within(running.shutdown()).await.is_err());
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

fn stopped_plugins(lab: &Lab) -> Vec<String> {
    events(lab)
        .iter()
        .filter_map(|row| {
            row.strip_prefix("stop:")?
                .split_once(':')
                .map(|(name, _)| name.to_owned())
        })
        .collect()
}

async fn assert_rolled_back(handle: &plugins::Handle, name: &str) {
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            handle
                .status()
                .packages
                .iter()
                .any(|p| p.name == name && p.joined)
        }),
    )
    .await;
    assert!(
        result.is_ok(),
        "{name} remained live after failed activation: {:?}",
        handle.status()
    );
    let snapshot = handle.status();
    let row = snapshot.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(row.phase, Phase::Joined);
    assert!(row.failure.is_none());
    assert!(matches!(
        handle.call(name, "state", json!({})),
        Err(plugins::Error::Unavailable)
    ));
}

#[tokio::test]
async fn plugin_startup_rollback_staggered_demand_stops_only_the_failed_branch() {
    let lab = lab();
    let (running, handle) = late_plugin_demand(&lab, "decline_twice", Some("second")).await;
    release_plugin(&lab, "slow", false);
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "main" && p.joined)
    })
    .await;
    let rollback = tokio::time::timeout(
        Duration::from_secs(2),
        until(|| stopped_plugins(&lab) == ["slow"]),
    )
    .await;
    release_plugin(&lab, "second", false);
    wait_for_plugin_start_results(&handle).await;
    assert!(
        rollback.is_ok(),
        "first branch did not roll back before second demand"
    );
    assert_rolled_back(&handle, "slow").await;
    assert_eq!(plugin_attempts(&lab), 3);
    for name in ["flaky", "second", "other", "fast"] {
        assert_eq!(
            call(&handle, name, "increment", json!({})).await["counter"],
            1
        );
    }
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(
        stopped_plugins(&lab)
            .iter()
            .filter(|n| n.as_str() == "slow")
            .count(),
        1
    );
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_startup_rollback_permanent_decline_unwinds_chain_and_retains_running_shared_worker()
{
    let lab = lab();
    for name in ["slow", "fast", "flaky"] {
        package(&lab, name, "1", true, json!([]));
    }
    package(&lab, "other", "1", true, json!([{"name":"fast"}]));
    package(&lab, "relay", "1", true, json!([{"name":"slow"}]));
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"relay"},{"name":"fast"},{"name":"flaky"}]),
    );
    select(&lab, &["main", "relay", "slow", "fast", "flaky", "other"]);
    hold_plugin_starts(&lab, &["slow"]);
    let mut config = lab.config();
    config["system"]["plugins"][4]["config"]["mode"] = json!("decline_always");
    lab.write("node.json", &config);
    let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(&lab, &handle, &["slow"], "other").await;
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "flaky" && p.joined)
    })
    .await;
    release_plugin(&lab, "slow", false);
    wait_for_plugin_start_results(&handle).await;
    assert_rolled_back(&handle, "slow").await;
    assert_rolled_back(&handle, "relay").await;
    assert_eq!(stopped_plugins(&lab), ["relay", "slow"]);
    assert_eq!(plugin_attempts(&lab), 2);
    for name in ["fast", "other"] {
        assert_eq!(
            call(&handle, name, "increment", json!({})).await["counter"],
            1
        );
    }
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(stopped_plugins(&lab), ["relay", "slow", "other", "fast"]);
}

#[tokio::test]
async fn plugin_startup_rollback_declining_consumer_and_missing_later_application() {
    for decline in [true, false] {
        let lab = lab();
        package(&lab, "slow", "1", true, json!([]));
        package(&lab, "fast", "1", true, json!([]));
        let dependencies = if decline {
            json!([{"name":"slow"}])
        } else {
            json!([{"name":"slow"},{"name":"missing"}])
        };
        package(&lab, "bad", "1", true, dependencies);
        if decline {
            select_with_declined_worker(&lab, &["bad", "slow", "fast"]);
        } else {
            select(&lab, &["bad", "slow", "fast", "missing"]);
        }
        hold_plugin_starts(&lab, &["slow"]);
        let running = launch(plan(&lab, Default::default()).open().unwrap()).await;
        let handle = running.plugins();
        while_plugin_starts_held(&lab, &handle, &["slow"], "fast").await;
        release_plugin(&lab, "slow", false);
        wait_for_plugin_start_results(&handle).await;
        assert_rolled_back(&handle, "slow").await;
        let expected = if decline {
            plugins::Error::StartFailed
        } else {
            plugins::Error::DependencyFailed("missing".into())
        };
        assert_eq!(handle.status().failure, Some(expected));
        assert_eq!(stopped_plugins(&lab), ["slow"]);
        assert_eq!(
            call(&handle, "fast", "increment", json!({})).await["counter"],
            1
        );
        assert!(within(running.shutdown()).await.is_err());
        assert_eq!(stopped_plugins(&lab), ["slow", "fast"]);
    }
}

#[tokio::test]
async fn plugin_startup_rollback_closes_admission_but_delivers_accepted_calls_once() {
    let lab = lab();
    for name in ["slow", "second", "fast"] {
        package(&lab, name, "1", true, json!([]));
    }
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"slow"},{"name":"second"}]),
    );
    package(&lab, "other", "1", true, json!([{"name":"slow"}]));
    select(&lab, &["main", "slow", "second", "other", "fast"]);
    hold_plugin_starts(&lab, &["slow", "second"]);
    let limits = plugins::Limits {
        queued_calls: 1,
        active_packages: 5,
        dependency_edges: 3,
        ..Default::default()
    };
    let running = launch(plan(&lab, limits).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(&lab, &handle, &["slow", "second"], "fast").await;
    release_plugin(&lab, "slow", false);
    while_plugin_starts_held(&lab, &handle, &["second"], "other").await;
    let gate = lab.0.join("call");
    let first = handle
        .call("slow", "hold_increment", json!({"gate":gate}))
        .unwrap();
    until(|| gate.with_extension("entered").exists()).await;
    let queued = handle.call("slow", "increment", json!({})).unwrap();
    release_plugin(&lab, "second", true);
    let closing = tokio::time::timeout(
        Duration::from_secs(2),
        until(|| {
            handle
                .status()
                .packages
                .iter()
                .any(|p| p.name == "slow" && p.phase == Phase::Stopping)
        }),
    )
    .await;
    let rejected = handle.call("slow", "increment", json!({}));
    std::fs::write(&gate, b"release").unwrap();
    assert_eq!(
        within(first.wait()).await.unwrap().result.unwrap()["counter"],
        1
    );
    assert_eq!(
        within(queued.wait()).await.unwrap().result.unwrap()["counter"],
        2
    );
    assert!(closing.is_ok());
    assert!(matches!(rejected, Err(plugins::Error::Unavailable)));
    assert_rolled_back(&handle, "slow").await;
    let snapshot = handle.status();
    let row = snapshot.packages.iter().find(|p| p.name == "slow").unwrap();
    assert_eq!((row.accepted, row.completed, row.in_flight), (2, 2, None));
    for name in ["fast", "other"] {
        assert_eq!(
            call(&handle, name, "increment", json!({})).await["counter"],
            1
        );
    }
    assert_eq!(stopped_plugins(&lab), ["slow"]);
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(
        events(&lab)
            .iter()
            .filter(|row| row.starts_with("call:slow:"))
            .count(),
        2
    );
    assert_eq!(
        stopped_plugins(&lab)
            .iter()
            .filter(|n| n.as_str() == "slow")
            .count(),
        1
    );
}

fn plugin_event_count(lab: &Lab, action: &str, name: &str) -> usize {
    let prefix = format!("{action}:{name}:");
    events(lab)
        .iter()
        .filter(|row| row.starts_with(&prefix))
        .count()
}

async fn after_first_plugin_rollback(
    lab: &Lab,
    other: Value,
) -> (application::Running, plugins::Handle) {
    for name in ["slow", "second", "fast"] {
        package(lab, name, "1", true, json!([]));
    }
    package(
        lab,
        "main",
        "1",
        true,
        json!([{"name":"slow"},{"name":"missing"}]),
    );
    package(lab, "other", "1", true, other);
    select(lab, &["main", "other", "slow", "second", "fast", "missing"]);
    hold_plugin_starts(lab, &["slow", "second"]);
    let running = launch(plan(lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(lab, &handle, &["slow", "second"], "fast").await;
    release_plugin(lab, "slow", false);
    assert_rolled_back(&handle, "slow").await;
    assert_eq!(stopped_plugins(lab), ["slow"]);
    assert!(matches!(
        handle.call("slow", "state", json!({})),
        Err(plugins::Error::Unavailable)
    ));
    (running, handle)
}

#[tokio::test]
async fn plugin_rollback_reactivation_restarts_nested_dependencies_once_for_shared_demand() {
    let lab = lab();
    for name in ["slow", "second", "fast"] {
        package(&lab, name, "1", true, json!([]));
    }
    package(&lab, "relay", "1", true, json!([{"name":"slow"}]));
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"relay"},{"name":"missing"}]),
    );
    for name in ["other", "third"] {
        package(
            &lab,
            name,
            "1",
            true,
            json!([{"name":"second"},{"name":"relay"}]),
        );
    }
    mark_optional_applications(&lab, "other", &["relay"]);
    select(
        &lab,
        &[
            "main", "relay", "slow", "second", "fast", "other", "third", "missing",
        ],
    );
    hold_plugin_starts(&lab, &["slow", "second"]);
    let limits = plugins::Limits {
        active_packages: 8,
        dependency_edges: 7,
        queued_calls: 1,
        ..Default::default()
    };
    let running = launch(plan(&lab, limits).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(&lab, &handle, &["slow", "second"], "fast").await;
    release_plugin(&lab, "slow", false);
    assert_rolled_back(&handle, "slow").await;
    assert_eq!(stopped_plugins(&lab), ["relay", "slow"]);
    release_plugin(&lab, "second", false);
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    let status = |name: &str| snapshot.packages.iter().find(|p| p.name == name).unwrap();
    assert_eq!(
        status("main").failure,
        Some(plugins::Error::DependencyFailed("missing".into()))
    );
    assert!(status("main").joined && status("main").process_id.is_none());
    for name in ["slow", "relay", "other", "third", "second", "fast"] {
        assert_eq!(status(name).phase, Phase::Active, "{name}");
        assert!(status(name).failure.is_none() && !status(name).joined);
        assert_eq!(
            call(&handle, name, "increment", json!({})).await["counter"],
            1
        );
    }
    assert!(within(running.shutdown()).await.is_err());
    for name in ["slow", "relay"] {
        assert_eq!(plugin_event_count(&lab, "start", name), 2);
        assert_eq!(plugin_event_count(&lab, "stop", name), 2);
    }
    let rows = stopped_plugins(&lab);
    let last = |name: &str| rows.iter().rposition(|n| n == name).unwrap();
    assert!(last("relay") < last("slow"));
    for name in ["other", "third"] {
        assert!(last(name) < last("relay"));
    }
    assert!(handle.status().packages.iter().all(|p| p.joined));
}

#[tokio::test]
async fn plugin_rollback_reactivation_waits_for_cleanup_and_never_replays_old_tickets() {
    let lab = lab();
    for name in ["slow", "second", "bad", "fast"] {
        package(&lab, name, "1", true, json!([]));
    }
    package(
        &lab,
        "main",
        "1",
        true,
        json!([{"name":"slow"},{"name":"bad"}]),
    );
    package(
        &lab,
        "other",
        "1",
        true,
        json!([{"name":"second"},{"name":"slow"}]),
    );
    select(&lab, &["main", "other", "slow", "second", "bad", "fast"]);
    hold_plugin_starts(&lab, &["slow", "second", "bad"]);
    let limits = plugins::Limits {
        active_packages: 6,
        dependency_edges: 4,
        queued_calls: 1,
        ..Default::default()
    };
    let running = launch(plan(&lab, limits).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(&lab, &handle, &["slow", "second", "bad"], "fast").await;
    release_plugin(&lab, "slow", false);
    active(&handle, "slow").await;
    let gate = lab.0.join("old_call");
    let first = handle
        .call("slow", "hold_increment", json!({"gate":gate}))
        .unwrap();
    until(|| gate.with_extension("entered").exists()).await;
    let queued = handle.call("slow", "increment", json!({})).unwrap();
    release_plugin(&lab, "bad", true);
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "slow" && p.phase == Phase::Stopping)
    })
    .await;
    release_plugin(&lab, "second", false);
    active(&handle, "second").await;
    assert_eq!(
        call(&handle, "fast", "increment", json!({})).await["counter"],
        1
    );
    assert_eq!(plugin_event_count(&lab, "start", "slow"), 1);
    assert!(matches!(
        handle.call("slow", "increment", json!({})),
        Err(plugins::Error::Unavailable)
    ));
    std::fs::write(gate, b"release").unwrap();
    assert_eq!(
        within(first.wait()).await.unwrap().result.unwrap()["counter"],
        1
    );
    assert_eq!(
        within(queued.wait()).await.unwrap().result.unwrap()["counter"],
        2
    );
    wait_for_plugin_start_results(&handle).await;
    assert_eq!(plugin_event_count(&lab, "start", "slow"), 2);
    assert_eq!(plugin_event_count(&lab, "stop", "slow"), 1);
    assert_eq!(
        call(&handle, "other", "increment", json!({})).await["counter"],
        1
    );
    assert_eq!(
        call(&handle, "slow", "increment", json!({})).await["counter"],
        3
    );
    let snapshot = handle.status();
    let slow = snapshot.packages.iter().find(|p| p.name == "slow").unwrap();
    assert_eq!(
        (slow.accepted, slow.completed, slow.in_flight),
        (3, 3, None)
    );
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(plugin_event_count(&lab, "call", "slow"), 3);
    assert_eq!(plugin_event_count(&lab, "stop", "slow"), 2);
}

#[tokio::test]
async fn plugin_rollback_reactivation_can_unwind_the_replacement_in_reverse_order() {
    let lab = lab();
    let (running, handle) = after_first_plugin_rollback(
        &lab,
        json!([{"name":"second"},{"name":"slow"},{"name":"missing"}]),
    )
    .await;
    release_plugin(&lab, "second", false);
    wait_for_plugin_start_results(&handle).await;
    let snapshot = handle.status();
    for name in ["main", "other"] {
        let package = snapshot.packages.iter().find(|p| p.name == name).unwrap();
        assert_eq!(
            package.failure,
            Some(plugins::Error::DependencyFailed("missing".into()))
        );
    }
    assert_rolled_back(&handle, "second").await;
    assert_eq!(stopped_plugins(&lab), ["slow", "slow", "second"]);
    assert_eq!(plugin_event_count(&lab, "start", "slow"), 2);
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(stopped_plugins(&lab), ["slow", "slow", "second", "fast"]);
}

#[tokio::test]
async fn plugin_rollback_reactivation_needs_fresh_demand_after_a_successful_gate() {
    for decline in [false, true] {
        let lab = lab();
        let next = if decline { "slow" } else { "fast" };
        let (running, handle) =
            after_first_plugin_rollback(&lab, json!([{"name":"second"},{"name":next}])).await;
        release_plugin(&lab, "second", decline);
        wait_for_plugin_start_results(&handle).await;
        assert_rolled_back(&handle, "slow").await;
        let snapshot = handle.status();
        let other = snapshot
            .packages
            .iter()
            .find(|p| p.name == "other")
            .unwrap();
        if decline {
            assert_eq!(
                other.failure,
                Some(plugins::Error::DependencyFailed("second".into()))
            );
        } else {
            assert_eq!(other.phase, Phase::Active);
        }
        assert!(within(running.shutdown()).await.is_err());
        assert_eq!(plugin_event_count(&lab, "start", "slow"), 1);
        assert_eq!(plugin_event_count(&lab, "stop", "slow"), 1);
    }
}

// The first two requests for flaky decline. The main worker never saw
// Start, but its prerequisite slow must still stop on the failed request.
async fn blocked_plugin_branch(
    lab: &Lab,
    mode: &str,
    other: Value,
    nested: bool,
) -> (application::Running, plugins::Handle) {
    for name in ["slow", "flaky", "fast", "second"] {
        package(lab, name, "1", true, json!([]));
    }
    package(
        lab,
        "main",
        "1",
        true,
        json!([{"name":"slow"},{"name":"flaky"}]),
    );
    package(lab, "other", "1", true, other);
    let mut roots = vec![
        "main", "slow", "fast", "flaky", "second", "other", "missing",
    ];
    if nested {
        package(lab, "relay", "1", true, json!([{"name":"main"}]));
        package(
            lab,
            "third",
            "1",
            true,
            json!([{"name":"second"},{"name":"relay"}]),
        );
        mark_optional_applications(lab, "other", &["relay"]);
        roots.extend(["relay", "third"]);
    }
    select(lab, &roots);
    hold_plugin_starts(lab, &["slow", "second"]);
    let mut config = lab.config();
    config["system"]["plugins"][3]["config"]["mode"] = json!(mode);
    lab.write("node.json", &config);
    let running = launch(plan(lab, Default::default()).open().unwrap()).await;
    let handle = running.plugins();
    while_plugin_starts_held(lab, &handle, &["slow", "second"], "fast").await;
    until(|| {
        handle
            .status()
            .packages
            .iter()
            .any(|p| p.name == "flaky" && p.joined)
    })
    .await;
    assert_eq!(plugin_attempts(lab), 1);
    release_plugin(lab, "slow", false);
    assert_rolled_back(&handle, "slow").await;
    for name in ["main", "relay"]
        .into_iter()
        .take(if nested { 2 } else { 1 })
    {
        until(|| {
            handle
                .status()
                .packages
                .iter()
                .any(|p| p.name == name && p.joined)
        })
        .await;
        let snapshot = handle.status();
        let row = snapshot.packages.iter().find(|p| p.name == name).unwrap();
        assert_eq!(
            row.failure,
            Some(plugins::Error::DependencyFailed("flaky".into()))
        );
        assert!(row.process_id.is_none());
        assert_eq!(plugin_event_count(lab, "start", name), 0);
    }
    assert_eq!(plugin_attempts(lab), 2);
    assert_eq!(stopped_plugins(lab), ["slow"]);
    assert_eq!(handle.status().failure, Some(plugins::Error::StartFailed));
    (running, handle)
}

#[tokio::test]
async fn plugin_transitive_reactivation_revisits_unstarted_workers_for_shared_demand() {
    let lab = lab();
    let (running, handle) = blocked_plugin_branch(
        &lab,
        "decline_twice",
        json!([{"name":"second"},{"name":"relay"}]),
        true,
    )
    .await;
    release_plugin(&lab, "second", false);
    wait_for_plugin_start_results(&handle).await;
    let status = handle.status();
    assert_eq!(plugin_attempts(&lab), 3);
    for p in &status.packages {
        assert_eq!(p.phase, Phase::Active, "{}", p.name);
        assert!(p.failure.is_none() && !p.joined);
        assert_eq!(
            call(&handle, &p.name, "increment", json!({})).await["counter"],
            1
        );
    }
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(handle.status().failure, Some(plugins::Error::StartFailed));
    assert!(handle.status().packages.iter().all(|p| p.joined));
    for name in [
        "fast", "flaky", "main", "second", "other", "relay", "third", "slow",
    ] {
        let count = if name == "slow" { 2 } else { 1 };
        assert_eq!(plugin_event_count(&lab, "start", name), count);
        assert_eq!(plugin_event_count(&lab, "stop", name), count);
    }
    let stops = stopped_plugins(&lab);
    let last = |name: &str| stops.iter().rposition(|s| s == name).unwrap();
    assert!(last("other") < last("relay") && last("third") < last("relay"));
    assert!(last("relay") < last("main"));
    assert!(last("main") < last("slow") && last("main") < last("flaky"));
}

#[tokio::test]
async fn plugin_transitive_reactivation_preserves_the_new_failure_and_unwinds_both_levels() {
    let lab = lab();
    let (running, handle) = blocked_plugin_branch(
        &lab,
        "decline_twice",
        json!([{"name":"second"},{"name":"main"},{"name":"missing"}]),
        false,
    )
    .await;
    release_plugin(&lab, "second", false);
    wait_for_plugin_start_results(&handle).await;
    assert_rolled_back(&handle, "second").await;
    let status = handle.status();
    let other = status.packages.iter().find(|p| p.name == "other").unwrap();
    assert_eq!(
        other.failure,
        Some(plugins::Error::DependencyFailed("missing".into()))
    );
    assert_eq!(
        stopped_plugins(&lab),
        ["slow", "main", "flaky", "slow", "second"]
    );
    assert_eq!(plugin_attempts(&lab), 3);
    assert_eq!(
        call(&handle, "fast", "increment", json!({})).await["counter"],
        1
    );
    assert!(within(running.shutdown()).await.is_err());
    assert_eq!(handle.status().failure, Some(plugins::Error::StartFailed));
}

#[tokio::test]
async fn plugin_transitive_reactivation_stops_after_a_fresh_refusal() {
    let lab = lab();
    let (running, handle) = blocked_plugin_branch(
        &lab,
        "decline_always",
        json!([{"name":"second"},{"name":"main"}]),
        false,
    )
    .await;
    release_plugin(&lab, "second", false);
    wait_for_plugin_start_results(&handle).await;
    assert_rolled_back(&handle, "second").await;
    assert_rolled_back(&handle, "slow").await;
    assert_eq!(plugin_attempts(&lab), 3);
    assert_eq!(plugin_event_count(&lab, "start", "main"), 0);
    assert_eq!(plugin_event_count(&lab, "stop", "slow"), 2);
    let status = handle.status();
    for name in ["main", "other"] {
        let p = status.packages.iter().find(|p| p.name == name).unwrap();
        assert_eq!(
            p.failure,
            Some(plugins::Error::DependencyFailed("flaky".into()))
        );
    }
    assert!(within(running.shutdown()).await.is_err());
}

#[tokio::test]
async fn plugin_transitive_reactivation_requires_a_request_that_reaches_the_branch() {
    for blocked in [false, true] {
        let lab = lab();
        let next = if blocked { "main" } else { "fast" };
        let (running, handle) = blocked_plugin_branch(
            &lab,
            "decline_twice",
            json!([{"name":"second"},{"name":next}]),
            false,
        )
        .await;
        release_plugin(&lab, "second", blocked);
        wait_for_plugin_start_results(&handle).await;
        assert_eq!(plugin_attempts(&lab), 2);
        assert_eq!(stopped_plugins(&lab), ["slow"]);
        assert_eq!(plugin_event_count(&lab, "start", "main"), 0);
        if blocked {
            let snapshot = handle.status();
            let p = snapshot
                .packages
                .iter()
                .find(|p| p.name == "other")
                .unwrap();
            assert_eq!(
                p.failure,
                Some(plugins::Error::DependencyFailed("second".into()))
            );
        } else {
            assert_eq!(
                call(&handle, "other", "increment", json!({})).await["counter"],
                1
            );
        }
        assert!(within(running.shutdown()).await.is_err());
        assert!(handle.status().packages.iter().all(|p| p.joined));
    }
}
