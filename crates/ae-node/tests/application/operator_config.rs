use super::*;
use ae_node::{
    application::command::{Arguments, Command},
    configuration::application_input::Term,
};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

fn arguments(lab: &Lab) -> Arguments {
    let mut values: Vec<_> = lab.command().get_args().map(ToOwned::to_owned).collect();
    values.extend([
        OsString::from("-config"),
        OsString::from("first"),
        OsString::from("-config"),
        OsString::from("second"),
    ]);
    let Command::Run(args) = Command::parse(values).unwrap() else {
        panic!("runtime command expected");
    };
    *args
}
#[test]
fn command_loaded_environment_is_retained_across_staging_and_refreshed_per_generation() {
    assert!(tokio::runtime::Handle::try_current().is_err());
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("first.config"),b"[{jobs,[{sample_interval,80},{samplers,[{<<\"mempool.size\">>,aec_sampler_tx_pool,[]}]}]},{other,[{untouched,<<0,255>>}]}].").unwrap();
    std::fs::write(
        lab.0.join("second.config"),
        b"[{jobs,[{sample_update_delay,20}]}].",
    )
    .unwrap();
    let args = arguments(&lab);
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
    let first = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let original = first
        .configuration()
        .resolved()
        .operator_environment()
        .unwrap()
        .clone();
    assert_eq!(
        original.get("jobs", "sample_interval"),
        Some(&Term::Integer(80.into()))
    );
    assert_eq!(
        original.get("jobs", "sample_update_delay"),
        Some(&Term::Integer(20.into()))
    );
    assert_eq!(
        original.get("other", "untouched").unwrap().binary(),
        Some([0, 255].as_slice())
    );
    std::fs::write(
        lab.0.join("first.config"),
        b"[{jobs,[{sample_interval,90},{samplers,[]}]}].",
    )
    .unwrap();
    std::fs::write(
        lab.0.join("second.config"),
        b"[{jobs,[{sample_update_delay,30}]}].",
    )
    .unwrap();
    let replacement = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    assert_eq!(
        replacement
            .configuration()
            .resolved()
            .operator_environment()
            .unwrap()
            .applications(),
        original.applications()
    );
    let new_generation = args.clone().stage(&lab.0, &env, executable).unwrap();
    assert_eq!(
        new_generation
            .configuration()
            .resolved()
            .operator_environment()
            .unwrap()
            .get("jobs", "sample_interval"),
        Some(&Term::Integer(90.into()))
    );
    std::fs::write(lab.0.join("first.config"), b"not a configuration").unwrap();
    assert!(
        args.clone()
            .stage_with_operator(&lab.0, &env, executable, &snapshot)
            .is_ok()
    );
    assert_eq!(
        args.stage(&lab.0, &env, executable).err().unwrap().phase,
        "operator application input"
    );
    assert_eq!(
        first
            .configuration()
            .resolved()
            .operator_environment()
            .unwrap()
            .applications(),
        original.applications()
    );
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
}

#[test]
fn operator_mempool_levels_follow_the_captured_sampler_list() {
    assert!(tokio::runtime::Handle::try_current().is_err());
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(false);
    // The schema accepts named keys, but this particular callback requires
    // an integer threshold. Inactive callbacks must never parse the field.
    config["load_levels"] = json!({"mempool":{"size":"pending:1"}});
    lab.write("node.json", &config);
    let args = arguments(&lab);
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let file = lab.0.join("first.config");
    std::fs::write(
        lab.0.join("second.config"),
        "[{jobs,[{sample_interval,60000}]}].",
    )
    .unwrap();
    let pool = r#"{<<"mempool.size">>,aec_sampler_tx_pool,[]}"#;
    let cpu = "{cpu,jobs_sampler_cpu,[]}";
    let write = |items: &str| {
        std::fs::write(&file, format!("[{{jobs,[{{samplers,[{items}]}}]}}].")).unwrap();
    };
    write("");
    let disabled = args.capture_operator(&lab.0, &env, executable).unwrap();
    let reload = || {
        args.clone()
            .stage_with_operator(&lab.0, &env, executable, &disabled)
            .and_then(|plan| plan.open())
    };
    drop(reload().unwrap());
    write(cpu);
    drop(args.clone().prepare(&lab.0, &env, executable).unwrap());

    for (items, phase) in [
        (format!("{pool},{cpu}"), "CPU sampler configuration"),
        (format!("{cpu},{pool}"), "CPU sampler configuration"),
        (pool.to_owned(), "transaction pool sampler"),
    ] {
        write(&items);
        let error = args
            .clone()
            .prepare(&lab.0, &env, executable)
            .err()
            .expect("active threshold");
        assert_eq!(error.phase, phase, "{items}");
        assert!(
            error.detail().contains("Scalar(Native(Badarg))"),
            "{error:?}"
        );
    }
    // Reload keeps the original callback list despite the changed file.
    drop(reload().unwrap());
    config["load_levels"]["mempool"]["size"] = json!("100:1,200:2");
    lab.write("node.json", &config);
    drop(args.prepare(&lab.0, &env, executable).unwrap());
    assert!(!lab.0.join("chain").exists());
}

#[tokio::test]
async fn operator_files_activate_positive_timing_and_disabled_sampling_with_joined_queue() {
    for enabled in [true, false] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["system"]["dev_mode"] = json!(false);
        config["system"]["offline_mode"] = json!(true);
        config["mining"]["strictly_follow_top"] = json!(true);
        config["chain"]["persist"] = json!(false);
        lab.write("node.json", &config);
        let sampler = if enabled {
            "[{<<\"mempool.size\">>,aec_sampler_tx_pool,[]}]"
        } else {
            "[]"
        };
        std::fs::write(lab.0.join("startup.config"),format!("[{{jobs,[{{sample_interval,60000}},{{sample_update_delay,30000}},{{samplers,{sampler}}}]}}].")).unwrap();
        let values = lab
            .command()
            .get_args()
            .map(ToOwned::to_owned)
            .chain([OsString::from("-config"), OsString::from("startup")])
            .collect::<Vec<_>>();
        let Command::Run(args) = Command::parse(values).unwrap() else {
            panic!("runtime command expected");
        };
        let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
        let plan = args
            .stage(&lab.0, &env, Path::new(env!("CARGO_BIN_EXE_ae-node")))
            .unwrap();
        let mut running = plan.open().unwrap().launch().unwrap();
        tokio::time::timeout(Duration::from_secs(10), running.start_http())
            .await
            .unwrap()
            .unwrap();
        let mut handle = running.handle();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !handle.status().ready {
                assert!(handle.status().running && handle.status().failure.is_none());
                handle.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        let mut workers = handle.pow().unwrap().workers().unwrap().clone();
        let queue = workers.bindings().tx_pool_push.unwrap();
        assert!(!queue.status().closed);
        let initial = workers.status().tx_pool_push.unwrap();
        assert!(initial.group.is_none());
        if enabled {
            assert_eq!(initial.sampler.unwrap().samples, 0);
            tokio::time::pause();
            tokio::time::advance(Duration::from_millis(60002)).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while workers
                    .status()
                    .tx_pool_push
                    .as_ref()
                    .unwrap()
                    .sampler
                    .as_ref()
                    .unwrap()
                    .samples
                    == 0
                {
                    workers.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            let sampled = workers.status().tx_pool_push.unwrap().sampler.unwrap();
            assert_eq!((sampled.samples, sampled.reports), (1, 0));
            tokio::time::advance(Duration::from_millis(30002)).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while workers
                    .status()
                    .tx_pool_push
                    .as_ref()
                    .unwrap()
                    .sampler
                    .as_ref()
                    .unwrap()
                    .reports
                    == 0
                {
                    workers.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            let reported = workers.status().tx_pool_push.unwrap().sampler.unwrap();
            assert_eq!((reported.samples, reported.reports), (1, 1));
            tokio::time::resume();
        } else {
            assert!(initial.sampler.is_none());
        }
        let lease = queue.ask().await.unwrap();
        assert_eq!(queue.status().active, 1);
        drop(lease);
        super::staging::stop(running).await;
        assert!(workers.status().joined);
        assert!(queue.status().closed);
        assert_eq!(queue.status().active, 0);
        if enabled {
            assert!(
                workers
                    .status()
                    .tx_pool_push
                    .unwrap()
                    .sampler
                    .unwrap()
                    .joined
            );
        }
    }
}

#[test]
fn foreground_reload_retains_operator_file_selection_and_restart_recaptures_it() {
    let lab = Lab::new("on_demand", false);
    let mut initial = lab.config();
    initial["system"]["dev_mode"] = json!(false);
    initial["system"]["offline_mode"] = json!(true);
    initial["mining"]["strictly_follow_top"] = json!(true);
    initial["chain"]["persist"] = json!(false);
    initial["http"]["endpoints"]["chain"] = json!(true);
    lab.write("node.json", &initial);
    lab.write("other.json", &initial);
    std::fs::write(lab.0.join("startup.config"),b"[{aecore,[{config,\"node.json\"}]},{jobs,[{samplers,[{<<\"mempool.size\">>,aec_sampler_tx_pool,[]}]}]}].").unwrap();
    let directory = super::admin::socket::Directory::new();
    let control = directory.path();
    let raw = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command
        .current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .env("TMPDIR", &lab.0);
    for pair in raw.chunks_exact(2) {
        if pair[0] != "--config" {
            command.args(pair);
        }
    }
    command
        .args(["-config", "startup", "--control-socket"])
        .arg(&control);
    let mut process = Process::spawn(&lab, command, "operator-reload");
    let pid = process.child.id();
    let status = |ready: &Value| {
        request(addresses(ready)[0],"GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").0
    };
    let first = super::reload::ready(&process);
    assert_eq!(status(&first), 200);
    // JSON changes are reread, while the replaced operator's different JSON
    // filename must remain inactive until the full generation boundary.
    let mut changed = initial;
    changed["http"]["endpoints"]["chain"] = json!(false);
    lab.write("node.json", &changed);
    std::fs::write(
        lab.0.join("startup.config"),
        b"[{aecore,[{config,\"other.json\"}]},{jobs,[{samplers,[]}]}].",
    )
    .unwrap();
    assert_eq!(
        super::reload::control(&control, "reload")["result"],
        "applied"
    );
    let reloaded = super::reload::ready(&process);
    assert_eq!(status(&reloaded), 404);
    assert_eq!(process.child.id(), pid);
    assert_eq!(super::reload::control(&control, "restart")["ok"], true);
    let restarted = super::reload::ready(&process);
    assert_eq!(status(&restarted), 200);
    assert_eq!(process.child.id(), pid);
    assert_eq!(super::reload::control(&control, "stop")["ok"], true);
    assert_eq!(process.event("stopped")["joined"], true);
    process.wait(true);
    assert!(!control.exists());
}

#[path = "operator_config/aecore.rs"]
mod aecore;
#[path = "operator_config/backend.rs"]
mod backend;
#[path = "operator_config/http.rs"]
mod http;

fn persistence_lab() -> Lab {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    assert!(config["chain"].get("persist").is_none());
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("second.config"), "[].").unwrap();
    lab
}

#[test]
fn operator_persistence_default_and_application_user_environment_precedence() {
    for (application, user, environment, expected) in [
        (None, None, None, true),
        (Some(false), None, None, false),
        (Some(true), None, None, true),
        (Some(false), Some(true), None, true),
        (Some(true), Some(false), None, false),
        (Some(true), Some(true), Some("false"), false),
        (Some(false), Some(false), Some("true"), true),
    ] {
        let lab = persistence_lab();
        let first = application.map_or_else(
            || "[].".to_owned(),
            |value| format!("[{{aecore,[{{persist,{value}}}]}}]."),
        );
        std::fs::write(lab.0.join("first.config"), first).unwrap();
        if let Some(persist) = user {
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            lab.write("node.json", &config);
        }
        let mut env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
        if let Some(value) = environment {
            env.insert("AE__CHAIN__PERSIST".into(), OsString::from(value));
        }
        let args = arguments(&lab);
        let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
        let captured = args.capture_operator(&lab.0, &env, executable).unwrap();
        assert!(!captured.retained_only().contains(&("aecore", "persist")));
        let prepared = args
            .stage_with_operator(&lab.0, &env, executable, &captured)
            .unwrap()
            .open()
            .unwrap();
        assert_eq!(
            prepared.storage().database().is_persistent(),
            expected,
            "application {application:?}, user {user:?}, environment {environment:?}"
        );
        assert_eq!(lab.0.join("chain").exists(), expected);
    }
}

#[test]
fn operator_persistence_checks_raw_booleans_before_applying_user_override() {
    let lab = persistence_lab();
    let args = arguments(&lab);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let mut config = lab.config();
    for explicit in [false, true] {
        if explicit {
            config["chain"]["persist"] = json!(true);
            lab.write("node.json", &config);
        }
        for term in [
            "invalid",
            "0",
            r#""false""#,
            r#"<<"true">>"#,
            r#"{'$value',"$env(use_disk)"}"#,
        ] {
            std::fs::write(
                lab.0.join("first.config"),
                format!("[{{aecore,[{{use_disk,false}},{{persist,{term}}}]}}]."),
            )
            .unwrap();
            let error = args
                .clone()
                .stage(&lab.0, &env, executable)
                .err()
                .expect("nonboolean raw persist value");
            assert_eq!(error.phase, "storage configuration", "{term}: {error:?}");
            assert!(error.detail().contains("aecore.persist"));
            assert!(!lab.0.join("chain").exists());
        }
    }
}

#[test]
fn operator_persistence_survives_reload_and_restart_recaptures_the_application_file() {
    use super::reload::{control, ready};

    let lab = persistence_lab();
    let file = lab.0.join("first.config");
    std::fs::write(&file, "[{aecore,[{persist,false}]}].").unwrap();
    let directory = super::admin::socket::Directory::new();
    let path = directory.path();
    let mut cmd = lab.command();
    cmd.args(["-config", "first", "--control-socket"])
        .arg(&path);
    let mut process = Process::spawn(&lab, cmd, "persistence");
    let first = ready(&process);
    assert!(!lab.0.join("chain").exists());

    std::fs::write(&file, "[{aecore,[{persist,true}]}].").unwrap();
    assert_eq!(control(&path, "reload")["result"], "applied");
    assert_eq!(ready(&process)["genesis"], first["genesis"]);
    assert!(!lab.0.join("chain").exists());

    let original = lab.config();
    let mut changed = original.clone();
    changed["chain"]["persist"] = json!(true);
    lab.write("node.json", &changed);
    let before = control(&path, "ping");
    assert_eq!(control(&path, "reload")["result"], "rejected");
    assert_eq!(control(&path, "ping"), before);
    assert!(!lab.0.join("chain").exists());

    lab.write("node.json", &original);
    assert_eq!(control(&path, "restart")["ok"], true);
    assert_eq!(ready(&process)["genesis"], first["genesis"]);
    assert!(lab.0.join("chain").exists());
    assert_eq!(control(&path, "stop")["ok"], true);
    assert_eq!(process.event("stopped")["joined"], true);
    process.wait(true);
}

#[test]
fn operator_persistence_embedding_reads_raw_boolean_without_setup_expansion() {
    use ae_node::{
        application::{Options, Plan},
        configuration::{
            Configuration,
            execution::Specification,
            resolution::{Context, Directories},
        },
    };
    let lab = persistence_lab();
    let config = Configuration::from_value(lab.config()).unwrap();
    let mut context = Context::new(Directories {
        home: lab.0.to_str().unwrap().into(),
        data: lab.0.join("resources").to_str().unwrap().into(),
        log: lab.0.join("logs").to_str().unwrap().into(),
    })
    .unwrap();
    let profile = Specification::from_value(&profile::default_value()).unwrap();
    let options = Options::new(
        lab.0.clone(),
        lab.0.join("chain"),
        ae_node::http::DryRunConfig::new(
            PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
            lab.0.join("dry-run"),
        ),
    );
    let mut stage = |value| {
        context
            .set("aecore".into(), "persist".into(), value)
            .unwrap();
        Plan::load(
            &config,
            std::sync::Arc::new(context.clone()),
            &profile,
            options.clone(),
        )
    };
    assert_eq!(
        stage(json!("false")).err().unwrap().phase,
        "storage configuration"
    );
    let prepared = stage(json!(false)).unwrap().open().unwrap();
    assert!(!prepared.storage().database().is_persistent());
    assert!(!lab.0.join("chain").exists());
}

#[tokio::test]
async fn operator_strict_top_reaches_the_live_producer_without_changing_user_config() {
    const KEY: &str = "strictly_follow_top";
    for (operator, user, expected) in [
        ("true", None, Some(true)),
        ("false", None, Some(false)),
        ("true", Some(false), Some(false)),
        ("false", Some(true), Some(true)),
        (r#"<<"true">>"#, Some(false), Some(false)),
        (r#"<<"true">>"#, None, None),
        (r#""true""#, None, None),
        ("1", None, None),
    ] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["system"]["dev_mode"] = json!(false);
        config["system"]["offline_mode"] = json!(true);
        config["mining"]["autostart"] = json!(false);
        if let Some(value) = user {
            config["mining"][KEY] = json!(value);
        }
        lab.write("node.json", &config);
        std::fs::write(
            lab.0.join("first.config"),
            format!("[{{aecore,[{{{KEY},{operator}}}]}}]."),
        )
        .unwrap();
        std::fs::write(
            lab.0.join("second.config"),
            "[{jobs,[{sample_interval,60000}]}].",
        )
        .unwrap();
        let args = arguments(&lab);
        let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
        let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
        let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
        let plan = args
            .stage_with_operator(&lab.0, &env, executable, &snapshot)
            .unwrap();
        assert_eq!(
            plan.configuration()
                .resolved()
                .get(&["mining", KEY])
                .unwrap()
                .cloned(),
            user.map(Value::Bool)
        );
        let prepared = plan.open();
        let Some(expected) = expected else {
            assert_eq!(
                prepared.err().expect("non-boolean setting").phase,
                "production configuration"
            );
            continue;
        };
        let mut running = prepared.unwrap().launch().unwrap();
        running.start_http().await.unwrap();
        let observed = tokio::time::timeout(Duration::from_secs(10), async {
            let handle = running.handle();
            let root = handle.pow().unwrap();
            loop {
                if let Some(generation) = root.production().and_then(|p| p.current()) {
                    let status = generation.producer.status();
                    if status.activated
                        && status.controls_pending == 0
                        && status.request_revision == status.applied_revision
                    {
                        break (
                            status.requested_options.strictly_follow_top,
                            status.options.strictly_follow_top,
                        );
                    }
                }
                while handle.try_output().is_some() {}
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        super::staging::stop(running).await;
        assert_eq!(
            observed.unwrap(),
            (Some(expected), Some(expected)),
            "operator {operator} with user {user:?}"
        );
        assert!(!snapshot.retained_only().contains(&("aecore", KEY)));
    }
}

#[test]
fn log_root_is_fixed_before_packaged_database_and_plugin_selection_on_reload() {
    let lab = persistence_lab();
    let release = lab.0.join("package");
    let first = release.join("server/trace");
    let second = release.join("next");
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let mut args = arguments(&lab);
    args.application_configs.clear();
    args.release_home = Some("package".into());
    args.config = None;
    args.database = None;
    let mut config = lab.config();
    config["chain"]["db_path"] = json!("$LOG_DIR/db");
    config["system"]["plugin_path"] = json!("$LOG_DIR/plugins");
    config["sync"]["whitelist_file"] = json!("$LOG_DIR/initial.json");
    std::fs::create_dir_all(&first).unwrap();
    let sys = release.join("sys.config");
    std::fs::write(
        &sys,
        r#"[{setup,[{home,"server"},{log_dir,"$HOME/trace"}]},
            {aecore,[{config,"$LOG_DIR/node.json"}]}]."#,
    )
    .unwrap();
    lab.write("package/server/trace/node.json", &config);
    let operator = args.capture_operator(&lab.0, &env, executable).unwrap();
    // Capture precedes setup hook 102 and remains reusable for JSON reload.
    assert_eq!(
        operator.application_config(),
        Some(Path::new("$LOG_DIR/node.json"))
    );
    let stage = || {
        args.clone()
            .stage_with_operator(&lab.0, &env, executable, &operator)
            .unwrap()
    };
    let check = |plan: &ae_node::application::Plan, root: &Path, file: &str| {
        let resolved = plan.configuration().resolved();
        assert_eq!(plan.logging().unwrap().root, root);
        assert_eq!(plan.database(), root.join("db"));
        for (section, key, name) in [
            ("system", "plugin_path", "plugins"),
            ("chain", "db_path", "db"),
            ("sync", "whitelist_file", file),
        ] {
            assert_eq!(
                resolved.get(&[section, key]).unwrap().unwrap(),
                &json!(root.join(name))
            );
        }
    };
    let active = stage();
    check(&active, &first, "initial.json");
    std::fs::write(
        &sys,
        r#"[{setup,[{log_dir,"next"}]},{aecore,[{config,"$LOG_DIR/node.json"}]}]."#,
    )
    .unwrap();
    config["sync"]["whitelist_file"] = json!("$LOG_DIR/new.json");
    lab.write("package/server/trace/node.json", &config);
    std::fs::create_dir_all(&second).unwrap();
    lab.write("package/next/node.json", &config);
    let reload = stage();
    check(&reload, &first, "new.json");
    let fresh = args.stage(&lab.0, &env, executable).unwrap();
    check(&fresh, &second, "new.json");
    check(&active, &first, "initial.json");
    assert!(!first.join("db").exists() && !second.join("db").exists());
}

#[test]
fn log_root_transition_preserves_earlier_reads_and_the_embedding_context() {
    use ae_node::{
        application::{Options, Plan},
        configuration::{
            Configuration,
            execution::Specification,
            resolution::{Context, Directories},
        },
    };
    use std::sync::Arc;
    let lab = persistence_lab();
    let mut config = lab.config();
    config["sync"]["whitelist_file"] = json!("$LOG_DIR/blocks.json");
    let config = Configuration::from_value(config).unwrap();
    let mut ctx = Context::new(Directories {
        home: lab.0.to_str().unwrap().into(),
        data: lab.0.join("resources").to_str().unwrap().into(),
        log: lab.0.join("log").to_str().unwrap().into(),
    })
    .unwrap();
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    std::fs::write(
        lab.0.join("first.config"),
        r#"[{setup,[{log_dir,<<"runtime/log">>}]}]."#,
    )
    .unwrap();
    arguments(&lab)
        .capture_operator(&lab.0, &env, Path::new(env!("CARGO_BIN_EXE_ae-node")))
        .unwrap()
        .apply(&mut ctx)
        .unwrap();
    let ctx = Arc::new(ctx);
    let path = ["sync", "whitelist_file"];
    let initial = config.capture(ctx.clone()).unwrap();
    let options = Options::new(
        lab.0.clone(),
        lab.0.join("chain"),
        ae_node::http::DryRunConfig::new(
            env!("CARGO_BIN_EXE_ae-dry-run-worker").into(),
            lab.0.join("dry-run"),
        ),
    );
    let spec = Specification::from_value(&profile::default_value()).unwrap();
    let plan = Plan::load(&config, ctx.clone(), &spec, options).unwrap();
    let expected = lab.0.join("runtime/log");
    assert_eq!(plan.logging().unwrap().root, expected);
    assert_eq!(
        plan.configuration().resolved().get(&path).unwrap().unwrap(),
        &json!(expected.join("blocks.json"))
    );
    assert_eq!(
        initial.resolved().get(&path).unwrap().unwrap(),
        "runtime/log/blocks.json"
    );
    assert_eq!(
        config.resolve(&ctx).unwrap().get(&path).unwrap().unwrap(),
        "runtime/log/blocks.json"
    );
    assert_eq!(config.get(&path).unwrap(), "$LOG_DIR/blocks.json");
    assert!(!expected.exists());
}

#[test]
fn user_setup_variables_select_packaged_paths_across_reload_and_restart() {
    let lab = persistence_lab();
    let release = lab.0.join("release");
    std::fs::create_dir(&release).unwrap();
    let sys = release.join("sys.config");
    let input = r#"[{setup,[{log_dir,"trace"},
                         {vars,[{"SITE",{value,"global"}},{"BASE",{expand,"$LOG_DIR/instances"}}]}]},
                     {aeutils,[{'$setup_vars',[{"SITE",{value,<<"one">>}},
                                             {"ROOT",{expand,"$BASE/$SITE"}}]},
                               {folder,"$ROOT/db"}]}]."#;
    std::fs::write(&sys, input).unwrap();
    let mut config = lab.config();
    config["chain"]["db_path"] = json!("$env(folder)");
    config["sync"]["whitelist_file"] = json!("$ROOT/first.json");
    config["system"]["plugin_path"] = json!("$ROOT/plugins");
    lab.write("release/node.json", &config);
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let mut args = arguments(&lab);
    args.application_configs.clear();
    args.release_home = Some("release".into());
    args.database = None;
    let operator = args.capture_operator(&lab.0, &env, executable).unwrap();
    let stage = || {
        args.clone()
            .stage_with_operator(&lab.0, &env, executable, &operator)
            .unwrap()
    };
    let check = |plan: &ae_node::application::Plan, site: &str, file: &str| {
        let root = release.join("trace/instances").join(site);
        assert_eq!(plan.database(), root.join("db"));
        let resolved = plan.configuration().resolved();
        for (path, suffix) in [
            (["chain", "db_path"], "db"),
            (["system", "plugin_path"], "plugins"),
            (["sync", "whitelist_file"], file),
        ] {
            assert_eq!(
                resolved.get(&path).unwrap().unwrap(),
                &json!(root.join(suffix))
            );
        }
    };
    let first = stage();
    check(&first, "one", "first.json");
    std::fs::write(sys, input.replace("one", "two")).unwrap();
    config["sync"]["whitelist_file"] = json!("$ROOT/reloaded.json");
    lab.write("release/node.json", &config);
    check(&stage(), "one", "reloaded.json");
    check(
        &args.stage(&lab.0, &env, executable).unwrap(),
        "two",
        "reloaded.json",
    );
    check(&first, "one", "first.json");
    assert!(
        !operator
            .retained_only()
            .contains(&("aeutils", "$setup_vars"))
    );
    assert!(!release.join("trace").exists());
}

#[test]
fn user_setup_variables_preserve_order_literals_and_embedding_precedence() {
    use ae_node::configuration::{
        Configuration,
        resolution::{Context, Definition, Directories, Variable},
    };
    let lab = persistence_lab();
    std::fs::write(
        lab.0.join("first.config"),
        r#"[{setup,[{vars,[{"ROOT",{value,"/original"}},
                           {"EARLY",{expand,"$ROOT/sub"}},
                           {"ROOT",{value,"/current"}}]}]},
             {aeutils,[{'$setup_vars',[{"ROOT",{expand,"$ROOT/$APP"}},
                                      {"LITERAL",{value,<<"$HOME">>}}]},
                       {alias,"$LITERAL"}]}]."#,
    )
    .unwrap();
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let mut ctx = Context::new(Directories {
        home: "/home".into(),
        data: "/data".into(),
        log: "/log".into(),
    })
    .unwrap();
    arguments(&lab)
        .capture_operator(&lab.0, &env, Path::new(env!("CARGO_BIN_EXE_ae-node")))
        .unwrap()
        .apply(&mut ctx)
        .unwrap();
    let config = Configuration::from_value(json!({
        "chain":{"db_path":"$ROOT/db"},
        "system":{"plugin_path":"$EARLY/plugins"},
        "sync":{"whitelist_file":"$LITERAL/$env(alias)/blocks"}
    }))
    .unwrap();
    let resolved = config.resolve(&ctx).unwrap();
    assert_eq!(
        resolved.user_map(),
        &json!({
            "chain":{"db_path":"/current/aeutils/db"},
            "system":{"plugin_path":"/original/sub/plugins"},
            "sync":{"whitelist_file":"$HOME//home/blocks"}
        })
    );
    let root = |path| Definition::new("ROOT".into(), Variable::Literal(json!(path))).unwrap();
    let db = |ctx: &Context| {
        ctx.expand("aeutils", config.get(&["chain", "db_path"]).unwrap())
            .unwrap()
    };
    ctx.set_global_variables(vec![root("/embedded")]).unwrap();
    assert_eq!(db(&ctx), "/embedded/aeutils/db");
    ctx.set_private_variables("aeutils".into(), vec![root("/private")])
        .unwrap();
    assert_eq!(db(&ctx), "/private/db");
    ctx.set("aeutils".into(), "alias".into(), json!("manual"))
        .unwrap();
    assert_eq!(
        ctx.expand("aeutils", &json!("$env(alias)")).unwrap(),
        "manual"
    );
    assert_eq!(config.get(&["chain", "db_path"]).unwrap(), "$ROOT/db");
}

#[test]
fn operator_path_expands_the_user_value_again_for_aecore() {
    use ae_node::configuration::{Configuration, auxiliary};
    let lab = persistence_lab();
    std::fs::write(
        lab.0.join("first.config"),
        r#"[{aeutils,[{'$setup_vars',[{"RAW",{value,"$CHECKPOINTS"}}]}]},
            {aecore,[{'$setup_vars',[{"CHECKPOINTS",{expand,"$env(folder)/$APP"}}]},
                     {folder,"fixtures"}]}]."#,
    )
    .unwrap();
    let snapshot = arguments(&lab)
        .capture_operator(
            &lab.0,
            &BTreeMap::new(),
            Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap();
    let mut ctx = fixture_context(&lab);
    snapshot.apply(&mut ctx).unwrap();
    let config =
        Configuration::from_value(json!({"sync":{"whitelist_file":"$RAW/history.json"}})).unwrap();
    let resolved = config.resolve(&ctx).unwrap();
    let path = ["sync", "whitelist_file"];
    assert_eq!(
        resolved.get(&path).unwrap().unwrap(),
        "$CHECKPOINTS/history.json"
    );
    let plan = auxiliary::Plan::resolve(&resolved, b"ae_compat", &lab.0).unwrap();
    let file = lab.0.join("fixtures/aecore/history.json");
    assert_eq!(plan.whitelist, file);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, b"{}").unwrap();
    let loaded = plan.load(Default::default()).unwrap();
    assert_eq!(loaded.inputs()[0].path, file);
    assert_eq!(loaded.inputs()[0].bytes, 2);
    assert!(
        !snapshot
            .retained_only()
            .contains(&("aecore", "$setup_vars"))
    );
    assert_eq!(config.get(&path).unwrap(), "$RAW/history.json");
}

#[test]
fn operator_path_preserves_known_names_across_apps_and_accepts_aeutils_groups() {
    use ae_node::configuration::{Configuration, auxiliary};
    let lab = persistence_lab();
    std::fs::write(
        lab.0.join("first.config"),
        r#"[{aecore,[{fork_dir,"core"}]}]."#,
    )
    .unwrap();
    let config =
        Configuration::from_value(json!({"sync":{"whitelist_file":"$env(fork_dir)/blocks.json"}}))
            .unwrap();
    for (extra, initial, final_dir) in [
        (&[][..], "$env(fork_dir)/blocks.json", "core"),
        (
            &[
                "-aeutils",
                "fork_dir",
                r#""$CHECKPOINTS""#,
                "port",
                "52",
                "trailing",
                "-aecore",
                "'$setup_vars'",
                r#"[{"CHECKPOINTS",{value,"command"}}]"#,
            ][..],
            "$CHECKPOINTS/blocks.json",
            "command",
        ),
    ] {
        let args = ["--execution-profile", "profile.json", "-config", "first"]
            .into_iter()
            .chain(extra.iter().copied())
            .map(OsString::from);
        let Command::Run(args) = Command::parse(args).unwrap() else {
            panic!("runtime command expected");
        };
        let mut ctx = fixture_context(&lab);
        args.capture_operator(
            &lab.0,
            &BTreeMap::new(),
            Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap()
        .apply(&mut ctx)
        .unwrap();
        let resolved = config.resolve(&ctx).unwrap();
        assert_eq!(
            resolved.get(&["sync", "whitelist_file"]).unwrap().unwrap(),
            initial
        );
        let plan = auxiliary::Plan::resolve(&resolved, b"ae_compat", &lab.0).unwrap();
        assert_eq!(plan.whitelist, lab.0.join(final_dir).join("blocks.json"));
    }
}

fn fixture_context(lab: &Lab) -> ae_node::configuration::resolution::Context {
    use ae_node::configuration::resolution::{Context, Directories};
    Context::new(Directories {
        home: lab.0.to_str().unwrap().into(),
        data: lab.0.join("data").to_str().unwrap().into(),
        log: lab.0.join("logs").to_str().unwrap().into(),
    })
    .unwrap()
}

#[test]
fn operator_block_gas_limit_is_bound_to_both_vms_and_captured_per_generation() {
    let lab = persistence_lab();
    let file = lab.0.join("first.config");
    let args = arguments(&lab);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let write = |term: &str| {
        std::fs::write(&file, format!("[{{aecore,[{{block_gas_limit,{term}}}]}}].")).unwrap();
    };
    let stage = || args.clone().stage(&lab.0, &env, executable).unwrap();
    std::fs::write(&file, "[].").unwrap();
    let default = stage().execution().fingerprint();
    write("6000000");
    assert_eq!(stage().execution().fingerprint(), default);
    write("7654321");
    let captured = args.capture_operator(&lab.0, &env, executable).unwrap();
    assert!(
        !captured
            .retained_only()
            .contains(&("aecore", "block_gas_limit"))
    );
    write("0");
    let plan = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &captured)
        .unwrap();
    let bound = plan.execution();
    assert_ne!(bound.fingerprint(), default);
    assert_eq!(bound.effective_gas_limit(), &7_654_321.into());
    bound.execution().with_config(|vm| {
        assert_eq!(
            vm.fate.unwrap().environment.block_gas_limit,
            7_654_321.into()
        );
        assert_eq!(
            vm.aevm.unwrap().environment.block_gas_limit,
            7_654_321.into()
        );
    });
    let fresh = stage();
    assert_eq!(fresh.execution().effective_gas_limit(), &0.into());
    assert_ne!(fresh.execution().fingerprint(), bound.fingerprint());
    let mut flagged = args.clone();
    flagged
        .aecore_arguments
        .push(&["block_gas_limit".into(), "18446744073709551617".into()])
        .unwrap();
    let flag = flagged.stage(&lab.0, &env, executable).unwrap();
    assert_eq!(
        flag.execution().effective_gas_limit().as_bytes(),
        &[1, 0, 0, 0, 0, 0, 0, 0, 1]
    );
    assert!(!lab.0.join("chain").exists());
}

#[test]
fn operator_block_gas_limit_rejects_public_overrides_before_loading_presets() {
    let lab = persistence_lab();
    let file = lab.0.join("first.config");
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    for network in [b"ae_mainnet".as_slice(), b"ae_uat"] {
        let mut args = arguments(&lab);
        args.network = Some(network.to_vec());
        for term in [
            "6000001",
            "0",
            "6000000.0",
            "\"6000000\"",
            "{'$value',\"$env(number)\"}",
        ] {
            std::fs::write(
                &file,
                format!("[{{aecore,[{{number,6000000}},{{block_gas_limit,{term}}}]}}]."),
            )
            .unwrap();
            let error = args
                .clone()
                .stage(
                    &lab.0,
                    &BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]),
                    executable,
                )
                .err()
                .expect("fixed network setting must match the exact integer");
            assert_eq!(error.phase, "genesis and execution");
            let message = error.to_string();
            assert!(message.contains("aecore.block_gas_limit"), "{message}");
            assert!(message.contains("6000000"), "{message}");
            if term == "6000001" {
                assert!(!message.contains(term), "{message}");
            }
            assert!(
                error.detail().contains("aecore.block_gas_limit"),
                "{error:?}"
            );
        }
    }
    assert!(!lab.0.join("chain").exists());
}

#[test]
fn packaged_database_paths_keep_explicit_and_direct_vm_paths_caller_relative() {
    let lab = persistence_lab();
    let release = lab.0.join("package");
    std::fs::create_dir(&release).unwrap();
    std::fs::write(lab.0.join("first.config"), "[].").unwrap();
    let mut args = arguments(&lab);
    args.database = None;
    args.release_home = Some("package".into());
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let mut env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let path = |args: &Arguments, env: &BTreeMap<OsString, OsString>| {
        args.clone()
            .stage(&lab.0, env, executable)
            .unwrap()
            .database()
            .to_owned()
    };
    let mut config = lab.config();
    config["chain"]["db_path"] = json!("history/$APP");
    lab.write("node.json", &config);
    lab.write("package/node.json", &config);
    assert_eq!(path(&args, &env), lab.0.join("history/aeutils"));
    args.application_configs.clear();
    assert_eq!(path(&args, &env), release.join("history/aeutils"));
    args.database = Some("$APP/explicit".into());
    assert_eq!(path(&args, &env), lab.0.join("$APP/explicit"));
    args.database = None;
    env.insert("AE__CHAIN__DB_PATH".into(), "alternate/db".into());
    assert_eq!(path(&args, &env), release.join("alternate/db"));
    env.remove(&OsString::from("AE__CHAIN__DB_PATH"));
    config["chain"]["db_path"] = json!(lab.0.join("external"));
    lab.write("package/node.json", &config);
    assert_eq!(path(&args, &env), lab.0.join("external"));
    config["chain"].as_object_mut().unwrap().remove("db_path");
    lab.write("package/node.json", &config);
    assert_eq!(path(&args, &env), lab.0.join("data/chain"));
    assert!(!release.join("history").exists());
}

#[test]
fn packaged_database_recapture_keeps_the_selected_chain_through_reload_and_restart() {
    let lab = persistence_lab();
    let release = lab.0.join("package");
    std::fs::create_dir(&release).unwrap();
    let sys = release.join("sys.config");
    let write = |folder: &str| {
        std::fs::write(&sys, format!("[{{aeutils,[{{folder,\"{folder}\"}}]}}].")).unwrap();
    };
    write("one");
    let mut config = lab.config();
    config["chain"]["db_path"] = json!("$env(folder)/db");
    lab.write("package/node.json", &config);
    let mut args = arguments(&lab);
    args.application_configs.clear();
    args.release_home = Some(release.clone());
    args.database = None;
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let captured = args.capture_operator(&lab.0, &env, executable).unwrap();
    let stage = || {
        args.clone()
            .stage_with_operator(&lab.0, &env, executable, &captured)
            .unwrap()
    };
    assert_eq!(stage().database(), release.join("one/db"));
    write("two");
    assert_eq!(stage().database(), release.join("one/db"));
    let restarted = args.clone().stage(&lab.0, &env, executable).unwrap();
    assert_eq!(restarted.database(), release.join("two/db"));
    let old = lab.0.join("two/db");
    std::fs::create_dir_all(&old).unwrap();
    std::fs::write(old.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
    let error = args
        .clone()
        .stage(&lab.0, &env, executable)
        .err()
        .expect("previous chain");
    assert_eq!(error.phase, "database path");
    assert!(error.to_string().contains("--database"));
    assert!(!release.join("two").exists());
    let mut explicit = args.clone();
    explicit.database = Some("two/db".into());
    assert_eq!(
        explicit.stage(&lab.0, &env, executable).unwrap().database(),
        old
    );
    config["chain"]["persist"] = json!(false);
    lab.write("package/node.json", &config);
    assert_eq!(
        args.stage(&lab.0, &env, executable).unwrap().database(),
        release.join("two/db")
    );
    assert_eq!(
        std::fs::read(old.join("CURRENT")).unwrap(),
        b"MANIFEST-000001\n"
    );
}

#[test]
fn operator_database_open_files_are_captured_and_reapplied_on_disk_reopen() {
    let lab = persistence_lab();
    std::fs::write(lab.0.join("first.config"), "[].").unwrap();
    let exe = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let args = arguments(&lab);
    let mut environment = BTreeMap::from([
        (OsString::from("HOME"), lab.0.as_os_str().into()),
        ("AE_OPEN_FILES_LIMIT".into(), "561".into()),
    ]);
    let staged = args.clone().stage(&lab.0, &environment, exe).unwrap();
    environment.insert("AE_OPEN_FILES_RESERVE".into(), "500".into());
    let mut tip = None;
    for (plan, expected) in [
        (staged, 49),
        (args.stage(&lab.0, &environment, exe).unwrap(), 61),
    ] {
        let path = plan.database().to_owned();
        let opened = plan.open().unwrap();
        let status = opened.storage().database().view().unwrap().status();
        assert!(status.tip.is_some());
        if let Some(previous) = tip {
            assert_eq!(status.tip, Some(previous));
        }
        tip = status.tip;
        let latest = std::fs::read_dir(path)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("OPTIONS-")
            })
            .max()
            .unwrap();
        let options = std::fs::read_to_string(latest).unwrap();
        assert!(
            options
                .lines()
                .any(|line| line.trim() == format!("max_open_files={expected}"))
        );
    }
}
