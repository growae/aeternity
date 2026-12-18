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

#[path = "operator_config/http.rs"]
mod http;
