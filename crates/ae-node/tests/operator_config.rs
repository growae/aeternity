//! Bounded CLI calls for generation capture, startup refusal and offline paths.
use std::{
    fs,
    io::Read,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};
struct Lab(PathBuf);
impl Lab {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-operator-cli-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Lab {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
struct Owned(Child);
impl Drop for Owned {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}
fn call(lab: &Lab, args: &[&str]) -> (i32, Vec<u8>, Vec<u8>) {
    call_with(lab, args, |command| {
        command.env("RELX_CONFIG_PATH", lab.0.join("sys.config"));
    })
}
fn call_with(
    lab: &Lab,
    args: &[&str],
    configure: impl FnOnce(&mut Command),
) -> (i32, Vec<u8>, Vec<u8>) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command
        .current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .env("TMPDIR", &lab.0);
    configure(&mut command);
    let mut child = Owned(
        command
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "operator command did not finish");
        thread::sleep(Duration::from_millis(5));
    };
    let mut out = Vec::new();
    let mut err = Vec::new();
    child
        .0
        .stdout
        .take()
        .unwrap()
        .take(16385)
        .read_to_end(&mut out)
        .unwrap();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .take(16385)
        .read_to_end(&mut err)
        .unwrap();
    assert!(out.len() <= 16384 && err.len() <= 16384);
    (status.code().unwrap(), out, err)
}
#[test]
fn configured_operator_input_is_checked_before_admin_and_profile_inputs() {
    let lab = Lab::new();
    let args = [
        "--execution-profile",
        "absent.json",
        "--database",
        "chain",
        "--admin-socket",
        "admin.sock",
    ];
    for input in [None, Some(b"[{jobs,[{samplers,[]}]}]. [].".as_slice())] {
        if let Some(bytes) = input {
            fs::write(lab.0.join("sys.config"), bytes).unwrap();
        }
        let (status, _, error) = call(&lab, &args);
        assert_ne!(status, 0);
        assert!(
            String::from_utf8(error)
                .unwrap()
                .contains("operator application input")
        );
        for name in ["admin.sock", "chain", "keys"] {
            assert!(!lab.0.join(name).exists());
        }
    }
}
#[test]
fn help_messages_hash_and_keys_gen_do_not_read_operator_inputs() {
    let lab = Lab::new();
    fs::write(lab.0.join("sys.config"), b"not a configuration").unwrap();
    let (status, out, error) = call(&lab, &["--help"]);
    assert_eq!(status, 0);
    assert!(
        String::from_utf8(out)
            .unwrap()
            .contains("-config APPLICATION.config")
    );
    assert!(error.is_empty());
    let (status, out, error) = call(&lab, &["messages_hash"]);
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/messages_hash/observations.json")).unwrap();
    let row = fixture["cases"][0]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["id"] == "missing")
        .unwrap();
    assert_eq!(i64::from(status), row["exit_code"].as_i64().unwrap());
    assert_eq!(
        out,
        hex::decode(row["stdout_hex"].as_str().unwrap()).unwrap()
    );
    assert_eq!(
        error,
        hex::decode(row["stderr_hex"].as_str().unwrap()).unwrap()
    );
    let (status, out, error) = call(&lab, &["keys_gen", ""]);
    assert_eq!(status, 1);
    assert_eq!(
        out,
        b"Error: Password cannot be empty!\n\nUsage: keys_gen PASSWORD\n"
    );
    assert!(error.is_empty());
    assert_eq!(fs::read_dir(&lab.0).unwrap().count(), 1);
    assert!(!lab.0.join("generated_keys").exists());
}

#[test]
fn release_source_preprocessing_runs_at_generation_capture_after_early_dispatch() {
    let lab = Lab::new();
    let source = b"[{jobs,[{samplers,[]},{sample_interval,${PERIOD:-12000}}]}].";
    fs::write(lab.0.join("sys.config"), b"unchanged sentinel").unwrap();
    fs::write(lab.0.join("sys.config.src"), source).unwrap();
    let (status, _, error) = call(&lab, &["--help"]);
    assert_eq!(status, 0);
    assert!(error.is_empty());
    assert_eq!(
        fs::read(lab.0.join("sys.config")).unwrap(),
        b"unchanged sentinel"
    );
    // Generation capture expands/parses the source before the missing profile
    // is read. No application/database or service activation is requested.
    let (status, _, error) = call(&lab, &["--execution-profile", "absent.json"]);
    assert_ne!(status, 0);
    assert!(
        String::from_utf8(error)
            .unwrap()
            .contains("execution profile file")
    );
    assert_eq!(
        fs::read(lab.0.join("sys.config")).unwrap(),
        b"[{jobs,[{samplers,[]},{sample_interval,12000}]}].\n"
    );
    assert_eq!(fs::read(lab.0.join("sys.config.src")).unwrap(), source);
    assert!(!lab.0.join("sys.config.orig").exists());
    for name in ["chain", "keys", "admin.sock"] {
        assert!(!lab.0.join(name).exists());
    }
}

#[test]
fn versioned_release_selects_active_sys_config_and_expands_launcher_bindings() {
    let lab = Lab::new();
    let root = lab.0.join("release home");
    let active = root.join("releases").join(env!("CARGO_PKG_VERSION"));
    let inactive = root.join("releases/inactive");
    fs::create_dir_all(&active).unwrap();
    fs::create_dir_all(&inactive).unwrap();
    fs::write(inactive.join("sys.config"), b"[].").unwrap();
    let args = [
        "--release-home",
        "release home",
        "--execution-profile",
        "absent.json",
    ];
    let run = || {
        let (code, out, error) = call_with(&lab, &args, |cmd| {
            for key in ["REL_NAME", "RELEASE_NAME", "RELEASE_VSN", "ROOTDIR"] {
                cmd.env(key, "inactive");
            }
            cmd.env("PERIOD", "7900");
        });
        assert_ne!(code, 0);
        assert!(out.is_empty());
        String::from_utf8(error).unwrap()
    };
    assert!(run().contains("operator application input"));
    let config = active.join("sys.config");
    fs::write(&config, b"not a valid application file").unwrap();
    assert!(run().contains("operator application input"));
    fs::write(root.join("sys.config.src"), b"orphan root source").unwrap();
    fs::write(active.join("sys.config.src"),
        br#"[{jobs,[{sample_interval,${PERIOD:-5000}}]},{marker,[{root,"${ROOTDIR}"},{name,"${REL_NAME}"},{rel,"${RELEASE_NAME}"},{vsn,"${RELEASE_VSN}"}]}]."#).unwrap();
    assert!(run().contains("execution profile file"));
    assert_eq!(
        fs::read_to_string(config).unwrap(),
        format!(
            "[{{jobs,[{{sample_interval,7900}}]}},{{marker,[{{root,\"{}\"}},{{name,\"aeternity\"}},{{rel,\"aeternity\"}},{{vsn,\"{}\"}}]}}].\n",
            root.canonicalize().unwrap().display(),
            env!("CARGO_PKG_VERSION")
        )
    );
    assert!(!root.join("sys.config").exists());
    assert_eq!(fs::read(inactive.join("sys.config")).unwrap(), b"[].");
    assert!(!lab.0.join("data").exists());
}

#[test]
fn relative_release_output_is_prepared_before_vm_file_selection() {
    let lab = Lab::new();
    let root = lab.0.join("release home");
    fs::create_dir_all(root.join("out")).unwrap();
    fs::create_dir(lab.0.join("out")).unwrap();
    fs::create_dir(lab.0.join("conf")).unwrap();
    fs::write(
        lab.0.join("conf/sys.config.src"),
        b"[{jobs,[{sample_interval,${PERIOD}}]}].",
    )
    .unwrap();
    let run = || {
        let (code, out, error) = call_with(
            &lab,
            &[
                "--release-home",
                "release home",
                "--execution-profile",
                "absent.json",
            ],
            |cmd| {
                cmd.env("RELX_CONFIG_PATH", "conf/sys.config")
                    .env("RELX_OUT_FILE_PATH", "out")
                    .env("PERIOD", "7400");
            },
        );
        assert_ne!(code, 0);
        assert!(out.is_empty());
        String::from_utf8(error).unwrap()
    };
    assert!(run().contains("operator application input"));
    assert_eq!(
        fs::read(lab.0.join("out/sys.config")).unwrap(),
        b"[{jobs,[{sample_interval,7400}]}].\n"
    );
    fs::write(
        root.join("out/sys.config"),
        b"[{jobs,[{sample_interval,7500}]}].",
    )
    .unwrap();
    assert!(run().contains("execution profile file"));
    assert_eq!(
        fs::read(root.join("out/sys.config")).unwrap(),
        b"[{jobs,[{sample_interval,7500}]}]."
    );
    assert!(!lab.0.join("data").exists());
}

#[test]
fn release_template_expands_dotted_defaults_and_environment_overrides() {
    let lab = Lab::new();
    let config = lab.0.join("sys.config");
    let src=br#"[{jobs,[{sample_interval,${PERIOD:-7300}}]},{marker,[{value,"${CONFIG:-node.yaml} ${CONFIG:-node-yaml}"}]}]."#;
    fs::write(lab.0.join("sys.config.src"), src).unwrap();
    for (value, expected) in [
        ("", "node.yaml node.yaml"),
        ("chosen.cfg", "chosen.cfg chosen.cfg"),
    ] {
        let (code, out, error) = call_with(
            &lab,
            &["--release-home", ".", "--execution-profile", "absent.json"],
            |cmd| {
                cmd.env("RELX_CONFIG_PATH", &config).env("CONFIG", value);
            },
        );
        assert_ne!(code, 0);
        assert!(out.is_empty());
        assert!(
            String::from_utf8(error)
                .unwrap()
                .contains("execution profile file")
        );
        assert_eq!(
            fs::read_to_string(&config).unwrap(),
            format!(
                "[{{jobs,[{{sample_interval,7300}}]}},{{marker,[{{value,\"{expected}\"}}]}}].\n"
            )
        );
        assert_eq!(fs::read(lab.0.join("sys.config.src")).unwrap(), src);
    }
}

#[test]
fn release_template_expands_environment_indirection_before_loading() {
    let lab = Lab::new();
    let config = lab.0.join("sys.config");
    let src = br#"[{jobs,[{sample_interval,${PERIOD:-7300}}]},{marker,[{value,"${FILE}"}]}]."#;
    fs::write(lab.0.join("sys.config.src"), src).unwrap();
    let (code, out, error) = call_with(
        &lab,
        &["--release-home", ".", "--execution-profile", "absent.json"],
        |cmd| {
            cmd.env("RELX_CONFIG_PATH", &config)
                .env("PERIOD", "${SAMPLE_PERIOD:-5000}")
                .env("SAMPLE_PERIOD", "7300")
                .env("FILE", "${RELEASE_NAME}.cfg");
        },
    );
    assert_ne!(code, 0);
    assert!(out.is_empty());
    assert!(
        String::from_utf8(error)
            .unwrap()
            .contains("execution profile file")
    );
    assert_eq!(
        fs::read(&config).unwrap(),
        b"[{jobs,[{sample_interval,7300}]},{marker,[{value,\"aeternity.cfg\"}]}].\n"
    );
    assert_eq!(fs::read(lab.0.join("sys.config.src")).unwrap(), src);
}

#[test]
fn release_template_uses_the_configuration_path_after_environment_escapes() {
    let lab = Lab::new();
    let config = lab.0.join("sys.config");
    let src = br#"[{aecore,[{config,"${FILE}"}]}]."#;
    fs::write(lab.0.join("sys.config.src"), src).unwrap();
    for (present, expected) in [
        (true, "execution profile file"),
        (false, "configuration file"),
    ] {
        let file = lab.0.join("one&two.json");
        if present {
            fs::write(&file, b"{}").unwrap();
        } else {
            fs::remove_file(&file).unwrap();
        }
        let (code, out, error) = call_with(
            &lab,
            &["--release-home", ".", "--execution-profile", "absent.json"],
            |cmd| {
                cmd.env("RELX_CONFIG_PATH", &config)
                    .env("FILE", "${SETTINGS}")
                    .env("SETTINGS", r"one\\&two\x2Ejson");
            },
        );
        assert_ne!(code, 0);
        assert!(out.is_empty());
        assert!(
            String::from_utf8(error).unwrap().contains(expected),
            "{expected}"
        );
        assert_eq!(
            fs::read_to_string(&config).unwrap(),
            concat!(r#"[{aecore,[{config,"one\&two\x2Ejson"}]}]."#, "\n")
        );
        assert_eq!(fs::read(lab.0.join("sys.config.src")).unwrap(), src);
    }
}

#[test]
fn release_template_observes_launcher_exports_before_file_selection() {
    let lab = Lab::new();
    let config = lab.0.join("sys.config");
    let src=br#"[{jobs,[{sample_interval,${RELX_RPC_TIMEOUT:-888}}]},{aecore,[{config,"${TERM}-${PROGNAME}-${RELX_RPC_TIMEOUT:-888}.json"}]}]."#;
    fs::write(lab.0.join("sys.config.src"), src).unwrap();
    for (setting, expected) in [("", 71), ("27", 27)] {
        let selected = format!("screen-erl-{expected}.json");
        fs::write(lab.0.join(&selected), b"{}").unwrap();
        let (code, out, error) = call_with(
            &lab,
            &["--release-home", ".", "--execution-profile", "absent.json"],
            |cmd| {
                cmd.env("RELX_CONFIG_PATH", &config)
                    .env("PROGNAME", "old")
                    .env("TERM", "dumb")
                    .env("NODETOOL_TIMEOUT", "71999")
                    .env("RELX_RPC_TIMEOUT", setting);
            },
        );
        assert_ne!(code, 0);
        assert!(out.is_empty());
        assert!(
            String::from_utf8(error)
                .unwrap()
                .contains("execution profile file")
        );
        assert_eq!(
            fs::read_to_string(&config).unwrap(),
            format!(
                "[{{jobs,[{{sample_interval,{expected}}}]}},{{aecore,[{{config,\"{selected}\"}}]}}].\n"
            )
        );
        assert_eq!(fs::read(lab.0.join("sys.config.src")).unwrap(), src);
    }
}

#[test]
fn packaged_config_uses_the_vm_directory_and_respects_input_priority() {
    let lab = Lab::new();
    let release = lab.0.join("node");
    fs::create_dir(&release).unwrap();
    let sys = release.join("sys.config");
    fs::write(&sys, br#"[{aecore,[{config,"user.json"}]}]."#).unwrap();
    for file in [
        "user.json",
        "arg.json",
        "env.json",
        "cli.yaml",
        "legacy.yaml",
    ] {
        fs::write(release.join(file), b"{}").unwrap();
        fs::write(lab.0.join(file), b"{broken").unwrap();
    }
    let run = |extra: &[&str], env: &[(&str, &str)], stage: &str| {
        let mut args = vec![
            "--release-home",
            "node",
            "--execution-profile",
            "absent.json",
        ];
        args.extend_from_slice(extra);
        let (code, out, err) = call_with(&lab, &args, |cmd| {
            cmd.envs(env.iter().copied());
        });
        assert_ne!(code, 0);
        assert!(out.is_empty());
        let error = String::from_utf8(err).unwrap();
        assert!(
            error.contains(stage),
            "{extra:?} {env:?} expected {stage}, got {error}"
        );
    };
    let loaded = "execution profile file";
    run(&[], &[], loaded);
    // No retry in the caller directory after a selected file fails.
    fs::write(release.join("user.json"), b"{broken").unwrap();
    fs::write(lab.0.join("user.json"), b"{}").unwrap();
    run(&[], &[], "configuration file");
    run(&["-aecore", "config", r#""arg.json""#], &[], loaded);
    fs::write(
        &sys,
        br#"[{aecore,[{config,"$env(loop)"},{loop,"$env(loop)"}]}]."#,
    )
    .unwrap();
    run(&[], &[("AETERNITY_CONFIG", "env.json")], loaded);
    run(
        &["--config", "cli.yaml"],
        &[("AETERNITY_CONFIG", "missing.json")],
        loaded,
    );
    fs::write(&sys, b"[].").unwrap();
    run(&[], &[("EPOCH_CONFIG", "legacy.yaml")], loaded);
    assert!(!release.join("data").exists());
}

#[test]
fn config_search_uses_expanded_setup_home_and_direct_vm_defaults() {
    let lab = Lab::new();
    let release = lab.0.join("node");
    fs::create_dir_all(release.join("custom")).unwrap();
    fs::create_dir(lab.0.join("custom")).unwrap();
    let run = |sys: &[u8], direct: bool| {
        let mut args = vec![
            "--release-home",
            "node",
            "--execution-profile",
            "absent.json",
        ];
        let path = if direct {
            args.extend(["-config", "direct.config"]);
            lab.0.join("direct.config")
        } else {
            release.join("sys.config")
        };
        fs::write(path, sys).unwrap();
        let (code, out, err) = call_with(&lab, &args, |_| {});
        assert_ne!(code, 0);
        assert!(out.is_empty());
        let error = String::from_utf8(err).unwrap();
        assert!(
            error.contains("execution profile file"),
            "direct={direct}, got {error}"
        );
    };
    fs::write(release.join("custom/user.yaml"), b"{}").unwrap();
    fs::write(lab.0.join("custom/user.yaml"), b"{broken").unwrap();
    run(br#"[{aecore,[{config,"$HOME/custom/user.yaml"}]}]."#, false);
    run(
        br#"[{aecore,[{config,"$env(root)/user.yaml"},{root,"custom"}]}]."#,
        false,
    );
    fs::write(release.join("aeternity.json"), b"{broken").unwrap();
    fs::write(release.join("custom/aeternity.yaml"), b"{}").unwrap();
    let custom = br#"[{setup,[{home,"$env(where)"},{where,"custom"}]}]."#;
    run(custom, false);
    fs::write(release.join("custom/aeternity.yaml"), b"{broken").unwrap();
    fs::write(lab.0.join("custom/epoch.json"), b"{}").unwrap();
    run(custom, true);
    fs::write(lab.0.join("aeternity.json"), b"{}").unwrap();
    run(br#"[{aecore,[{config,"$HOME/aeternity.json"}]}]."#, true);
    run(b"[].", true);
}

#[test]
fn grouped_vm_config_files_merge_in_order_before_application_arguments() {
    let lab = Lab::new();
    for (file, path) in [
        ("base.config", "bad.json"),
        ("site overrides.config", "good.json"),
        ("last.config", "missing.json"),
    ] {
        fs::write(
            lab.0.join(file),
            format!(r#"[{{aecore,[{{config,"{path}"}}]}}]."#),
        )
        .unwrap();
    }
    fs::write(lab.0.join("good.json"), "{}").unwrap();
    fs::write(lab.0.join("bad.json"), "{broken").unwrap();
    fs::write(lab.0.join("broken.config"), "broken").unwrap();
    let check = |options: &[&str], stage: &str| {
        let mut args = vec!["foreground", "--execution-profile", "absent.json"];
        args.extend_from_slice(options);
        let (code, out, err) = call_with(&lab, &args, |_| {});
        assert_ne!(code, 0);
        assert!(out.is_empty());
        let message = String::from_utf8(err).unwrap();
        assert!(message.contains(stage), "{args:?}: {message}");
    };
    let loaded = "execution profile file";
    check(&["-config", "base", "site overrides.config"], loaded);
    check(&["-config", "site overrides", "base"], "configuration file");
    check(
        &["-config", "base", "site overrides", "-config", "last"],
        "configuration file",
    );
    check(
        &["-config", "last", "-config", "base", "site overrides"],
        loaded,
    );
    check(
        &[
            "-config",
            "base",
            "last",
            "--",
            "-aecore",
            "config",
            r#""good.json""#,
        ],
        loaded,
    );
    check(
        &["-config", "base", "last", "--config", "good.json"],
        loaded,
    );
    check(
        &["-config", "base", "broken", "site overrides"],
        "operator application input",
    );
    check(
        &["-config", "site overrides", "unavailable"],
        "operator application input",
    );
}

#[test]
fn vm_config_groups_preserve_runtime_boundaries_and_share_the_file_limit() {
    use ae_node::application::command::Command as Runtime;
    use std::ffi::OsString;
    let parse = |args: &[&str]| Runtime::parse(args.iter().map(OsString::from));
    let mut args = vec![
        "--execution-profile",
        "profile.json",
        "-config",
        "base",
        "site",
        "--",
        "--",
        "-config",
        "local",
        "--config",
        "--",
        "--control-socket",
        "control",
    ];
    let check = |command: Runtime| {
        let runtime = match command {
            Runtime::Run(runtime) => runtime,
            Runtime::Daemon(daemon) => daemon.runtime,
            #[cfg(unix)]
            Runtime::Supervise(supervisor) => supervisor.runtime,
            _ => panic!(),
        };
        assert_eq!(
            runtime.application_configs,
            ["base", "site", "local"].map(PathBuf::from)
        );
        assert_eq!(runtime.config, Some("--".into()));
        assert_eq!(runtime.control_socket, Some("control".into()));
    };
    check(parse(&args).unwrap());
    #[cfg(unix)]
    {
        args.insert(0, "supervise");
        check(parse(&args).unwrap());
        args.remove(0);
    }
    args.splice(0..0, ["daemon", "--daemon-log", "log"]);
    check(parse(&args).unwrap());

    let mut bounded = vec![
        "--execution-profile",
        "profile.json",
        "-config",
        "base",
        "-config",
    ];
    assert!(parse(&bounded).is_err());
    bounded.extend(["site"; 63]);
    assert!(parse(&bounded).is_ok());
    bounded.push("excess");
    assert!(parse(&bounded).is_err());
    assert!(
        parse(&[
            "--execution-profile",
            "profile.json",
            "-config",
            "--config",
            "file"
        ])
        .is_err()
    );
    assert!(
        parse(&[
            "--execution-profile",
            "profile.json",
            "-config",
            "a",
            "",
            "b"
        ])
        .is_err()
    );
}

#[test]
fn config_path_is_checked_only_after_selection_and_setup_expansion() {
    let lab = Lab::new();
    let sys = lab.0.join("sys.config");
    fs::write(lab.0.join("valid.json"), "{}").unwrap();
    fs::write(lab.0.join("broken.json"), "{broken").unwrap();
    // Invalid fallback ensures that silently skipping a typed value fails.
    fs::write(lab.0.join("aeternity.json"), "{broken").unwrap();
    let check = |input: &str, extra: &[&str], env: Option<&str>, stage: &str| {
        fs::write(&sys, input).unwrap();
        let mut args = vec!["--release-home", ".", "--execution-profile", "absent.json"];
        args.extend_from_slice(extra);
        let (code, out, err) = call_with(&lab, &args, |cmd| {
            if let Some(file) = env {
                cmd.env("AETERNITY_CONFIG", file);
            }
        });
        assert_ne!(code, 0);
        assert!(out.is_empty());
        let error = String::from_utf8(err).unwrap();
        assert!(error.contains(stage), "{input} {extra:?} {env:?}: {error}");
    };
    let loaded = "execution profile file";
    let typed = r#"[{aecore,[{config,{'$value',"$env(file)"}},{file,"valid.json"}]}]."#;
    check(typed, &[], None, loaded);
    check(
        typed,
        &["-aecore", "file", r#""broken.json""#],
        None,
        "configuration file",
    );
    check(
        r#"[{aecore,[{config,{'$string',"$env(file)"}},{file,<<"valid.json">>}]}]."#,
        &["-config", "sys"],
        None,
        loaded,
    );
    check(
        r#"[{setup,[{vars,[{"CFG",{value,"valid.json"}}]}]},{aecore,[{config,{'$value',"$CFG"}}]}]."#,
        &[],
        None,
        loaded,
    );
    let invalid = "[{aecore,[{config,23}]}].";
    check(invalid, &[], None, "operator application input");
    check(invalid, &[], Some("valid.json"), loaded);
    check(
        invalid,
        &["--config", "valid.json"],
        Some("broken.json"),
        loaded,
    );
    check(
        r#"[{aecore,[{config,{'$value',"$env(file)"}},{file,23}]}]."#,
        &[],
        None,
        "operator application input",
    );
    // Higher priority paths do not suppress malformed application input.
    check(
        "[bad].",
        &["--config", "valid.json"],
        None,
        "operator application input",
    );
}
