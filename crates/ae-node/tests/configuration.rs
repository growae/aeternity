use ae_node::configuration::{
    Configuration, Discovery, Error, Format, MAX_BYTES, Source, schema_default,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, ffi::OsString, fs, path::PathBuf, process::Command};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/erlang_node_configuration.json")).unwrap()
}
#[test]
fn original_file_validation_and_exact_values() {
    let f = fixture();
    let mut cases = 0;
    for case in f["files"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let format = if case["format"] == "json" {
            Format::Json
        } else {
            Format::Yaml
        };
        let result = Configuration::parse(case["text"].as_str().unwrap().as_bytes(), format);
        assert_eq!(
            result.is_ok(),
            case["ok"].as_bool().unwrap(),
            "{name}: {result:?}"
        );
        if let Ok(config) = result {
            assert!(
                same_native(config.user_map(), &case["value"]),
                "{name}: {:?} != {:?}",
                config.user_map(),
                case["value"]
            );
        }
        cases += 1;
    }
    println!("Node configuration: {cases} native file comparisons, including YAML 1.1");
}
#[test]
fn original_environment_order_coercion_merge_and_defaults() {
    let f = fixture();
    for case in f["env"].as_array().unwrap() {
        let env = case["env"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap().into()))
            .collect();
        let base = Configuration::from_value(case["base"].clone()).unwrap();
        let result = base.with_environment(&env);
        assert_eq!(
            result.is_ok(),
            case["ok"].as_bool().unwrap(),
            "{:?}: {result:?}",
            case["env"]
        );
        if let Ok(config) = result {
            assert_eq!(config.user_map(), &case["value"]);
        }
        assert_eq!(base.user_map(), &case["base"]);
    }
    for case in f["defaults"].as_array().unwrap() {
        let path: Vec<_> = case["path"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(schema_default(&path), Some(&case["value"]));
    }
    assert_eq!(
        Configuration::empty().get_or_schema_default(&["sync", "port"]),
        Some(&json!(3015))
    );
    assert_eq!(Configuration::empty().user_map(), &json!({}));
    println!("Node configuration: sixteen native environment cases and 333 schema-default lookups");
}
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "ae-config-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn file(&self, name: &str, text: &str) -> PathBuf {
        let p = self.0.join(name);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(&p, text).unwrap();
        p
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
#[test]
fn discovery_precedence_read_limits_and_immutable_environment() {
    let d = Directory::new();
    let release = d.0.join("release");
    fs::create_dir(&release).unwrap();
    let mut select = Discovery {
        command_line: None,
        application_config: None,
        home: d.0.clone(),
        release_home: release,
    };
    let mut env = BTreeMap::new();
    assert!(select.select(&env).is_none());
    let legacy = d.file(".epoch/epoch/epoch.yaml", "{}");
    assert_eq!(
        select.select(&env),
        Some(Source {
            path: legacy,
            deprecated: true
        })
    );
    let rel = d.file("release/aeternity.yaml", "mempool: {tx_ttl: 1.into()}");
    assert_eq!(select.select(&env).unwrap().path, rel);
    let home = d.file(
        ".aeternity/aeternity/aeternity.yaml",
        "mempool: {tx_ttl: 2.into()}",
    );
    assert_eq!(select.select(&env).unwrap().path, home);
    let json = d.file(
        ".aeternity/aeternity/aeternity.json",
        "{\"mempool\":{\"tx_ttl\":3}}",
    );
    assert_eq!(select.select(&env).unwrap().path, json);
    env.insert(
        OsString::from("EPOCH_CONFIG"),
        OsString::from("absent.yaml"),
    );
    assert_eq!(select.select(&env).unwrap().path, json);
    select.application_config = Some(home.clone());
    assert_eq!(select.select(&env).unwrap().path, home);
    env.insert("AETERNITY_CONFIG".into(), rel.as_os_str().into());
    assert_eq!(select.select(&env).unwrap().path, rel);
    select.command_line = Some(json.clone());
    assert_eq!(select.select(&env).unwrap().path, json);
    env.insert("AE__MEMPOOL__TX_TTL".into(), "+00042".into());
    let (loaded, _) = select.load(&env).unwrap();
    assert_eq!(loaded.get(&["mempool", "tx_ttl"]), Some(&json!(42)));
    let saved = env.clone();
    assert_eq!(select.load(&env).unwrap().0, loaded);
    assert_eq!(env, saved);
    select.command_line = Some(d.0.join("absent.json"));
    assert!(matches!(select.load(&env), Err(Error::Io(_))));
    let huge = d.file("huge.json", "");
    fs::File::options()
        .write(true)
        .open(&huge)
        .unwrap()
        .set_len(MAX_BYTES as u64 + 1)
        .unwrap();
    assert_eq!(
        Source {
            path: huge,
            deprecated: false
        }
        .read(),
        Err(Error::Limit("input bytes"))
    );
    let dir = d.0.join("directory.yaml");
    fs::create_dir(&dir).unwrap();
    assert!(matches!(
        Source {
            path: dir,
            deprecated: false
        }
        .read(),
        Err(Error::Io(_))
    ));
    assert_eq!(
        Source {
            path: d.file("a.yml", "{}"),
            deprecated: false
        }
        .read(),
        Err(Error::Format)
    );
}
#[test]
fn yaml_encodings_alias_expansion_depth_and_numeric_limits() {
    let text = "keys: {dir: '路径/🔑'}";
    let expected = Configuration::parse(text.as_bytes(), Format::Yaml).unwrap();
    for little in [false, true] {
        let mut utf16 = if little {
            vec![255, 254]
        } else {
            vec![254, 255]
        };
        for word in text.encode_utf16() {
            utf16.extend(if little {
                word.to_le_bytes()
            } else {
                word.to_be_bytes()
            });
        }
        assert_eq!(
            Configuration::parse(&utf16, Format::Yaml).unwrap(),
            expected
        );
        let mut utf32 = if little {
            vec![255, 254, 0, 0]
        } else {
            vec![0, 0, 254, 255]
        };
        for c in text.chars() {
            utf32.extend(if little {
                (c as u32).to_le_bytes()
            } else {
                (c as u32).to_be_bytes()
            });
        }
        assert_eq!(
            Configuration::parse(&utf32, Format::Yaml).unwrap(),
            expected
        );
    }
    assert_eq!(
        Configuration::parse(&[255, 254, 0], Format::Yaml),
        Err(Error::Encoding)
    );
    let huge = format!("mempool: {{tx_ttl: {}}}", "1".repeat(4097));
    assert!(matches!(
        Configuration::parse(huge.as_bytes(), Format::Yaml),
        Err(Error::Limit(_))
    ));
    let deep = format!("{}0{}", "[".repeat(70), "]".repeat(70));
    assert!(matches!(
        Configuration::parse(deep.as_bytes(), Format::Yaml),
        Err(Error::Limit(_))
    ));
    let bomb = format!(
        "system: {{plugins: [{{name: a, config: {{x: [{}]}}}}]}}",
        std::iter::repeat_n("x", 100_001)
            .collect::<Vec<_>>()
            .join(",")
    );
    assert!(matches!(
        Configuration::parse(bomb.as_bytes(), Format::Yaml),
        Err(Error::Limit(_))
    ));
    assert_eq!(
        Configuration::parse(&vec![b' '; MAX_BYTES + 1], Format::Yaml),
        Err(Error::Limit("input bytes"))
    );
}
#[test]
fn checker_process_exit_status_and_secret_redaction() {
    let d = Directory::new();
    let valid = d.file("ok.yaml", "{}");
    let success = Command::new(env!("CARGO_BIN_EXE_ae-check-config"))
        .arg(valid)
        .output()
        .unwrap();
    assert!(success.status.success());
    assert_eq!(success.stdout, b"Configuration is valid.\n");
    let invalid = d.file(
        "bad.json",
        "{\"keys\":{\"peer_password\":\"DO_NOT_LOG_ME\"},\"sync\":{\"port\":\"DO_NOT_LOG_ME\"}}",
    );
    let failed = Command::new(env!("CARGO_BIN_EXE_ae-check-config"))
        .arg(invalid)
        .output()
        .unwrap();
    assert_eq!(failed.status.code(), Some(1));
    assert!(!String::from_utf8_lossy(&failed.stderr).contains("DO_NOT_LOG_ME"));
    let usage = Command::new(env!("CARGO_BIN_EXE_ae-check-config"))
        .output()
        .unwrap();
    assert_eq!(usage.status.code(), Some(2));
    let c = Configuration::parse(
        br#"{"keys":{"peer_password":"DO_NOT_LOG_ME"}}"#,
        Format::Json,
    )
    .unwrap();
    assert!(!format!("{c:?}").contains("DO_NOT_LOG_ME"));
}

#[test]
fn release_checker_matches_native_exit_status_without_loading_environment_or_database() {
    let d = Directory::new();
    let cases: Value =
        serde_json::from_str(include_str!("fixtures/erlang_release_configuration.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
        command
            .current_dir(&d.0)
            .arg("check_config")
            .env("AE__SYNC__PORT", "not an integer")
            .env("AETERNITY_CONFIG", "SYNTHETIC_SECRET.yaml");
        if let Some(arguments) = case["arguments"].as_array() {
            command.args(arguments.iter().map(|s| s.as_str().unwrap()));
        } else {
            let name = format!(
                "{}.{}",
                case["name"].as_str().unwrap(),
                case["format"].as_str().unwrap()
            );
            let path = if case["missing"] == true {
                d.0.join(name)
            } else {
                d.file(&name, case["text"].as_str().unwrap())
            };
            command.arg(path);
        }
        let output = command.output().unwrap();
        assert_eq!(
            output.status.code().map(i64::from),
            case["code"].as_i64(),
            "{}: {output:?}",
            case["name"]
        );
        if case["arguments"].is_array() {
            assert_eq!(output.stdout, b"Usage: check_config file [schema]\n");
            assert!(output.stderr.is_empty());
        }
        if case["ok"] == true {
            assert_eq!(output.stdout, b"OK\n");
            assert!(output.stderr.is_empty());
        }
        assert!(!String::from_utf8_lossy(&output.stdout).contains("SYNTHETIC_SECRET"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("SYNTHETIC_SECRET"));
        assert!(!d.0.join("chain").exists());
    }
    for executable in [
        env!("CARGO_BIN_EXE_ae-node"),
        env!("CARGO_BIN_EXE_ae-check-config"),
    ] {
        for flag in ["--help", "-h"] {
            let mut command = Command::new(executable);
            if executable == env!("CARGO_BIN_EXE_ae-node") {
                command.arg("check_config");
            }
            assert!(command.arg(flag).output().unwrap().status.success());
        }
        // A supplied schema must be read rather than silently ignored.
        let mut command = Command::new(executable);
        if executable == env!("CARGO_BIN_EXE_ae-node") {
            command.arg("check_config");
        }
        let valid = d.file("valid.json", "{}");
        let output = command
            .arg(valid)
            .arg("missing-schema.json")
            .output()
            .unwrap();
        assert!(!output.status.success());
    }
}

#[test]
fn relocated_checkers_choose_installed_schema_before_embedded_and_after_explicit() {
    let dir = Directory::new();
    let schema = "data/aeternity_config_schema.json";
    let installed = r#"{"$schema":"http://json-schema.org/draft-04/schema#","type":"object","properties":{"period":{"type":"integer","minimum":2}},"required":["period"],"additionalProperties":false}"#;
    let empty = r#"{"$schema":"http://json-schema.org/draft-04/schema#","type":"object","maxProperties":0}"#;
    // The original check_config uses the script directory even if a
    // same-named data file exists in the operator's working directory.
    dir.file(schema, empty);
    dir.file("explicit.schema", empty);
    dir.file("accepted.json", r#"{"period":2}"#);
    dir.file("accepted.yaml", "period: 3\n");
    dir.file("too_small.json", r#"{"period":1}"#);
    dir.file("empty.json", "{}");
    let source = dir.0.join("bundle");
    let root = dir.0.join("relocated release");
    fs::create_dir_all(source.join("bin")).unwrap();
    for executable in [
        env!("CARGO_BIN_EXE_ae-node"),
        env!("CARGO_BIN_EXE_ae-check-config"),
    ] {
        let path = std::path::Path::new(executable);
        fs::copy(path, source.join("bin").join(path.file_name().unwrap())).unwrap();
    }
    fs::rename(source, &root).unwrap();
    let check = |args: &[&str], valid: bool| {
        for (name, release) in [("ae-node", true), ("ae-check-config", false)] {
            let bin = root
                .join("bin")
                .join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
            let mut command = Command::new(bin);
            command.current_dir(&dir.0).env_clear();
            if release {
                command.arg("check_config");
            }
            let result = command.args(args).output().unwrap();
            assert_eq!(
                result.status.code(),
                Some(if valid { 0 } else { 1 }),
                "{name} {args:?}: {result:?}"
            );
            if valid {
                let expected: &[u8] = if release {
                    b"OK\n"
                } else {
                    b"Configuration is valid.\n"
                };
                assert_eq!(result.stdout, expected);
                assert!(result.stderr.is_empty());
            } else {
                assert!(result.stdout.is_empty());
                assert!(!result.stderr.is_empty());
            }
        }
    };
    // A binary-only Rust bundle uses the embedded schema.
    check(&["accepted.json"], false);
    check(&["empty.json"], true);
    let path = dir.file(&format!("relocated release/{schema}"), installed);
    check(&["accepted.json"], true);
    check(&["accepted.yaml"], true);
    check(&["too_small.json"], false);
    check(&["empty.json"], false);
    check(&["accepted.json", "explicit.schema"], false);
    check(&["empty.json", "explicit.schema"], true);
    fs::write(&path, "{").unwrap();
    check(&["empty.json"], false);
    check(&["empty.json", "explicit.schema"], true);
    assert!(!dir.0.join("chain").exists());
}

#[test]
fn release_version_is_the_rust_package_version_and_foreground_alias_preserves_arguments() {
    use ae_node::application::command;
    let d = Directory::new();
    for flag in ["version", "--version", "-V"] {
        let output = Command::new(env!("CARGO_BIN_EXE_ae-node"))
            .current_dir(&d.0)
            .env("AETERNITY_CONFIG", "missing.yaml")
            .arg(flag)
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(
            output.stdout,
            concat!(env!("CARGO_PKG_VERSION"), "\n").as_bytes()
        );
        assert!(output.stderr.is_empty());
        assert!(!d.0.join("chain").exists());
    }
    let args: Vec<OsString> = [
        "--execution-profile",
        "profile.json",
        "--config",
        "node.yaml",
        "--database",
        "db",
        "--resource-dir",
        "resources",
        "--release-home",
        "release",
        "--network-id",
        "ae_test",
        "--dry-run-worker",
        "worker",
        "--admin-socket",
        "admin",
    ]
    .into_iter()
    .map(Into::into)
    .collect();
    let command::Command::Run(bare) = command::Command::parse(args.clone()).unwrap() else {
        panic!("bare foreground command");
    };
    let command::Command::Run(named) =
        command::Command::parse(std::iter::once(OsString::from("foreground")).chain(args)).unwrap()
    else {
        panic!("named foreground command");
    };
    assert_eq!(bare.profile, named.profile);
    assert_eq!(bare.config, named.config);
    assert_eq!(bare.database, named.database);
    assert_eq!(bare.resources, named.resources);
    assert_eq!(bare.release_home, named.release_home);
    assert_eq!(bare.network, named.network);
    assert_eq!(bare.worker, named.worker);
    assert_eq!(bare.admin_socket, named.admin_socket);
    for args in [
        vec!["foreground"],
        vec!["foreground", "import"],
        vec!["version", "extra"],
        vec!["foreground", "version"],
    ] {
        assert!(command::Command::parse(args.into_iter().map(OsString::from)).is_err());
    }
}

#[test]
fn release_noinput_keeps_runtime_groups_and_rejects_nested_commands() {
    use ae_node::application::command;
    for mode in ["console", "foreground"] {
        let args = [
            mode,
            "-noinput",
            "--execution-profile",
            "profile",
            "--config",
            "--admin-socket",
            "-network_id",
            "ae_private",
            "--",
            "--admin-socket",
            "admin",
            "--control-socket",
            "control",
        ];
        let command::Command::Run(run) =
            command::Command::parse(args.into_iter().map(OsString::from)).unwrap()
        else {
            panic!("expected noninteractive foreground");
        };
        assert_eq!(run.network.as_deref(), Some(b"ae_private".as_slice()));
        assert_eq!(run.config, Some("--admin-socket".into()));
        assert_eq!(run.admin_socket, Some("admin".into()));
        assert_eq!(run.control_socket, Some("control".into()));
        for nested in ["import", "repair-state", "start", "-noinput"] {
            let invalid = [mode, "-noinput", nested, "--execution-profile", "profile"];
            assert!(command::Command::parse(invalid.into_iter().map(OsString::from)).is_err());
        }
    }
    let interactive = ["console", "--execution-profile", "profile"];
    assert!(command::Command::parse(interactive.into_iter().map(OsString::from)).is_err());
}

#[test]
fn release_help_does_not_open_control_or_admin_sockets() {
    use ae_node::application::command;
    for name in [
        "ping",
        "pid",
        "stop",
        "restart",
        "reboot",
        "reload",
        "status",
        "offline",
        "maintenance",
        "foreground",
        "console",
    ] {
        for args in [[name, "--help"], [name, "-h"], ["help", name]] {
            assert!(
                matches!(
                    command::Command::parse(args.map(OsString::from)),
                    Ok(command::Command::Help)
                ),
                "{args:?}"
            );
        }
    }
    for args in [["stop", "--help", "bad"], ["help", "stop", "bad"]] {
        assert!(command::Command::parse(args.map(OsString::from)).is_err());
    }
    assert!(command::Command::parse(["db_rollback", "-h"].map(OsString::from)).is_err());
}

#[test]
fn original_yaml_aliases_and_version_specific_scalars() {
    let cases: Value = serde_json::from_str(include_str!(
        "fixtures/erlang_node_configuration_aliases.json"
    ))
    .unwrap();
    for case in cases["files"].as_array().unwrap() {
        let result = Configuration::parse(case["text"].as_str().unwrap().as_bytes(), Format::Yaml);
        assert_eq!(
            result.is_ok(),
            case["ok"].as_bool().unwrap(),
            "{}: {result:?}",
            case["name"]
        );
        if let Ok(config) = result {
            assert!(
                same_native(config.user_map(), &case["value"]),
                "{}: {:?} != {:?}",
                case["name"],
                config.user_map(),
                case["value"]
            );
        }
    }
    println!("Node configuration: 59 native YAML anchor and version cases");
}

// JSX and serde_json use different decimal spellings for the same IEEE value.
// Integers remain exact and cannot compare equal to a floating-point scalar.
fn same_native(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => {
            let af = a.as_str().contains(['.', 'e', 'E']);
            let bf = b.as_str().contains(['.', 'e', 'E']);
            af == bf
                && if af {
                    a.as_f64().map(f64::to_bits) == b.as_f64().map(f64::to_bits)
                } else {
                    a == b
                }
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).is_some_and(|w| same_native(v, w)))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(v, w)| same_native(v, w))
        }
        _ => a == b,
    }
}

#[test]
#[cfg(unix)]
fn special_files_are_rejected_without_waiting_for_a_writer() {
    let dir = Directory::new();
    let fifo = dir.0.join("pipe.yaml");
    assert!(
        Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_ae-check-config"))
        .arg(fifo)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let start = std::time::Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(1));
            break;
        }
        if start.elapsed() > std::time::Duration::from_secs(3) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("checker blocked opening a named pipe");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn legacy_network_selector_matches_otp_console_resolution() {
    use ae_node::{
        application::command,
        configuration::resolution::{Context, Directories},
    };
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/erlang_network_selector.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 13);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        // Docker's bin/aeternity console -noinput launcher supplies this prefix.
        let args = [
            "foreground",
            "--control-socket",
            "private/node.sock",
            "--release-home",
            "release",
            "--resource-dir",
            "resources",
            "--execution-profile",
            "resources/execution-profile.json",
        ]
        .into_iter()
        .chain(
            case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_str().unwrap()),
        );
        let command = command::Command::parse(args.map(OsString::from));
        if case["error"] == "badarg" {
            assert!(command.is_err(), "{name}");
            continue;
        }
        let command::Command::Run(start) = command.unwrap() else {
            panic!("{name}: expected foreground");
        };
        let mut context = Context::new(Directories {
            home: "release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        if !case["application"].is_null() {
            context
                .set(
                    "aecore".into(),
                    "network_id".into(),
                    case["application"].clone(),
                )
                .unwrap();
        }
        let configuration = Configuration::from_value(case["user"].clone())
            .unwrap()
            .with_environment(&serde_json::from_value(case["env"].clone()).unwrap())
            .unwrap();
        let network = configuration
            .resolve(&context)
            .unwrap()
            .network_id(start.network.as_deref())
            .unwrap();
        assert_eq!(json!(network), case["network"], "{name}");
    }
}

#[test]
fn legacy_network_selector_keeps_modern_arguments_strict() {
    use ae_node::application::command;
    let parse = |tail: &[&str]| {
        command::Command::parse(
            ["--execution-profile", "profile.json"]
                .into_iter()
                .chain(tail.iter().copied())
                .map(OsString::from),
        )
    };
    // --network-id is a Rust option. UTF-8 and duplicate rejection stay intact.
    let command::Command::Run(start) = parse(&["--network-id", "ae_日"]).unwrap() else {
        panic!("expected foreground");
    };
    assert_eq!(start.network.as_deref(), Some("ae_日".as_bytes()));
    for args in [
        &["--network-id", "ae_one", "--network-id", "ae_two"][..],
        &["--network-id", "ae_one", "-network_id", "ae_two"],
        &["-network_id", "ae_two", "--network-id", "ae_one"],
        &["-network_id", "--network-id", "ae_one"],
        &["-network-id", "ae_other"],
        &["--network_id", "ae_other"],
        &["--network-id", ""],
        &["--network-id"],
    ] {
        assert!(parse(args).is_err(), "{args:?}");
    }
}

#[test]
fn legacy_network_selector_preserves_release_group_boundaries() {
    use ae_node::application::command;
    for mode in ["foreground", "start", "daemon", "supervise"] {
        if !cfg!(unix) && mode == "supervise" {
            continue;
        }
        for (words, expected) in [
            (&["ae_uat"][..], Some("ae_uat")),
            (&[""], Some("")),
            (&[], None),
            (&["ae_one", "ae_two"], None),
            (&["ae_one", "-network_id", "ae_two"], None),
        ] {
            let mut args = vec![mode, "-aecore", "other", "1", "-network_id"];
            args.extend_from_slice(words);
            args.extend([
                "--control-socket",
                "private/node.sock",
                "--execution-profile",
                "profile.json",
            ]);
            if matches!(mode, "start" | "daemon") {
                args.extend(["--daemon-log", "node.log"]);
            }
            let parsed = command::Command::parse(args.into_iter().map(OsString::from)).unwrap();
            let runtime = match parsed {
                command::Command::Run(args) => args,
                command::Command::Daemon(args) => args.runtime,
                #[cfg(unix)]
                command::Command::Supervise(args) => args.runtime,
                _ => panic!("unexpected {mode} dispatch"),
            };
            assert_eq!(
                runtime.network.as_deref(),
                expected.map(str::as_bytes),
                "{mode} {words:?}"
            );
            assert_eq!(
                runtime.control_socket.as_deref(),
                Some(std::path::Path::new("private/node.sock"))
            );
        }
    }
}
