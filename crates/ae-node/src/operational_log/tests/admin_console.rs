use super::*;
use crate::{admin, application, test_execution_profile, test_socket};
use serde_json::{Value, json};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn node(dir: &Directory) -> application::Running {
    let account = ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &[96; 32]);
    std::fs::create_dir_all(dir.0.join("resources/aecore")).unwrap();
    for (name, value) in [
        (
            "alloc.json",
            json!({account.clone():1_000_000_000_000_000_000u64}),
        ),
        ("profile.json", test_execution_profile::default_value()),
        (
            "node.json",
            json!({
                "fork_management":{"network_id":"ae_application_tests"},
                "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
                "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
                "mining":{"autostart":false,"beneficiary":account,"cuckoo":{"miners":[]}},
                "keys":{"dir":"keys","peer_password":"local-test"},"include_default_peers":false,
                "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false},
                "metrics":{"host":"127.0.0.1","rules":[{"name":"ae.**","actions":"none"}]},
                "websocket":{"channel":{"port":0}},
                "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0}}
            }),
        ),
    ] {
        std::fs::write(dir.0.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
    }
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
        ]
        .map(OsString::from)
        .into_iter()
        .chain([
            OsString::from("--dry-run-worker"),
            executable.as_os_str().into(),
        ]),
    )
    .unwrap() else {
        panic!("runtime arguments");
    };
    let plan = arguments
        .stage(
            &dir.0,
            &BTreeMap::from([(OsString::from("HOME"), dir.0.as_os_str().into())]),
            &executable,
        )
        .unwrap();
    let mut running = plan.open().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
    running
}

async fn command(path: &Path, selector: &str, timeout: Option<&str>) -> admin::Response {
    let mut args = vec![OsString::from("--socket"), path.as_os_str().into()];
    args.extend(["logging", "console", selector].map(OsString::from));
    if let Some(timeout) = timeout {
        args.extend(["-t", timeout].map(OsString::from));
    }
    within(admin::execute(admin::Arguments::parse(args).unwrap()))
        .await
        .unwrap()
}

#[tokio::test]
async fn socket_console_commands_match_native_output_and_preserve_other_sinks() {
    let dir = Directory::new();
    let running = node(&dir).await;
    let capture = Capture::default();
    let settings = Settings {
        level: Some(Level::Warning),
        ..dir.settings()
    };
    let owner = Owner::with_console(
        settings.clone(),
        Limits::default(),
        Box::new(capture.clone()),
    )
    .unwrap();
    let log = owner.handle();
    let socket = test_socket::Directory::new();
    let path = socket.path();
    let server = admin::Listener::bind(&path)
        .unwrap()
        .with_logging(Some(log.clone()))
        .start(running.handle());
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_console_filter.json"
    ))
    .unwrap();
    let sinks = [
        (Sink::General, "general"),
        (Sink::Sync, "sync"),
        (Sink::Database, "database"),
    ];
    let levels = [
        Level::Debug,
        Level::Info,
        Level::Notice,
        Level::Warning,
        Level::Error,
        Level::Critical,
        Level::Alert,
        Level::Emergency,
        Level::None,
    ];
    let mut previous = "warning";
    let mut files: [Vec<String>; 3] = Default::default();
    let mut accepted = 0;
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 216);
    for (index, row) in cases.iter().enumerate() {
        let response = command(&path, row["selector"].as_str().unwrap(), None).await;
        assert_eq!(
            response,
            admin::Response {
                success: true,
                text: format!("{previous}\n")
            }
        );
        previous = row["lowest"].as_str().unwrap();
        let expected: Vec<_> = row["console"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap())
            .collect();
        for (sink_index, (sink, label)) in sinks.iter().enumerate() {
            for level in levels {
                let name = format!("{label}:{}", level.name());
                let message = format!("{index}:{name}");
                let file = matches!(
                    level,
                    Level::Warning
                        | Level::Error
                        | Level::Critical
                        | Level::Alert
                        | Level::Emergency
                );
                let enabled = file || expected.contains(&name.as_str());
                assert_eq!(
                    log.record(*sink, level, &message),
                    Ok(if enabled {
                        Admission::Accepted
                    } else {
                        Admission::Filtered
                    })
                );
                accepted += u64::from(enabled);
                if file {
                    files[sink_index].push(message);
                }
            }
        }
        within(log.flush()).await.unwrap();
        let bytes = std::mem::take(&mut *lock(&capture.0));
        let actual: Vec<String> = std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|s| {
                serde_json::from_str::<Value>(s).unwrap()["message"]
                    .as_str()
                    .unwrap()
                    .into()
            })
            .collect();
        assert_eq!(
            actual,
            expected
                .iter()
                .map(|s| format!("{index}:{s}"))
                .collect::<Vec<_>>()
        );
        assert_eq!(log.settings(), settings);
    }
    let zero = command(&path, "=debug", Some("0")).await;
    assert_eq!(
        zero,
        admin::Response {
            success: false,
            text: "Admin request timed out before submission\n".into()
        }
    );
    assert_eq!(
        command(&path, "info", None).await.text,
        format!("{previous}\n")
    );
    within(server.join()).await.unwrap();
    assert!(!path.exists());
    let status = within(owner.shutdown()).await.unwrap();
    assert!(status.joined);
    assert_eq!(
        (status.accepted, status.written, status.filtered),
        (accepted, accepted, 5832 - accepted)
    );
    for (i, (sink, _)) in sinks.iter().enumerate() {
        let actual: Vec<String> = dir
            .records(*sink)
            .iter()
            .map(|r| r["message"].as_str().unwrap().into())
            .collect();
        assert_eq!(actual, files[i]);
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn socket_console_commands_report_missing_and_closed_loggers() {
    let dir = Directory::new();
    let running = node(&dir).await;
    let socket = test_socket::Directory::new();
    let path = socket.path();
    let unavailable = admin::Response {
        success: false,
        text: "Console logging unavailable\n".into(),
    };
    let server = admin::Listener::bind(&path)
        .unwrap()
        .start(running.handle());
    assert_eq!(command(&path, "warning", None).await, unavailable);
    within(server.join()).await.unwrap();
    let owner = Owner::with_console(
        dir.settings(),
        Limits::default(),
        Box::new(Capture::default()),
    )
    .unwrap();
    let log = owner.handle();
    let server = admin::Listener::bind(&path)
        .unwrap()
        .with_logging(Some(log))
        .start(running.handle());
    assert!(command(&path, "warning", None).await.success);
    assert!(within(owner.shutdown()).await.unwrap().joined);
    assert_eq!(command(&path, "info", None).await, unavailable);
    within(server.join()).await.unwrap();
    assert!(!path.exists());
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}
