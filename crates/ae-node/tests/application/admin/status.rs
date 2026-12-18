use super::*;

fn modes(path: &std::path::Path, offline: bool, maintenance: bool) {
    for (mode, enabled) in [("offline", offline), ("maintenance", maintenance)] {
        let output = command(path, &[mode, "status"]);
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
        let expected: &[u8] = if enabled { b"on\n" } else { b"off\n" };
        assert_eq!(output.stdout, expected, "{mode}");
    }
}

#[test]
fn mode_status_follows_active_generation_through_cache_updates_and_reload() {
    use crate::reload::{control, ready};
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    lab.write("node.json", &config);
    let directory = socket::Directory::new();
    let path = directory.path();
    let release = path.with_file_name("control");
    let mut cmd = lab.command();
    cmd.arg("--admin-socket")
        .arg(&path)
        .arg("--control-socket")
        .arg(&release);
    let mut process = Process::spawn(&lab, cmd, "mode-status");
    let initial = ready(&process);
    assert_eq!(addresses(&initial).len(), 5);
    modes(&path, true, false);
    for args in [
        vec!["offline", "status", "-t", "0"],
        vec!["offline", "-t", "10", "status"],
        vec!["offline", "status", "-t0"],
    ] {
        let output = command(&path, &args);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"on\n");
    }
    for args in [
        vec!["maintenance", "status", "-t", "-1"],
        vec!["offline", "status", "-t"],
        vec!["maintenance", "status", "-t0", "-t1"],
        vec!["offline", "status", "status"],
        vec!["offline", "unknown"],
    ] {
        assert_eq!(command(&path, &args).status.code(), Some(2));
    }
    // The cached configuration has changed, but the active services have not.
    let patch = command(
        &path,
        &[
            "config",
            "update",
            r#"{"system":{"maintenance_mode":true}}"#,
        ],
    );
    assert!(patch.status.success(), "{patch:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&patch.stdout).unwrap()["stored"],
        true
    );
    modes(&path, true, false);
    // The next generation may select maintenance even while its configured
    // external HTTP port belongs to an unrelated listener.
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let external = occupied.local_addr().unwrap();
    config["http"]["external"]["port"] = json!(external.port());
    config["system"]["maintenance_mode"] = json!(true);
    lab.write("node.json", &config);
    assert_eq!(control(&release, "reload")["result"], "applied");
    let maintenance = ready(&process);
    assert_eq!(maintenance["genesis"], initial["genesis"]);
    assert!(addresses(&maintenance).is_empty());
    assert!(maintenance["sync"].is_null());
    modes(&path, false, true);
    let mut rejected = config.clone();
    rejected["system"]["maintenance_mode"] = json!(false);
    rejected["mining"]["micro_block_cycle"] = json!(37);
    lab.write("node.json", &rejected);
    assert_eq!(control(&release, "reload")["result"], "rejected");
    modes(&path, false, true);
    config["system"]["maintenance_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    lab.write("node.json", &config);
    // Re-enabling HTTP now requires that same port. A failed activation
    // must recover maintenance and its admin owner without any listeners.
    assert_eq!(control(&release, "reload")["result"], "recovered");
    let restored = ready(&process);
    assert_eq!(restored["genesis"], initial["genesis"]);
    assert!(addresses(&restored).is_empty());
    modes(&path, false, true);
    drop(occupied);
    assert_eq!(control(&release, "reload")["result"], "applied");
    let resumed = ready(&process);
    assert_eq!(resumed["genesis"], initial["genesis"]);
    assert_eq!(addresses(&resumed).len(), 5);
    assert!(addresses(&resumed).contains(&external));
    let (code, _) = request(
        external,
        "GET /v3/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(code, 200);
    modes(&path, false, false);
    assert_eq!(control(&release, "stop")["ok"], true);
    process.wait(true);
}

#[test]
fn maintenance_start_checks_endpoint_groups_and_defers_inactive_listener_settings() {
    use crate::reload::{control, ready};
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["maintenance_mode"] = json!(true);
    // Both are schema-valid integers but invalid for an active listener.
    config["http"]["internal"]["acceptors"] = json!(0);
    config["websocket"]["channel"]["acceptors"] = json!(0);
    lab.write("node.json", &config);
    let directory = socket::Directory::new();
    let path = directory.path();
    let release = path.with_file_name("control");
    let mut cmd = lab.command();
    cmd.arg("--admin-socket")
        .arg(&path)
        .arg("--control-socket")
        .arg(&release);
    let mut process = Process::spawn(&lab, cmd, "maintenance");
    let initial = ready(&process);
    assert!(addresses(&initial).is_empty());
    modes(&path, false, true);
    let before = control(&release, "ping");
    // The endpoint group check still runs. The schema accepts a boolean,
    // but the original group's obsolete-list subtraction requires a list.
    let mut bad_groups = config.clone();
    bad_groups["http"]["endpoints"]["obsolete"] = json!(false);
    lab.write("node.json", &bad_groups);
    assert_eq!(control(&release, "reload")["result"], "rejected");
    assert_eq!(control(&release, "ping"), before);
    config["system"]["maintenance_mode"] = json!(false);
    lab.write("node.json", &config);
    assert_eq!(control(&release, "reload")["result"], "rejected");
    config["http"]["internal"]["acceptors"] = json!(1);
    lab.write("node.json", &config);
    assert_eq!(control(&release, "reload")["result"], "rejected");
    assert_eq!(control(&release, "ping"), before);
    modes(&path, false, true);
    assert_eq!(control(&release, "stop")["ok"], true);
    let stopped = process.event("stopped");
    assert_eq!(stopped["joined"], true);
    assert_eq!(stopped["failed"], false);
    process.wait(true);
}

#[test]
fn status_cli_has_native_rows_and_error_exit_streams_in_normal_and_development_modes() {
    for normal in [true, false] {
        let lab = Lab::new("on_demand", normal);
        let directory = socket::Directory::new();
        let path = directory.path();
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "status");
        let ready = process.event("ready");
        if !normal {
            let address = addresses(&ready)[0];
            let deadline = Instant::now() + Duration::from_secs(15);
            // Readiness permits HTTP before the emitter's first command is
            // complete. Header-only reads fit beside its import reservation;
            // full-block reads would compete for the same bounded budget.
            loop {
                let (code, top) = request(
                    address,
                    "GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                );
                assert_eq!(code, 200, "{top}");
                if top["height"] == 1 {
                    break;
                }
                assert_eq!(top["height"], 0, "unexpected Development production");
                assert!(Instant::now() < deadline, "initial Development key: {top}");
                thread::sleep(Duration::from_millis(5));
            }
            loop {
                let (code, key) = request(
                    address,
                    "GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                );
                // A committed key can become visible just before its owned
                // import receipt releases the budget. Honor only the native
                // overload disposition and its three-second retry interval.
                if code == 503 && key == serde_json::json!({"reason":"Temporary overload"}) {
                    assert!(
                        Instant::now() + Duration::from_secs(3) < deadline,
                        "initial Development admission did not release its budget: {key}"
                    );
                    thread::sleep(Duration::from_secs(3));
                    continue;
                }
                assert_eq!(code, 200, "{key}");
                assert_eq!(key["height"], 1);
                assert_eq!(key["version"], 6);
                // Direct emit_kb commits an unsealed candidate. The native
                // client serializer omits nonce and pow when key_seal=no_value.
                assert!(key.get("nonce").is_none(), "{key}");
                assert!(key.get("pow").is_none(), "{key}");
                break;
            }
        }
        modes(&path, false, false);
        let result = command(&path, &["status"]);
        assert!(result.status.success(), "{result:?}");
        assert!(result.stderr.is_empty());
        let text = std::str::from_utf8(&result.stdout).unwrap();
        let fields = socket::status_fields(text);
        assert_eq!(fields["Top block height"], if normal { "0" } else { "1" });
        assert_eq!(
            fields["Top block protocol"],
            if normal { "1 (roma)" } else { "6 (ceres)" }
        );
        assert_eq!(fields["Difficulty"], "1338");
        assert_eq!(fields["Peer count"], "0");
        assert_eq!(fields["Network id"], "ae_application_tests");
        assert_eq!(fields["Sync progress"], "100.0");
        let result = command(&path, &["status", "-t", "0"]);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stderr.is_empty());
        assert_eq!(result.stdout, b"Admin request timed out\n");
        assert_eq!(command(&path, &["status", "--bad"]).status.code(), Some(2));
        process.signal(rustix::process::Signal::TERM);
        process.event("stopped");
        process.wait(true);
        let result = command(&path, &["status"]);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stderr.is_empty());
        assert_eq!(result.stdout, b"Node is not running!\n");
    }
}
