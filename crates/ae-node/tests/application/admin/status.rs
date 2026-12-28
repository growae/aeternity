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
        vec!["offline", "status", "-t0", "-t1"],
        vec!["offline", "-t", "1", "status", "-t", "-0"],
    ] {
        let output = command(&path, &args);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"on\n");
    }
    for args in [
        vec!["maintenance", "status", "-t", "-1"],
        vec!["offline", "status", "-t"],
        vec!["maintenance", "status", "-t0", "-t-1"],
        vec!["offline", "status", "status"],
        vec!["offline", "unknown"],
        vec!["offline", "on", "off"],
        vec!["maintenance", "-t-1", "on"],
        vec!["maintenance", "off", "-t", "18446744073709551616"],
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
    // A mode change must validate the captured listener before teardown,
    // even if it was inactive at startup.
    let error = command(&path, &["offline", "on"]);
    assert_eq!(error.status.code(), Some(1), "{error:?}");
    assert_eq!(control(&release, "ping"), before);
    modes(&path, false, true);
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

fn change_mode(path: &std::path::Path, args: &[&str]) {
    let output = command(path, args);
    assert!(output.status.success(), "{args:?} {output:?}");
    assert!(
        output.stdout.is_empty() && output.stderr.is_empty(),
        "{output:?}"
    );
}

#[test]
fn mode_switch_keeps_live_policy_and_storage_without_reloading_inputs() {
    use crate::reload::{control, ready};
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["http"]["endpoints"]["node_settings"] = json!(true);
    lab.write("node.json", &config);
    let directory = socket::Directory::new();
    let path = directory.path();
    let release = path.with_file_name("control");
    let mut cmd = lab.command();
    cmd.arg("--admin-socket")
        .arg(&path)
        .arg("--control-socket")
        .arg(&release);
    let mut process = Process::spawn(&lab, cmd, "switch");
    let initial = ready(&process);
    assert!(initial["sync"].is_string(), "{initial}");
    let old_sync: SocketAddr = initial["sync"].as_str().unwrap().parse().unwrap();
    let patch = command(
        &path,
        &[
            "config",
            "update",
            r#"{"mempool":{"tx_ttl":17},"system":{"maintenance_mode":true}}"#,
        ],
    );
    assert!(patch.status.success(), "{patch:?}");
    let set = command(&path, &["tx_pool", "miner_gas_price", "set", "3000000"]);
    assert!(set.status.success(), "{set:?}");
    let check_policy = || {
        let status = command(&path, &["config", "status"]);
        assert!(status.status.success(), "{status:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&status.stdout).unwrap()["revision"],
            2
        );
        assert_eq!(
            command(&path, &["tx_pool", "miner_gas_price", "get"]).stdout,
            b"3000000"
        );
    };
    check_policy();
    lab.write("node.json", &Value::Null);
    modes(&path, false, false);
    change_mode(&path, &["offline", "-t", "+10000", "on"]);
    let offline = ready(&process);
    assert_eq!(offline["genesis"], initial["genesis"]);
    assert_eq!(addresses(&offline).len(), 5);
    assert!(offline["sync"].is_null());
    assert!(TcpStream::connect_timeout(&old_sync, Duration::from_secs(1)).is_err());
    modes(&path, true, false);
    check_policy();
    let (code, settings) = request(
        addresses(&offline)[0],
        "GET /v3/node-settings HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(code, 200, "{settings}");
    assert_eq!(settings["mempool_tx_ttl"], 17);
    let before = control(&release, "ping");
    change_mode(&path, &["offline", "on", "-t10000"]);
    let repeated = command(&path, &["offline", "on", "-t0"]);
    assert_eq!(repeated.status.code(), Some(1));
    assert_eq!(control(&release, "ping"), before);
    assert_eq!(control(&release, "reload")["result"], "rejected");
    modes(&path, true, false);
    let expired = command(&path, &["maintenance", "on", "-t", "0"]);
    assert_eq!(expired.status.code(), Some(1));
    assert!(expired.stdout.is_empty() && !expired.stderr.is_empty());
    let maintenance = ready(&process);
    assert!(addresses(&maintenance).is_empty());
    assert!(maintenance["sync"].is_null());
    modes(&path, false, true);
    check_policy();
    // Either off command selects normal, irrespective of the current mode.
    change_mode(&path, &["offline", "off"]);
    let normal = ready(&process);
    assert_eq!(addresses(&normal).len(), 5);
    assert!(normal["sync"].is_string());
    assert_eq!(normal["genesis"], initial["genesis"]);
    modes(&path, false, false);
    check_policy();
    config["system"]["offline_mode"] = json!(true);
    lab.write("node.json", &config);
    assert_eq!(control(&release, "reload")["result"], "applied");
    let offline = ready(&process);
    assert!(offline["sync"].is_null());
    modes(&path, true, false);
    change_mode(&path, &["maintenance", "off"]);
    let normal = ready(&process);
    assert!(normal["sync"].is_string());
    modes(&path, false, false);
    assert_eq!(control(&release, "stop")["ok"], true);
    let stopped = process.event("stopped");
    assert_eq!(stopped["joined"], true);
    assert_eq!(stopped["failed"], false);
    process.wait(true);
}

#[test]
fn mode_activation_recovers_maintenance_and_preserves_cache_when_http_port_is_unavailable() {
    use crate::reload::{control, ready};
    use std::os::unix::fs::MetadataExt;
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["maintenance_mode"] = json!(true);
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let external = occupied.local_addr().unwrap();
    config["http"]["external"]["port"] = json!(external.port());
    lab.write("node.json", &config);
    let directory = socket::Directory::new();
    let path = directory.path();
    let mut cmd = lab.command();
    let release = path.with_file_name("control");
    cmd.arg("--admin-socket")
        .arg(&path)
        .arg("--control-socket")
        .arg(&release);
    let mut process = Process::spawn(&lab, cmd, "recover-mode");
    let initial = ready(&process);
    assert!(addresses(&initial).is_empty());
    let cache = || {
        let status = command(&path, &["config", "status"]);
        assert!(status.status.success(), "{status:?}");
        serde_json::from_slice::<Value>(&status.stdout).unwrap()["revision"].clone()
    };
    let revision = cache();
    let inode = std::fs::metadata(&path).unwrap().ino();
    let generation = || control(&release, "ping")["generation"].as_u64().unwrap();
    let before = generation();
    let result = command(&path, &["maintenance", "off"]);
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    assert!(result.stdout.is_empty() && !result.stderr.is_empty());
    let restored = ready(&process);
    assert!(addresses(&restored).is_empty());
    assert!(restored["sync"].is_null());
    assert_eq!(restored["genesis"], initial["genesis"]);
    assert_eq!(generation(), before + 1);
    assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
    modes(&path, false, true);
    assert_eq!(cache(), revision);
    drop(occupied);
    change_mode(&path, &["offline", "on"]);
    let offline = ready(&process);
    assert!(addresses(&offline).contains(&external));
    assert_eq!(generation(), before + 2);
    assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
    assert!(offline["sync"].is_null());
    assert_eq!(cache(), revision);
    modes(&path, true, false);
    change_mode(&path, &["maintenance", "on"]);
    let maintenance = ready(&process);
    assert!(addresses(&maintenance).is_empty());
    assert_eq!(cache(), revision);
    modes(&path, false, true);
    assert_eq!(generation(), before + 3);
    assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
    let _reclaimed = TcpListener::bind(external).unwrap();
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(process.event("stopped")["joined"], true);
    process.wait(true);
}

#[test]
fn mode_switch_from_development_preserves_the_emitted_key_after_a_client_disconnects() {
    use crate::reload::ready;
    use std::os::unix::net::UnixStream;
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    lab.write("node.json", &config);
    let directory = socket::Directory::new();
    let path = directory.path();
    let mut cmd = lab.command();
    cmd.arg("--admin-socket").arg(&path);
    let mut process = Process::spawn(&lab, cmd, "switch-dev");
    let initial = ready(&process);
    assert!(initial["sync"].is_null());
    let address = addresses(&initial)[0];
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (code, top) = request(
            address,
            "GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        assert_eq!(code, 200, "{top}");
        if top["height"] == 1 {
            break;
        }
        assert_eq!(top["height"], 0);
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    let read_key = |address| {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let (code, key) = request(
                address,
                "GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            );
            if code == 503 && key == json!({"reason":"Temporary overload"}) {
                assert!(Instant::now() + Duration::from_secs(3) < deadline);
                thread::sleep(Duration::from_secs(3));
                continue;
            }
            assert_eq!(code, 200, "{key}");
            assert_eq!(key["height"], 1, "{key}");
            assert_eq!(key["version"], 6);
            assert!(key["state_hash"].is_string(), "{key}");
            break key;
        }
    };
    let original = read_key(address);
    let mut client = UnixStream::connect(&path).unwrap();
    let bytes = serde_json::to_vec(&["offline", "on"]).unwrap();
    client
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    client.write_all(&bytes).unwrap();
    drop(client);
    let offline = ready(&process);
    assert!(offline["sync"].is_null());
    modes(&path, true, false);
    assert_eq!(read_key(addresses(&offline)[0]), original);
    change_mode(&path, &["maintenance", "on"]);
    let maintenance = ready(&process);
    assert!(addresses(&maintenance).is_empty());
    modes(&path, false, true);
    change_mode(&path, &["maintenance", "off"]);
    let normal = ready(&process);
    assert!(normal["sync"].is_string());
    modes(&path, false, false);
    assert_eq!(read_key(addresses(&normal)[0]), original);
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(process.event("stopped")["joined"], true);
    process.wait(true);
}
