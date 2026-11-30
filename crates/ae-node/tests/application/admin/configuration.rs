use super::*;
use crate::reload::{control, ready};
use std::{os::unix::net::UnixStream, path::Path};

fn output(path: &Path, arguments: &[&str]) -> Value {
    let result = command(path, arguments);
    assert!(result.status.success(), "{result:?}");
    assert!(result.stderr.is_empty());
    serde_json::from_slice(&result.stdout).unwrap()
}
fn status(path: &Path) -> Value {
    output(path, &["config", "status"])
}
fn update(path: &Path, value: &str, notify: bool) -> Value {
    output(
        path,
        &[
            "config",
            "update",
            value,
            "--notify",
            if notify { "true" } else { "false" },
        ],
    )
}

#[test]
fn pool_policy_commands_share_configuration_and_follow_file_reload() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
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
        let mut process = Process::spawn(&lab, cmd, "pool-configuration");
        let initial = ready(&process);
        assert!(
            command(&path, &["tx_pool", "miner_gas_price", "set", "3000000"])
                .status
                .success()
        );
        assert_eq!(status(&path)["revision"], 1);
        update(
            &path,
            r#"{"mining":{"min_miner_gas_price":4000000,"max_auth_fun_gas":123},"mempool":{"tx_ttl":17}}"#,
            false,
        );
        assert_eq!(
            command(&path, &["tx_pool", "miner_gas_price", "get"]).stdout,
            b"4000000"
        );
        let read = |ready: &Value| {
            request(
                addresses(ready)[0],
                "GET /v3/node-settings HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
        };
        let (code, settings) = read(&initial);
        assert_eq!(code, 200);
        assert_eq!(settings["mempool_tx_ttl"], 17);
        assert_eq!(settings["max_auth_fun_gas"], 123);
        config["mempool"]["tx_ttl"] = json!(50);
        lab.write("node.json", &config);
        assert_eq!(control(&release, "reload")["result"], "applied");
        let after = ready(&process);
        assert_eq!(read(&after).1["mempool_tx_ttl"], 50);
        assert_eq!(
            command(&path, &["tx_pool", "miner_gas_price", "get"]).stdout,
            b"4000000"
        );
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut failed = config.clone();
        failed["mining"]["min_miner_gas_price"] = json!(9000000);
        failed["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
        lab.write("node.json", &failed);
        assert_eq!(control(&release, "reload")["result"], "recovered");
        let after = ready(&process);
        assert_eq!(read(&after).1["mempool_tx_ttl"], 50);
        assert_eq!(
            command(&path, &["tx_pool", "miner_gas_price", "get"]).stdout,
            b"4000000"
        );
        lab.write("node.json", &config);
        assert_eq!(control(&release, "restart")["ok"], true);
        let after = ready(&process);
        assert_eq!(read(&after).1["mempool_tx_ttl"], 50);
        assert_eq!(
            command(&path, &["tx_pool", "miner_gas_price", "get"]).stdout,
            b"1000000000"
        );
        assert_eq!(control(&release, "stop")["ok"], true);
        process.wait(true);
    }
}

#[test]
fn foreground_cache_commands_fence_writes_survive_reload_and_reset_on_restart() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
        config["sync"]["sync_allowed_height_from_top"] = json!(3);
        config["sync"]["resist_forks_from_start"] = json!(false);
        lab.write("node.json", &config);
        let directory = socket::Directory::new();
        let path = directory.path();
        let release = path.with_file_name("control");
        let mut cmd = lab.command();
        cmd.arg("--admin-socket")
            .arg(&path)
            .arg("--control-socket")
            .arg(&release);
        let mut process = Process::spawn(&lab, cmd, "configuration");
        ready(&process);
        let pid = process.child.id();
        let initial = status(&path);
        assert_eq!(initial["revision"], 0);
        assert_eq!(initial["depth"], 3);
        assert_eq!(initial["cached_depth"], 3);
        assert!(initial["active_depth"].is_null());
        let accepted = update(
            &path,
            r#"{"sync":{"sync_allowed_height_from_top":9}}"#,
            false,
        );
        assert_eq!(accepted["stored"], true);
        assert_eq!(accepted["revision"], 1);
        assert_eq!(accepted["resilience_notification"], "none");
        let now = status(&path);
        assert_eq!(now["depth"], 9);
        assert_eq!(now["cached_depth"], 3);
        assert!(now["active_depth"].is_null());
        assert_eq!(
            update(&path, r#"{"sync":{"resist_forks_from_start":true}}"#, true)["resilience_notification"],
            "none"
        );
        let now = status(&path);
        assert_eq!(now["from_start"], true);
        assert!(now["active_depth"].is_null());
        update(&path, r#"{"sync":{"resist_forks_from_start":false}}"#, true);
        let before = status(&path);
        for args in [
            vec![
                "config",
                "update",
                r#"{"sync":{"sync_allowed_height_from_top":"secret-invalid"}}"#,
            ],
            vec!["config", "update", "secret-invalid-json"],
            vec!["config", "update", "{}", "--revision", "0"],
            vec!["config", "update", "{}", "-t", "0"],
        ] {
            let result = command(&path, &args);
            assert!(!result.status.success());
            assert!(result.stdout.is_empty());
            assert!(!String::from_utf8_lossy(&result.stderr).contains("secret-invalid"));
            assert_eq!(status(&path), before);
        }
        // Sending a complete frame then closing the socket cannot undo an
        // accepted write or cause the server to retry it.
        let mut socket = UnixStream::connect(&path).unwrap();
        let bytes = serde_json::to_vec(&json!([
            "config",
            "update",
            "{\"sync\":{\"sync_allowed_height_from_top\":11}}"
        ]))
        .unwrap();
        socket
            .write_all(&(bytes.len() as u32).to_be_bytes())
            .unwrap();
        socket.write_all(&bytes).unwrap();
        drop(socket);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let now = status(&path);
            if now["depth"] == 11 {
                assert_eq!(
                    now["revision"].as_u64().unwrap(),
                    before["revision"].as_u64().unwrap() + 1
                );
                break;
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
        std::fs::write(lab.0.join("node.json"), b"invalid").unwrap();
        assert_eq!(control(&release, "reload")["result"], "rejected");
        assert_eq!(status(&path)["transitioning"], false);
        config["http"]["endpoints"]["chain"] = json!(false);
        lab.write("node.json", &config);
        assert_eq!(control(&release, "reload")["result"], "applied");
        ready(&process);
        let now = status(&path);
        assert_eq!(now["depth"], 11);
        assert_eq!(now["transitioning"], false);
        assert_eq!(control(&release, "pid")["pid"], pid);
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut failing = config.clone();
        failing["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
        lab.write("node.json", &failing);
        assert_eq!(control(&release, "reload")["result"], "recovered");
        ready(&process);
        assert_eq!(status(&path)["depth"], 11);
        assert_eq!(status(&path)["transitioning"], false);
        let revision = status(&path)["revision"].to_string();
        output(&path, &["config", "update", "{}", "--revision", &revision]);
        lab.write("node.json", &config);
        assert_eq!(control(&release, "restart")["ok"], true);
        ready(&process);
        let reset = status(&path);
        assert_eq!(reset["revision"], 0);
        assert_eq!(reset["source_revision"], 0);
        assert_eq!(reset["depth"], 3);
        assert_eq!(control(&release, "pid")["pid"], pid);
        assert_eq!(control(&release, "stop")["ok"], true);
        process.wait(true);
        assert!(!path.exists() && !release.exists());
    }
}

#[test]
fn supervised_admin_proxy_retains_configuration_across_service_reload() {
    use crate::supervision::{Supervised, command as supervised_command};
    let lab = Lab::new("on_demand", false);
    let directory = socket::Directory::new();
    let path = directory.path();
    let release = path.with_file_name("control");
    let mut cmd = supervised_command(&lab, &release);
    cmd.arg("--admin-socket").arg(&path);
    let mut parent = Supervised::new(&lab, cmd);
    let (pid, _) = parent.ready();
    assert_eq!(status(&path)["revision"], 0);
    assert_eq!(
        update(
            &path,
            r#"{"sync":{"sync_allowed_height_from_top":7}}"#,
            true
        )["stored"],
        true
    );
    assert_eq!(status(&path)["depth"], 7);
    let mut config = lab.config();
    config["sync"]["sync_allowed_height_from_top"] = json!(9);
    lab.write("node.json", &config);
    assert_eq!(control(&release, "reload")["result"], "applied");
    assert_eq!(parent.ready().0, pid);
    assert_eq!(status(&path)["depth"], 9);
    assert_eq!(status(&path)["transitioning"], false);
    assert_eq!(control(&release, "stop")["ok"], true);
    parent.process.wait(true);
    assert!(!path.exists() && !release.exists());
}

#[test]
fn foreground_file_policy_changes_apply_after_readiness_and_failed_startup_keeps_prior_policy() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
        config["sync"]["sync_allowed_height_from_top"] = json!(3);
        config["sync"]["resist_forks_from_start"] = json!(false);
        lab.write("node.json", &config);
        let directory = socket::Directory::new();
        let path = directory.path();
        let release = path.with_file_name("control");
        let mut cmd = lab.command();
        cmd.arg("--admin-socket")
            .arg(&path)
            .arg("--control-socket")
            .arg(&release);
        let mut process = Process::spawn(&lab, cmd, "policy-reload");
        ready(&process);
        update(
            &path,
            r#"{"sync":{"sync_allowed_height_from_top":11}}"#,
            true,
        );
        config["sync"]["sync_allowed_height_from_top"] = json!(7);
        config["sync"]["resist_forks_from_start"] = json!(true);
        lab.write("node.json", &config);
        assert_eq!(control(&release, "reload")["result"], "applied");
        ready(&process);
        let now = status(&path);
        assert_eq!(now["depth"], 7);
        assert_eq!(now["from_start"], true);
        assert_eq!(now["cached_depth"], 11);
        assert!(now["active_depth"].is_null());
        assert_eq!(now["synchronized"], false);
        assert_eq!(now["transitioning"], false);
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut failing = config.clone();
        failing["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
        failing["sync"]["sync_allowed_height_from_top"] = json!(5);
        failing["sync"]["resist_forks_from_start"] = json!(false);
        lab.write("node.json", &failing);
        assert_eq!(control(&release, "reload")["result"], "recovered");
        ready(&process);
        let recovered = status(&path);
        assert_eq!(recovered["depth"], 7);
        assert_eq!(recovered["from_start"], true);
        assert_eq!(recovered["active_depth"], 7);
        assert_eq!(recovered["synchronized"], false);
        assert_eq!(recovered["transitioning"], false);
        config["sync"]["sync_allowed_height_from_top"] = json!(0);
        lab.write("node.json", &config);
        assert_eq!(control(&release, "reload")["result"], "applied");
        ready(&process);
        assert_eq!(status(&path)["depth"], 0);
        assert_eq!(control(&release, "stop")["ok"], true);
        process.wait(true);
    }
}
