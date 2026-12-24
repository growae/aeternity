use super::admin::socket::Directory;
use super::*;
use std::{
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::UnixStream,
    },
    path::Path,
    process::Output,
};

fn control(action: &str, path: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command
        .env_clear()
        .arg(action)
        .arg("--socket")
        .arg(path)
        .args(["-t", "10000"]);
    command
}
fn native(name: &str, output: Output, pid: u32) {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_release_lifecycle.json")).unwrap();
    let case = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .unwrap();
    assert_eq!(
        output.status.code().unwrap(),
        case["status"].as_i64().unwrap() as i32,
        "{output:?}"
    );
    assert_eq!(
        String::from_utf8(output.stdout)
            .unwrap()
            .replace(&pid.to_string(), "<PID>"),
        case["stdout"].as_str().unwrap()
    );
    // Transport-specific errors differ (erl_call versus a private Unix socket).
    if !matches!(name, "stop-dead" | "restart-dead") {
        assert_eq!(output.stderr, case["stderr"].as_str().unwrap().as_bytes());
    }
}
fn joined(process: &Process) {
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
}
fn available_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
fn live(ready: &Value) -> Value {
    let address = addresses(ready)[0];
    assert_eq!(request(address,"GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").0,404);
    assert_eq!(
        request(
            address,
            "POST /v3/dry-run HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"txs\":[]}"
        ),
        (200, json!({"results":[]}))
    );
    let peer = request(
        address,
        "GET /v3/peers/pubkey HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(peer.0, 200);
    json!([ready["genesis"], peer.1])
}

#[test]
fn native_foreground_lifecycle_restarts_join_and_reopen_in_same_process() {
    let lab = Lab::new("on_demand", false);
    let directory = Directory::new();
    let path = directory.path();
    let admin_path = path.with_file_name("admin.sock");
    let mut cmd = lab.command();
    cmd.arg("--control-socket")
        .arg(&path)
        .arg("--admin-socket")
        .arg(&admin_path)
        .env("AE__HTTP__ENDPOINTS__CHAIN", "false");
    let mut process = Process::spawn(&lab, cmd, "lifecycle");
    let pid = process.child.id();
    let mut ready = process.event("ready");
    let identity = live(&ready);
    native("ping-live", control("ping", &path).output().unwrap(), pid);
    native("pid-live", control("pid", &path).output().unwrap(), pid);
    for generation in [2, 3] {
        let old = addresses(&ready);
        let mut config = lab.config();
        let port = available_port();
        config["http"]["external"]["port"] = json!(port);
        lab.write("node.json", &config);
        native(
            &format!("restart-{generation}"),
            control("restart", &path).output().unwrap(),
            pid,
        );
        joined(&process);
        ready = process.event("ready");
        assert_eq!(addresses(&ready)[0].port(), port);
        assert_eq!(live(&ready), identity);
        native(
            &format!("pid-after-{generation}"),
            control("pid", &path).output().unwrap(),
            pid,
        );
        for address in old {
            if !addresses(&ready).contains(&address) {
                drop(TcpListener::bind(address).unwrap());
            }
        }
        let admin = Command::new(env!("CARGO_BIN_EXE_ae-node"))
            .env_clear()
            .args(["admin", "--socket"])
            .arg(&admin_path)
            .args(["tx_pool", "size"])
            .output()
            .unwrap();
        assert!(admin.status.success() && admin.stderr.is_empty());
        assert_eq!(admin.stdout, b"0");
    }
    let stop = control("stop", &path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    joined(&process);
    // Reap the child while the stop client waits for OS-process disappearance.
    process.wait(true);
    native("stop", stop.wait_with_output().unwrap(), pid);
    assert!(!path.exists() && !admin_path.exists());
    for name in ["ping-dead", "pid-dead", "stop-dead", "restart-dead"] {
        native(
            name,
            control(name.split('-').next().unwrap(), &path)
                .output()
                .unwrap(),
            pid,
        );
    }
    let mut cmd = lab.command();
    cmd.arg("--control-socket").arg(&path);
    let mut process = Process::spawn(&lab, cmd, "reboot");
    let ready = process.event("ready");
    native(
        "reboot-without-heart",
        control("reboot", &path).output().unwrap(),
        process.child.id(),
    );
    joined(&process);
    process.wait(true);
    native(
        "ping-after-reboot",
        control("ping", &path).output().unwrap(),
        process.child.id(),
    );
    assert!(!path.exists());
    for address in addresses(&ready) {
        drop(TcpListener::bind(address).unwrap());
    }
}

#[test]
fn restart_failure_exits_after_join_without_fallback_and_database_remains_reopenable() {
    let lab = Lab::new("on_demand", false);
    let directory = Directory::new();
    let path = directory.path();
    let mut cmd = lab.command();
    cmd.arg("--control-socket").arg(&path);
    let mut process = Process::spawn(&lab, cmd, "profile-restart");
    let ready = process.event("ready");
    let mut wrong = profile::default_value();
    wrong["diagnostic"] = json!("test");
    lab.write("profile.json", &wrong);
    assert!(control("restart", &path).output().unwrap().status.success());
    joined(&process);
    process.wait(false);
    let error = std::fs::read_to_string(&process.log).unwrap();
    assert!(error.contains("database"), "{error}");
    assert!(!error.contains("import --archive"), "{error}");
    assert!(!path.exists());
    for address in addresses(&ready) {
        drop(TcpListener::bind(address).unwrap());
    }
    lab.write("profile.json", &profile::default_value());
    let mut cmd = lab.command();
    cmd.arg("--control-socket").arg(&path);
    let mut process = Process::spawn(&lab, cmd, "recovered-profile");
    assert_eq!(process.event("ready")["genesis"], ready["genesis"]);
    process.signal(rustix::process::Signal::TERM);
    joined(&process);
    process.wait(true);
    assert!(!path.exists());
}

#[test]
fn disconnected_restart_finishes_and_zero_timeout_does_not_stop_node() {
    let lab = Lab::new("on_demand", false);
    let directory = Directory::new();
    let path = directory.path();
    let mut cmd = lab.command();
    cmd.arg("--control-socket").arg(&path);
    let mut process = Process::spawn(&lab, cmd, "disconnected");
    process.event("ready");
    let result = Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .args(["stop", "--socket"])
        .arg(&path)
        .args(["-t", "0"])
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(!String::from_utf8_lossy(&result.stderr).contains("outcome is unknown"));
    native(
        "ping-live",
        control("ping", &path).output().unwrap(),
        process.child.id(),
    );
    let mut client = UnixStream::connect(&path).unwrap();
    let frame = br#"[1,"restart"]"#;
    client
        .write_all(&(frame.len() as u32).to_be_bytes())
        .unwrap();
    client.write_all(frame).unwrap();
    drop(client);
    joined(&process);
    process.event("ready");
    native(
        "pid-live",
        control("pid", &path).output().unwrap(),
        process.child.id(),
    );
    process.signal(rustix::process::Signal::INT);
    joined(&process);
    process.wait(true);
    assert!(!path.exists());
}

#[test]
fn control_socket_rejects_collisions_symlinks_and_public_directories_before_storage() {
    let lab = Lab::new("on_demand", false);
    let directory = Directory::new();
    let path = directory.path();
    std::fs::write(&path, b"preserve").unwrap();
    for round in 0..3 {
        if round == 1 {
            std::fs::remove_file(&path).unwrap();
            symlink(lab.0.join("target"), &path).unwrap();
        }
        if round == 2 {
            std::fs::remove_file(&path).unwrap();
            std::fs::set_permissions(
                path.parent().unwrap(),
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();
        }
        let mut cmd = lab.command();
        cmd.arg("--control-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "bad-control");
        process.wait(false);
        assert!(!lab.0.join("chain").exists());
        if round == 0 {
            assert_eq!(std::fs::read(&path).unwrap(), b"preserve");
        }
        if round == 1 {
            assert!(std::fs::symlink_metadata(&path).unwrap().is_symlink());
            assert!(!lab.0.join("target").exists());
        }
    }
}
