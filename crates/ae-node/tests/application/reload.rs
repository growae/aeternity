use super::admin::socket::Directory;
use super::*;
use std::{os::unix::net::UnixStream, path::Path};

fn submit(path: &Path, action: &str) -> UnixStream {
    let mut socket = UnixStream::connect(path).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let bytes = serde_json::to_vec(&json!([1, action])).unwrap();
    socket
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    socket.write_all(&bytes).unwrap();
    socket
}
fn response(mut socket: UnixStream) -> Value {
    let mut length = [0; 4];
    socket.read_exact(&mut length).unwrap();
    let length = u32::from_be_bytes(length) as usize;
    assert!(length <= 512);
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}
pub(super) fn control(path: &Path, action: &str) -> Value {
    response(submit(path, action))
}
fn gas(path: &Path, value: Option<&str>) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command
        .env_clear()
        .args(["admin", "--socket"])
        .arg(path)
        .args(["tx_pool", "miner_gas_price"]);
    if let Some(value) = value {
        command.args(["set", value]);
    } else {
        command.arg("get");
    }
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}
pub(super) fn ready(process: &Process) -> Value {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let event = process
            .lines
            .recv_timeout(end.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|e| panic!("{e}: {}", std::fs::read_to_string(&process.log).unwrap()));
        if event["event"] == "ready" {
            return event;
        }
        assert_eq!(event["event"], "stopped");
        assert_eq!(event["joined"], true);
    }
}
fn status(ready: &Value, path: &str) -> u16 {
    request(
        addresses(ready)[0],
        &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
    .0
}
fn start(lab: &Lab, path: &Path, admin: &Path) -> Process {
    let mut command = lab.command();
    command
        .arg("--control-socket")
        .arg(path)
        .arg("--admin-socket")
        .arg(admin);
    Process::spawn(lab, command, "reload")
}

#[test]
fn foreground_reload_preserves_lifetime_and_rejects_invalid_candidates() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
        lab.write("node.json", &config);
        let dir = Directory::new();
        let path = dir.path();
        let admin = path.with_file_name("admin");
        let mut process = start(&lab, &path, &admin);
        let first = ready(&process);
        let pid = process.child.id();
        gas(&admin, Some("3141592653"));
        let initial = control(&path, "ping");
        assert_eq!(initial["generation"], 1);
        std::fs::write(lab.0.join("node.json"), b"bad json").unwrap();
        assert_eq!(control(&path, "reload")["result"], "rejected");
        assert_eq!(control(&path, "ping"), initial);
        assert_eq!(status(&first, "/v3/status"), 200);
        let mut changed = config.clone();
        changed["sync"]["sync_allowed_height_from_top"] = json!(37);
        lab.write("node.json", &changed);
        assert_eq!(control(&path, "reload")["result"], "rejected");
        assert_eq!(control(&path, "ping"), initial);
        lab.write("node.json", &config);
        let mut profile = profile::default_value();
        profile["diagnostic"] = json!("test");
        lab.write("profile.json", &profile);
        assert_eq!(control(&path, "reload")["result"], "rejected");
        assert_eq!(control(&path, "ping"), initial);
        lab.write("profile.json", &profile::default_value());
        config["http"]["endpoints"]["chain"] = json!(false);
        lab.write("node.json", &config);
        let applied = control(&path, "reload");
        assert_eq!(applied["result"], "applied");
        assert_eq!(applied["ok"], true);
        assert_eq!(applied["generation"], 2);
        assert_eq!(applied["pid"], pid);
        let next = ready(&process);
        assert_eq!(next["genesis"], first["genesis"]);
        assert_eq!(status(&next, "/v3/key-blocks/current/height"), 404);
        assert_eq!(status(&next, "/v3/status"), 200);
        assert_eq!(gas(&admin, None), "3141592653");
        // A disconnected accepted client cannot cancel a reload.
        config["http"]["endpoints"]["chain"] = json!(true);
        lab.write("node.json", &config);
        drop(submit(&path, "reload"));
        let last = ready(&process);
        assert_eq!(status(&last, "/v3/key-blocks/current/height"), 200);
        assert_eq!(control(&path, "pid")["pid"], pid);
        assert_eq!(gas(&admin, None), "3141592653");
        assert_eq!(control(&path, "stop")["ok"], true);
        process.wait(true);
        assert!(!path.exists());
        assert_eq!(lab.0.join("chain").exists(), persist);
    }
}

#[test]
fn foreground_reload_recovers_previous_inputs_after_listener_failure() {
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
        lab.write("node.json", &config);
        let dir = Directory::new();
        let path = dir.path();
        let admin = path.with_file_name("admin");
        let mut process = start(&lab, &path, &admin);
        let original = ready(&process);
        gas(&admin, Some("2718281828"));
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
        config["http"]["endpoints"]["chain"] = json!(false);
        lab.write("node.json", &config);
        let recovered = control(&path, "reload");
        assert_eq!(recovered["ok"], false);
        assert_eq!(recovered["result"], "recovered");
        assert_eq!(recovered["generation"], 2);
        let next = ready(&process);
        assert_eq!(next["genesis"], original["genesis"]);
        assert_eq!(status(&next, "/v3/key-blocks/current/height"), 200);
        assert_eq!(gas(&admin, None), "2718281828");
        // The failing file remains on disk; recovery uses the retained plan.
        assert_eq!(lab.config(), config);
        let output = Command::new(env!("CARGO_BIN_EXE_ae-node"))
            .env_clear()
            .args(["reload", "--socket"])
            .arg(&path)
            .args(["-t", "10000"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("previous configuration restored")
        );
        assert!(!String::from_utf8_lossy(&output.stderr).contains("outcome is unknown"));
        let cli_recovered = ready(&process);
        assert_eq!(status(&cli_recovered, "/v3/status"), 200);
        assert_eq!(control(&path, "ping")["generation"], 3);
        assert_eq!(control(&path, "stop")["ok"], true);
        process.wait(true);
    }
}

#[test]
fn stop_during_reload_is_terminal_even_if_the_reload_client_disconnects() {
    for signal in [false, true] {
        let lab = Lab::new("on_demand", false);
        let dir = Directory::new();
        let path = dir.path();
        let admin = path.with_file_name("admin");
        let mut process = start(&lab, &path, &admin);
        ready(&process);
        drop(submit(&path, "reload"));
        if signal {
            process.signal(rustix::process::Signal::TERM);
        } else {
            assert_eq!(control(&path, "stop")["ok"], true);
        }
        process.wait(true);
        assert!(!path.exists() && !admin.exists());
        assert!(UnixStream::connect(&path).is_err());
    }
}

#[test]
fn supervised_reload_reports_outcomes_without_replacing_the_process() {
    use super::supervision::{Supervised, command};
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    lab.write("node.json", &config);
    let dir = Directory::new();
    let path = dir.path();
    let admin = path.with_file_name("admin");
    let mut cmd = command(&lab, &path);
    cmd.arg("--admin-socket").arg(&admin);
    let mut parent = Supervised::new(&lab, cmd);
    let (pid, _) = parent.ready();
    gas(&admin, Some("2718281828"));
    let initial = control(&path, "ping");
    std::fs::write(lab.0.join("node.json"), b"invalid").unwrap();
    assert_eq!(control(&path, "reload")["result"], "rejected");
    assert_eq!(control(&path, "ping"), initial);
    assert_eq!(gas(&admin, None), "2718281828");
    config["http"]["endpoints"]["chain"] = json!(false);
    lab.write("node.json", &config);
    let response = control(&path, "reload");
    assert_eq!(response["result"], "applied");
    assert_eq!(response["generation"], 2);
    assert_eq!(response["pid"], pid);
    let (same, now) = parent.ready();
    assert_eq!(same, pid);
    assert_eq!(status(&now, "/v3/key-blocks/current/height"), 404);
    assert_eq!(gas(&admin, None), "2718281828");
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    lab.write("node.json", &config);
    let response = control(&path, "reload");
    assert_eq!(response["result"], "recovered");
    assert_eq!(response["generation"], 3);
    assert_eq!(response["pid"], pid);
    let (same, now) = parent.ready();
    assert_eq!(same, pid);
    assert_eq!(status(&now, "/v3/status"), 200);
    assert_eq!(gas(&admin, None), "2718281828");
    drop(submit(&path, "reload"));
    assert_eq!(control(&path, "stop")["ok"], true);
    parent.process.wait(true);
}

#[test]
fn supervised_stop_preempts_a_stalled_reload_and_child_failure_has_unknown_outcome() {
    use super::supervision::{Supervised, command};
    for stop in [true, false] {
        let lab = Lab::new("on_demand", false);
        let dir = Directory::new();
        let path = dir.path();
        let mut parent = Supervised::new(&lab, command(&lab, &path));
        let (pid, _) = parent.ready();
        let child = rustix::process::Pid::from_raw(pid as i32).unwrap();
        rustix::process::kill_process(child, rustix::process::Signal::STOP).unwrap();
        let pending = submit(&path, "reload");
        let end = Instant::now() + Duration::from_secs(1);
        while control(&path, "ping")["phase"] != "reloading" {
            assert!(Instant::now() < end, "reload was not forwarded");
            thread::sleep(Duration::from_millis(5));
        }
        let started = Instant::now();
        if stop {
            assert_eq!(control(&path, "stop")["ok"], true);
            let result = response(pending);
            assert_eq!(result["ok"], false);
            assert_eq!(result["result"], "stopped");
            parent.process.wait(true);
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "Stop waited for the stalled exchange"
            );
        } else {
            rustix::process::kill_process(child, rustix::process::Signal::KILL).unwrap();
            assert_eq!(response(pending)["uncertain"], true);
            let (replacement, _) = parent.ready();
            assert_ne!(replacement, pid);
            assert_eq!(control(&path, "stop")["ok"], true);
            parent.process.wait(true);
        }
        assert_eq!(
            rustix::process::test_kill_process(child),
            Err(rustix::io::Errno::SRCH)
        );
    }
}
