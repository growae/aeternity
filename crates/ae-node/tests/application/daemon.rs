use super::admin::socket::Directory;
use super::*;
use std::{
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::UnixListener,
    },
    path::Path,
};

fn control(action: &str, path: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .env_clear()
        .arg(action)
        .arg("--socket")
        .arg(path)
        .args(["-t", "10000"])
        .output()
        .unwrap()
}
fn events(log: &Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}
fn wait(predicate: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(15);
    while !predicate() {
        assert!(Instant::now() < end, "daemon condition timed out");
        thread::sleep(Duration::from_millis(10));
    }
}
fn pid(value: u32) -> rustix::process::Pid {
    rustix::process::Pid::from_raw(value as i32).unwrap()
}
struct Cleanup(PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        for event in events(&self.0) {
            if event["event"] == "daemon_starting"
                && let Some(value) = event["pid"].as_u64()
            {
                let pid = pid(value as u32);
                if rustix::process::getpgid(Some(pid)).ok() == Some(pid) {
                    let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
                }
            }
        }
    }
}
fn command(lab: &Lab, mode: &str, path: &Path, log: &Path) -> Command {
    let args = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command
        .current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .arg(mode)
        .args(args)
        .arg("--control-socket")
        .arg(path)
        .arg("--daemon-log")
        .arg(log)
        .args(["--startup-timeout", "10000"]);
    command
}
fn native(name: &str, output: &std::process::Output, pid: u32) {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_release_daemon.json")).unwrap();
    let expected = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .unwrap();
    assert_eq!(
        output.status.code().unwrap(),
        expected["status"].as_i64().unwrap() as i32,
        "{output:?}"
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).replace(&pid.to_string(), "<PID>"),
        expected["stdout"].as_str().unwrap()
    );
    assert_eq!(
        output.stderr,
        expected["stderr"].as_str().unwrap().as_bytes()
    );
}

#[test]
fn detached_aliases_handoff_ready_runtime_preserve_arguments_and_support_controls() {
    let lab = Lab::new("on_demand", false);
    let directory = Directory::new();
    let path = directory.path();
    let log = lab.0.join("node ' output.log");
    let _cleanup = Cleanup(log.clone());
    let mut prior_identity = None;
    std::fs::rename(lab.0.join("node.json"), lab.0.join("node ' config.json")).unwrap();
    for mode in ["start", "daemon"] {
        let args = lab
            .command()
            .get_args()
            .map(|s| {
                if s == "node.json" {
                    "node ' config.json".into()
                } else {
                    s.to_owned()
                }
            })
            .collect::<Vec<_>>();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_ae-node"));
        cmd.current_dir(&lab.0)
            .env_clear()
            .env("HOME", &lab.0)
            .arg(mode)
            .args(args)
            .arg("--control-socket")
            .arg(&path)
            .arg("--daemon-log")
            .arg(&log);
        let result = cmd.output().unwrap();
        let entries = events(&log);
        let ready = entries
            .iter()
            .rev()
            .find(|e| e["event"] == "ready")
            .unwrap_or_else(|| panic!("{result:?}: {}", std::fs::read_to_string(&log).unwrap()));
        let child = entries
            .iter()
            .rev()
            .find(|e| e["event"] == "daemon_starting")
            .unwrap()["pid"]
            .as_u64()
            .unwrap() as u32;
        native(&format!("{mode}-launch"), &result, child);
        assert_eq!(
            rustix::process::getsid(Some(pid(child))).unwrap(),
            pid(child)
        );
        assert_eq!(
            rustix::process::getpgid(Some(pid(child))).unwrap(),
            pid(child)
        );
        assert_eq!(
            std::fs::metadata(&log).unwrap().permissions().mode() & 0o777,
            0o600
        );
        native(&format!("{mode}-pid"), &control("pid", &path), child);
        native(
            &format!("{mode}-ping-before-application-ready"),
            &control("ping", &path),
            child,
        );
        let address = addresses(ready)[0];
        assert_eq!(
            request(
                address,
                "POST /v3/dry-run HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"txs\":[]}"
            ),
            (200, json!({"results":[]}))
        );
        let identity = json!([
            ready["genesis"],
            request(
                address,
                "GET /v3/peers/pubkey HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )
            .1
        ]);
        if let Some(old) = &prior_identity {
            assert_eq!(old, &identity);
        } else {
            prior_identity = Some(identity);
        }
        // Unlike native's is_alive-only test, an old node cannot satisfy a new handoff.
        let duplicate = cmd.output().unwrap();
        assert_eq!(duplicate.status.code(), Some(1));
        native(&format!("{mode}-pid"), &control("pid", &path), child);
        let generations = events(&log)
            .iter()
            .filter(|e| e["event"] == "ready")
            .count();
        assert!(control("restart", &path).status.success());
        wait(|| {
            events(&log)
                .iter()
                .filter(|e| e["event"] == "ready")
                .count()
                == generations + 1
        });
        native(&format!("{mode}-pid"), &control("pid", &path), child);
        if mode == "start" {
            native("start-stop", &control("stop", &path), child);
        } else {
            assert!(control("reboot", &path).status.success());
        }
        wait(|| rustix::process::test_kill_process(pid(child)) == Err(rustix::io::Errno::SRCH));
        native(&format!("{mode}-ping-dead"), &control("ping", &path), child);
        assert!(!path.exists());
        assert_eq!(
            std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
            0
        );
        assert!(
            events(&log)
                .iter()
                .rev()
                .any(|e| e == &json!({"event":"stopped","joined":true,"failed":false}))
        );
    }
}

#[test]
fn detached_start_failure_and_log_protections_leave_no_node_or_overwritten_target() {
    let lab = Lab::new("on_demand", false);
    let directory = Directory::new();
    let path = directory.path();
    let log = lab.0.join("daemon.log");
    let _cleanup = Cleanup(log.clone());
    let mut zero = lab.command();
    let args = zero.get_args().map(ToOwned::to_owned).collect::<Vec<_>>();
    zero = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    zero.current_dir(&lab.0)
        .arg("start")
        .args(args)
        .arg("--control-socket")
        .arg(&path)
        .arg("--daemon-log")
        .arg(&log)
        .args(["--startup-timeout", "0"]);
    assert_eq!(zero.output().unwrap().status.code(), Some(1));
    assert!(!log.exists() && !lab.0.join("chain").exists());
    let target = lab.0.join("preserve");
    std::fs::write(&target, b"original").unwrap();
    symlink(&target, &log).unwrap();
    assert_eq!(
        command(&lab, "start", &path, &log)
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    assert_eq!(std::fs::read(&target).unwrap(), b"original");
    assert!(!lab.0.join("chain").exists());
    std::fs::remove_file(&log).unwrap();
    std::fs::write(&log, b"original").unwrap();
    std::fs::set_permissions(&log, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        command(&lab, "daemon", &path, &log)
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    assert_eq!(std::fs::read(&log).unwrap(), b"original");
    std::fs::remove_file(&log).unwrap();
    lab.write("profile.json", &json!({}));
    let before = Instant::now();
    let failed = command(&lab, "start", &path, &log).output().unwrap();
    assert_eq!(failed.status.code(), Some(1));
    assert!(before.elapsed() < Duration::from_secs(5), "{failed:?}");
    assert!(!path.exists() && !lab.0.join("chain").exists());
    assert_eq!(
        std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
        0
    );
    for entry in events(&log) {
        if entry["event"] == "daemon_starting" {
            assert_eq!(
                rustix::process::test_kill_process(pid(entry["pid"].as_u64().unwrap() as u32)),
                Err(rustix::io::Errno::SRCH)
            );
        }
    }
    lab.write("profile.json", &profile::default_value());
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = lab.config();
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    lab.write("node.json", &config);
    assert_eq!(
        command(&lab, "daemon", &path, &log)
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    assert!(events(&log).contains(&json!({"event":"stopped","joined":true,"failed":true})));
    assert!(!path.exists());
}

#[test]
fn child_waits_for_launcher_handoff_and_joins_on_disconnect_signal_or_stop() {
    for action in ["disconnect", "signal", "stop"] {
        let lab = Lab::new("on_demand", false);
        let directory = Directory::new();
        let path = directory.path();
        let notify = path.with_file_name("notify.sock");
        let listener = UnixListener::bind(&notify).unwrap();
        let args = lab
            .command()
            .get_args()
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
        command
            .current_dir(&lab.0)
            .env_clear()
            .env("HOME", &lab.0)
            .args(["__daemon-child", "--notify"])
            .arg(&notify)
            .args(args)
            .arg("--control-socket")
            .arg(&path);
        let mut process = Process::spawn(&lab, command, "handoff");
        assert_eq!(process.event("daemon_starting")["pid"], process.child.id());
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut frame = [0; 72];
        socket.read_exact(&mut frame).unwrap();
        process.event("ready");
        assert!(process.child.try_wait().unwrap().is_none());
        assert_eq!(&frame[..4], b"AED1");
        assert_eq!(&frame[4..68], ae_node::release::BUILD.as_bytes());
        assert_eq!(
            u32::from_be_bytes(frame[68..].try_into().unwrap()),
            process.child.id()
        );
        let mut stop = None;
        if action == "signal" {
            process.signal(rustix::process::Signal::TERM);
        } else if action == "stop" {
            stop = Some(
                Command::new(env!("CARGO_BIN_EXE_ae-node"))
                    .env_clear()
                    .args(["stop", "--socket"])
                    .arg(&path)
                    .args(["-t", "10000"])
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap(),
            );
        } else {
            drop(socket);
        }
        // Explicit terminal intent is orderly even before launcher handoff;
        // an unexpected launcher disconnect remains a startup failure.
        let failed = action == "disconnect";
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":failed})
        );
        process.wait(!failed);
        if let Some(stop) = stop {
            let output = stop.wait_with_output().unwrap();
            assert!(output.status.success(), "{output:?}");
        }
        assert!(!path.exists());
    }
}
