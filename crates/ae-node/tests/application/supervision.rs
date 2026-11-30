use super::admin::socket::Directory;
use super::*;
use std::{os::unix::net::UnixStream, path::Path};

fn control(path: &Path, action: &str) -> Value {
    let mut socket = UnixStream::connect(path).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let bytes = serde_json::to_vec(&json!([1, action])).unwrap();
    socket
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    socket.write_all(&bytes).unwrap();
    let mut length = [0; 4];
    socket.read_exact(&mut length).unwrap();
    let length = u32::from_be_bytes(length) as usize;
    assert!(length <= 512);
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}
fn signal(pid: u32, signal: rustix::process::Signal) {
    rustix::process::kill_process(rustix::process::Pid::from_raw(pid as i32).unwrap(), signal)
        .unwrap();
}
fn dead(pid: u32) -> bool {
    rustix::process::test_kill_process(rustix::process::Pid::from_raw(pid as i32).unwrap())
        == Err(rustix::io::Errno::SRCH)
}
fn wait(predicate: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !predicate() {
        assert!(Instant::now() < end, "supervision condition timed out");
        thread::sleep(Duration::from_millis(10));
    }
}
pub(super) fn command(lab: &Lab, path: &Path) -> Command {
    let raw = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command
        .current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .arg("supervise")
        .args(raw)
        .arg("--control-socket")
        .arg(path)
        .args([
            "--watchdog-timeout",
            "2000",
            "--startup-timeout",
            "10000",
            "--stop-timeout",
            "100",
            "--restart-backoff",
            "20",
        ]);
    command
}
pub(super) struct Supervised {
    pub(super) process: Process,
    pids: Vec<u32>,
}
impl Supervised {
    pub(super) fn new(lab: &Lab, command: Command) -> Self {
        Self {
            process: Process::spawn(lab, command, "supervision"),
            pids: vec![],
        }
    }
    pub(super) fn ready(&mut self) -> (u32, Value) {
        let mut ready = None;
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            let value = self
                .process
                .lines
                .recv_timeout(end.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|e| {
                    panic!(
                        "{e}: {}",
                        std::fs::read_to_string(&self.process.log).unwrap()
                    )
                });
            if value["event"] == "supervised_starting" {
                self.pids.push(value["pid"].as_u64().unwrap() as u32);
            }
            if value["event"] == "ready" {
                ready = Some(value.clone());
            }
            if value["event"] == "supervised_ready" {
                return (
                    value["pid"].as_u64().unwrap() as u32,
                    ready.expect("node readiness before parent readiness"),
                );
            }
        }
    }
}
impl Drop for Supervised {
    fn drop(&mut self) {
        for pid in &self.pids {
            if !dead(*pid) {
                let _ = rustix::process::kill_process(
                    rustix::process::Pid::from_raw(*pid as i32).unwrap(),
                    rustix::process::Signal::KILL,
                );
            }
        }
    }
}
fn live(ready: &Value) -> Value {
    let address = addresses(ready)[0];
    let result = request(
        address,
        "POST /v3/dry-run HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"txs\":[]}",
    );
    assert_eq!(result, (200, json!({"results":[]})));
    json!([
        ready["genesis"],
        request(
            address,
            "GET /v3/peers/pubkey HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .1
    ])
}
fn admin(path: &Path) {
    let result = Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .env_clear()
        .args(["admin", "--socket"])
        .arg(path)
        .args(["tx_pool", "size"])
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert_eq!(result.stdout, b"0");
}
#[test]
fn native_supervised_lifecycle_preserves_state_and_explicit_stop_overrides_recovery() {
    let native: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_release_supervision.json")).unwrap();
    for case in native["cases"].as_array().unwrap() {
        let action = case["action"].as_str().unwrap();
        eprintln!("native supervision action: {action}");
        let lab = Lab::new("on_demand", false);
        let directory = Directory::new();
        let path = directory.path();
        let admin_path = path.with_file_name("admin");
        let mut cmd = command(&lab, &path);
        if action == "stop_then_kill" {
            let args = cmd
                .get_args()
                .map(|a| {
                    if a == "100" {
                        "10000".into()
                    } else {
                        a.to_owned()
                    }
                })
                .collect::<Vec<_>>();
            cmd = Command::new(env!("CARGO_BIN_EXE_ae-node"));
            cmd.current_dir(&lab.0)
                .env_clear()
                .env("HOME", &lab.0)
                .args(args);
        }
        cmd.arg("--admin-socket").arg(&admin_path);
        let mut process = Supervised::new(&lab, cmd);
        let (old, ready) = process.ready();
        let identity = live(&ready);
        admin(&admin_path);
        assert_eq!(control(&path, "pid")["pid"], old);
        assert_ne!(old, process.process.child.id());
        match action {
            "stop" => assert_eq!(control(&path, "stop")["ok"], true),
            "restart" | "reboot" => assert_eq!(control(&path, action)["ok"], true),
            "kill" => signal(old, rustix::process::Signal::KILL),
            "term" => signal(old, rustix::process::Signal::TERM),
            "stall" => signal(old, rustix::process::Signal::STOP),
            "stop_then_kill" => {
                signal(old, rustix::process::Signal::STOP);
                // Parent acknowledgement commits terminal intent even while
                // the child cannot enter shutdown; kill immediately afterward.
                assert_eq!(control(&path, "stop")["ok"], true);
                signal(old, rustix::process::Signal::KILL);
                assert_eq!(
                    case["relaunched"], true,
                    "native heart differs intentionally"
                );
            }
            _ => panic!("unknown native case"),
        }
        if matches!(action, "restart" | "reboot" | "kill" | "stall") {
            let (new, ready) = process.ready();
            assert_eq!(
                new == old,
                case["same_pid_across_application_restart"]
                    .as_bool()
                    .unwrap()
            );
            assert_eq!(live(&ready), identity);
            admin(&admin_path);
            assert_eq!(control(&path, "stop")["ok"], true);
        }
        process.process.wait(true);
        for pid in &process.pids {
            assert!(dead(*pid));
        }
        assert!(!path.exists() && !admin_path.exists());
        assert_eq!(
            std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
            0
        );
    }
}
#[test]
fn supervised_recovery_is_bounded_and_stop_remains_available_during_backoff() {
    for stop in [false, true] {
        let lab = Lab::new("on_demand", false);
        let directory = Directory::new();
        let path = directory.path();
        let mut cmd = command(&lab, &path);
        // Replace the default backoff instead of passing a duplicate option.
        let args = cmd
            .get_args()
            .map(|a| {
                if a == "20" {
                    "10000".into()
                } else {
                    a.to_owned()
                }
            })
            .collect::<Vec<_>>();
        cmd = Command::new(env!("CARGO_BIN_EXE_ae-node"));
        cmd.current_dir(&lab.0)
            .env_clear()
            .env("HOME", &lab.0)
            .args(args)
            .args(["--restart-limit", if stop { "2" } else { "0" }]);
        let mut process = Supervised::new(&lab, cmd);
        let (pid, _) = process.ready();
        signal(pid, rustix::process::Signal::KILL);
        let event = process.process.event("supervised_failure");
        assert_eq!(event["pid"], pid);
        if stop {
            assert_eq!(control(&path, "ping")["ok"], false);
            assert_eq!(control(&path, "stop")["ok"], true);
        }
        process.process.wait(stop);
        assert!(!path.exists());
        assert!(dead(pid));
    }
}
#[test]
fn supervisor_loss_and_signal_join_responsive_child_and_admin_connections() {
    for forced in [false, true] {
        let lab = Lab::new("on_demand", false);
        let directory = Directory::new();
        let path = directory.path();
        let mut process = Supervised::new(&lab, command(&lab, &path));
        let (pid, ready) = process.ready();
        process.process.signal(if forced {
            rustix::process::Signal::KILL
        } else {
            rustix::process::Signal::TERM
        });
        process.process.wait(!forced);
        wait(|| dead(pid));
        for address in addresses(&ready) {
            drop(TcpListener::bind(address).unwrap());
        }
        if forced {
            // Abrupt manager death deliberately leaves its public inode.
            // Startup must refuse it, preserving ownership evidence.
            assert!(path.exists());
            assert!(!command(&lab, &path).output().unwrap().status.success());
        } else {
            assert!(!path.exists());
        }
    }
}
#[test]
fn detached_supervisor_handoff_reboot_and_stop_wait_for_parent_exit() {
    let lab = Lab::new("on_demand", false);
    let directory = Directory::new();
    let path = directory.path();
    let log = lab.0.join("supervised.log");
    let base = command(&lab, &path);
    let args = base
        .get_args()
        .skip(1)
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    cmd.current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .arg("start")
        .args(args)
        .args(["--supervise", "true", "--daemon-log"])
        .arg(&log);
    let result = cmd.output().unwrap();
    assert!(
        result.status.success(),
        "{result:?}: {}",
        std::fs::read_to_string(&log).unwrap()
    );
    let old = control(&path, "pid");
    let parent = old["supervisor_pid"].as_u64().unwrap() as u32;
    let pid = old["pid"].as_u64().unwrap() as u32;
    struct Cleanup(u32, u32);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            for pid in [self.0, self.1] {
                if !dead(pid) {
                    let _ = rustix::process::kill_process(
                        rustix::process::Pid::from_raw(pid as i32).unwrap(),
                        rustix::process::Signal::KILL,
                    );
                }
            }
        }
    }
    let mut cleanup = Cleanup(parent, pid);
    assert!(!cmd.output().unwrap().status.success());
    assert_eq!(control(&path, "reboot")["ok"], true);
    wait(|| {
        let value = control(&path, "pid");
        value["ok"] == true && value["pid"] != pid
    });
    let new = control(&path, "pid")["pid"].as_u64().unwrap() as u32;
    cleanup.1 = new;
    let stop = Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .env_clear()
        .args(["stop", "--socket"])
        .arg(&path)
        .args(["-t", "10000"])
        .output()
        .unwrap();
    assert!(stop.status.success(), "{stop:?}");
    assert!(dead(parent) && dead(pid) && dead(new));
    assert!(!path.exists());
}

#[test]
fn stop_during_watchdog_cleanup_acknowledges_before_child_exits_and_prevents_replacement() {
    let lab = Lab::new("on_demand", false);
    let directory = Directory::new();
    let path = directory.path();
    let base = command(&lab, &path);
    let args = base
        .get_args()
        .map(|a| {
            if a == "100" {
                "10000".into()
            } else {
                a.to_owned()
            }
        })
        .collect::<Vec<_>>();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    cmd.current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .args(args);
    let mut process = Supervised::new(&lab, cmd);
    let (pid, _) = process.ready();
    signal(pid, rustix::process::Signal::STOP);
    wait(|| control(&path, "pid")["phase"] == "recovering");
    assert_eq!(control(&path, "stop")["ok"], true);
    assert!(!dead(pid));
    signal(pid, rustix::process::Signal::KILL);
    process.process.wait(true);
    assert!(dead(pid));
    assert!(!path.exists());
}
