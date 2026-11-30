use super::admin::socket;
use super::*;
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[path = "cli/pty.rs"]
mod pty;

fn command(path: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command.env_clear().args(["cli", "--socket"]).arg(path);
    command
}
struct Client(Child);
impl Client {
    fn wait(&mut self, expected: i32) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert_eq!(status.code(), Some(expected));
                return;
            }
            assert!(Instant::now() < deadline, "CLI did not exit");
            thread::sleep(Duration::from_millis(10));
        }
    }
}
impl Drop for Client {
    fn drop(&mut self) {
        if self.0.try_wait().unwrap().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}
fn pipe(path: &std::path::Path, bytes: &[u8], expected: i32) -> (String, String) {
    let mut child = Client(
        command(path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    child.0.stdin.take().unwrap().write_all(bytes).unwrap();
    child.wait(expected);
    let mut stdout = String::new();
    let mut stderr = String::new();
    child
        .0
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    (stdout, stderr)
}
fn start() -> (Lab, socket::Directory, Process) {
    let lab = Lab::new("on_demand", false);
    let directory = socket::Directory::new();
    let mut cmd = lab.command();
    cmd.arg("--admin-socket").arg(directory.path());
    let process = Process::spawn(&lab, cmd, "interactive-cli");
    assert_eq!(
        process.event("ready")["admin"],
        directory.path().to_str().unwrap()
    );
    (lab, directory, process)
}
fn stop(mut process: Process) {
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
    process.wait(true);
}

#[test]
fn piped_cli_executes_crlf_and_final_eof_once_and_rejects_corrupt_or_truncated_commands() {
    let (_lab, directory, process) = start();
    let path = directory.path();
    let (out, err) = pipe(
        &path,
        b"show tx_pool size\r\nshow tx_pool miner_gas_price\nshow tx_pool size",
        0,
    );
    assert_eq!(
        out,
        "All : 0\r\nExpected minumum gas_price : 1000000000\r\nAll : 0\r\n"
    );
    assert_eq!(err, "");
    assert_eq!(
        pipe(
            &path,
            b"exit\nadmin tx_pool set minimum_gas_price 2000000\n",
            0
        ),
        ("".into(), "".into())
    );
    for bad in [
        b"admin tx_pool set minimum_gas_price 2000000\xff\n".to_vec(),
        b"admin tx_pool set minimum_gas_price 2000000\xe2".to_vec(),
        b"show\x1b[D\n".to_vec(),
        format!(
            "admin tx_pool set minimum_gas_price 2000000{}\n",
            " ".repeat(8192)
        )
        .into_bytes(),
    ] {
        let (out, err) = pipe(&path, &bad, 1);
        assert_eq!(out, "");
        assert!(!err.is_empty());
    }
    assert_eq!(
        pipe(&path, b"show tx_pool miner_gas_price\n", 0).0,
        "Expected minumum gas_price : 1000000000\r\n"
    );
    let (out, err) = pipe(
        &path,
        b"admin tx_pool set minimum_gas_price 2000000\nshow tx_pool miner_gas_price",
        0,
    );
    assert_eq!(
        out,
        "Gas price updated\nExpected minumum gas_price : 2000000\r\n"
    );
    assert_eq!(err, "");
    stop(process);
}

#[test]
fn cli_transport_loss_does_not_replay_a_mutation_or_consume_later_piped_commands() {
    use std::os::unix::net::UnixListener;
    let directory = socket::Directory::new();
    let listener = UnixListener::bind(directory.path()).unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut child = Client(
        command(&directory.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    child.0.stdin.take().unwrap().write_all(b"admin tx_pool set minimum_gas_price 2000000\nadmin tx_pool set minimum_gas_price 3000000\n").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut accepted = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("{e}"),
        }
    };
    accepted.set_nonblocking(false).unwrap();
    accepted
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut length = [0; 4];
    accepted.read_exact(&mut length).unwrap();
    let length = u32::from_be_bytes(length) as usize;
    assert!(length < 1024);
    let mut frame = vec![0; length];
    accepted.read_exact(&mut frame).unwrap();
    let frame: Value = serde_json::from_slice(&frame).unwrap();
    assert_eq!(
        frame,
        json!([
            "cli",
            "admin tx_pool set minimum_gas_price 2000000",
            "-t",
            "10000"
        ])
    );
    drop(accepted);
    child.wait(1);
    assert!(matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock));
    let mut err = String::new();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut err)
        .unwrap();
    assert!(err.contains("outcome is unknown"), "{err}");
}

#[test]
fn cli_argument_errors_help_and_empty_eof_never_start_a_node() {
    let directory = socket::Directory::new();
    for args in [
        vec!["cli"],
        vec!["cli", "--socket", ""],
        vec!["cli", "--socket", "missing", "-t", "60001"],
        vec!["cli", "--socket", "missing", "extra"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_ae-node"))
            .env_clear()
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
    }
    let output = Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .args(["cli", "--help"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("ae-node cli --socket PATH")
    );
    assert_eq!(pipe(&directory.path(), b"", 0), ("".into(), "".into()));
    assert_eq!(pipe(&directory.path(), b"exit", 0), ("".into(), "".into()));
    assert!(!directory.path().exists());
}
