//! Offline command regression: no Plan, node runtime, storage or networking.
use std::{
    fs,
    io::Read,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

struct Lab(PathBuf);
impl Drop for Lab {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
struct OwnedChild(Child);
impl Drop for OwnedChild {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}
fn call(lab: &Lab, args: &[&str]) -> (i32, Vec<u8>, Vec<u8>) {
    let mut child = OwnedChild(
        Command::new(env!("CARGO_BIN_EXE_ae-node"))
            .current_dir(&lab.0)
            .env_clear()
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "offline command did not finish");
        thread::sleep(Duration::from_millis(5));
    };
    let mut output = vec![];
    let mut error = vec![];
    child
        .0
        .stdout
        .take()
        .unwrap()
        .take(2049)
        .read_to_end(&mut output)
        .unwrap();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .take(2049)
        .read_to_end(&mut error)
        .unwrap();
    assert!(output.len() <= 2048 && error.len() <= 2048);
    (status.code().unwrap(), output, error)
}

fn captured(id: &str) -> (i32, Vec<u8>, Vec<u8>) {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/messages_hash/observations.json")).unwrap();
    let row = fixture["cases"][0]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == id)
        .unwrap();
    (
        i32::try_from(row["exit_code"].as_i64().unwrap()).unwrap(),
        hex::decode(row["stdout_hex"].as_str().unwrap()).unwrap(),
        hex::decode(row["stderr_hex"].as_str().unwrap()).unwrap(),
    )
}

#[test]
fn messages_hash_cli_uses_only_cwd_fixed_file_and_ignores_runtime_options() {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let lab = Lab(std::env::temp_dir().join(format!(
        "ae-messages-hash-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir(&lab.0).unwrap();
    let (status, output, error) = call(&lab, &["messages_hash", "ignored"]);
    assert_eq!((status, output, error), captured("missing"));
    fs::create_dir_all(lab.0.join("data/aecore/.genesis")).unwrap();
    fs::write(lab.0.join("data/aecore/.genesis/messages.json"), b"").unwrap();
    let (status, output, error) = call(
        &lab,
        &[
            "messages_hash",
            "--resource-dir",
            "missing-resources",
            "--release-home",
            "missing-release",
            "--config",
            "missing.json",
            "--help",
        ],
    );
    assert_eq!((status, output, error), captured("empty"));
    assert_eq!(
        fs::read_dir(&lab.0)
            .unwrap()
            .map(|x| x.unwrap().file_name())
            .collect::<Vec<_>>(),
        [std::ffi::OsString::from("data")]
    );
    assert_eq!(
        fs::metadata(lab.0.join("data/aecore/.genesis/messages.json"))
            .unwrap()
            .len(),
        0
    );
}
