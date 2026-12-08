//! Five bounded CLI calls: two early startup refusals and three offline paths.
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
impl Lab {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-operator-cli-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Lab {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
struct Owned(Child);
impl Drop for Owned {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}
fn call(lab: &Lab, args: &[&str]) -> (i32, Vec<u8>, Vec<u8>) {
    let mut child = Owned(
        Command::new(env!("CARGO_BIN_EXE_ae-node"))
            .current_dir(&lab.0)
            .env_clear()
            .env("HOME", &lab.0)
            .env("TMPDIR", &lab.0)
            .env("RELX_CONFIG_PATH", lab.0.join("sys.config"))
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
        assert!(Instant::now() < deadline, "operator command did not finish");
        thread::sleep(Duration::from_millis(5));
    };
    let mut out = Vec::new();
    let mut err = Vec::new();
    child
        .0
        .stdout
        .take()
        .unwrap()
        .take(16385)
        .read_to_end(&mut out)
        .unwrap();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .take(16385)
        .read_to_end(&mut err)
        .unwrap();
    assert!(out.len() <= 16384 && err.len() <= 16384);
    (status.code().unwrap(), out, err)
}
#[test]
fn configured_operator_input_is_checked_before_admin_and_profile_inputs() {
    let lab = Lab::new();
    let args = [
        "--execution-profile",
        "absent.json",
        "--database",
        "chain",
        "--admin-socket",
        "admin.sock",
    ];
    for input in [None, Some(b"[{jobs,[{samplers,[]}]}]. [].".as_slice())] {
        if let Some(bytes) = input {
            fs::write(lab.0.join("sys.config"), bytes).unwrap();
        }
        let (status, _, error) = call(&lab, &args);
        assert_ne!(status, 0);
        assert!(
            String::from_utf8(error)
                .unwrap()
                .contains("operator application input")
        );
        for name in ["admin.sock", "chain", "keys"] {
            assert!(!lab.0.join(name).exists());
        }
    }
}
#[test]
fn help_messages_hash_and_keys_gen_do_not_read_operator_inputs() {
    let lab = Lab::new();
    fs::write(lab.0.join("sys.config"), b"not a configuration").unwrap();
    let (status, out, error) = call(&lab, &["--help"]);
    assert_eq!(status, 0);
    assert!(
        String::from_utf8(out)
            .unwrap()
            .contains("-config APPLICATION.config")
    );
    assert!(error.is_empty());
    let (status, out, error) = call(&lab, &["messages_hash"]);
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/messages_hash/observations.json")).unwrap();
    let row = fixture["cases"][0]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["id"] == "missing")
        .unwrap();
    assert_eq!(i64::from(status), row["exit_code"].as_i64().unwrap());
    assert_eq!(
        out,
        hex::decode(row["stdout_hex"].as_str().unwrap()).unwrap()
    );
    assert_eq!(
        error,
        hex::decode(row["stderr_hex"].as_str().unwrap()).unwrap()
    );
    let (status, out, error) = call(&lab, &["keys_gen", ""]);
    assert_eq!(status, 1);
    assert_eq!(
        out,
        b"Error: Password cannot be empty!\n\nUsage: keys_gen PASSWORD\n"
    );
    assert!(error.is_empty());
    assert_eq!(fs::read_dir(&lab.0).unwrap().count(), 1);
    assert!(!lab.0.join("generated_keys").exists());
}
