use super::*;
use std::process::{Child, Command, Stdio};

const WORKER: &str = "owner::conductor::pinning::native_parent::process_recovery::process_worker";
const STAGE: &str = "AE_NATIVE_PARENT_PROCESS_STAGE";

struct Worker(Child);
impl Worker {
    fn run(root: &std::path::Path, stage: &str, deadline: Instant) -> Value {
        let path = root.join(format!("process-{stage}.log"));
        let output = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .unwrap();
        let mut child = Self(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    WORKER,
                    "--exact",
                    "--ignored",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env(STAGE, stage)
                .stdin(Stdio::null())
                .stdout(output.try_clone().unwrap())
                .stderr(output)
                .spawn()
                .unwrap(),
        );
        let pid = child.0.id();
        let status = loop {
            assert!(
                Instant::now() < deadline,
                "worker {stage} exceeded its deadline"
            );
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            thread::sleep(Duration::from_millis(2));
        };
        assert!(status.success(), "worker {stage}: {status}");
        json!({"stage":stage,"pid":pid,"exit_code":status.code(),"joined":true})
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

pub(super) fn exercise() {
    assert!(std::env::var_os(STAGE).is_none());
    let root = PathBuf::from(std::env::var("AE_NATIVE_PARENT_CONTROL").unwrap());
    assert!(root.is_absolute() && root.is_dir());
    let control = Control {
        root,
        sequence: 0,
        deadline: Instant::now() + Duration::from_secs(100),
    };
    // Children retain this controller's owned process group, so the outer
    // coordinator accounts for their memory and joins them on failure too.
    let initial = Worker::run(&control.root, "initial", control.deadline);
    let saved = control.read("process-resume.json");
    assert_eq!(saved["pid"], initial["pid"]);
    assert!(control.root.join("rust-child").is_dir());
    let resumed = Worker::run(&control.root, "resume", control.deadline);
    assert_ne!(initial["pid"], resumed["pid"]);
    let result = control.read("child-result.json");
    assert_eq!(result["process_recovery"]["source_pid"], initial["pid"]);
    assert_eq!(result["process_recovery"]["resumed_pid"], resumed["pid"]);
    assert!(!control.root.join("rust-child").exists());
    control.write(
        "process-workers.json",
        &json!({"workers":[initial,resumed],
        "sequential_exit_before_start":true,"controller_pid":std::process::id()}),
    );
}

pub(super) fn save(node: Node, control: &Control, drive: &Drive, mut result: Value) {
    let before = observation(&node, "before-process-exit");
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(before.clone());
    let path = node.close_for_process_restart();
    assert_eq!(path, control.root.join("rust-child"));
    control.write(
        "process-resume.json",
        &json!({"pid":std::process::id(),
        "control_sequence":control.sequence,"wall_ms":drive.wall,"state":before,
        "database_closed":true,"result":result}),
    );
}

fn resume() {
    let root = PathBuf::from(std::env::var("AE_NATIVE_PARENT_CONTROL").unwrap());
    let deadline = Instant::now() + Duration::from_secs(80);
    let mut control = Control {
        root,
        sequence: 0,
        deadline,
    };
    let saved = control.read("process-resume.json");
    assert_eq!(saved["database_closed"], true);
    assert_ne!(saved["pid"], std::process::id());
    control.sequence = saved["control_sequence"].as_u64().unwrap();
    let ready = control.read("ready.json");
    let endpoint = parent_pins::Node::new(
        parent_pins::Chain::Aeternity,
        &format!("http://127.0.0.1:{}", ready["port"].as_u64().unwrap()),
        None,
    )
    .unwrap();
    let node = Node::at_path(control.root.join("rust-child"), 1);
    let before = observation(&node, "before-process-exit");
    assert_eq!(before, saved["state"]);
    let mut result = saved["result"].clone();
    let custody = records(&node);
    assert_eq!(custody.len(), 2);
    for record in &custody {
        included(&node, record);
    }
    let note = custody
        .iter()
        .find(|r| r.intent.kind == durable::Kind::Note)
        .unwrap();
    let proof = custody
        .iter()
        .find(|r| matches!(r.intent.kind, durable::Kind::Proof(_)))
        .unwrap();
    assert_eq!(hex::encode(&note.transaction), result["note"]);
    assert_eq!(hex::encode(&proof.transaction), result["proof"]);
    assert_eq!(hex::encode(included(&node, note).0), result["note_block"]);
    let proof_block = included(&node, proof);
    assert_eq!(hex::encode(proof_block.0), result["proof_block"]);
    assert_eq!(
        hex::encode(proof_call(&node, proof, proof_block).serialize().unwrap()),
        result["proof_call"]
    );
    let after = observation(&node, "after-process-start");
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(after.clone());
    result["process_recovery"] = json!({"source_pid":saved["pid"],"resumed_pid":std::process::id(),
        "database_closed_before_exit":true,"before":before,"after":after});
    let mut drive = Drive {
        wall: saved["wall_ms"].as_u64().unwrap(),
        clock: Instant::now(),
        deadline,
        reports: vec![],
    };
    let result = finalization::finish(
        node,
        &mut control,
        &endpoint,
        &mut drive,
        Scenario::ProcessRecovery,
        &custody,
        result,
    );
    control.write("child-result.json", &result);
    assert_eq!(control.command("shutdown", None)["posts"], result["posts"]);
}

#[test]
#[ignore = "owned worker for the bounded native parent process recovery controller"]
fn process_worker() {
    match std::env::var(STAGE).unwrap().as_str() {
        "initial" => super::exercise(Scenario::ProcessRecovery),
        "resume" => resume(),
        _ => panic!("unknown worker stage"),
    }
}
