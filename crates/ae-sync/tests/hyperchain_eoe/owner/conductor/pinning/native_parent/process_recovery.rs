use super::*;
use std::process::{Child, Command, Stdio};

const WORKER: &str = "owner::conductor::pinning::native_parent::process_recovery::process_worker";
const STAGE: &str = "AE_NATIVE_PARENT_PROCESS_STAGE";

const INTERRUPT: &str = "sixth-pin-pending";
const RECOVER: &str = "resume-sixth-pin";
const WAITING: &str = "first-parent-response";
const CANCEL_LOOKUP: &str = "stop-during-lookup";
const RECONCILE: &str = "reconcile-first-parent";

#[path = "submission_loss.rs"]
mod submission_loss;
pub(super) use submission_loss::{
    check_reconciled, exercise_submission_loss, interrupt_before_reply, recover_submission,
    waiting_for_reply,
};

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
            if matches!(stage, INTERRUPT | WAITING) && root.join("process-resume.json").is_file() {
                // The child published this marker by atomic rename while the
                // conductor still held the database. Terminate only our child.
                child.0.kill().unwrap();
                let status = child.0.wait().unwrap();
                assert!(!status.success());
                #[cfg(unix)]
                {
                    use std::os::unix::process::ExitStatusExt;
                    assert_eq!(status.signal(), Some(9));
                }
                return json!({"stage":stage,"pid":pid,"exit_code":status.code(),
                    "terminated_by_controller":true,"joined":true});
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

// The pin 19 restart continues through two more boundaries so its own
// delayed reward, the following payout and custody are checked after recovery.
pub(super) fn handoff_pin(last: u64) -> u64 {
    match last {
        13 | 18 => last,
        21 => 19,
        _ => unreachable!("unsupported restart path"),
    }
}

pub(super) fn saving_pin() -> Option<u64> {
    match std::env::var(STAGE).as_deref() {
        Ok("before-epoch-fourteen") => Some(13),
        Ok("before-epoch-nineteen") => Some(18),
        Ok("before-epoch-twenty") => Some(handoff_pin(21)),
        _ => None,
    }
}

pub(super) fn exercise_pending() {
    run(Scenario::ThroughPin(18), INTERRUPT, RECOVER, 95);
}

pub(super) fn exercise(continuation: Scenario) {
    let (first, stage, expected_rows) = match continuation {
        Scenario::ProcessRecovery => ("initial", "resume", 11),
        Scenario::SecondPin => ("initial", "resume-payout", 16),
        Scenario::ThroughPin(18) => ("before-epoch-nineteen", "resume-epoch-nineteen", 95),
        Scenario::ThroughPin(21) => ("before-epoch-twenty", "resume-epoch-twenty", 110),
        Scenario::ThroughPin(13) => ("before-epoch-fourteen", "resume-epoch-fourteen", 70),
        _ => unreachable!("unsupported worker continuation"),
    };
    run(continuation, first, stage, expected_rows);
}

fn run(continuation: Scenario, first: &str, stage: &str, expected_rows: usize) {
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
    let initial = Worker::run(&control.root, first, control.deadline);
    let saved = control.read("process-resume.json");
    assert_eq!(saved["pid"], initial["pid"]);
    assert!(control.root.join("rust-child").is_dir());
    if first == INTERRUPT {
        assert_eq!(initial["terminated_by_controller"], true);
        assert_eq!(saved["database_closed"], false);
        assert_eq!(saved["control_sequence"], 17);
        assert_eq!(saved["result"]["posts"], 6);
        assert_eq!(saved["state"]["custody"].as_array().unwrap().len(), 10);
        assert!(!control.root.join("command-18.json").exists());
    }
    let resumed = Worker::run(&control.root, stage, control.deadline);
    assert_ne!(initial["pid"], resumed["pid"]);
    let result = control.read("child-result.json");
    assert_eq!(result["process_recovery"]["source_pid"], initial["pid"]);
    assert_eq!(result["process_recovery"]["resumed_pid"], resumed["pid"]);
    assert!(!control.root.join("rust-child").exists());
    assert_eq!(result["history"]["selected_tip"], result["selected_tip"]);
    if continuation == Scenario::SecondPin {
        assert_eq!(result["reopens"], 6);
        assert_eq!(result["posts"], 3);
        assert_eq!(result["second_pin"]["distributed"], "3000005784896000014");
        assert_eq!(result["second_pin"]["staking_before"]["epoch"], 3);
        assert_eq!(result["second_pin"]["staking_after"]["epoch"], 4);
    }
    if let Scenario::ThroughPin(last) = continuation {
        let name = match last {
            13 => "thirteenth_pin",
            18 => "eighteenth_pin",
            21 => "twenty-first_pin",
            _ => unreachable!("unsupported restart path"),
        };
        if first == INTERRUPT {
            assert_eq!(
                result["process_recovery"]["database_closed_before_exit"],
                false
            );
            assert_eq!(
                result["sixth_pin"]["parent"]["included"]["lookup"]["body"]["block_height"],
                33
            );
            assert_eq!(result["seventh_pin"]["height"], 24);
            assert_eq!(result["seventh_pin"]["distributed"], "3000005785611000007");
        } else {
            let pin = handoff_pin(last);
            assert_eq!(saved["control_sequence"], 2 * pin + 6);
            assert_eq!(
                saved["state"]["custody"].as_array().unwrap().len(),
                2 * (pin as usize - 1)
            );
        }
        assert_eq!(result[name]["height"], 3 * (last + 1));
        assert_eq!(result["posts"], last + 1);
        assert_eq!(result["reopens"], last + 2);
        assert_eq!(result["history"]["blocks"], expected_rows);
        assert_eq!(
            control.read(&format!("command-{}.json", 2 * last + 8))["operation"],
            "shutdown"
        );
    } else {
        check_history(&control, &result, expected_rows);
    }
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

pub(super) fn interrupting() -> bool {
    std::env::var(STAGE).as_deref() == Ok(INTERRUPT)
}

pub(super) fn interrupt(node: &Node, control: &Control, drive: &Drive, result: &Value) -> ! {
    assert_eq!(control.sequence, 17);
    assert!(interrupting());
    let before = observation(node, "before-process-exit");
    control.write(
        "process-resume.json",
        &json!({"pid":std::process::id(),"control_sequence":control.sequence,
        "wall_ms":drive.wall,"state":before,"database_closed":false,"result":result}),
    );
    // No destructor, owner shutdown, database close or explicit flush.
    // The controller terminates this process before starting its successor.
    while Instant::now() < control.deadline {
        thread::park_timeout(Duration::from_millis(50));
    }
    panic!("controller did not interrupt pending pin");
}

fn resume(continuation: Scenario) {
    let root = PathBuf::from(std::env::var("AE_NATIVE_PARENT_CONTROL").unwrap());
    let deadline = Instant::now() + Duration::from_secs(80);
    let mut control = Control {
        root,
        sequence: 0,
        deadline,
    };
    let saved = control.read("process-resume.json");
    let interrupted = std::env::var(STAGE).as_deref() == Ok(RECOVER);
    assert_eq!(saved["database_closed"], !interrupted);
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
    let after = observation(&node, "after-process-start");
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(after.clone());
    result["process_recovery"] = json!({"source_pid":saved["pid"],"resumed_pid":std::process::id(),
        "database_closed_before_exit":!interrupted,"before":before,"after":after});
    let mut drive = Drive {
        wall: saved["wall_ms"].as_u64().unwrap(),
        clock: Instant::now(),
        deadline,
        reports: vec![],
    };
    let result = if interrupted {
        assert!(continuation == Scenario::ThroughPin(18));
        second_pin::fifth::resume_pending(node, &mut control, &endpoint, &mut drive, result)
    } else if let Scenario::ThroughPin(last) = continuation {
        second_pin::fifth::resume_epoch(node, &mut control, &endpoint, &mut drive, result, last)
    } else {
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
        finalization::finish(
            node,
            &mut control,
            &endpoint,
            &mut drive,
            continuation,
            &custody,
            result,
        )
    };
    control.write("child-result.json", &result);
    assert_eq!(control.command("shutdown", None)["posts"], result["posts"]);
}

#[test]
#[ignore = "owned worker for the bounded native parent process recovery controller"]
fn process_worker() {
    match std::env::var(STAGE).unwrap().as_str() {
        CANCEL_LOOKUP => submission_loss::stop_during_lookup(),
        WAITING | RECONCILE => super::exercise(Scenario::ThroughPin(21)),
        INTERRUPT => super::exercise(Scenario::ThroughPin(18)),
        RECOVER => resume(Scenario::ThroughPin(18)),
        "initial" => super::exercise(Scenario::ProcessRecovery),
        "before-epoch-fourteen" => super::exercise(Scenario::ThroughPin(13)),
        "resume-epoch-fourteen" => resume(Scenario::ThroughPin(13)),
        "before-epoch-nineteen" => super::exercise(Scenario::ThroughPin(18)),
        "resume-epoch-nineteen" => resume(Scenario::ThroughPin(18)),
        "before-epoch-twenty" => super::exercise(Scenario::ThroughPin(21)),
        "resume-epoch-twenty" => resume(Scenario::ThroughPin(21)),
        "resume" => resume(Scenario::ProcessRecovery),
        "resume-payout" => resume(Scenario::SecondPin),
        _ => panic!("unknown worker stage"),
    }
}

// BLAKE2b-256 over each original persistent child ledger row, including
// genesis. The shorter restart case shares the prefix through child key 7.
const NATIVE_ROWS: [&str; 16] = [
    "6f8fea750addd58dbe221c2d328e7269ce02cb033d19e50795192440848af38d",
    "73f226676f8a5d8bbf8e8ada24899c7d91b30fb355364151b97c340a5b01508c",
    "dc6208eb9b24fd437a8e5901c150f526307a2c4ff1049bcf14ad9640b2636a0a",
    "53e80a956d69f3e0b18782e3928740925eddf8ebacdb00aaed2c47974fbbe463",
    "e0006f34c0d22f6a393f20bc1753ba505258ca28f27b2d4372708f86a19d4b43",
    "f4a7ffa45ebb3ec889aa8243e8a4bf263054b95fc8b089773efd1a88b9afff72",
    "d25d368055028978363a443dafc492ea8ef334cafcf5386a563a9a0c7243a49a",
    "2f6e2b7a91ba191aaedb09fe6664297ade7086eeb6ccc0b1b5ad47966975a2bb",
    "4cb0c693312c81855b7b85361983f99f96be22eae280f4d463e563084b1595b0",
    "8217007885092c5fbbc7bb48abd2bdf3afc0f11da9731e18190f40365a58084a",
    "89abf7e0bf79416af487513868b3797590ef36ca6e1744b94b748371e5437b43",
    "da4aa05343475a72c51f0c28d5f5ffd1c448be13564c420b2b641113c935dd28",
    "412ab250a2bb2cd040d87fd9a9b5432d17d1a560cc914e4a0c36a291fa0f0b5c",
    "d816f454826b61a4757c50adc54d219039760bf8505a254b30765a801d2213a7",
    "041a75493069f3da2e9f2f11fb4f11cd30b96c46f9419edc289a841a1a6ae508",
    "6cf49cbf984c0fe3ea6e86f3d16239a4199402667412ccfa80272d38d54df84e",
];

fn check_history(control: &Control, result: &Value, count: usize) {
    // Read only after the replacement has exited and released its database.
    let history = control.read("child-history.json");
    assert_eq!(history["network"], "ae_hc_reference");
    assert_eq!(result["history"]["blocks"], count);
    let rows = history["rows"].as_array().unwrap();
    assert_eq!(rows.len(), count);
    assert_eq!(rows.last().unwrap()["hash"], result["selected_tip"]);
    for (index, row) in rows.iter().enumerate() {
        // Ordered arrays keep the digest independent of JSON object order.
        let collections = &row["collections"];
        assert_eq!(collections.as_object().unwrap().len(), 8);
        let leaves = [
            "accounts",
            "calls",
            "channels",
            "contracts",
            "names",
            "oracles",
            "name_expiry",
            "oracle_expiry",
        ]
        .map(|name| {
            collections[name]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| (&entry["key"], &entry["value"]))
                .collect::<Vec<_>>()
        });
        let bytes = serde_json::to_vec(&(
            &row["height"],
            &row["hash"],
            &row["block"],
            &row["fees"],
            &row["state_root"],
            &row["roots"],
            leaves,
        ))
        .unwrap();
        assert_eq!(
            hex::encode(ae_crypto::blake2b_256(&bytes).0),
            NATIVE_ROWS[index],
            "native history mismatch at row {index}, height {}",
            row["height"]
        );
    }
}
