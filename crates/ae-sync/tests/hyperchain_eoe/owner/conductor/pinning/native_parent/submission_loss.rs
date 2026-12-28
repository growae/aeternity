use super::*;

pub(in super::super) fn waiting_for_reply() -> bool {
    std::env::var(STAGE).as_deref() == Ok(WAITING)
}

fn first_record(node: &Node) -> ae_storage::parent_posts::Record {
    let mut posts = node
        .db
        .parent_posts()
        .unwrap()
        .records(Default::default())
        .unwrap();
    assert_eq!(posts.len(), 1);
    posts.pop().unwrap()
}

// The HTTP server holds the accepted spend in its original transaction pool.
// Capture the pre-decision state without stopping the agent or closing the DB.
fn pending(node: &Node, control: &Control) -> Value {
    let accepted = control.read("withheld.json");
    let post = first_record(node);
    assert_eq!(post.response, None);
    assert_eq!(
        hex::encode(&post.transaction),
        accepted["posted"][0]["wire"]
    );
    let signed = SignedTransaction::<Spend>::decode(&post.transaction).unwrap();
    assert_eq!(hex::encode(signed.hash().0), accepted["posted"][0]["hash"]);
    assert_eq!(accepted["posts"], 1);
    assert_eq!(
        accepted["snapshot"]["members"],
        json!([accepted["posted"][0]["hash"]])
    );
    assert_eq!(accepted["snapshot"]["lookup"]["body"]["block_height"], -1);
    assert_eq!(
        accepted["snapshot"]["lookup"]["body"]["hash"],
        api::encode(ApiType::TxHash, &signed.hash().0)
    );
    let saved = checkpoint(node);
    let batch = saved.pending.as_ref().unwrap();
    let prepared = batch.operation.post.as_ref().unwrap();
    assert!(batch.operation.parent.is_none());
    assert_eq!(prepared.pin.epoch, BigInt::from(1));
    assert_eq!(prepared.pin.height, BigInt::from(3));
    assert_eq!(prepared.account, signed.transaction().sender());
    assert_eq!(&prepared.fee, signed.transaction().fee());
    assert_eq!(&prepared.amount, signed.transaction().amount());
    assert_eq!(
        prepared.pin,
        ae_hyperchain::pin::decode_parent(signed.transaction().payload(), 4096).unwrap()
    );
    let view = node.db.view().unwrap();
    view.verify_tip().unwrap();
    let status = view.status();
    assert_eq!(status.tip, Some(batch.tip));
    assert_eq!(status.revision, batch.revision);
    assert_eq!(view.canonical_key(3).unwrap(), Some(batch.tip));
    assert_eq!(prepared.pin.block_hash, batch.tip.0);
    assert!(records(node).is_empty());
    json!({"checkpoint":format!("{saved:?}"),"status":hex::encode(status.encode()),
        "state_root":hex::encode(view.require_record(batch.tip).unwrap().roots.state.hash().0),
        "wire":hex::encode(&post.transaction),"response":null})
}

pub(in super::super) fn interrupt_before_reply(
    node: &Node,
    c: &mut Conductor<Otp26>,
    drive: &mut Drive,
) -> ! {
    let control = Control {
        root: PathBuf::from(std::env::var("AE_NATIVE_PARENT_CONTROL").unwrap()),
        sequence: 0,
        deadline: drive.deadline,
    };
    while !control.root.join("withheld.json").is_file() {
        assert!(drive.step(c).1.is_none());
    }
    let state = pending(node, &control);
    control.write(
        "process-resume.json",
        &json!({"pid":std::process::id(),"wall_ms":drive.wall,
        "control_sequence":0,"database_closed":false,"state":state}),
    );
    while Instant::now() < drive.deadline {
        thread::park_timeout(Duration::from_millis(50));
    }
    panic!("controller did not interrupt before parent reply");
}

pub(in super::super) fn recover_submission(node: &Node, control: &Control) -> Option<u64> {
    if std::env::var(STAGE).as_deref() != Ok(RECONCILE) {
        return None;
    }
    let saved = control.read("process-resume.json");
    assert_ne!(saved["pid"], std::process::id());
    let recovered = pending(node, control);
    assert_eq!(saved["state"], recovered);
    control.write(
        "reopened.json",
        &json!({"pid":std::process::id(),"state":recovered}),
    );
    saved["wall_ms"].as_u64()
}

pub(in super::super) fn check_reconciled(node: &Node, control: &Control) {
    let accepted = control.read("withheld.json");
    let expected = accepted["snapshot"]["lookup"]["body"]["hash"]
        .as_str()
        .unwrap()
        .as_bytes();
    let post = first_record(node);
    assert_eq!(
        hex::encode(&post.transaction),
        accepted["posted"][0]["wire"]
    );
    let saved = checkpoint(node);
    assert!(saved.pending.is_none());
    assert_eq!(
        post.response.as_deref(),
        Some(expected),
        "original spend accepted but missing durable response"
    );
    assert_eq!(
        saved.state.active.as_ref().unwrap().parent_hash.as_deref(),
        Some(expected)
    );
    assert!(records(node).is_empty());
}

// Reopen after the lost POST reply and shut down while the parent has
// the exact lookup in hand. This worker must exit without a decision.
pub(super) fn stop_during_lookup() {
    let control = Control {
        root: PathBuf::from(std::env::var("AE_NATIVE_PARENT_CONTROL").unwrap()),
        sequence: 0,
        deadline: Instant::now() + Duration::from_secs(20),
    };
    let port = control.read("ready.json")["port"].as_u64().unwrap();
    let endpoint = parent_pins::Node::new(
        parent_pins::Chain::Aeternity,
        &format!("http://127.0.0.1:{port}"),
        None,
    )
    .unwrap();
    let path = control.root.join("rust-child");
    let node = Node::at_path(path.clone(), 1);
    let before = pending(&node, &control);
    assert_eq!(before, control.read("process-resume.json")["state"]);
    let mut owner = start_live(&node, &endpoint);
    let lookup = control.read("reconciliation-1.json");
    assert_eq!(lookup["operation"], "GET");
    assert_eq!(lookup["sent"], false);
    owner.join();
    assert_eq!(control.read("lookup-cancelled.json")["closed"], true);
    let saved = checkpoint(&node);
    let operation = &saved.pending.as_ref().unwrap().operation;
    assert_eq!(
        operation.parent, None,
        "cancelled lookup consumed the prepared post"
    );
    let after = pending(&node, &control);
    assert_eq!(before, after);
    assert_eq!(node.close_for_process_restart(), path);
    control.write(
        "preserved.json",
        &json!({"pid":std::process::id(),"state":after}),
    );
}

pub(in super::super) fn exercise_submission_loss(dropped: u64, stop_lookup: bool) {
    assert!(std::env::var_os(STAGE).is_none());
    let root = PathBuf::from(std::env::var("AE_NATIVE_PARENT_CONTROL").unwrap());
    assert!(root.is_absolute() && root.is_dir());
    let control = Control {
        root,
        sequence: 0,
        deadline: Instant::now() + Duration::from_secs(100),
    };
    control.write("withhold-first.json", &json!({"epoch":1}));
    let first = Worker::run(&control.root, WAITING, control.deadline);
    assert_eq!(first["terminated_by_controller"], true);
    assert_eq!(control.read("process-resume.json")["pid"], first["pid"]);
    assert!(control.root.join("rust-child").is_dir());
    assert!(!control.root.join("command-1.json").exists());
    assert_eq!(control.read("lost-reply.json")["sent"], false);
    if dropped > 0 {
        control.write("drop-lookups.json", &json!({"count":dropped}));
    }
    let mut workers = vec![first.clone()];
    if stop_lookup {
        control.write("hold-lookup.json", &json!({"attempt":1}));
        let stopped = Worker::run(&control.root, CANCEL_LOOKUP, control.deadline);
        assert_eq!(control.read("preserved.json")["pid"], stopped["pid"]);
        assert!(!control.root.join("reconciliation-2.json").exists());
        assert!(!control.root.join("command-1.json").exists());
        workers.push(stopped);
    }
    let next = Worker::run(&control.root, RECONCILE, control.deadline);
    assert_ne!(first["pid"], next["pid"]);
    assert_eq!(control.read("reopened.json")["pid"], next["pid"]);
    let result = control.read("child-result.json");
    assert_eq!(result["history"]["blocks"], 110);
    assert_eq!(result["posts"], 22);
    if dropped > 0 {
        let expected = &control.read("withheld.json")["snapshot"]["lookup"];
        for i in 1..=dropped + 1 {
            let attempt = control.read(&format!("reconciliation-{i}.json"));
            assert_eq!(attempt["sent"], i > dropped);
            assert_eq!(attempt["operation"], "GET");
            assert_eq!(
                attempt["path"],
                format!(
                    "/v3/transactions/{}",
                    result["parent_transaction"].as_str().unwrap()
                )
            );
            assert_eq!(&attempt["response"], expected);
        }
        assert_eq!(result["finalization"]["accepted"], true);
        assert_eq!(result["finalization"]["height"], 6);
        assert_eq!(
            result["observations"].as_array().unwrap().last().unwrap()["custody"]
                .as_array()
                .unwrap()
                .len(),
            42
        );
    }
    assert_eq!(result["second_pin"]["distributed"], "3000005784896000014");
    assert!(!control.root.join("rust-child").exists());
    workers.push(next);
    control.write(
        "process-workers.json",
        &json!({"workers":workers,
        "sequential_exit_before_start":true,"controller_pid":std::process::id()}),
    );
}
