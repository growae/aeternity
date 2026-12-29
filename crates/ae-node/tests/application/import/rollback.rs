use super::*;
use crate::{
    admin::socket::Directory,
    reload::{control, ready},
    supervision,
};
use std::process::Output;

static DATA: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../fixtures/native_peer_recovery.json")).unwrap()
});

fn row(kind: &str, height: u64) -> &'static Value {
    DATA["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["canonical"] == true && r["kind"] == kind && r["height"] == height)
        .unwrap()
}

fn block_id(r: &Value) -> String {
    let kind = if r["kind"] == "micro" {
        ApiType::MicroBlockHash
    } else {
        ApiType::KeyBlockHash
    };
    api::encode(kind, &hash(&r["hash"]).0)
}

// The native archive contains keys 0..=4 and one spend in the micro after key 3.
fn imported() -> Lab {
    let lab = native_archive(&DATA, "key");
    let mut importing = Process::spawn(&lab, import_command(&lab), "rollback-import");
    assert_eq!(importing.event("import_started")["blocks"], 0);
    let complete = terminal(&importing);
    assert_eq!(complete["event"], "import_complete");
    assert_eq!(complete["blocks"], 6);
    assert_eq!(complete["anchor"], row("key", 4)["hash"]);
    importing.wait(true);
    lab
}

fn start(lab: &Lab, socket: &Path) -> Process {
    let mut cmd = lab.command();
    cmd.arg("--admin-socket")
        .arg(socket)
        .arg("--control-socket")
        .arg(socket.with_file_name("control"));
    Process::spawn(lab, cmd, "rollback")
}

fn cli(socket: &Path, command: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .env_clear()
        .args([command, "--socket"])
        .arg(socket)
        .args(args)
        .output()
        .unwrap()
}

fn modes(socket: &Path, offline: bool, maintenance: bool) {
    for (mode, enabled) in [("offline", offline), ("maintenance", maintenance)] {
        let out = cli(socket, "admin", &[mode, "status"]);
        assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
        let expected: &[u8] = if enabled { b"on\n" } else { b"off\n" };
        assert_eq!(out.stdout, expected, "{mode}");
    }
}

fn change_mode(socket: &Path, mode: &str) {
    let out = cli(socket, "admin", &[mode, "on"]);
    assert!(out.status.success(), "{out:?}");
}

fn rollback(socket: &Path, args: &[&str], previous: &Value, height: u64) {
    let out = cli(socket, "db_rollback", args);
    assert!(
        out.status.success() && out.stderr.is_empty(),
        "{args:?}: {out:?}"
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    // The operator displays the old top with a key prefix even for a micro.
    let old = api::encode(ApiType::KeyBlockHash, &hash(&previous["hash"]).0);
    assert!(
        stdout.contains(&format!(
            "Current top (height: {}): {old}",
            previous["height"]
        )),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("Rollback complete. Height: {height}, Res: ok")),
        "{stdout}"
    );
}

fn reject(socket: &Path, args: &[&str], message: &str) {
    let out = cli(socket, "db_rollback", args);
    assert!(!out.status.success(), "{args:?}: {out:?}");
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains(message), "{args:?}: {stderr}");
}

fn top(event: &Value, expected: &Value) {
    let address = addresses(event)[0];
    let header = get(address, "/v3/headers/top");
    assert_eq!(header["hash"], block_id(expected));
    assert_eq!(header["height"], expected["height"]);
    assert_eq!(
        header["state_hash"],
        api::encode(ApiType::BlockStateHash, &hash(&expected["state"]).0)
    );
    let account = api::encode(ApiType::AccountPubkey, &hash(&DATA["signer"]).0);
    let signer = get(address, &format!("/v3/accounts/{account}"));
    let (nonce, balance) = if expected["kind"] == "micro" || expected["height"] == 4 {
        (1, 999_999_000_000_000_000u64)
    } else {
        (0, 1_000_000_000_000_000_000u64)
    };
    assert_eq!(signer["nonce"], nonce);
    assert_eq!(signer["balance"], balance);
}

// Reopen after the process relinquishes the database. The canonical and
// client locations differ for a same-height micro retained by height.
fn persisted(lab: &Lab, target: &Value, kept_micro: bool) {
    let opened = open(lab);
    let view = opened.configured().chain().database().view().unwrap();
    let id = hash(&target["hash"]);
    let micro = hash(&row("micro", 3)["hash"]);
    let tx = hash(&DATA["transaction_hash"]);
    assert_eq!(view.status().tip, Some(id));
    assert_eq!(
        view.require_record(id).unwrap().roots,
        roots(&target["snapshot"])
    );
    assert_eq!(view.canonical_key(4).unwrap(), None);
    assert!(view.header(hash(&row("key", 4)["hash"])).unwrap().is_none());
    assert_eq!(view.header(micro).unwrap().is_some(), kept_micro);
    assert_eq!(view.is_canonical(micro).unwrap(), id == micro);
    assert_eq!(view.location(tx).unwrap(), (id == micro).then_some(micro));
    assert_eq!(
        view.client_location(tx).unwrap(),
        kept_micro.then_some(micro)
    );
}

#[test]
fn db_rollback_rejects_invalid_targets_without_retiring_the_owner() {
    let lab = imported();
    let dir = Directory::new();
    let socket = dir.path();
    let mut process = start(&lab, &socket);
    let first = ready(&process);
    let release = socket.with_file_name("control");
    let running = control(&release, "ping");
    let micro = block_id(row("micro", 3));
    let unknown = api::encode(ApiType::KeyBlockHash, &[77; 32]);
    let cases: [(&[&str], &str); 7] = [
        (&[], "Missing rollback target"),
        (&["-h", "-1"], "Could not fetch header at height -1"),
        (&["--height=5"], "exceeds current top height (4)"),
        (&["-b", "mh_invalid"], "Decode failed"),
        (&["-b", &unknown], "Cannot find specified hash"),
        (
            &["-h2", "-b", &micro],
            "Blockhash height and given height do not match",
        ),
        (&["-w", "-h99", "-b", "invalid"], "No whitelist loaded"),
    ];
    for (args, message) in cases {
        reject(&socket, args, message);
        assert_eq!(control(&release, "ping"), running);
        top(&first, row("key", 4));
    }
    modes(&socket, false, false);
    stop(&mut process);
}

#[test]
fn db_rollback_micro_then_matching_height_restores_runtime_offline() {
    let lab = imported();
    let dir = Directory::new();
    let socket = dir.path();
    let mut process = start(&lab, &socket);
    top(&ready(&process), row("key", 4));
    change_mode(&socket, "offline");
    assert!(ready(&process)["sync"].is_null());

    let micro = row("micro", 3);
    let id = block_id(micro);
    rollback(&socket, &["--blockhash", &id], row("key", 4), 3);
    modes(&socket, true, false);
    let current = ready(&process);
    assert!(current["sync"].is_null());
    top(&current, micro);

    // Both selectors validate the micro but choose the canonical key.
    rollback(&socket, &["-h3", "-b", &id, "--whitelist=false"], micro, 3);
    modes(&socket, true, false);
    let current = ready(&process);
    assert!(current["sync"].is_null());
    top(&current, row("key", 3));

    // The detached micro still resolves by hash but cannot be selected again.
    let release = socket.with_file_name("control");
    let running = control(&release, "ping");
    reject(&socket, &["-b", &id], "not on the canonical chain");
    assert_eq!(control(&release, "ping"), running);
    modes(&socket, true, false);
    top(&current, row("key", 3));
    stop(&mut process);
    persisted(&lab, row("key", 3), true);
}

#[test]
fn db_rollback_height_restores_maintenance_and_survives_restart() {
    let lab = imported();
    let dir = Directory::new();
    let socket = dir.path();
    let mut process = start(&lab, &socket);
    top(&ready(&process), row("key", 4));
    change_mode(&socket, "maintenance");
    assert!(addresses(&ready(&process)).is_empty());
    rollback(&socket, &["-h", "2"], row("key", 4), 2);
    modes(&socket, false, true);
    let current = ready(&process);
    assert!(addresses(&current).is_empty());
    assert!(current["sync"].is_null());
    stop(&mut process);
    persisted(&lab, row("key", 2), false);

    let mut restarted = Process::spawn(&lab, lab.command(), "rollback-restarted");
    top(&ready(&restarted), row("key", 2));
    stop(&mut restarted);
}

#[test]
fn db_rollback_supervised_key_hash_removes_the_same_height_micro() {
    let lab = imported();
    let dir = Directory::new();
    let socket = dir.path();
    let release = socket.with_file_name("control");
    let mut cmd = supervision::command(&lab, &release);
    cmd.arg("--admin-socket").arg(&socket);
    let mut parent = supervision::Supervised::new(&lab, cmd);
    let (pid, first) = parent.ready();
    top(&first, row("key", 4));
    let target = row("key", 3);
    rollback(&socket, &["-b", &block_id(target)], row("key", 4), 3);
    modes(&socket, false, false);
    let (same, current) = parent.ready();
    assert_eq!(same, pid);
    assert!(current["sync"].is_string());
    top(&current, target);
    assert_eq!(control(&release, "stop")["ok"], true);
    parent.process.wait(true);
    persisted(&lab, target, false);
}

#[test]
fn db_rollback_whitelist_excludes_the_current_height() {
    // On-demand chains skip checkpoints. Use only a private genesis in
    // maintenance to exercise an installed but ineligible checkpoint.
    let lab = Lab::new("pow_cuckoo", true);
    let mut config = lab.config();
    config["system"]["maintenance_mode"] = json!(true);
    config["chain"]["persist"] = json!(false);
    lab.write("node.json", &config);
    let genesis = {
        let opened = open(&lab);
        let view = opened.configured().chain().database().view().unwrap();
        view.identity().genesis
    };
    config["sync"]["whitelist_file"] = json!("checkpoints.json");
    lab.write(
        "checkpoints.json",
        &json!({"0": api::encode(ApiType::KeyBlockHash, &genesis.0)}),
    );
    lab.write("node.json", &config);
    let dir = Directory::new();
    let socket = dir.path();
    let mut process = start(&lab, &socket);
    let first = ready(&process);
    assert!(addresses(&first).is_empty());
    assert_eq!(
        first["genesis"],
        api::encode(ApiType::KeyBlockHash, &genesis.0)
    );
    let release = socket.with_file_name("control");
    let running = control(&release, "ping");
    reject(
        &socket,
        &["--whitelist"],
        "Could not rollback from whitelist",
    );
    assert_eq!(control(&release, "ping"), running);
    modes(&socket, false, true);
    stop(&mut process);
}

#[test]
fn db_rollback_retains_the_finalized_marker_and_reports_cold_sync_policy() {
    use ae_chain::resilience::{Config, Event};
    let lab = imported();
    let mut config = lab.config();
    config["sync"]["sync_allowed_height_from_top"] = json!(1);
    config["sync"]["resist_forks_from_start"] = json!(true);
    lab.write("node.json", &config);
    let directory = Directory::new();
    let socket = directory.path();
    let mut process = start(&lab, &socket);
    top(&ready(&process), row("key", 4));
    let reply = cli(&socket, "db_rollback", &["-h", "1"]);
    assert!(reply.status.success(), "{reply:?}");
    let output = String::from_utf8(reply.stdout).unwrap();
    assert!(
        output.contains("finalized height 2 remains above the restored tip"),
        "{output}"
    );
    assert!(
        output.contains("Rollback complete. Height: 1, Res: ok"),
        "{output}"
    );
    top(&ready(&process), row("key", 1));
    stop(&mut process);

    // Reopen with the default cold-start policy. A positive persisted
    // marker survives until the configured resistance actually activates.
    let identity = open(&lab).configured().chain().identity().clone();
    let policy = Config {
        depth: 20,
        from_start: false,
    };
    let db = ae_storage::Database::open_with_resilience(
        lab.0.join("chain"),
        identity,
        Default::default(),
        policy,
    )
    .unwrap();
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, Some(hash(&row("key", 1)["hash"])));
    let marker = view.finalized_height().unwrap();
    assert_eq!(marker, Some(2));
    let cold = view.resilience().state;
    assert!(!cold.allows_sync(2, 1, marker));
    assert!(cold.allows_sync(3, 1, marker));
    drop(view);
    let active = db.update_resilience(Event::Synced, policy).unwrap();
    assert!(active.state.allows_sync(2, 1, marker));
}

#[test]
fn db_rollback_whitelist_uses_loaded_roma_checkpoints_below_each_tip() {
    let (lab, manifest) = fixture(0);
    assert_eq!(manifest.network.as_slice(), b"ae_mainnet");
    assert_eq!(
        manifest.source_revision,
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        (manifest.protocol, manifest.height, manifest.blocks),
        (1, 5, 7)
    );
    let original = source(&lab);

    // Derive checkpoints and state commitments from the exported blocks,
    // independently of the database under test.
    let mut blocks = Vec::new();
    for (i, chunk) in manifest.chunks.iter().enumerate() {
        let bytes = std::fs::read(lab.0.join(format!("archive/{i:08}.rlp"))).unwrap();
        blocks.extend(
            interchange::decode_chunk(
                &bytes,
                i as u64,
                chunk,
                &Default::default(),
                Default::default(),
            )
            .unwrap(),
        );
    }
    let keys: Vec<_> = blocks
        .iter()
        .filter(|b| matches!(b, Block::Key(_)))
        .collect();
    assert_eq!(keys.len(), 6);
    let key = |n: usize| api::encode(ApiType::KeyBlockHash, &keys[n].hash().unwrap().0);
    assert_eq!(keys[5].hash().unwrap(), manifest.anchor);
    let Block::Micro(micro) = &blocks[2] else {
        panic!("expected Roma micro after key 1")
    };
    assert_eq!(micro.header.common.height, 1);
    let [tx] = micro.transactions.as_slice() else {
        panic!("expected a single spend")
    };
    let ae_tx::TransactionLeaf::Spend(spend) = tx.transaction().leaf() else {
        panic!("expected a spend")
    };
    assert_eq!(spend.sender().0, spend.recipient().value);
    let signer = api::encode(ApiType::AccountPubkey, &spend.sender().0);

    let mut config = lab.config();
    config["system"]["offline_mode"] = json!(true);
    config["sync"]["whitelist_file"] = json!("checkpoints.json");
    lab.write("node.json", &config);
    lab.write(
        "checkpoints.json",
        &json!({"1":key(1), "3":key(3), "5":key(5)}),
    );
    let mut importing = Process::spawn(&lab, import_command(&lab), "rollback-roma-import");
    assert_eq!(importing.event("import_started")["blocks"], 0);
    let complete = terminal(&importing);
    assert_eq!(complete["event"], "import_complete");
    assert_eq!(complete["anchor"], hex::encode(manifest.anchor.0));
    importing.wait(true);

    let dir = Directory::new();
    let socket = dir.path();
    let mut process = start(&lab, &socket);
    let check = |height: usize| {
        let event = ready(&process);
        assert!(event["sync"].is_null());
        modes(&socket, true, false);
        let address = addresses(&event)[0];
        let top = get(address, "/v3/headers/top");
        assert_eq!(top["hash"], key(height));
        assert_eq!(top["height"], height);
        assert_eq!(
            top["state_hash"],
            api::encode(
                ApiType::BlockStateHash,
                &keys[height].header().common().state_hash
            )
        );
        let account = get(address, &format!("/v3/accounts/{signer}"));
        let nonce = u64::from(height > 1);
        assert_eq!(account["nonce"], nonce);
        assert_eq!(
            account["balance"],
            3_000_000_000_000_000_000u64 - nonce * spend.fee().to_u64().unwrap()
        );
    };
    check(5);

    // Re-reading this replacement would choose key 2. The active owner must
    // use the loaded checkpoints, excluding the current top on each call.
    lab.write("checkpoints.json", &json!({"2":key(2)}));
    for (from, to, args) in [
        (5usize, 3u64, &["-w", "-h99", "-b", "invalid"][..]),
        (3, 1, &["--whitelist"][..]),
    ] {
        let previous = json!({"hash":hex::encode(keys[from].hash().unwrap().0), "height":from});
        rollback(&socket, args, &previous, to);
        check(to as usize);
    }
    let release = socket.with_file_name("control");
    let running = control(&release, "ping");
    reject(&socket, &["-w"], "Could not rollback from whitelist");
    assert_eq!(control(&release, "ping"), running);
    stop(&mut process);

    let opened = open(&lab);
    let view = opened.configured().chain().database().view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().tip, Some(keys[1].hash().unwrap()));
    for key in &keys[2..] {
        let height = key.header().common().height;
        assert_eq!(view.canonical_key(height).unwrap(), None);
        assert!(view.header(key.hash().unwrap()).unwrap().is_none());
    }
    let micro_id = blocks[2].hash().unwrap();
    assert_eq!(view.require_block(micro_id).unwrap(), blocks[2]);
    assert!(!view.is_canonical(micro_id).unwrap());
    assert_eq!(view.location(tx.hash()).unwrap(), None);
    assert_eq!(view.client_location(tx.hash()).unwrap(), Some(micro_id));
    assert_eq!(source(&lab), original);
}

#[test]
fn db_migrate_checks_the_imported_store_and_restores_each_prior_mode() {
    let lab = imported();
    let dir = Directory::new();
    let socket = dir.path();
    let mut process = start(&lab, &socket);
    let first = ready(&process);
    top(&first, row("key", 4));
    for args in [&["--bad"][..], &["--silent=maybe"], &["-s", "bad"]] {
        assert!(!cli(&socket, "db_migrate", args).status.success());
        modes(&socket, false, false);
        top(&first, row("key", 4));
    }
    let out = cli(&socket, "db_migrate", &[]);
    assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
    let output = String::from_utf8(out.stdout).unwrap();
    assert!(
        output.contains(" Will migrate []\nMigrate complete. Res: {ok,{{0,{0,0,"),
        "{output}"
    );
    assert!(output.ends_with("}},[]}}\n"), "{output}");
    assert!(addresses(&ready(&process)).is_empty());
    top(&ready(&process), row("key", 4));
    modes(&socket, false, false);

    change_mode(&socket, "offline");
    assert!(ready(&process)["sync"].is_null());
    let out = cli(&socket, "admin", &["db_migrate", "--silent"]);
    assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
    let output = String::from_utf8(out.stdout).unwrap();
    assert!(
        output.starts_with("Migrate complete. Res: {ok,{{0,{0,0,"),
        "{output}"
    );
    assert_eq!(output.lines().count(), 1);
    assert!(addresses(&ready(&process)).is_empty());
    let current = ready(&process);
    assert!(current["sync"].is_null());
    modes(&socket, true, false);

    change_mode(&socket, "maintenance");
    assert!(addresses(&ready(&process)).is_empty());
    let out = cli(&socket, "db_migrate", &["-s"]);
    assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
    modes(&socket, false, true);
    stop(&mut process);
    // A layout check keeps the complete imported chain, including the
    // spend in the microblock immediately before the last key.
    let opened = open(&lab);
    let view = opened.configured().chain().database().view().unwrap();
    let end = row("key", 4);
    let tip = hash(&end["hash"]);
    let micro = hash(&row("micro", 3)["hash"]);
    let tx = hash(&DATA["transaction_hash"]);
    assert_eq!(view.status().tip, Some(tip));
    assert_eq!(view.canonical_key(4).unwrap(), Some(tip));
    assert_eq!(
        view.require_record(tip).unwrap().roots,
        roots(&end["snapshot"])
    );
    assert!(view.is_canonical(micro).unwrap());
    assert_eq!(view.location(tx).unwrap(), Some(micro));
    assert_eq!(view.client_location(tx).unwrap(), Some(micro));
    view.verify_tip().unwrap();
}

#[test]
fn db_migrate_rejects_other_backends_in_maintenance_and_allows_recovery() {
    for persist in [true, false] {
        let lab = native_archive(&DATA, "key");
        let mut config = lab.config();
        config["chain"]["persist"] = json!(persist);
        config["chain"]["db_backend"] = json!(if persist { "mnesia" } else { "rocksdb" });
        lab.write("node.json", &config);
        let dir = Directory::new();
        let socket = dir.path();
        let mut process = start(&lab, &socket);
        let first = ready(&process);
        let address = addresses(&first)[0];
        let original = get(address, "/v3/key-blocks/current");
        let out = cli(&socket, "db_migrate", &[]);
        assert!(!out.status.success(), "{out:?}");
        let message = String::from_utf8(out.stderr).unwrap();
        assert!(
            message.contains("ERROR: {error,not_rocksdb}\nNode will remain in maintenance mode"),
            "{message}"
        );
        assert!(addresses(&ready(&process)).is_empty());
        modes(&socket, false, true);
        let back = cli(&socket, "maintenance", &["off"]);
        assert!(back.status.success(), "{back:?}");
        let current = ready(&process);
        modes(&socket, false, false);
        assert_eq!(
            get(addresses(&current)[0], "/v3/key-blocks/current"),
            original
        );
        stop(&mut process);
    }
}
