use super::*;
use ae_chain::interchange::Manifest;
use ae_node::application::{command, import};
use ae_storage::replay::Phase;
use std::{collections::BTreeMap, ffi::OsString, sync::LazyLock};

#[path = "import/consensus_switch.rs"]
mod consensus_switch;
#[path = "import/on_demand.rs"]
mod on_demand;

static NATIVE: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../ae-storage/tests/fixtures/erlang_replay.json"
    ))
    .unwrap()
});

fn fixture(index: usize) -> (Lab, Manifest) {
    fixture_from(&NATIVE["networks"][index])
}
fn fixture_from(row: &Value) -> (Lab, Manifest) {
    let lab = Lab::new("pow_cuckoo", true);
    let mut config = lab.config();
    config["fork_management"]["network_id"] = row["network"].clone();
    config["chain"]
        .as_object_mut()
        .unwrap()
        .remove("hard_forks");
    config["system"]
        .as_object_mut()
        .unwrap()
        .remove("custom_prefunded_accs_file");
    lab.write("node.json", &config);
    let (name, accounts) = match row["network"].as_str().unwrap() {
        "ae_mainnet" => (
            "accounts.json",
            include_str!("../../../ae-state/data/mainnet_accounts.json"),
        ),
        "ae_uat" => (
            "accounts_uat.json",
            include_str!("../../../ae-state/data/uat_accounts.json"),
        ),
        _ => panic!("unknown native network"),
    };
    let genesis = lab.0.join("resources/aecore/.genesis");
    std::fs::create_dir_all(&genesis).unwrap();
    std::fs::write(genesis.join(name), accounts).unwrap();
    let archive = lab.0.join("archive");
    std::fs::create_dir(&archive).unwrap();
    let manifest = hex::decode(row["manifest"].as_str().unwrap()).unwrap();
    std::fs::write(archive.join("manifest.rlp"), &manifest).unwrap();
    for (i, bytes) in row["chunks"].as_array().unwrap().iter().enumerate() {
        std::fs::write(
            archive.join(format!("{i:08}.rlp")),
            hex::decode(bytes.as_str().unwrap()).unwrap(),
        )
        .unwrap();
    }
    (
        lab,
        Manifest::decode(&manifest, Default::default()).unwrap(),
    )
}

#[test]
fn foreground_streamed_native_archives_import_with_exact_roots() {
    let captured: Value = serde_json::from_str(include_str!(
        "../../../ae-storage/tests/fixtures/erlang_stream_replay.json"
    ))
    .unwrap();
    assert_eq!(captured["cases"].as_array().unwrap().len(), 8);
    for case in captured["cases"].as_array().unwrap() {
        let (lab, manifest) = fixture_from(case);
        let original = source(&lab);
        let identity = prepare(&lab, Default::default())
            .unwrap()
            .identity()
            .clone();
        let mut process = Process::spawn(&lab, import_command(&lab), "streamed-native-import");
        assert_eq!(process.event("import_started")["blocks"], 0);
        let completed = terminal(&process);
        assert_eq!(completed["event"], "import_complete");
        assert_eq!(completed["blocks"], manifest.blocks);
        process.wait(true);
        let db = ae_storage::Database::open(lab.0.join("chain"), identity).unwrap();
        let view = db.view().unwrap();
        assert_eq!(view.status().tip, Some(manifest.anchor));
        assert_eq!(
            view.require_record(manifest.anchor).unwrap().roots,
            manifest.roots
        );
        assert_eq!(
            view.canonical_key(manifest.height).unwrap(),
            Some(manifest.anchor_key)
        );
        assert_eq!(source(&lab), original);
        assert!(!lab.0.join("keys").exists());
    }
}
fn arguments(lab: &Lab) -> Vec<OsString> {
    let mut args = vec!["import".into(), "--archive".into(), "archive".into()];
    args.extend(lab.command().get_args().map(OsString::from));
    args
}
fn prepare(
    lab: &Lab,
    limits: import::Limits,
) -> Result<import::Prepared, ae_node::application::Error> {
    let command::Command::Import(args) = command::Command::parse(arguments(lab)).unwrap() else {
        panic!()
    };
    args.prepare(
        &lab.0,
        &BTreeMap::from([("HOME".into(), lab.0.clone().into())]),
        std::path::Path::new(env!("CARGO_BIN_EXE_ae-node")),
        limits,
    )
}
fn source(lab: &Lab) -> BTreeMap<OsString, Vec<u8>> {
    std::fs::read_dir(lab.0.join("archive"))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.file_name(), std::fs::read(entry.path()).unwrap())
        })
        .collect()
}
fn now() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}
fn import_command(lab: &Lab) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command
        .current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .args(arguments(lab));
    command
}
fn terminal(process: &Process) -> Value {
    loop {
        let event = process
            .lines
            .recv_timeout(Duration::from_secs(20))
            .unwrap_or_else(|e| panic!("{e}: {}", std::fs::read_to_string(&process.log).unwrap()));
        match event["event"].as_str().unwrap() {
            "import_progress" => (),
            "import_complete" | "import_interrupted" => return event,
            _ => panic!("unexpected import event: {event}"),
        }
    }
}

// A normal open must leave the durable cursor available to the importer.
fn assert_incomplete_startup(lab: &Lab, label: &str) {
    let mut node = Process::spawn(lab, lab.command(), label);
    node.wait(false);
    let error = std::fs::read_to_string(&node.log).unwrap();
    assert!(
        error.contains("node startup failed during database. Archive import is incomplete.")
            && error.contains("import --archive")
            && error.contains("same archive, database and configuration"),
        "{error}"
    );
}

#[test]
fn native_archive_import_resumes_with_configured_execution_and_verified_roots() {
    for index in 0..2 {
        let (lab, manifest) = fixture(index);
        let original = source(&lab);
        let prepared = prepare(&lab, Default::default()).unwrap();
        let identity = prepared.identity().clone();
        assert!(!lab.0.join("chain").exists());
        let mut import = prepared.start().unwrap();
        import.step(1, now()).unwrap();
        assert_eq!(import.progress().blocks, 1);
        let expected = import.progress().clone();
        drop(import);
        assert!(matches!(
            ae_storage::Database::open(lab.0.join("chain"), identity.clone()),
            Err(ae_chain::repository::Error::IncompleteImport)
        ));
        assert_incomplete_startup(&lab, "during-replay");
        let mut import = prepare(
            &lab,
            import::Limits {
                page: ae_trie::scan::PageLimits {
                    nodes: 1,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap()
        .start()
        .unwrap();
        assert_eq!(import.progress(), &expected);
        while import.progress().phase == Phase::Replay {
            import.step(2, now()).unwrap();
        }
        import.step(1, now()).unwrap();
        let progress = import.progress().clone();
        drop(import);
        if progress.phase == Phase::Verify {
            assert_incomplete_startup(&lab, "during-verification");
        }
        let mut import = prepare(&lab, Default::default()).unwrap().start().unwrap();
        assert_eq!(import.progress(), &progress);
        while import.progress().phase != Phase::Complete {
            import.step(1, now()).unwrap();
        }
        let db = import.finish().unwrap();
        let view = db.view().unwrap();
        assert_eq!(view.identity(), &identity);
        assert_eq!(view.status().tip, Some(manifest.anchor));
        assert_eq!(
            view.require_record(manifest.anchor).unwrap().roots,
            manifest.roots
        );
        assert_eq!(
            view.canonical_key(manifest.height).unwrap(),
            Some(manifest.anchor_key)
        );
        drop(view);
        drop(db);
        let command::Command::Run(args) =
            command::Command::parse(lab.command().get_args().map(OsString::from)).unwrap()
        else {
            panic!()
        };
        let opened = args
            .prepare(
                &lab.0,
                &BTreeMap::from([("HOME".into(), lab.0.clone().into())]),
                std::path::Path::new(env!("CARGO_BIN_EXE_ae-node")),
            )
            .unwrap();
        assert_eq!(opened.configured().chain().identity(), &identity);
        assert_eq!(
            opened
                .configured()
                .chain()
                .database()
                .view()
                .unwrap()
                .status()
                .tip,
            Some(manifest.anchor)
        );
        drop(opened);
        assert_eq!(source(&lab), original);
    }
}

#[test]
fn foreground_native_archive_import_completes_without_starting_node_services() {
    for index in 0..2 {
        let (lab, manifest) = fixture(index);
        let original = source(&lab);
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = lab.config();
        config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
        config["mining"]["autostart"] = json!(true);
        lab.write("node.json", &config);
        for run in 0..2 {
            let mut process = Process::spawn(&lab, import_command(&lab), &format!("import-{run}"));
            let started = process.event("import_started");
            assert_eq!(started["total_blocks"], manifest.blocks);
            let completed = terminal(&process);
            assert_eq!(completed["event"], "import_complete");
            assert_eq!(completed["blocks"], manifest.blocks);
            assert_eq!(completed["anchor"], hex::encode(manifest.anchor.0));
            assert_eq!(completed["phase"], "complete");
            process.wait(true);
        }
        assert_eq!(source(&lab), original);
        assert!(!lab.0.join("keys").exists());
    }
}

#[test]
fn foreground_native_archive_import_interrupts_and_resumes_a_committed_prefix() {
    let (lab, manifest) = fixture(0);
    let original = source(&lab);
    let mut process = Process::spawn(&lab, import_command(&lab), "import-interrupt");
    process.event("import_started");
    process.signal(rustix::process::Signal::TERM);
    let stopped = terminal(&process);
    // Completion can win the signal race. Both outcomes must describe a
    // durable state, with an interrupted prefix unavailable to normal startup.
    let complete = stopped["event"] == "import_complete";
    process.wait(complete);
    let prepared = prepare(&lab, Default::default()).unwrap();
    let identity = prepared.identity().clone();
    if !complete {
        assert_eq!(process.child.try_wait().unwrap().unwrap().code(), Some(143));
        assert!(matches!(
            ae_storage::Database::open(lab.0.join("chain"), identity),
            Err(ae_chain::repository::Error::IncompleteImport)
        ));
    }
    let import = prepared.start().unwrap();
    assert_eq!(
        import.progress().blocks,
        stopped["blocks"].as_u64().unwrap()
    );
    drop(import);
    let mut process = Process::spawn(&lab, import_command(&lab), "import-resume");
    process.event("import_started");
    let completed = terminal(&process);
    assert_eq!(completed["event"], "import_complete");
    assert_eq!(completed["blocks"], manifest.blocks);
    process.wait(true);
    assert_eq!(source(&lab), original);
}

#[test]
fn native_archive_import_rejects_wrong_identity_corruption_and_overlapping_paths() {
    let (lab, _) = fixture(0);
    let original = source(&lab);
    let mut config = lab.config();
    config["fork_management"]["network_id"] = json!("ae_uat");
    std::fs::write(
        lab.0.join("resources/aecore/.genesis/accounts_uat.json"),
        include_str!("../../../ae-state/data/uat_accounts.json"),
    )
    .unwrap();
    lab.write("node.json", &config);
    assert_eq!(
        prepare(&lab, Default::default()).err().unwrap().phase,
        "import identity"
    );
    assert!(!lab.0.join("chain").exists());
    config["fork_management"]["network_id"] = json!("ae_mainnet");
    config["chain"]["persist"] = json!(false);
    lab.write("node.json", &config);
    assert_eq!(
        prepare(&lab, Default::default()).err().unwrap().phase,
        "import destination"
    );
    config["chain"]["persist"] = json!(true);
    lab.write("node.json", &config);
    std::os::unix::fs::symlink(lab.0.join("archive"), lab.0.join("chain")).unwrap();
    assert_eq!(
        prepare(&lab, Default::default()).err().unwrap().phase,
        "import destination"
    );
    std::fs::remove_file(lab.0.join("chain")).unwrap();
    std::fs::write(lab.0.join("archive/00000000.rlp"), b"corrupt").unwrap();
    let mut import = prepare(&lab, Default::default()).unwrap().start().unwrap();
    assert_eq!(import.step(1, now()).err().unwrap().phase, "import chunk");
    assert_eq!(import.progress().blocks, 0);
    drop(import);
    for (name, bytes) in &original {
        std::fs::write(lab.0.join("archive").join(name), bytes).unwrap();
    }
    let mut import = prepare(&lab, Default::default()).unwrap().start().unwrap();
    import.step(1, now()).unwrap();
    assert_eq!(import.progress().blocks, 1);
    drop(import);
    let mut changed = profile::default_value();
    changed["fate_mixing"] = json!(if changed["fate_mixing"] == "crc32c" {
        "jenkins"
    } else {
        "crc32c"
    });
    lab.write("profile.json", &changed);
    assert_eq!(
        prepare(&lab, Default::default())
            .unwrap()
            .start()
            .err()
            .unwrap()
            .phase,
        "import database"
    );
    lab.write("profile.json", &profile::default_value());
    let import = prepare(&lab, Default::default()).unwrap().start().unwrap();
    assert_eq!(import.progress().blocks, 1);
    drop(import);
    lab.write("profile.json", &json!({}));
    assert_eq!(
        prepare(&lab, Default::default()).err().unwrap().phase,
        "execution profile"
    );
    assert_eq!(source(&lab), original);
}

#[test]
fn archive_import_binds_the_disk_profile_before_resuming_or_opening_the_chain() {
    use ae_storage::{Database, DiskBackend};
    for (value, same, changed, profile) in [
        (
            "rocksdb",
            "unix:rocksdb|*:mnesia",
            "mnesia",
            DiskBackend::RocksDb,
        ),
        (
            "mnesia",
            "*:mnesia|unix:rocksdb",
            "rocksdb",
            DiskBackend::MnesiaCompat,
        ),
    ] {
        let (lab, manifest) = fixture(0);
        let original = source(&lab);
        let set = |v: &str| {
            let mut config = lab.config();
            config["chain"]["db_backend"] = json!(v);
            lab.write("node.json", &config);
        };
        set("unknown");
        assert_eq!(
            prepare(&lab, Default::default()).err().unwrap().phase,
            "storage configuration"
        );
        let path = lab.0.join("chain");
        assert!(!path.exists());
        set(value);
        let prepared = prepare(&lab, Default::default()).unwrap();
        let id = prepared.identity().clone();
        let mut import = prepared.start().unwrap();
        import.step(1, now()).unwrap();
        let previous = import.progress().clone();
        assert_eq!(previous.blocks, 1);
        drop(import);
        set(changed);
        assert_eq!(
            prepare(&lab, Default::default())
                .unwrap()
                .start()
                .err()
                .unwrap()
                .phase,
            "import database"
        );
        set(same);
        let mut import = prepare(&lab, Default::default()).unwrap().start().unwrap();
        assert_eq!(import.progress(), &previous);
        for _ in 0..128 {
            if import.progress().phase == Phase::Complete {
                break;
            }
            import.step(4, now()).unwrap();
        }
        let db = import.finish().unwrap();
        assert_eq!(db.disk_backend(), Some(profile));
        drop(db);
        let db =
            Database::open_with_backend(&path, id, Default::default(), Default::default(), profile)
                .unwrap();
        assert_eq!(
            db.view()
                .unwrap()
                .require_record(manifest.anchor)
                .unwrap()
                .roots,
            manifest.roots
        );
        assert_eq!(original, source(&lab));
    }
}

#[test]
fn public_archive_checkpoints_use_network_defaults_and_resume_after_a_mismatch() {
    use ae_codec::api::{self, ApiType};
    for (index, file) in [
        (0, ".block_whitelist.json"),
        (1, ".block_whitelist_uat.json"),
    ] {
        let (lab, manifest) = fixture(index);
        let path = format!("resources/aecore/{file}");
        let mut config = lab.config();
        // Public networks keep Cuckoo regardless of this local choice.
        config["chain"]["consensus"]["0"]["type"] = json!("on_demand");
        lab.write("node.json", &config);
        let encoded = |key: ae_types::Hash256| api::encode(ApiType::KeyBlockHash, key.as_ref());
        let original = source(&lab);
        for invalid in ["", "["] {
            std::fs::write(lab.0.join(&path), invalid).unwrap();
            let error = prepare(&lab, Default::default()).err().unwrap();
            assert_eq!(error.phase, "genesis and execution");
            assert!(error.detail().contains("Auxiliary(Json)"), "{error:?}");
        }

        // An explicit missing file does not fall back to a malformed default.
        config["sync"]["whitelist_file"] = json!("missing.json");
        lab.write("node.json", &config);
        let missing = prepare(&lab, Default::default()).unwrap();
        assert_eq!(
            missing.identity().algorithm_at(1),
            ae_protocol::ConsensusAlgorithm::Cuckoo
        );
        drop(missing);
        config["sync"]["whitelist_file"] = json!("");
        lab.write("node.json", &config);
        let blank = prepare(&lab, Default::default()).err().unwrap();
        assert_eq!(blank.phase, "genesis and execution");
        assert!(blank.detail().contains("IsADirectory"), "{blank:?}");
        assert!(!lab.0.join("chain").exists());

        // Capture the mismatch and replace it on disk before replay. The
        // old plan must still reject the key and retain the accepted prefix.
        config["sync"]["whitelist_file"] = json!("./selected.json");
        lab.write("node.json", &config);
        lab.write(
            "selected.json",
            &json!({manifest.height.to_string():encoded(manifest.genesis)}),
        );
        let prepared = prepare(&lab, Default::default()).unwrap();
        let identity = prepared.identity().clone();
        lab.write(
            "selected.json",
            &json!({manifest.height.to_string():encoded(manifest.anchor_key)}),
        );
        let mut replay = prepared.start().unwrap();
        assert_eq!(manifest.anchor, manifest.anchor_key);
        for _ in 1..manifest.blocks {
            replay.step(1, now()).unwrap();
        }
        let previous = replay.progress().clone();
        assert_eq!(previous.blocks, manifest.blocks - 1);
        let mismatch = replay.step(1, now()).unwrap_err();
        assert_eq!(mismatch.phase, "import execution");
        assert!(mismatch.detail().contains("Checkpoint"), "{mismatch:?}");
        assert_eq!(replay.progress(), &previous);
        drop(replay);

        let corrected = prepare(&lab, Default::default()).unwrap();
        assert_eq!(corrected.identity(), &identity);
        let mut replay = corrected.start().unwrap();
        assert_eq!(replay.progress(), &previous);
        for _ in 0..128 {
            if replay.progress().phase == Phase::Complete {
                break;
            }
            replay.step(1, now()).unwrap();
        }
        let db = replay.finish().unwrap();
        let view = db.view().unwrap();
        assert_eq!(view.status().tip, Some(manifest.anchor));
        assert_eq!(
            view.require_record(manifest.anchor).unwrap().roots,
            manifest.roots
        );
        assert_eq!(source(&lab), original);
    }
}
