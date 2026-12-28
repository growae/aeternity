use super::*;
use ae_chain::{block::Block, repository as repo};
use ae_codec::api::{self, ApiType};
use ae_node::application::{command, repair};
use ae_types::Hash256;
use std::{collections::BTreeMap, ffi::OsString};

fn base_arguments() -> Vec<OsString> {
    [
        "--config",
        "node.json",
        "--execution-profile",
        "profile.json",
        "--database",
        "chain",
        "--resource-dir",
        "resources",
    ]
    .into_iter()
    .map(Into::into)
    .collect()
}
fn arguments(target: repair::Target) -> Vec<OsString> {
    let mut args = vec![
        "repair-state".into(),
        "--block-hash".into(),
        target.encoded().into(),
    ];
    args.extend(base_arguments());
    args
}
fn prepare(lab: &Lab, target: repair::Target) -> Result<repair::Prepared, repair::Failure> {
    let command::Command::Repair(args) = command::Command::parse(arguments(target)).unwrap() else {
        panic!()
    };
    args.prepare(
        &lab.0,
        &BTreeMap::from([("HOME".into(), lab.0.clone().into())]),
        std::path::Path::new(env!("CARGO_BIN_EXE_ae-node")),
        Default::default(),
    )
}
fn target(block: &Block) -> repair::Target {
    repair::Target::parse(&api::encode(
        if matches!(block, Block::Micro(_)) {
            ApiType::MicroBlockHash
        } else {
            ApiType::KeyBlockHash
        },
        &block.hash().unwrap().0,
    ))
    .unwrap()
}
fn seed() -> (Lab, ae_storage::Database) {
    seed_with_backend(None)
}

fn archive_lab(backend: Option<&str>) -> Lab {
    let source: Value = serde_json::from_str(include_str!(
        "../../../ae-storage/tests/fixtures/erlang_replay.json"
    ))
    .unwrap();
    let row = &source["networks"][0];
    assert_eq!(row["network"], "ae_mainnet");
    let lab = Lab::new("pow_cuckoo", true);
    let mut config = lab.config();
    if let Some(backend) = backend {
        config["chain"]["db_backend"] = json!(backend);
    }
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
    let genesis = lab.0.join("resources/aecore/.genesis");
    std::fs::create_dir_all(&genesis).unwrap();
    std::fs::write(
        genesis.join("accounts.json"),
        include_str!("../../../ae-state/data/mainnet_accounts.json"),
    )
    .unwrap();
    let archive = lab.0.join("archive");
    std::fs::create_dir(&archive).unwrap();
    std::fs::write(
        archive.join("manifest.rlp"),
        hex::decode(row["manifest"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    for (i, chunk) in row["chunks"].as_array().unwrap().iter().enumerate() {
        std::fs::write(
            archive.join(format!("{i:08}.rlp")),
            hex::decode(chunk.as_str().unwrap()).unwrap(),
        )
        .unwrap();
    }
    lab
}
fn seed_with_backend(backend: Option<&str>) -> (Lab, ae_storage::Database) {
    let lab = archive_lab(backend);
    let mut args = vec!["import".into(), "--archive".into(), "archive".into()];
    args.extend(base_arguments());
    let command::Command::Import(args) = command::Command::parse(args).unwrap() else {
        panic!()
    };
    let mut import = args
        .prepare(
            &lab.0,
            &BTreeMap::from([("HOME".into(), lab.0.clone().into())]),
            std::path::Path::new(env!("CARGO_BIN_EXE_ae-node")),
            Default::default(),
        )
        .unwrap()
        .start()
        .unwrap();
    let mut steps = 0;
    while import.progress().phase != ae_storage::replay::Phase::Complete {
        steps += 1;
        assert!(steps < 128);
        import.step(4, 1_900_000_000_000).unwrap();
    }
    (lab, import.finish().unwrap())
}
fn chain(db: &ae_storage::Database) -> Vec<Block> {
    let view = db.view().unwrap();
    let mut hash = view.status().tip.unwrap();
    let mut blocks = vec![];
    while hash != view.identity().genesis {
        assert!(blocks.len() < 128);
        let block = view.require_block(hash).unwrap();
        hash = Hash256(block.header().common().previous_hash);
        blocks.push(block);
    }
    blocks
}

#[test]
fn offline_repair_parser_rejects_runtime_flags_and_non_block_hashes_without_opening() {
    let valid = api::encode(ApiType::KeyBlockHash, &[17; 32]);
    for wrong in [
        api::encode(ApiType::TxHash, &[17; 32]),
        "kh_bad".into(),
        "17".into(),
    ] {
        assert!(
            command::Command::parse(
                [
                    "repair-state",
                    "--block-hash",
                    &wrong,
                    "--execution-profile",
                    "absent.json"
                ]
                .map(OsString::from)
            )
            .is_err()
        );
    }
    for flag in [
        "--dry-run-worker",
        "--admin-socket",
        "--control-socket",
        "--stratum-contract",
        "--archive",
    ] {
        assert!(
            command::Command::parse(
                [
                    "repair-state",
                    "--block-hash",
                    &valid,
                    "--execution-profile",
                    "absent.json",
                    flag,
                    "unused"
                ]
                .map(OsString::from)
            )
            .is_err()
        );
    }
    assert!(
        command::Command::parse(
            ["repair-state", "--execution-profile", "absent.json"].map(OsString::from)
        )
        .is_err()
    );
    assert!(matches!(
        command::Command::parse(["repair-state", "--help"].map(OsString::from)).unwrap(),
        command::Command::Help
    ));
    assert!(matches!(
        command::Command::parse(
            [
                "repair-state",
                "--block-hash",
                &valid,
                "--execution-profile",
                "absent.json"
            ]
            .map(OsString::from)
        )
        .unwrap(),
        command::Command::Repair(_)
    ));
}

#[test]
fn configured_native_key_and_micro_repair_preserve_records_and_require_exclusive_open() {
    use repo::Read;
    let (lab, db) = seed();
    let blocks = chain(&db);
    let selections = [
        blocks.iter().find(|b| matches!(b, Block::Key(_))).unwrap(),
        blocks
            .iter()
            .find(|b| matches!(b, Block::Micro(_)))
            .unwrap(),
    ];
    let identity = db.view().unwrap().identity().clone();
    let status = db.view().unwrap().status();
    let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
    let error = prepare(&lab, target(selections[0]))
        .unwrap()
        .run()
        .unwrap_err();
    assert_eq!(error.phase(), repair::Phase::Preflight);
    drop(db);
    for block in selections {
        let receipt = prepare(&lab, target(block)).unwrap().run().unwrap();
        assert_eq!(receipt.status, status);
        assert_eq!(receipt.target, block.hash().unwrap());
        assert_eq!(
            receipt.roots.state.hash().0,
            block.header().common().state_hash
        );
    }
    let db = ae_storage::Database::open(lab.0.join("chain"), identity).unwrap();
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
        before
    );
    assert!(!lab.0.join("keys").exists());
    assert!(!lab.0.join("admin.sock").exists());
}

#[test]
fn offline_cli_repairs_damaged_selected_roots_and_reports_no_implicit_initialization() {
    let (lab, db) = seed();
    let view = db.view().unwrap();
    let identity = view.identity().clone();
    let selected = view.require_block(view.status().tip.unwrap()).unwrap();
    let hash = selected.hash().unwrap();
    let before = view.require_record(hash).unwrap();
    let status = view.status();
    drop(view);
    drop(db);
    let raw = rocksdb::DB::open_default(lab.0.join("chain")).unwrap();
    let mut damaged = before.clone();
    damaged.roots.state.accounts = Some(Hash256([211; 32]));
    raw.put(repo::key(repo::RECORDS, hash.0), damaged.encode())
        .unwrap();
    drop(raw);
    assert!(ae_storage::Database::open(lab.0.join("chain"), identity.clone()).is_err());
    let mut command = Command::new(env!("CARGO_BIN_EXE_ae-node"));
    command
        .current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .args(arguments(target(&selected)));
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["event"], "repair_complete");
    assert_eq!(result["target"], target(&selected).encoded());
    let db = ae_storage::Database::open(lab.0.join("chain"), identity).unwrap();
    assert_eq!(db.view().unwrap().require_record(hash).unwrap(), before);
    assert_eq!(db.view().unwrap().status(), status);
    drop(db);
    let mut args = arguments(target(&selected));
    let i = args.iter().position(|x| x == "--database").unwrap();
    args[i + 1] = "absent-chain".into();
    let output = Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .args(args)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["event"], "repair_failed");
    assert_eq!(result["phase"], "preflight");
    assert!(!lab.0.join("absent-chain").exists());
    assert!(!lab.0.join("keys").exists());
}

#[test]
fn configured_repair_refuses_wrong_profile_kind_and_genesis_without_writes() {
    use repo::Read;
    let (lab, db) = seed();
    let view = db.view().unwrap();
    let identity = view.identity().clone();
    let before = view.source().prefix(&[], 100_000).unwrap();
    let block = view.require_block(view.status().tip.unwrap()).unwrap();
    let genesis = api::encode(ApiType::KeyBlockHash, &identity.genesis.0);
    drop(view);
    drop(db);
    for target in [
        repair::Target::parse(&genesis).unwrap(),
        repair::Target::parse(&api::encode(
            if matches!(block, Block::Micro(_)) {
                ApiType::KeyBlockHash
            } else {
                ApiType::MicroBlockHash
            },
            &block.hash().unwrap().0,
        ))
        .unwrap(),
    ] {
        assert_eq!(
            prepare(&lab, target).unwrap().run().unwrap_err().phase(),
            repair::Phase::Preflight
        );
    }
    let mut profile = profile::default_value();
    profile["diagnostic"] = json!("test");
    lab.write("profile.json", &profile);
    assert_eq!(
        prepare(&lab, target(&block))
            .unwrap()
            .run()
            .unwrap_err()
            .phase(),
        repair::Phase::Preflight
    );
    let db = ae_storage::Database::open(lab.0.join("chain"), identity).unwrap();
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
        before
    );
}

#[test]
fn offline_repair_checks_disk_selection_and_preserves_the_existing_chain() {
    use repo::Read;
    for (initial, same, changed) in [
        ("rocksdb", "unix:rocksdb|*:mnesia", "mnesia"),
        ("mnesia", "*:mnesia|unix:rocksdb", "rocksdb"),
    ] {
        let (lab, db) = seed_with_backend(Some(initial));
        let blocks = chain(&db);
        let selected = blocks
            .iter()
            .find(|b| matches!(b, Block::Micro(_)))
            .unwrap();
        let status = db.view().unwrap().status();
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        let id = db.view().unwrap().identity().clone();
        let backend = db.disk_backend().unwrap();
        drop(db);
        let set = |v: &str| {
            let mut config = lab.config();
            config["chain"]["db_backend"] = json!(v);
            lab.write("node.json", &config);
        };
        set("unknown");
        assert_eq!(
            prepare(&lab, target(selected)).err().unwrap().phase(),
            repair::Phase::Preflight
        );
        set(changed);
        let error = prepare(&lab, target(selected)).unwrap().run().unwrap_err();
        assert_eq!(error.phase(), repair::Phase::Preflight);
        set(same);
        let receipt = prepare(&lab, target(selected)).unwrap().run().unwrap();
        assert_eq!(receipt.status, status);
        assert_eq!(receipt.target, selected.hash().unwrap());
        let db = ae_storage::Database::open_with_backend(
            lab.0.join("chain"),
            id,
            Default::default(),
            Default::default(),
            backend,
        )
        .unwrap();
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
    }
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[test]
fn packaged_import_and_repair_recalculate_open_file_limits_without_changing_the_chain() {
    use repo::Read;
    use rustix::process::{Resource, getrlimit};
    let lab = archive_lab(None);
    let executable = std::path::Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let directory = lab.0.join("chain");
    let budget = || {
        let latest = std::fs::read_dir(&directory)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("OPTIONS-")
            })
            .max()
            .unwrap();
        std::fs::read_to_string(latest)
            .unwrap()
            .lines()
            .find_map(|line| line.trim().strip_prefix("max_open_files="))
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    let mut environment = BTreeMap::from([
        (OsString::from("HOME"), lab.0.clone().into()),
        ("AE_OPEN_FILES_LIMIT".into(), "".into()),
        ("AE_OPEN_FILES_RESERVE".into(), "".into()),
    ]);
    let start = |environment: &BTreeMap<OsString, OsString>| {
        let mut args = vec!["import".into(), "--archive".into(), "archive".into()];
        args.extend(base_arguments());
        args.extend(["--release-home".into(), ".".into()]);
        let command::Command::Import(args) = command::Command::parse(args).unwrap() else {
            panic!()
        };
        args.prepare(&lab.0, environment, executable, Default::default())
            .unwrap()
            .start()
            .unwrap()
    };
    let mut import = start(&environment);
    let current = getrlimit(Resource::Nofile).current;
    let soft = current.unwrap_or(u64::MAX);
    let automatic = (soft / 4).clamp(64, 256);
    let expected = current
        .filter(|limit| *limit > 512)
        .map_or(automatic, |limit| (limit - 512).clamp(20, i32::MAX as u64));
    assert_eq!(budget(), expected);
    import.step(1, 1_900_000_000_000).unwrap();
    let progress = import.progress().clone();
    assert_eq!(progress.blocks, 1);
    drop(import);
    environment.insert("AE_OPEN_FILES_LIMIT".into(), "563".into());
    let mut resumed = start(&environment);
    assert_eq!(budget(), 51);
    assert_eq!(resumed.progress(), &progress);
    for _ in 0..128 {
        if resumed.progress().phase == ae_storage::replay::Phase::Complete {
            break;
        }
        resumed.step(4, 1_900_000_000_000).unwrap();
    }
    let db = resumed.finish().unwrap();
    let blocks = chain(&db);
    let identity = db.view().unwrap().identity().clone();
    let status = db.view().unwrap().status();
    let records = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
    drop(db);
    for (is_micro, reserve) in [(false, 522_u64), (true, 525)] {
        let block = blocks
            .iter()
            .find(|b| matches!(b, Block::Micro(_)) == is_micro)
            .unwrap();
        let mut args = arguments(target(block));
        args.extend(["--release-home".into(), ".".into()]);
        let command::Command::Repair(args) = command::Command::parse(args).unwrap() else {
            panic!()
        };
        environment.insert("AE_OPEN_FILES_RESERVE".into(), reserve.to_string().into());
        let receipt = args
            .prepare(&lab.0, &environment, executable, Default::default())
            .unwrap()
            .run()
            .unwrap();
        assert_eq!(budget(), 563 - reserve);
        assert_eq!(receipt.status, status);
        assert_eq!(receipt.target, block.hash().unwrap());
        assert_eq!(
            receipt.roots.state.hash().0,
            block.header().common().state_hash
        );
    }
    let db = ae_storage::Database::open(directory, identity).unwrap();
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
        records
    );
}
