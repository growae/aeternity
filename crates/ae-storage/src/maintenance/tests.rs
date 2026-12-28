use super::*;
use crate::tests::Temp;
use ae_chain::{
    block::{Block, MicroBlock},
    repository::{ledger, repair},
};
use ae_codec::{
    api::{self, ApiType},
    headers::{Header, HeaderMode},
};
use ae_execution::transactions;
use ae_protocol::NetworkProfile;
use ae_state::{
    Trees,
    genesis::{self, Network},
};
use ae_trie::Value;
use std::collections::{BTreeMap, BTreeSet};
mod key;
mod recovery;

fn identity() -> Identity {
    Identity::new(
        &NetworkProfile::mainnet(),
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
        blake2b_256(b"stored-state-repair"),
    )
}
fn rules() -> ae_chain::key::Rules {
    ae_chain::key::Rules::new(
        ae_chain::admission::PowRules {
            edge_bits: Default::default(),
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        identity().genesis,
    )
}
fn blocks() -> Vec<Block> {
    let data: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/fixtures/public_bootstrap.json")).unwrap();
    let mut blocks = vec![];
    for generation in data["generations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["network"] == "ae_mainnet")
    {
        let Header::Key(header) = Header::decode(
            &hex::decode(generation["hex"].as_str().unwrap()).unwrap(),
            HeaderMode::ProofOfWork,
        )
        .unwrap() else {
            panic!()
        };
        blocks.push(Block::Key(header));
        for hash in generation["micro_blocks"].as_array().unwrap() {
            let row = data["micros"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["hash"] == *hash)
                .unwrap();
            let Header::Micro(header) = Header::decode(
                &hex::decode(row["hex"].as_str().unwrap()).unwrap(),
                HeaderMode::ProofOfWork,
            )
            .unwrap() else {
                panic!()
            };
            let transactions = row["transactions"]["transactions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| {
                    ae_tx::SignedTransaction::decode(
                        &api::decode_as(ApiType::Transaction, row["encoded_tx"].as_str().unwrap())
                            .unwrap(),
                    )
                    .unwrap()
                })
                .collect();
            blocks.push(Block::Micro(MicroBlock {
                header,
                transactions,
                proof: None,
            }));
        }
    }
    blocks
}
fn insertion(db: &Database, block: &Block) -> Update {
    let network = NetworkProfile::mainnet();
    ledger::prepare(
        &db.view().unwrap(),
        block,
        &transactions::Config::primitives(&network),
        &rules(),
        Default::default(),
    )
    .unwrap()
}
fn prepared(owner: &Maintenance, target: Hash256) -> repair::Plan {
    let network = NetworkProfile::mainnet();
    repair::prepare(
        &owner.view().unwrap(),
        target,
        &transactions::Config::primitives(&network),
        &rules(),
        Default::default(),
    )
    .unwrap()
}
fn database(directory: &Temp) -> Database {
    let db = Database::open(&directory.0, identity()).unwrap();
    let Header::Key(header) = genesis::header(Network::Mainnet).unwrap() else {
        panic!()
    };
    let trees = Trees {
        accounts: genesis::state(Network::Mainnet).unwrap().0,
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    db.commit(
        ledger::bootstrap(
            &db.view().unwrap(),
            &NetworkProfile::mainnet(),
            &header,
            &trees,
            Default::default(),
        )
        .unwrap(),
    )
    .unwrap();
    for block in blocks().iter().take(2) {
        db.commit(insertion(&db, block)).unwrap();
    }
    db
}
fn all(db: &Database) -> BTreeMap<Vec<u8>, Vec<u8>> {
    db.db
        .iterator(IteratorMode::Start)
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.to_vec(), value.to_vec())
        })
        .collect()
}
fn nodes(db: &Database, target: Hash256) -> BTreeMap<Hash256, Vec<u8>> {
    let mut scan = db
        .view()
        .unwrap()
        .scan_state(target, Default::default())
        .unwrap();
    let mut found = BTreeMap::new();
    while !scan.is_complete() {
        for node in scan.next_page(PageLimits::default()).unwrap() {
            found.insert(node.hash, node.bytes);
        }
    }
    found
}

fn raw_rows(path: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let raw = DB::open(&Options::default(), path).unwrap();
    raw.iterator(IteratorMode::Start)
        .map(|pair| {
            let (key, value) = pair.unwrap();
            (key.to_vec(), value.to_vec())
        })
        .collect()
}

#[test]
fn persisted_selected_micro_roots_and_descriptors_repair_without_startup_side_effects() {
    for damage in 0..3 {
        let directory = Temp::new();
        let db = database(&directory);
        let view = db.view().unwrap();
        let target = view.status().tip.unwrap();
        let before_status = view.status();
        let record = view.require_record(target).unwrap();
        let root = record.roots.state.accounts.unwrap();
        let parent = Hash256(view.require_header(target).unwrap().common().previous_hash);
        assert!(!nodes(&db, parent).contains_key(&root));
        let baseline = all(&db);
        match damage {
            0 => db.db.delete(repo::key(repo::NODES, root.0)).unwrap(),
            1 => db
                .db
                .put(repo::key(repo::NODES, root.0), b"damaged selected root")
                .unwrap(),
            _ => {
                let mut broken = record;
                broken.roots.state.accounts = Some(Hash256([61; 32]));
                broken.roots.names = Some(Hash256([62; 32]));
                broken.roots.oracles = Some(Hash256([63; 32]));
                db.db
                    .put(repo::key(repo::RECORDS, target.0), broken.encode())
                    .unwrap();
            }
        }
        drop(view);
        let damaged = all(&db);
        drop(db);
        assert!(Database::open(&directory.0, identity()).is_err());
        let mut owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
        assert_eq!(all(&owner.database), damaged);
        owner.view().unwrap().verify_tip_metadata().unwrap();
        assert!(owner.view().unwrap().verify_tip().is_err());
        let reader = owner.database.events();
        let cursor = reader.cursor();
        let gc = owner.database.gc_events();
        let gc_cursor = gc.cursor();
        let plan = prepared(&owner, target);
        let stale = prepared(&owner, target);
        let receipt = owner.commit_repair(plan).unwrap();
        assert!(matches!(owner.commit_repair(stale), Err(Error::Conflict)));
        assert!(!owner.recovery_required());
        assert_eq!(receipt.status, before_status);
        assert_eq!(all(&owner.database), baseline);
        assert!(reader.after(&cursor, 1).unwrap().records.is_empty());
        assert!(gc.after(&gc_cursor, 1).unwrap().records.is_empty());
        assert!(!owner.recovery_required());
        owner
            .finish(Default::default(), Default::default())
            .unwrap();
        assert!(reader.info().closed);
        let normal = Database::open(&directory.0, identity()).unwrap();
        assert_eq!(all(&normal), baseline);
        assert_eq!(normal.view().unwrap().status(), before_status);
    }
}

#[test]
fn maintenance_finish_checks_descendants_and_closure_budget_before_handoff() {
    let directory = Temp::new();
    let db = database(&directory);
    let view = db.view().unwrap();
    let target = view.status().tip.unwrap();
    let roots: BTreeSet<_> = view
        .require_record(target)
        .unwrap()
        .roots
        .array()
        .into_iter()
        .flatten()
        .collect();
    let parent = Hash256(view.require_header(target).unwrap().common().previous_hash);
    let parent_nodes = nodes(&db, parent);
    let selected_nodes = nodes(&db, target);
    let lost = *selected_nodes
        .keys()
        .find(|hash| !roots.contains(*hash) && !parent_nodes.contains_key(*hash))
        .unwrap();
    let baseline = all(&db);
    db.db.delete(repo::key(repo::NODES, lost.0)).unwrap();
    drop(view);
    drop(db);
    // Ordinary open loads roots only. Maintenance completion additionally
    // traverses every descendant of all eight roots.
    let normal = Database::open(&directory.0, identity()).unwrap();
    drop(normal);
    let owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
    assert!(
        matches!(owner.finish(Default::default(), Default::default()), Err(Error::Trie(ae_trie::Error::MissingNode(hash))) if hash == lost)
    );
    let mut owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
    let plan = prepared(&owner, target);
    owner.commit_repair(plan).unwrap();
    assert_eq!(all(&owner.database), baseline);
    assert!(matches!(
        owner.finish(
            Limits {
                nodes: 0,
                ..Default::default()
            },
            Default::default()
        ),
        Err(Error::Trie(ae_trie::Error::ResourceLimit))
    ));
    for page in [
        PageLimits {
            nodes: 0,
            ..Default::default()
        },
        PageLimits {
            bytes: 0,
            ..Default::default()
        },
    ] {
        let owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
        assert!(matches!(
            owner.finish(Default::default(), page),
            Err(Error::ResourceLimit)
        ));
    }
    let owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
    owner
        .finish(
            Default::default(),
            PageLimits {
                nodes: 1,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(raw_rows(&directory.0), baseline);
}

#[test]
fn maintenance_open_preserves_structural_validation_and_refuses_invalid_metadata() {
    for damage in 0..13 {
        let directory = Temp::new();
        let id = crate::tests::identity();
        let db = Database::open(&directory.0, id.clone()).unwrap();
        db.commit(crate::tests::plan(&db)).unwrap();
        let hash = id.genesis;
        match damage {
            0 => db.db.delete(repo::key(repo::RECORDS, hash.0)).unwrap(),
            1 => db
                .db
                .put(repo::key(repo::RECORDS, hash.0), b"record")
                .unwrap(),
            2 => db.db.delete(repo::key(repo::BLOCKS, hash.0)).unwrap(),
            3 => db
                .db
                .delete(repo::key(repo::EVENTS, 1u64.to_be_bytes()))
                .unwrap(),
            4 => db
                .db
                .put(repo::key(repo::KEYS, 0u64.to_be_bytes()), [9; 32])
                .unwrap(),
            5 => db.db.delete(repo::key(repo::CANONICAL, hash.0)).unwrap(),
            6 => db.db.put(repo::STATUS, b"status").unwrap(),
            7 => db.db.put(repo::IDENTITY, b"identity").unwrap(),
            8 => {
                let Value::List(mut fields) = Value::decode(&id.encode()).unwrap() else {
                    panic!()
                };
                fields[0] = Value::Bytes(vec![28]);
                db.db
                    .put(repo::IDENTITY, Value::List(fields).encode())
                    .unwrap();
            }
            9 => db.db.put(repo::FINALIZED, b"finalized").unwrap(),
            10 => db.db.put(repo::GC_STATE, b"gc").unwrap(),
            11 => db.db.put(replay::PROGRESS, b"partial replay").unwrap(),
            12 => {
                // Structurally decodable event with the wrong selected hash.
                let mut event = db.view().unwrap().event(1).unwrap().unwrap();
                event.new_tip = Hash256([9; 32]);
                db.db
                    .put(repo::key(repo::EVENTS, 1u64.to_be_bytes()), event.encode())
                    .unwrap();
            }
            _ => unreachable!(),
        }
        let before = all(&db);
        drop(db);
        assert!(
            Maintenance::open(&directory.0, id, Default::default()).is_err(),
            "damage {damage}"
        );
        assert_eq!(raw_rows(&directory.0), before, "damage {damage}");
    }
}

#[cfg(unix)]
#[test]
fn disk_owners_never_open_a_lossy_directory_name() {
    use std::os::unix::ffi::OsStrExt;

    let directory = Temp::new();
    let raw = directory.0.join(std::ffi::OsStr::from_bytes(b"data-\xff"));
    let other = directory.0.join("data-\u{fffd}");
    let id = crate::tests::identity();
    let db = Database::open(&other, id.clone()).unwrap();
    db.commit(crate::tests::plan(&db)).unwrap();
    let baseline = all(&db);
    drop(db);

    // Some filesystems reject the byte sequence at directory creation.
    if std::fs::create_dir(&raw).is_ok() {
        let alias = directory.0.join("alias");
        std::os::unix::fs::symlink(&raw, &alias).unwrap();
        for path in [&raw, &alias] {
            assert!(matches!(
                Database::open(path, id.clone()),
                Err(Error::Backend(reason)) if reason.contains("UTF-8")
            ));
            assert!(matches!(
                Maintenance::open(path, id.clone(), Default::default()),
                Err(Error::Backend(reason)) if reason.contains("UTF-8")
            ));
        }
    } else {
        assert!(Database::open(&raw, id.clone()).is_err());
    }
    assert_eq!(all(&Database::open(&other, id).unwrap()), baseline);
}

#[cfg(unix)]
#[test]
fn disk_owners_are_exclusive_across_directory_aliases() {
    let directory = Temp::new();
    let real = directory.0.join("data");
    let link = directory.0.join("alias");
    std::fs::create_dir_all(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let physical = real.join("chain");
    let alternate = link.join("chain");
    let id = crate::tests::identity();
    let db = Database::open(&alternate, id.clone()).unwrap();
    db.commit(crate::tests::plan(&db)).unwrap();
    let baseline = all(&db);
    assert!(Database::open(&physical, id.clone()).is_err());
    assert!(Maintenance::open(&physical, id.clone(), Default::default()).is_err());
    assert_eq!(all(&db), baseline);
    drop(db);

    let maintenance = Maintenance::open(&physical, id.clone(), Default::default()).unwrap();
    assert!(Database::open(&alternate, id.clone()).is_err());
    assert!(Maintenance::open(&alternate, id.clone(), Default::default()).is_err());
    drop(maintenance);
    let reopened = Database::open(&alternate, id).unwrap();
    assert_eq!(all(&reopened), baseline);
}

#[test]
fn maintenance_requires_existing_initialized_matching_exclusive_storage() {
    let absent = Temp::new();
    assert!(!absent.0.exists());
    assert!(Maintenance::open(&absent.0, identity(), Default::default()).is_err());
    assert!(!absent.0.exists());
    let empty = Temp::new();
    std::fs::create_dir(&empty.0).unwrap();
    assert!(Maintenance::open(&empty.0, identity(), Default::default()).is_err());
    assert!(!empty.0.join("CURRENT").exists());
    let unknown = Temp::new();
    let raw = DB::open_default(&unknown.0).unwrap();
    raw.put(b"untouched", b"row").unwrap();
    drop(raw);
    let before = raw_rows(&unknown.0);
    assert!(Maintenance::open(&unknown.0, identity(), Default::default()).is_err());
    assert_eq!(raw_rows(&unknown.0), before);
    let uninitialized = Temp::new();
    let db = Database::open(&uninitialized.0, identity()).unwrap();
    let before = all(&db);
    drop(db);
    assert!(matches!(
        Maintenance::open(&uninitialized.0, identity(), Default::default()),
        Err(Error::Uninitialized)
    ));
    assert_eq!(raw_rows(&uninitialized.0), before);

    let directory = Temp::new();
    let id = crate::tests::identity();
    let db = Database::open(&directory.0, id.clone()).unwrap();
    db.commit(crate::tests::plan(&db)).unwrap();
    let baseline = all(&db);
    assert!(Maintenance::open(&directory.0, id.clone(), Default::default()).is_err());
    drop(db);
    for field in 0..4 {
        let mut wrong = id.clone();
        match field {
            0 => wrong.network = b"other-network".to_vec(),
            1 => wrong.genesis = Hash256([3; 32]),
            2 => wrong.protocols = Hash256([4; 32]),
            _ => wrong.execution_profile = Hash256([5; 32]),
        }
        assert!(matches!(
            Maintenance::open(&directory.0, wrong, Default::default()),
            Err(Error::Identity)
        ));
    }
    assert!(matches!(
        Maintenance::open(
            &directory.0,
            id.clone(),
            ReadConfig {
                mode: HeaderMode::Hyperchain,
                ..Default::default()
            }
        ),
        Err(Error::Identity)
    ));
    let owner = Maintenance::open(&directory.0, id.clone(), Default::default()).unwrap();
    assert!(Maintenance::open(&directory.0, id.clone(), Default::default()).is_err());
    assert!(Database::open(&directory.0, id.clone()).is_err());
    assert_eq!(all(&owner.database), baseline);
    owner
        .finish(Default::default(), Default::default())
        .unwrap();
    assert_eq!(
        all(&Database::open(&directory.0, id.clone()).unwrap()),
        baseline
    );
    std::fs::write(directory.0.join(".ae-replay-maintenance-test"), b"pending").unwrap();
    assert!(matches!(
        Maintenance::open(&directory.0, id, Default::default()),
        Err(Error::IncompleteImport)
    ));
    assert_eq!(raw_rows(&directory.0), baseline);
}
