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
use ae_trie::scan::PageLimits;
use std::collections::{BTreeMap, BTreeSet};
mod gc;
mod gc_frontier;
mod key;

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
fn prepared(db: &Database, target: Hash256) -> Plan {
    let network = NetworkProfile::mainnet();
    repair::prepare(
        &db.view().unwrap(),
        target,
        &transactions::Config::primitives(&network),
        &rules(),
        Default::default(),
    )
    .unwrap()
}
fn database(directory: &Temp) -> Database {
    database_after(directory, 3)
}
fn database_after(directory: &Temp, count: usize) -> Database {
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
    for block in blocks().iter().take(count) {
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
#[derive(Default)]
struct Observed(Mutex<Vec<String>>);
impl ae_chain::instrumentation::Sink for Observed {
    fn event(&self, event: ae_chain::instrumentation::Event) {
        self.0.lock().unwrap().push(format!("{event:?}"));
    }
    fn start(
        &self,
        stage: ae_chain::instrumentation::Stage,
    ) -> Option<Box<dyn ae_chain::instrumentation::Span>> {
        self.0.lock().unwrap().push(format!("{stage:?}"));
        None
    }
}

#[test]
fn micro_commit_and_repair_stage_only_final_paths_during_sweep_and_reopen() {
    use repo::retention::Phase;
    fn staged(writes: &repo::Writes) -> BTreeMap<Hash256, Vec<u8>> {
        writes
            .iter()
            .filter(|(k, _)| k.first() == Some(&repo::NODES))
            .map(|(k, v)| (Hash256::try_from(&k[1..]).unwrap(), v.clone().unwrap()))
            .collect()
    }
    let directory = Temp::new();
    let mut db = database_after(&directory, 1);
    let blocks = blocks();
    let block = &blocks[1];
    let target = block.hash().unwrap();
    let parent = Hash256(block.header().common().previous_hash);
    let old = nodes(&db, parent);
    assert!(db.begin_gc(Default::default()).unwrap());
    for _ in 0..1000 {
        if db.gc_step(Default::default()).unwrap().phase == Phase::Sweep {
            break;
        }
    }
    assert_eq!(db.gc_state().unwrap().phase, Phase::Sweep);
    let update = insertion(&db, block);
    let changed = staged(update.writes());
    let budget = crate::pool::write_bytes(update.writes()).unwrap();
    let network = NetworkProfile::mainnet();
    let prepare = |commit_bytes| {
        ledger::prepare(
            &db.view().unwrap(),
            block,
            &transactions::Config::primitives(&network),
            &rules(),
            ledger::Limits {
                commit_bytes,
                ..Default::default()
            },
        )
    };
    assert!(matches!(
        prepare(budget - 1),
        Err(ledger::InsertError::Repository(Error::ResourceLimit))
    ));
    let tight = prepare(budget).unwrap();
    assert_eq!(tight.writes(), update.writes());
    // The ledger fits exactly, but the active collector must also enqueue new paths.
    let before = all(&db);
    assert!(matches!(db.commit(tight), Err(Error::ResourceLimit)));
    assert_eq!(all(&db), before);
    db.commit(update).unwrap();
    assert!(db.gc_state().unwrap().pending > 0);

    let final_nodes = nodes(&db, target);
    for (hash, raw) in &changed {
        assert_eq!(final_nodes.get(hash), Some(raw));
    }
    for (hash, raw) in &final_nodes {
        if !old.contains_key(hash) {
            assert_eq!(changed.get(hash), Some(raw));
        }
    }
    let lost = changed.keys().find(|h| !old.contains_key(*h)).unwrap();
    db.db.delete(repo::key(repo::NODES, lost.0)).unwrap();
    let plan = prepared(&db, target);
    assert_eq!(staged(plan.writes()), changed);
    let repair_bytes = crate::pool::write_bytes(plan.writes()).unwrap();
    db.commit_repair(plan).unwrap();
    for _ in 0..1000 {
        if db.gc_step(Default::default()).unwrap().phase == Phase::Complete {
            break;
        }
    }
    assert_eq!(db.gc_state().unwrap().phase, Phase::Complete);
    drop(db);
    let mut db = Database::open(&directory.0, identity()).unwrap();
    assert_eq!(nodes(&db, parent), old);
    assert_eq!(nodes(&db, target), final_nodes);
    let exact = repair::prepare(
        &db.view().unwrap(),
        target,
        &transactions::Config::primitives(&network),
        &rules(),
        repair::Limits {
            commit_bytes: repair_bytes,
            ..Default::default()
        },
    )
    .unwrap();
    let receipt = db.commit_repair(exact).unwrap();
    assert_eq!(
        (receipt.bytes, receipt.nodes),
        (repair_bytes, changed.len())
    );
    assert_eq!(nodes(&db, target), final_nodes);
}

#[test]
fn repair_restores_target_exclusive_micro_nodes_without_publication_and_is_idempotent() {
    for corrupt in [false, true] {
        let directory = Temp::new();
        let mut db = database(&directory);
        let blocks = blocks();
        let target = blocks[1].hash().unwrap();
        let parent = Hash256(blocks[1].header().common().previous_hash);
        let parent_nodes: BTreeSet<_> = nodes(&db, parent).into_keys().collect();
        let target_nodes = nodes(&db, target);
        let (hash, bytes) = target_nodes
            .iter()
            .find(|(hash, _)| !parent_nodes.contains(*hash))
            .unwrap();
        let baseline = all(&db);
        let status = db.view().unwrap().status();
        let old_repair = prepared(&db, target);
        let old_insert = insertion(&db, &blocks[3]);
        let chain = db.events();
        let chain_cursor = chain.cursor();
        let chain_before = format!("{:?}", chain.info());
        let gc = db.gc_events();
        let gc_cursor = gc.cursor();
        let gc_before = format!("{:?}", gc.info());
        let observed = Arc::new(Observed::default());
        let binding = db.instrumentation().bind(observed.clone()).unwrap();
        if corrupt {
            db.db
                .put(repo::key(repo::NODES, hash.0), b"broken target node")
                .unwrap();
        } else {
            db.db.delete(repo::key(repo::NODES, hash.0)).unwrap();
        }
        // The intact parent, not the damaged target, supplies execution state.
        assert_eq!(
            nodes(&db, parent).into_keys().collect::<BTreeSet<_>>(),
            parent_nodes
        );
        let repair = prepared(&db, target);
        let receipt = db.commit_repair(repair).unwrap();
        assert_eq!(receipt.target, target);
        assert_eq!(receipt.status, status);
        assert!(receipt.nodes > 0 && receipt.bytes > 0);
        assert_eq!(
            db.db.get(repo::key(repo::NODES, hash.0)).unwrap().as_ref(),
            Some(bytes)
        );
        assert_eq!(nodes(&db, target), target_nodes);
        assert_eq!(all(&db), baseline);
        assert!(matches!(db.commit_repair(old_repair), Err(Error::Conflict)));
        assert!(matches!(db.commit(old_insert), Err(Error::Conflict)));
        let again = prepared(&db, target);
        let second = db.commit_repair(again).unwrap();
        assert_eq!(second.generation, receipt.generation + 1);
        assert_eq!(all(&db), baseline);
        assert_eq!(db.view().unwrap().status(), status);
        assert_eq!(format!("{:?}", chain.info()), chain_before);
        assert_eq!(format!("{:?}", gc.info()), gc_before);
        assert!(chain.after(&chain_cursor, 1).unwrap().records.is_empty());
        assert!(gc.after(&gc_cursor, 1).unwrap().records.is_empty());
        assert!(observed.0.lock().unwrap().is_empty());
        drop(binding);
        drop(db);
        let reopened = Database::open(&directory.0, identity()).unwrap();
        assert_eq!(all(&reopened), baseline);
        assert_eq!(nodes(&reopened, target), target_nodes);
    }
}

#[test]
fn repair_replaces_only_key_and_micro_roots_preserving_exact_accounting_and_indexes() {
    for index in [1, 2] {
        let directory = Temp::new();
        let mut db = database(&directory);
        let target = blocks()[index].hash().unwrap();
        let key = repo::key(repo::RECORDS, target.0);
        let mut record = db.view().unwrap().require_record(target).unwrap();
        let correct_roots = record.roots.clone();
        // Repair preserves the target accounting instead of recomputing it.
        record.difficulty = 7654321u64.into();
        record.fees = 1234567u64.into();
        record.fraud = true;
        record.fork = Hash256([47; 32]);
        let correct = record.clone();
        record.roots.state.accounts = Some(Hash256([21; 32]));
        record.roots.names = Some(Hash256([22; 32]));
        record.roots.oracles = Some(Hash256([23; 32]));
        db.db.put(&key, record.encode()).unwrap();
        let mut expected = all(&db);
        expected.insert(key, correct.encode());
        let status = db.view().unwrap().status();
        let plan = prepared(&db, target);
        let receipt = db.commit_repair(plan).unwrap();
        assert_eq!(receipt.roots, correct_roots);
        assert_eq!(all(&db), expected);
        assert_eq!(db.view().unwrap().require_record(target).unwrap(), correct);
        assert_eq!(db.view().unwrap().status(), status);
        nodes(&db, target);
    }
}

#[test]
fn repair_rejects_real_tip_policy_gc_and_prior_repair_changes_without_writes() {
    for change in 0..4 {
        let directory = Temp::new();
        let mut db = database(&directory);
        let target = blocks()[2].hash().unwrap();
        let plan = prepared(&db, target);
        match change {
            0 => {
                let update = insertion(&db, &blocks()[3]);
                std::thread::scope(|scope| {
                    scope.spawn(|| db.commit(update).unwrap()).join().unwrap();
                });
            }
            1 => {
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| {
                            db.update_resilience(
                                resilience::Event::Start,
                                resilience::Config {
                                    depth: 1,
                                    from_start: true,
                                },
                            )
                            .unwrap()
                        })
                        .join()
                        .unwrap();
                });
            }
            2 => {
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| {
                            assert!(db.begin_gc(Default::default()).unwrap());
                            db.cancel_gc().unwrap();
                        })
                        .join()
                        .unwrap();
                });
            }
            3 => {
                let other = prepared(&db, target);
                db.commit_repair(other).unwrap();
            }
            _ => unreachable!(),
        }
        let current = all(&db);
        let generation = db.view().unwrap().resilience().generation;
        assert!(matches!(db.commit_repair(plan), Err(Error::Conflict)));
        assert_eq!(all(&db), current);
        assert_eq!(db.view().unwrap().resilience().generation, generation);
    }
}

#[test]
fn repair_rejects_changed_record_and_foreign_database_and_requires_unmanaged_maintenance() {
    let directory = Temp::new();
    let mut db = database(&directory);
    let target = blocks()[1].hash().unwrap();
    let changed = prepared(&db, target);
    let key = repo::key(repo::RECORDS, target.0);
    let original = db.db.get(&key).unwrap().unwrap();
    let mut record = repo::Record::decode(&original).unwrap();
    record.fees = 777u64.into();
    db.db.put(&key, record.encode()).unwrap();
    let after = all(&db);
    assert!(matches!(db.commit_repair(changed), Err(Error::Conflict)));
    assert_eq!(all(&db), after);
    db.db.put(&key, original).unwrap();
    let other_directory = Temp::new();
    let other = database(&other_directory);
    let foreign = prepared(&other, target);
    assert!(matches!(db.commit_repair(foreign), Err(Error::Identity)));
    let db = Arc::new(db);
    let owner = policy::Owner::new(db.clone()).unwrap();
    drop(owner);
    let mut db = Arc::try_unwrap(db).unwrap_or_else(|_| panic!("unreleased owner"));
    let plan = prepared(&db, target);
    let before = all(&db);
    assert!(matches!(db.commit_repair(plan), Err(Error::PolicyClosed)));
    assert_eq!(all(&db), before);
    drop(db);
    let mut reopened = Database::open(&directory.0, identity()).unwrap();
    let fresh = prepared(&reopened, target);
    reopened.commit_repair(fresh).unwrap();
}

#[test]
fn repair_acknowledgment_failure_invalidates_plans_and_requires_reopen_without_block_event() {
    for failure in [1, 2] {
        let directory = Temp::new();
        let mut db = database(&directory);
        // Historical record damage leaves the selected key roots readable, so
        // ordinary reopen remains available; this is not maintenance-open.
        let target = blocks()[1].hash().unwrap();
        let record_key = repo::key(repo::RECORDS, target.0);
        let correct = db.db.get(&record_key).unwrap().unwrap();
        let mut damaged = repo::Record::decode(&correct).unwrap();
        damaged.roots.names = Some(Hash256([31; 32]));
        db.db.put(&record_key, damaged.encode()).unwrap();
        let plan = prepared(&db, target);
        let stale = prepared(&db, target);
        let generation = db.view().unwrap().resilience().generation;
        let status = db.view().unwrap().status();
        let reader = db.events();
        let cursor = reader.cursor();
        let records = reader.info().records;
        db.event_write_failure.store(failure, Ordering::Relaxed);
        assert!(matches!(db.commit_repair(plan), Err(Error::Backend(_))));
        assert_eq!(db.view().unwrap().resilience().generation, generation + 1);
        assert!(db.policy_recovery_required());
        assert_eq!(reader.info().status, status);
        assert_eq!(reader.info().records, records);
        assert_eq!(reader.info().failure, Some(events::Failure::UncertainWrite));
        assert!(reader.after(&cursor, 1).is_err());
        assert_eq!(db.view().unwrap().status(), status);
        assert!(matches!(
            db.commit_repair(stale),
            Err(Error::RecoveryRequired)
        ));
        let actual = db.db.get(&record_key).unwrap().unwrap();
        assert_eq!(
            actual,
            if failure == 1 {
                damaged.encode()
            } else {
                correct.clone()
            }
        );
        drop(db);
        let mut db = Database::open(&directory.0, identity()).unwrap();
        assert!(!db.policy_recovery_required());
        assert_eq!(db.view().unwrap().status(), status);
        assert_eq!(db.events().info().records, 0);
        let plan = prepared(&db, target);
        db.commit_repair(plan).unwrap();
        assert_eq!(db.db.get(&record_key).unwrap().unwrap(), correct);
        assert_eq!(db.events().info().records, 0);
        assert_eq!(db.view().unwrap().status(), status);
        nodes(&db, target);
    }
}
