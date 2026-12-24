use super::*;
use std::process::{Command, exit};

const PHASE: &str = "AE_STORAGE_ROMA_INTERRUPTED_WRITER";
const TEST: &str = "tests::checkpoint_continuation::continuous::spend_windows::interrupted::committed_payments_and_rollbacks_survive_process_exit";
const KEY: usize = 13;
const LAST: usize = 149;

fn apply(db: &Database, rows: &[J]) {
    execution::configured(|config| {
        for row in rows {
            anchored::insert(db, config, row, &block(row));
        }
    });
}

fn recovered(db: &Database, rows: &[J], last: usize, revision: u64) {
    let view = db.view().unwrap();
    assert_eq!(view.status().revision, revision);
    assert_eq!(view.status().tip, Some(hash(&rows[last]["hash"])));
    view.verify_tip().unwrap();
    let mut transfers = 0;
    for (i, row) in rows.iter().enumerate().skip(1) {
        let id = hash(&row["hash"]);
        let expected = block(row);
        if i <= last {
            let state = check_stored(&view, row, &expected);
            assert_eq!(Roots::of(&state).state.hash(), hash(&row["state"]));
            for delta in row["accounts"].as_array().unwrap() {
                continuation::account(&state.accounts, &delta["key"], &delta["after_state"]);
            }
        } else {
            assert!(view.record(id).unwrap().is_none());
            assert!(view.block(id).unwrap().is_none());
            assert!(view.header(id).unwrap().is_none());
        }
        if let Block::Micro(m) = expected {
            for tx in m.transactions.iter() {
                let owner = (i <= last).then_some(id);
                assert_eq!(view.location(tx.hash()).unwrap(), owner);
                assert_eq!(view.client_location(tx.hash()).unwrap(), owner);
                if owner.is_none() {
                    assert!(view.transaction(tx.hash()).unwrap().is_none());
                } else {
                    transfers += 1;
                }
            }
        }
    }
    assert_eq!(
        transfers,
        match last {
            KEY => 4,
            LAST => 141,
            286 => 280,
            _ => unreachable!(),
        }
    );
    assert_eq!(
        view.canonical_key(9760).unwrap(),
        (last == 286).then(|| hash(&rows[286]["hash"]))
    );
}

// Run in the same test executable, with the database owned only by the child.
// exit skips the Database destructor and the normal RocksDB close path.
fn writer(phase: &str, identity: Identity, rows: &[J]) -> ! {
    let path = std::env::current_dir().unwrap();
    assert!(
        path.file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("ae-store-unit-")
    );
    assert!(path.join("CURRENT").is_file());
    let db = Database::open(path, identity).unwrap();
    match phase {
        "insert" => {
            apply(&db, &rows[1..=LAST]);
            // Stop with a prepared successor that has never been committed.
            execution::configured(|config| {
                let view = db.view().unwrap();
                let candidate = block(&rows[LAST + 1]);
                let mut rules = execution::rules();
                rules.admission.now_ms = ae_consensus::headers::timestamp(&candidate.header());
                let update = ledger::prepare(&view, &candidate, config, &rules, limits()).unwrap();
                assert_eq!(update.change().new_tip, hash(&rows[LAST + 1]["hash"]));
                exit(81);
            })
        }
        "rollback" => {
            recovered(&db, rows, LAST, 150);
            let rollback = db
                .rollback(Target::Key(hash(&rows[KEY]["hash"])), Default::default())
                .unwrap();
            assert_eq!(rollback.change().detached.len(), LAST - KEY);
            assert_eq!(rollback.change().revision, 151);
            exit(82);
        }
        _ => panic!("unknown writer phase"),
    }
}

#[test]
fn committed_payments_and_rollbacks_survive_process_exit() {
    let (checked, anchor) = seed::Checked::fixture_9750();
    let mut loaded = checked_json(
        "tests/fixtures/mainnet_checkpoint_9760.json",
        "4e04c949d9cffcaac296fbd6e12cd36ec7cd9fda69b45e599d4bd5e0f6129ef3",
    );
    let mut rows = vec![anchor];
    rows.append(loaded["rows"].as_array_mut().unwrap());
    assert_eq!(rows.len(), 287);
    let identity = checked.identity().clone();
    if let Ok(phase) = std::env::var(PHASE) {
        writer(&phase, identity, &rows);
    }
    let directory = Temp::new();
    checked.write_new(&directory.0);
    for (phase, expected) in [("insert", 81), ("rollback", 82)] {
        let result = Command::new(std::env::current_exe().unwrap())
            .current_dir(&directory.0)
            .env(PHASE, phase)
            .args([TEST, "--exact", "--test-threads=1", "--nocapture"])
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(expected),
            "{phase}: {} {}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
    }
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    recovered(&db, &rows, KEY, 151);
    apply(&db, &rows[KEY + 1..]);
    drop(db);
    let db = Database::open(&directory.0, identity).unwrap();
    recovered(&db, &rows, 286, 424);
}
