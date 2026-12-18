use super::*;
use ae_chain::block::Block;
use ae_consensus::target::Target;
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_types::Unsigned;
use serde_json::Value as J;
use std::collections::BTreeMap;

mod aevm;
mod continuation;
mod continuous;
mod execution;
mod expiry_5214;
mod oracle;
mod roma_4714;
mod roma_5714;
mod roma_6114;
mod roma_6614;
mod roma_6998;
mod roma_7013;
mod seed;

const ANCHOR_HEIGHT: u64 = 4051;
const FIRST_KEY: u64 = ANCHOR_HEIGHT - 256;
const ANCHOR_HASH: &str = "2c95543b1465c2540dc45410e44da8a1b796f8d5c5358d739563f9bad5fa7032";
const TREE_NAMES: [&str; 8] = [
    "accounts",
    "calls",
    "channels",
    "contracts",
    "names",
    "oracles",
    "name_expiry",
    "oracle_expiry",
];

fn bytes(value: &J) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn hash(value: &J) -> Hash256 {
    Hash256(bytes(value).try_into().unwrap())
}
fn number(value: &J) -> Unsigned {
    Unsigned::from_decimal(value.as_str().unwrap()).unwrap()
}
// Read the pinned replay data on demand to keep it out of the test executable.
fn checked_json(relative_path: &str, digest: &str) -> J {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(relative_path);
    let raw = std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(&raw).0),
        digest,
        "{}",
        path.display()
    );
    serde_json::from_slice(&raw).unwrap()
}
fn roots(row: &J) -> Roots {
    let values: [Option<Hash256>; 8] = row["roots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| (!value.as_str().unwrap().is_empty()).then(|| hash(value)))
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    Roots {
        state: ae_state::StateRoots {
            accounts: values[0],
            calls: values[1],
            channels: values[2],
            contracts: values[3],
            names: values[4],
            oracles: values[5],
        },
        names: values[6],
        oracles: values[7],
    }
}
fn block(row: &J) -> Block {
    let encoded = bytes(&row["block"]);
    let block = Block::decode(&encoded, Default::default()).unwrap();
    assert_eq!(block.encode().unwrap(), encoded);
    assert_eq!(block.hash().unwrap(), hash(&row["hash"]));
    assert_eq!(
        block.header().common().height,
        row["height"].as_u64().unwrap()
    );
    assert_eq!(roots(row).state.hash(), hash(&row["state"]));
    assert_eq!(
        roots(row).state.hash().0,
        block.header().common().state_hash
    );
    assert_eq!(
        row["kind"],
        if matches!(block, Block::Key(_)) {
            "key"
        } else {
            "micro"
        }
    );
    NetworkProfile::mainnet()
        .validate_version(
            block.header().common().height,
            block.header().common().version,
        )
        .unwrap();
    block
}

#[test]
fn checked_mainnet_anchor_reopens_with_explicit_history_boundary() {
    // Checking the fixture and constructing the sealed writes happens before
    // opening or mutating any database. This helper is private to unit tests.
    let checked = seed::Checked::fixture();
    let directory = Temp::new();
    assert!(!directory.0.exists());
    checked.write_new(&directory.0);
    // Reopening through the normal API initializes every event/GC owner from
    // persisted metadata; no private in-memory owner is used for continuation.
    let db = Database::open(&directory.0, checked.identity().clone()).unwrap();
    checked.verify(&db);
    let view = db.view().unwrap();
    let prior = view.canonical_key(4050).unwrap().unwrap();
    assert!(matches!(
        view.trees(prior, Default::default()),
        Err(Error::Pruned {
            height: 4050,
            floor: 4051
        })
    ));
    assert!(matches!(
        db.rollback(repo::rollback::Target::Height(4050), Default::default()),
        Err(repo::rollback::Failure::Repository(Error::Pruned {
            height: 4050,
            floor: 4051
        }))
    ));
    assert_eq!(view.canonical_key(FIRST_KEY - 1).unwrap(), None);
    assert_eq!(view.canonical_key(1).unwrap(), None);
    let Block::Key(anchor) = view.require_block(checked.anchor()).unwrap() else {
        panic!()
    };
    let history = repo::vm_history(&view, &anchor, 512).unwrap();
    assert_eq!(history.selected.len(), 256);
    assert_eq!(history.headers.len(), 257);
    assert_eq!(history.selected.keys().next(), Some(&FIRST_KEY));
    assert_eq!(history.selected.keys().next_back(), Some(&4050));
    for (height, selected) in &history.selected {
        assert_eq!(view.canonical_key(*height).unwrap().unwrap().0, *selected);
    }
    for height in FIRST_KEY..=ANCHOR_HEIGHT {
        let hash = view.canonical_key(height).unwrap().unwrap();
        let block = view.require_block(hash).unwrap();
        let link = history.headers.get(&hash.0).unwrap();
        assert_eq!(link.height, height);
        assert_eq!(link.previous_key, block.header().common().previous_key_hash);
    }
    // There is precisely one test-owned seed event. It does not claim to
    // reproduce the original database revision or pre-checkpoint event journal.
    assert_eq!(view.status().revision, 1);
    assert_eq!(view.finalized_height().unwrap(), None);
    assert_eq!(view.resilience(), Default::default());
    assert_eq!(db.events.reader().info().status, view.status());
    assert_eq!(db.events.reader().cursor().revision(), 1);
    assert_eq!(db.events.reader().info().records, 0);
    assert_eq!(
        view.event(1).unwrap(),
        Some(repo::Change {
            revision: 1,
            inserted: Some(checked.anchor()),
            removed: vec![],
            discarded: vec![],
            old_tip: None,
            new_tip: checked.anchor(),
            ancestor: None,
            detached: vec![],
            attached: vec![checked.anchor()],
            requeue: vec![],
            confirm: vec![],
        })
    );
    assert!(view.event(0).unwrap().is_none());
    assert!(view.event(2).unwrap().is_none());
    assert_eq!(db.view().unwrap().status(), view.status());
    // Use a real earlier original block, absent from the declared context.
    // Even with both VM engines installed, ordinary admission refuses the
    // unsupported history before it can pretend that an old state exists.
    execution::configured(|config| {
        assert!(config.aevm.is_some() && config.fate.is_some());
        assert!(matches!(
            ledger::prepare(
                &view,
                checked.unsupported(),
                config,
                &execution::rules(),
                Default::default()
            ),
            Err(ledger::InsertError::Repository(Error::Pruned {
                height: 1,
                floor: 4051
            }))
        ));
    });
}
