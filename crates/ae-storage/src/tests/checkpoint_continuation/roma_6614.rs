use super::continuation::{
    Pairs, account, advance_accounts, entries, pairs, verify_boundary, verify_history, verify_row,
    verify_stored_row,
};
use super::*;
use ae_tx::TransactionKind;
use std::collections::BTreeSet;

const PRUNING_KEYS: [u64; 10] = [6387, 6392, 6400, 6407, 6417, 6431, 6432, 6434, 6436, 6437];
const NAMING_CLOSING_KEYS: [u64; 8] = [6117, 6118, 6131, 6132, 6134, 6136, 6137, 6138];

fn expanded_rows(expected: &J) -> Vec<J> {
    let snapshots = expected["tree_snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 21);
    assert_eq!(expected["counts"]["tree_snapshots"], snapshots.len());
    let mut used = BTreeSet::new();
    let rows = expected["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let mut row = row.as_object().unwrap().clone();
            let index = row.remove("tree_snapshot").unwrap().as_u64().unwrap() as usize;
            used.insert(index);
            let snapshot = snapshots[index].as_object().unwrap();
            assert_eq!(snapshot.len(), 5);
            for key in ["naming", "contracts", "calls", "channels", "oracles"] {
                assert!(row.insert(key.into(), snapshot[key].clone()).is_none());
            }
            J::Object(row)
        })
        .collect();
    assert_eq!(used, (0..snapshots.len()).collect());
    rows
}

fn verify_pruning(view: &repo::View<Snapshot<'_>>, row: &J) {
    let height = row["height"].as_u64().unwrap();
    if row["kind"] != "key" || !PRUNING_KEYS.contains(&height) {
        return;
    }
    let Block::Key(key) = block(row) else {
        unreachable!();
    };
    let before = view
        .trees(Hash256(key.common.previous_hash), Default::default())
        .unwrap();
    let after = view.trees(hash(&row["hash"]), Default::default()).unwrap();
    if height == 6400 {
        assert_eq!(
            entries(before.oracles.tree()),
            entries(after.oracles.tree())
        );
        assert_eq!(entries(before.oracles.tree()).len(), 2);
        let old_cache = entries(before.oracles.cache());
        let new_cache = entries(after.oracles.cache());
        assert_eq!((old_cache.len(), new_cache.len()), (3, 2));
        assert!(new_cache.iter().all(|entry| old_cache.contains(entry)));
        return;
    }
    let (before_leaves, after_leaves, before_cache) = match height {
        6387 => (14, 14, 27),
        6392 => (14, 14, 26),
        6407 => (14, 13, 25),
        6417 => (13, 13, 24),
        6431 => (13, 12, 23),
        6432 => (12, 11, 22),
        6434 => (11, 10, 21),
        6436 => (10, 9, 20),
        6437 => (9, 9, 19),
        _ => unreachable!(),
    };
    let old_tree = entries(before.names.tree());
    let new_tree = entries(after.names.tree());
    let old_cache = entries(before.names.cache());
    let new_cache = entries(after.names.cache());
    assert_eq!(
        (old_tree.len(), new_tree.len()),
        (before_leaves, after_leaves)
    );
    assert_eq!(
        (old_cache.len(), new_cache.len()),
        (before_cache, before_cache - 1)
    );
    assert!(new_cache.iter().all(|entry| old_cache.contains(entry)));
    if before_leaves == after_leaves {
        assert_eq!(
            old_tree, new_tree,
            "stale expiry preserves current naming objects"
        );
    } else {
        assert!(new_tree.iter().all(|entry| old_tree.contains(entry)));
        let removed: Vec<_> = old_tree
            .iter()
            .filter(|entry| !new_tree.contains(entry))
            .collect();
        assert_eq!(removed.len(), 1);
        let (key, value) = removed[0];
        let key = key.as_slice().try_into().unwrap();
        let commitment = before.names.commitment(key).unwrap().unwrap();
        assert_eq!(commitment.serialize().unwrap(), *value);
        assert_eq!(commitment.expires_by, (height - 1).into());
        assert_eq!(commitment.created, (height - 301).into());
        assert!(after.names.commitment(key).unwrap().is_none());
    }
}

#[test]
fn checked_mainnet_6114_anchor_executes_spends_and_names_through_key_6614() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_6614.json"),
        "bc1570bb7962be8706cbdcdbc8d393af6ca8f058f5300e131f25f873d6bbce08",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "5c14b0873a361ef396d19c7955eea31b63b1fff73ba796d0343a1dbfff911842"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(
        anchor["hash"],
        "d7e6dc699dde33ea341add3917510f734d6a7d1efc611c767b0f5558c8d78c45"
    );
    let rows = expanded_rows(&expected);
    assert_eq!(rows.len(), 976);
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // The 1013 metadata inputs are a subset of the prior 1160-row proof plus
    // genesis. Account for that complete proof without parsing older fixtures.
    assert!(1161 + rows.len() <= 5500);
    assert_eq!(expected["counts"]["continuation_transactions"], 2198);
    let raw = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_6114_anchor.json"),
        "8d41f8e0fef1458eacee33d9cfcbb8706c321995e3bce868e64b276f9e67a879",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["raw"]["trees"]["accounts"])
        .into_iter()
        .collect();
    let checked = seed::Checked::fixture_6114();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, 5858);
        verify_boundary(&db, 6114);
        let mut previous = anchor;
        let mut transaction_hashes = BTreeSet::new();
        let mut microblocks = 0;
        let mut changes = 0;
        let mut reopens = 0;
        let mut kinds = BTreeMap::new();
        let mut named_microblocks = 0;
        let mut mixed_microblocks = 0;
        let mut same_block_claim_updates = 0;
        let mut max_transactions = 0;
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["phase"], "continuation");
            let candidate = block(row);
            let next = candidate.hash().unwrap();
            assert_eq!(
                Hash256(candidate.header().common().previous_hash),
                hash(&previous["hash"])
            );
            {
                let view = db.view().unwrap();
                let before = view.status();
                assert_eq!(before.revision, index as u64 + 1);
                assert!(view.block(next).unwrap().is_none());
                let trees = view.trees(before.tip.unwrap(), Default::default()).unwrap();
                for change in row["accounts"].as_array().unwrap() {
                    account(&trees.accounts, &change["key"], &change["before"]);
                }
                let update = ledger::prepare(
                    &view,
                    &candidate,
                    config,
                    &execution::rules(),
                    ledger::Limits {
                        history: 512,
                        ancestry: 1024,
                        siblings: 16,
                        commit_bytes: 16 * 1024 * 1024,
                        ..Default::default()
                    },
                )
                .unwrap_or_else(|error| {
                    panic!("height {} {}: {error:?}", row["height"], row["kind"])
                });
                let committed = db.commit(update).unwrap();
                assert_eq!(committed.change().revision, before.revision + 1);
                assert_eq!(committed.change().old_tip, before.tip);
                assert_eq!(committed.change().new_tip, next);
                assert_eq!(committed.change().attached, vec![next]);
                assert!(committed.change().detached.is_empty());
                assert_eq!(view.status(), before);
                assert!(view.block(next).unwrap().is_none());
                assert_eq!(Roots::of(&trees), roots(previous));
                assert_eq!(
                    view.require_block(before.tip.unwrap())
                        .unwrap()
                        .encode()
                        .unwrap(),
                    bytes(&previous["block"])
                );
            }
            changes += advance_accounts(&mut accounts, row);
            assert!(row["contract_receipts"].as_array().unwrap().is_empty());
            let modules = row["transaction_modules"].as_array().unwrap();
            let contains_name = modules.iter().any(|module| module != "aec_spend_tx");
            if let Block::Micro(micro) = &candidate {
                assert_eq!(modules.len(), micro.transactions.len());
                microblocks += 1;
                max_transactions = max_transactions.max(micro.transactions.len());
                named_microblocks += usize::from(contains_name);
                mixed_microblocks += usize::from(
                    contains_name && modules.iter().any(|module| module == "aec_spend_tx"),
                );
                same_block_claim_updates += modules
                    .windows(2)
                    .filter(|pair| pair[0] == "aens_claim_tx" && pair[1] == "aens_update_tx")
                    .count();
                for (tx, module) in micro.transactions.iter().zip(modules) {
                    assert!(transaction_hashes.insert(tx.hash()));
                    assert!(tx.transaction().view().layers().is_empty());
                    let expected_module = match tx.transaction().view().kind() {
                        TransactionKind::Spend => "aec_spend_tx",
                        TransactionKind::NamePreclaim => "aens_preclaim_tx",
                        TransactionKind::NameClaim => "aens_claim_tx",
                        TransactionKind::NameUpdate => "aens_update_tx",
                        kind => panic!("unexpected historical transaction: {kind:?}"),
                    };
                    assert_eq!(module, expected_module);
                    *kinds.entry(expected_module).or_insert(0usize) += 1;
                }
            } else {
                assert!(modules.is_empty());
            }
            verify_row(&db, row);
            verify_pruning(&db.view().unwrap(), row);
            verify_history(&db, 5858);
            assert_eq!(db.view().unwrap().status().revision, index as u64 + 2);
            if index == 0
                || index + 1 == rows.len()
                || contains_name
                || (row["kind"] == "key"
                    && (PRUNING_KEYS.contains(&row["height"].as_u64().unwrap())
                        || NAMING_CLOSING_KEYS.contains(&row["height"].as_u64().unwrap())))
            {
                let status = db.view().unwrap().status();
                drop(db);
                db = Database::open(&directory.0, checked.identity().clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events.reader().info().records, 0);
                verify_row(&db, row);
                verify_pruning(&db.view().unwrap(), row);
                verify_history(&db, 5858);
                verify_boundary(&db, 6114);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (476, 2198, 1598, 30)
        );
        assert_eq!(
            kinds,
            BTreeMap::from([
                ("aec_spend_tx", 2188),
                ("aens_preclaim_tx", 6),
                ("aens_claim_tx", 2),
                ("aens_update_tx", 2),
            ])
        );
        assert_eq!(
            (
                named_microblocks,
                mixed_microblocks,
                same_block_claim_updates,
                max_transactions
            ),
            (10, 1, 0, 349)
        );
        assert!(2517 + transaction_hashes.len() <= 10_000);
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 6614);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 977);
        verify_stored_row(&view, anchor);
        for row in &rows {
            verify_stored_row(&view, row);
            verify_pruning(&view, row);
        }
        assert_eq!(
            previous["hash"],
            "ac46c7b403ed0b70bbf0e89f103cc4c785f1fcc7859ce4ef956f337ecc587d9f"
        );
        assert_eq!(
            previous["state"],
            "b0fd9b842b39cf655ee6a4a441eed93f02ee78a2bbe270b01ce04c22ccc353d9"
        );
        let trees = view
            .trees(view.status().tip.unwrap(), Default::default())
            .unwrap();
        assert_eq!(
            accounts.into_iter().collect::<Pairs>(),
            pairs(&expected["final_trees"]["accounts"])
        );
        for ((name, tree), count) in TREE_NAMES
            .into_iter()
            .zip([
                trees.accounts.tree(),
                trees.calls.tree(),
                trees.channels.tree(),
                trees.contracts.tree(),
                trees.names.tree(),
                trees.oracles.tree(),
                trees.names.cache(),
                trees.oracles.cache(),
            ])
            .zip([987, 0, 1, 4, 9, 2, 18, 2])
        {
            let actual = entries(tree);
            assert_eq!(actual.len(), count, "{name}");
            assert_eq!(expected["counts"]["final_tree_leaves"][name], count);
            assert_eq!(
                actual,
                pairs(&expected["final_trees"][name]),
                "reopened final {name}"
            );
        }
        verify_boundary(&db, 6114);
        verify_history(&db, 5858);
    });
}
