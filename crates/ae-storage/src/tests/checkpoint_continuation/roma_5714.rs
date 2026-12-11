use super::continuation::{
    Pairs, account, advance_accounts, entries, pairs, verify_boundary, verify_history, verify_row,
    verify_stored_row,
};
use super::*;
use ae_tx::TransactionKind;
use std::collections::BTreeSet;

const PRUNING_KEYS: [u64; 4] = [5400, 5640, 5642, 5663];

fn expanded_rows(expected: &J) -> Vec<J> {
    let snapshots = expected["tree_snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 5);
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
    let (before_leaves, after_leaves, before_cache) = match height {
        5400 => (5, 5, 10),
        5640 => (5, 5, 9),
        5642 => (5, 4, 8),
        5663 => (4, 3, 7),
        _ => unreachable!(),
    };
    let old_tree = entries(before.oracles.tree());
    let new_tree = entries(after.oracles.tree());
    let old_cache = entries(before.oracles.cache());
    let new_cache = entries(after.oracles.cache());
    assert_eq!(old_tree.len(), before_leaves);
    assert_eq!(new_tree.len(), after_leaves);
    assert_eq!(old_cache.len(), before_cache);
    assert_eq!(new_cache.len(), before_cache - 1);
    assert!(new_cache.iter().all(|entry| old_cache.contains(entry)));
    if before_leaves == after_leaves {
        assert_eq!(old_tree, new_tree, "stale cache expiry preserves the query");
    } else {
        assert!(new_tree.iter().all(|entry| old_tree.contains(entry)));
        let removed: Vec<_> = old_tree
            .iter()
            .filter(|entry| !new_tree.contains(entry))
            .collect();
        assert_eq!(removed.len(), 1);
        let (key, value) = removed[0];
        assert_eq!(key.len(), 64);
        let oracle = key[..32].try_into().unwrap();
        let id = key[32..].try_into().unwrap();
        let query = before.oracles.query(oracle, id).unwrap().unwrap();
        assert_eq!(query.serialize().unwrap(), *value);
        assert!(!query.is_open());
        assert_eq!(query.expires_by, (height - 1).into());
        assert!(after.oracles.query(oracle, id).unwrap().is_none());
    }
}

#[test]
fn checked_mainnet_5214_anchor_continues_through_key_5714() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_5714.json"),
        "b5cbe2128d18d14adb45d8f094eb7052f0d75abd73f3c71d81f6a41e3c72b2cd",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "ce0f44ddb5a5610cb5580ca24fce835763c8670a01840c10d9e42f3fe399a6fd"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(
        anchor["hash"],
        "5061188afc01c5d801efd07f8c20f66bc2a87bca2f96b0cc565b1bf6555d8185"
    );
    let rows = expanded_rows(&expected);
    assert_eq!(rows.len(), 527);
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // The 265 metadata inputs are a subset of the prior 509-row proof plus
    // genesis. Account for that complete proof without parsing older fixtures.
    assert!(510 + rows.len() <= 5500);
    assert_eq!(expected["counts"]["continuation_transactions"], 27);
    let raw = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_5214_anchor.json"),
        "6e4bc579d444ff7d5ed01182bcdddc8649548e38a6f99791a6ad2f448e2a60d2",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["raw"]["trees"]["accounts"])
        .into_iter()
        .collect();
    let checked = seed::Checked::fixture_5214();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, 4958);
        verify_boundary(&db, 5214);
        let mut previous = anchor;
        let mut transaction_hashes = BTreeSet::new();
        let mut microblocks = 0;
        let mut changes = 0;
        let mut reopens = 0;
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
            assert_eq!(
                modules.len(),
                usize::from(matches!(candidate, Block::Micro(_)))
            );
            assert!(modules.iter().all(|module| module == "aec_spend_tx"));
            if let Block::Micro(micro) = &candidate {
                microblocks += 1;
                for tx in &micro.transactions {
                    assert!(transaction_hashes.insert(tx.hash()));
                    assert!(tx.transaction().view().layers().is_empty());
                    assert_eq!(tx.transaction().view().kind(), TransactionKind::Spend);
                }
            }
            verify_row(&db, row);
            verify_pruning(&db.view().unwrap(), row);
            verify_history(&db, 4958);
            assert_eq!(db.view().unwrap().status().revision, index as u64 + 2);
            if index == 0
                || index + 1 == rows.len()
                || (row["kind"] == "key" && PRUNING_KEYS.contains(&row["height"].as_u64().unwrap()))
            {
                let status = db.view().unwrap().status();
                drop(db);
                db = Database::open(&directory.0, checked.identity().clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events.reader().info().records, 0);
                verify_row(&db, row);
                verify_pruning(&db.view().unwrap(), row);
                verify_history(&db, 4958);
                verify_boundary(&db, 5214);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (27, 27, 555, 6)
        );
        assert!(8 + transaction_hashes.len() <= 10_000);
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 5714);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 528);
        verify_stored_row(&view, anchor);
        for row in &rows {
            verify_stored_row(&view, row);
            verify_pruning(&view, row);
        }
        assert_eq!(
            previous["hash"],
            "c40babbf43abe2a9a08a612d35d38cd3ea594b55bd37fb52b957bc2f6ad78957"
        );
        assert_eq!(
            previous["state"],
            "97f838d512eb57c8533c19a21e8076f66b726bbef3cee0ceb5b61943d2ec1712"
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
            .zip([962, 0, 1, 4, 5, 3, 10, 6])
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
        verify_boundary(&db, 5214);
        verify_history(&db, 4958);
    });
}
