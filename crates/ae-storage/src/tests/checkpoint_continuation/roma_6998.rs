use super::continuation::{
    Pairs, account, advance_accounts, entries, pairs, verify_boundary, verify_history, verify_row,
    verify_stored_row,
};
use super::*;
use ae_tx::TransactionKind;
use std::collections::BTreeSet;

const PRUNING_KEYS: [u64; 1] = [6895];
const NAMING_CLOSING_KEYS: [u64; 1] = [6899];

fn expanded_rows(expected: &J) -> Vec<J> {
    let snapshots = expected["tree_snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 3);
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
    let old_tree = entries(before.oracles.tree());
    let new_tree = entries(after.oracles.tree());
    let old_cache = entries(before.oracles.cache());
    let new_cache = entries(after.oracles.cache());
    assert_eq!((old_tree.len(), new_tree.len()), (2, 1));
    assert_eq!((old_cache.len(), new_cache.len()), (2, 1));
    assert!(new_cache.iter().all(|entry| old_cache.contains(entry)));
    assert!(new_tree.iter().all(|entry| old_tree.contains(entry)));
    let removed: Vec<_> = old_tree
        .iter()
        .filter(|entry| !new_tree.contains(entry))
        .collect();
    assert_eq!(removed.len(), 1);
    let (key, value) = removed[0];
    assert_eq!(
        hex::encode(key),
        "36c0f449ae9c5f7f2681e6077998cd98d7f3cf6519b4891e6258f3a9c891da31"
    );
    let key = key.as_slice().try_into().unwrap();
    let oracle = before.oracles.oracle(key).unwrap().unwrap();
    assert_eq!(oracle.serialize().unwrap(), *value);
    assert_eq!(oracle.expires_by, (height - 1).into());
    assert!(after.oracles.oracle(key).unwrap().is_none());
}

#[test]
fn checked_mainnet_6614_anchor_preserves_fees_through_key_6998() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_6998.json"),
        "a105c46367922c95cb0963b18c92a8fe98b244f1a27ee49962a59e6a5efde206",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "35927aae0e874a9512e76fdc702a2e571374d1d3862065f8d744419859aabaca"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(
        anchor["hash"],
        "ac46c7b403ed0b70bbf0e89f103cc4c785f1fcc7859ce4ef956f337ecc587d9f"
    );
    let rows = expanded_rows(&expected);
    assert_eq!(rows.len(), 1110);
    assert_eq!(anchor["fees"], "300000");
    assert_eq!(rows[0]["height"], 6614);
    assert_eq!(rows[0]["kind"], "micro");
    assert_eq!(rows[0]["fees"], "180000");
    assert_eq!(rows[0]["transaction_modules"].as_array().unwrap().len(), 6);
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // The 344 metadata inputs are a subset of the prior 977-row proof plus
    // genesis. Account for that complete proof without parsing older fixtures.
    assert!(978 + rows.len() <= 5500);
    assert_eq!(expected["counts"]["continuation_transactions"], 1883);
    let raw = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_6614_anchor.json"),
        "177ac6df0c8a1cd4912c9fc0875dd6e18e01c47970bc8f08d2a494bc7719aa6d",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["raw"]["trees"]["accounts"])
        .into_iter()
        .collect();
    let checked = seed::Checked::fixture_6614();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, 6358);
        verify_boundary(&db, 6614);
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
            verify_history(&db, 6358);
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
                verify_history(&db, 6358);
                verify_boundary(&db, 6614);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (726, 1883, 2899, 5)
        );
        assert_eq!(
            kinds,
            BTreeMap::from([("aec_spend_tx", 1882), ("aens_preclaim_tx", 1),])
        );
        assert_eq!(
            (
                named_microblocks,
                mixed_microblocks,
                same_block_claim_updates,
                max_transactions
            ),
            (1, 0, 0, 135)
        );
        assert!(2198 + transaction_hashes.len() <= 10_000);
        let deltas: Vec<_> = rows
            .iter()
            .flat_map(|row| row["accounts"].as_array().unwrap())
            .collect();
        assert_eq!(
            deltas
                .iter()
                .filter(|delta| delta["before"].is_null())
                .count(),
            925
        );
        assert!(deltas.iter().all(|delta| !delta["after_state"].is_null()));
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 6998);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 1111);
        verify_stored_row(&view, anchor);
        for row in &rows {
            verify_stored_row(&view, row);
            verify_pruning(&view, row);
        }
        assert_eq!(
            previous["hash"],
            "9617bf689c3f10220d1fb2b45e964df56bebd0c9c572792f56f988aa9336b23f"
        );
        assert_eq!(
            previous["state"],
            "29185d150bfaad561b6e04c8c8f51129e1ecda4e3cd085873e68c1540e17e7db"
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
            .zip([1912, 0, 1, 4, 10, 1, 19, 1])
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
        verify_boundary(&db, 6614);
        verify_history(&db, 6358);
    });
}
