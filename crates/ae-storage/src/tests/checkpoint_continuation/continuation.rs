use super::*;
use ae_state::accounts::Accounts;
use ae_types::AccountPublicKey;
use std::collections::BTreeSet;

pub(super) type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

pub(super) fn pairs(raw: &J) -> Pairs {
    let mut pairs: Pairs = raw
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (bytes(&row["key"]), bytes(&row["value"])))
        .collect();
    // Original raw collections preserve native traversal order. Compare exact
    // unique pairs without rewriting the independent output ordering.
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    assert!(pairs.windows(2).all(|pair| pair[0].0 < pair[1].0));
    pairs
}

pub(super) fn entries<S: NodeReader>(tree: &Trie<S>) -> Pairs {
    let mut pairs: Pairs = tree
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Value::Bytes(value) = value else {
                panic!("serialized state leaf")
            };
            (key, value)
        })
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    pairs
}

pub(super) fn account<S: NodeReader>(accounts: &Accounts<S>, key: &J, expected: &J) {
    let key = AccountPublicKey(bytes(key).try_into().unwrap());
    let actual = accounts.lookup(key).unwrap();
    if expected.is_null() {
        assert!(actual.is_none());
    } else {
        let actual = actual.unwrap();
        assert_eq!(actual.serialize().unwrap(), bytes(&expected["bytes"]));
        assert_eq!(actual.balance(), &number(&expected["balance"]));
        assert_eq!(actual.nonce(), &number(&expected["nonce"]));
    }
}

pub(super) fn advance_accounts(expected: &mut BTreeMap<Vec<u8>, Vec<u8>>, row: &J) -> usize {
    let changes = row["accounts"].as_array().unwrap();
    let mut previous: Option<Vec<u8>> = None;
    for change in changes {
        let key = bytes(&change["key"]);
        assert!(previous.as_ref().is_none_or(|old| old < &key));
        let before = &change["before"];
        let after = &change["after_state"];
        assert_ne!(before, after);
        assert_eq!(
            expected.get(&key).cloned(),
            (!before.is_null()).then(|| bytes(&before["bytes"]))
        );
        if after.is_null() {
            assert!(expected.remove(&key).is_some());
        } else {
            expected.insert(key.clone(), bytes(&after["bytes"]));
        }
        previous = Some(key);
    }
    changes.len()
}

pub(super) fn verify_stored_row(view: &repo::View<Snapshot<'_>>, row: &J) -> Hash256 {
    let expected = block(row);
    let hash = expected.hash().unwrap();
    assert!(view.is_canonical(hash).unwrap());
    assert_eq!(
        view.require_block(hash).unwrap().encode().unwrap(),
        expected.encode().unwrap()
    );
    let record = view.require_record(hash).unwrap();
    assert_eq!(record.roots, roots(row));
    assert_eq!(record.roots.state.hash(), super::hash(&row["state"]));
    assert_eq!(record.difficulty, number(&row["cumulative_work"]));
    assert_eq!(record.fees, number(&row["fees"]));
    assert_eq!(record.fraud, row["fraud"].as_bool().unwrap());
    assert!(!record.fraud);
    assert_eq!(record.fork, super::hash(&row["single_branch_fork_id"]));
    assert_eq!(record.fork, view.identity().genesis);
    let trees = view.trees(hash, Default::default()).unwrap();
    assert_eq!(Roots::of(&trees), record.roots);
    for (name, tree, values) in [
        ("calls", trees.calls.tree(), &row["calls"]),
        ("channels", trees.channels.tree(), &row["channels"]),
        ("contracts", trees.contracts.tree(), &row["contracts"]),
        ("names", trees.names.tree(), &row["naming"]["tree"]),
        ("name_expiry", trees.names.cache(), &row["naming"]["cache"]),
        ("oracles", trees.oracles.tree(), &row["oracles"]["tree"]),
        (
            "oracle_expiry",
            trees.oracles.cache(),
            &row["oracles"]["cache"],
        ),
    ] {
        assert_eq!(
            entries(tree),
            pairs(values),
            "height {} {} {name}",
            row["height"],
            row["kind"]
        );
    }
    for change in row["accounts"].as_array().unwrap() {
        account(&trees.accounts, &change["key"], &change["after_state"]);
    }
    let generation = match &expected {
        Block::Key(_) => hash,
        Block::Micro(micro) => {
            for tx in &micro.transactions {
                let stored = view.transaction(tx.hash()).unwrap().unwrap();
                assert_eq!(stored.hash(), tx.hash());
                assert_eq!(stored.encode(), tx.encode());
                assert_eq!(view.location(tx.hash()).unwrap(), Some(hash));
            }
            Hash256(micro.header.common.previous_key_hash)
        }
    };
    assert_eq!(
        view.canonical_key(expected.header().common().height)
            .unwrap(),
        Some(generation)
    );
    generation
}

pub(super) fn verify_row(db: &Database, row: &J) {
    let view = db.view().unwrap();
    let generation = verify_stored_row(&view, row);
    assert_eq!(view.status().tip, Some(hash(&row["hash"])));
    assert_eq!(view.chain_ends(2).unwrap(), vec![generation]);
    view.verify_tip().unwrap();
}

pub(super) fn verify_history(db: &Database, first_key: u64) {
    let view = db.view().unwrap();
    let tip = view.status().tip.unwrap();
    let branch = match view.require_block(tip).unwrap() {
        Block::Key(key) => key,
        Block::Micro(micro) => {
            let Block::Key(key) = view
                .require_block(Hash256(micro.header.common.previous_key_hash))
                .unwrap()
            else {
                panic!("generation key")
            };
            key
        }
    };
    let height = branch.common.height;
    let floor = height.checked_sub(256).unwrap();
    assert!(floor >= first_key);
    let history = repo::vm_history(&view, &branch, 512).unwrap();
    assert_eq!(history.selected.len(), 256);
    assert_eq!(history.headers.len(), 257);
    assert_eq!(
        history.selected.keys().copied().collect::<Vec<_>>(),
        (floor..height).collect::<Vec<_>>()
    );
    for h in floor..=height {
        let hash = view.canonical_key(h).unwrap().unwrap();
        let header = view.require_header(hash).unwrap();
        assert_eq!(header.common().height, h);
        let link = &history.headers[&hash.0];
        assert_eq!(link.height, h);
        assert_eq!(link.previous_key, header.common().previous_key_hash);
        if h < height {
            assert_eq!(history.selected[&h], hash.0);
        }
    }
}

pub(super) fn verify_boundary(db: &Database, floor: u64) {
    let view = db.view().unwrap();
    let before = view.status();
    let previous = view.canonical_key(floor - 1).unwrap().unwrap();
    assert!(matches!(
        view.trees(previous, Default::default()),
        Err(Error::Pruned { height, floor: actual }) if height == floor - 1 && actual == floor
    ));
    assert!(matches!(
        db.rollback(repo::rollback::Target::Height(floor - 1), Default::default()),
        Err(repo::rollback::Failure::Repository(Error::Pruned { height, floor: actual }))
            if height == floor - 1 && actual == floor
    ));
    assert_eq!(view.canonical_key(floor - 257).unwrap(), None);
    assert_eq!(db.view().unwrap().status(), before);
    assert_eq!(view.finalized_height().unwrap(), None);
    assert_eq!(db.events.reader().info().status, before);
    assert_eq!(db.events.reader().cursor().revision(), before.revision);
}

#[test]
fn checked_mainnet_anchor_continues_every_original_block_through_key_4132() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_continuation.json"),
        "c6832a7f19bdf14f40428582bb3201ae50c3ec0e12a5547747c87416739b18c4",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "09d3d3c3c5704099e583f29065e6db5b62decbc09b04e303ce4c7fc58e80d04d"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(anchor["hash"], ANCHOR_HASH);
    let rows = expected["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 339);
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // These are parsed unique original blocks, not prefix state executions.
    assert!(4798 + rows.len() <= 5500);
    assert!(
        5799 + expected["counts"]["continuation_transactions"]
            .as_u64()
            .unwrap()
            <= 10_000
    );
    let raw = checked_json(
        include_str!("../../../../ae-state/tests/fixtures/mainnet_key4051_raw_trees.json"),
        "901137c1b366828166f8c1fd1f0ea7e90a153111bca18e1c8057c7b2b24f56aa",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["trees"]["accounts"]).into_iter().collect();
    let checked = seed::Checked::fixture();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, FIRST_KEY);
        verify_boundary(&db, ANCHOR_HEIGHT);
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
            if let Block::Micro(micro) = &candidate {
                microblocks += 1;
                for tx in &micro.transactions {
                    assert!(transaction_hashes.insert(tx.hash()));
                }
            }
            verify_row(&db, row);
            verify_history(&db, FIRST_KEY);
            assert_eq!(db.view().unwrap().status().revision, index as u64 + 2);
            // Reopen once after an actual microblock and at three later keys.
            let reopen = index == 0
                || matches!(&candidate, Block::Key(key) if [4060, 4090, 4132].contains(&key.common.height));
            if reopen {
                let status = db.view().unwrap().status();
                drop(db);
                db = Database::open(&directory.0, checked.identity().clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events.reader().info().records, 0);
                verify_row(&db, row);
                verify_history(&db, FIRST_KEY);
                verify_boundary(&db, ANCHOR_HEIGHT);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (258, 2042, 610, 4)
        );
        assert_eq!(
            expected["counts"]["continuation_transactions"],
            transaction_hashes.len()
        );
        assert!(5799 + transaction_hashes.len() <= 10_000);
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 4132);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 340);
        // Every original result must remain readable from the final reopened
        // database, including each historical state and transaction location.
        verify_stored_row(&view, anchor);
        for row in rows {
            verify_stored_row(&view, row);
        }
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
            .zip([914, 0, 1, 0, 3, 0, 7, 0])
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
        verify_boundary(&db, ANCHOR_HEIGHT);
        verify_history(&db, FIRST_KEY);
    });
}
