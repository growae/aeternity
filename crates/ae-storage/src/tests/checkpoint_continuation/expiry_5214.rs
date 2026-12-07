use super::continuation::{
    Pairs, account, advance_accounts, entries, pairs, verify_boundary, verify_history, verify_row,
    verify_stored_row,
};
use super::*;
use ae_codec::api::{self, ApiType};
use ae_tx::TransactionKind;
use std::collections::BTreeSet;

fn small_number(value: &J) -> Unsigned {
    value.as_u64().unwrap().into()
}

fn expanded_rows(expected: &J) -> Vec<J> {
    let snapshots = expected["tree_snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 4);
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

fn verify_state<A: NodeReader, S: NodeReader>(
    trees: &ae_state::Trees<A, S>,
    state: &J,
    target: &J,
) {
    let key = hash(&target["query"]["oracle_pubkey"]).0;
    let id = hash(&target["query"]["query_id"]).0;
    account(
        &trees.accounts,
        &target["query"]["oracle_pubkey"],
        &state["owner_account"],
    );
    assert_eq!(entries(trees.oracles.tree()), pairs(&state["tree"]));
    assert_eq!(entries(trees.oracles.cache()), pairs(&state["cache"]));
    let oracle = trees.oracles.oracle(key).unwrap().unwrap();
    assert_eq!(oracle.public_key, key);
    assert_eq!(oracle.serialize().unwrap(), bytes(&state["oracle"]));
    assert_eq!(state["oracle"], target["oracle_encoded"]);
    assert_eq!(oracle.expires_by, 7399.into());
    assert_eq!(oracle.query_fee, 20_000.into());
    assert_eq!(oracle.abi_version, 0.into());
    let actual = trees.oracles.query(key, id).unwrap();
    let expected = &state["query"];
    if expected.is_null() {
        assert!(actual.is_none());
        return;
    }
    let query = actual.unwrap();
    assert_eq!(query.id, id);
    assert_eq!(expected["id"], target["query"]["query_id"]);
    assert_eq!(query.serialize().unwrap(), bytes(&expected["encoded"]));
    assert_eq!(expected["encoded"], target["query"]["serialized"]);
    assert_eq!(
        query.oracle,
        ae_types::Id::new(ae_types::IdTag::Oracle, key)
    );
    assert_eq!(
        query.sender,
        ae_types::Id::new(ae_types::IdTag::Account, key)
    );
    assert!(!query.is_open());
    assert_eq!(expected["open"], false);
    assert_eq!(query.expires_by, 5213.into());
    assert_eq!(query.fee, 20_000.into());
    assert_eq!(query.response_ttl, 1000.into());
    assert_eq!(query.sender_nonce, 3.into());
    assert_eq!(query.query, b"binary");
    assert_eq!(query.response.as_deref(), Some(b"binary".as_slice()));
    let public = &expected["public"];
    assert_eq!(public["id"], api::encode(ApiType::OracleQueryId, &id));
    assert_eq!(
        public["oracle_id"],
        api::encode(ApiType::OraclePubkey, &key)
    );
    assert_eq!(
        public["sender_id"],
        api::encode(ApiType::AccountPubkey, &key)
    );
    assert_eq!(
        public["query"],
        api::encode(ApiType::OracleQuery, &query.query)
    );
    assert_eq!(
        public["response"],
        api::encode(ApiType::OracleResponse, query.response.as_ref().unwrap())
    );
    assert_eq!(query.expires_by, small_number(&expected["ttl"]));
    assert_eq!(query.expires_by, small_number(&public["ttl"]));
    assert_eq!(query.fee, small_number(&expected["query_fee"]));
    assert_eq!(query.fee, small_number(&public["fee"]));
    assert_eq!(query.sender_nonce, small_number(&public["sender_nonce"]));
    assert_eq!(public["response_ttl"]["type"], "delta");
    assert_eq!(
        query.response_ttl,
        small_number(&public["response_ttl"]["value"])
    );
}

fn verify_expiry(view: &repo::View<Snapshot<'_>>, row: &J, expected: &J) {
    let height = row["height"].as_u64().unwrap();
    let Some(observed) = expected["observed"].get(height.to_string()) else {
        return;
    };
    let target = &expected["target"];
    let captured = target["targets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["height"] == row["height"])
        .unwrap();
    let Block::Key(key) = block(row) else {
        panic!("expiry key");
    };
    assert_eq!(captured["hash"], row["hash"]);
    assert_eq!(
        bytes(&captured["header"]),
        Block::Key(key.clone()).header().encode().unwrap()
    );
    assert_eq!(observed["height"], height);
    assert_eq!(observed["key_hash"], row["hash"]);
    let previous = Hash256(key.common.previous_hash);
    assert_eq!(hash(&observed["previous_hash"]), previous);
    assert_eq!(previous.0, key.common.previous_key_hash);
    assert_eq!(
        view.require_block(previous)
            .unwrap()
            .header()
            .common()
            .height,
        height - 1
    );
    let before = view.trees(previous, Default::default()).unwrap();
    let after = view.trees(hash(&row["hash"]), Default::default()).unwrap();
    verify_state(&before, &observed["before"], target);
    verify_state(&after, &observed["after_state"], target);
    assert!(!observed["before"]["query"].is_null());
    let (before_cache, after_cache, after_leaves, removed) = match height {
        5208 => (12, 11, 6, &target["query"]["stale_cache_leaf"]),
        5214 => (11, 10, 5, &target["query"]["current_cache_leaf"]),
        _ => unreachable!(),
    };
    assert_eq!(entries(before.oracles.tree()).len(), 6);
    assert_eq!(entries(before.oracles.cache()).len(), before_cache);
    assert_eq!(entries(after.oracles.tree()).len(), after_leaves);
    assert_eq!(entries(after.oracles.cache()).len(), after_cache);
    assert_eq!(observed["after_state"]["query"].is_null(), height == 5214);
    assert_eq!(observed["removed_cache_key"], removed["key"]);
    let mut remaining = entries(before.oracles.cache());
    let leaf = (bytes(&removed["key"]), bytes(&removed["value"]));
    let index = remaining.iter().position(|entry| entry == &leaf).unwrap();
    remaining.remove(index);
    assert_eq!(remaining, entries(after.oracles.cache()));

    // This independently isolates the native calls-then-oracles pretransform.
    // Use a fresh overlay of the real preceding key. Never persist this result
    // or feed it to ledger::prepare. A closed query must emit no refund at all;
    // whole-key balances alone would not isolate that behavior from rewards.
    let status = view.status();
    let before_roots = Roots::of(&before);
    let mut isolated = view.trees(previous, Default::default()).unwrap();
    let accounts = entries(isolated.accounts.tree());
    let account_root = isolated.accounts.root_hash();
    assert_eq!(
        accounts.len(),
        observed["isolated_account_leaves"].as_u64().unwrap() as usize
    );
    assert_eq!(
        account_root,
        Some(hash(&observed["isolated_accounts_root"]))
    );
    assert_eq!(observed["diagnostic_only_not_persisted"], true);
    assert_eq!(observed["isolated_account_raw_pairs_unchanged"], true);
    isolated.calls.prune();
    assert_eq!(isolated.accounts.root_hash(), account_root);
    assert_eq!(entries(isolated.accounts.tree()), accounts);
    let mut refunds = Vec::new();
    isolated
        .oracles
        .prune_with_refunds::<ae_state::oracles::Error>(height, |refund| {
            refunds.push(refund);
            Ok(())
        })
        .unwrap();
    assert!(
        refunds.is_empty(),
        "closed query must not refund a second time"
    );
    assert_eq!(isolated.accounts.root_hash(), account_root);
    assert_eq!(entries(isolated.accounts.tree()), accounts);
    verify_state(&isolated, &observed["isolated_prune"], target);
    assert_eq!(
        entries(isolated.oracles.tree()),
        entries(after.oracles.tree())
    );
    assert_eq!(
        entries(isolated.oracles.cache()),
        entries(after.oracles.cache())
    );
    assert_eq!(isolated.calls.root_hash(), after.calls.root_hash());
    assert_eq!(
        Roots::of(&view.trees(previous, Default::default()).unwrap()),
        before_roots
    );
    assert_eq!(view.status(), status);
}

#[test]
fn checked_mainnet_4714_anchor_expires_closed_query_through_key_5214() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_5214.json"),
        "f5003bfee0d16ec0e3dc48546b1aa58a5b405acc7126e11441c1e1a81741fb2d",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "58a5dd9085498a230fa69c7bb429e2dfa3a6fe93d6382d321429a02bdcd23f60"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(
        anchor["hash"],
        "602b7dd985d703d993ce82488d556adc6ade6784f8e5801ab78d100886612dd2"
    );
    let rows = expanded_rows(&expected);
    assert_eq!(rows.len(), 508);
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // The 419 context records are contained in the prior 663-row proof plus
    // genesis. Declare all 664 unique parsed proof records, not just the
    // smaller native context. No older fixtures are recursively parsed.
    assert!(664 + rows.len() <= 5500);
    assert!(
        2129 + expected["counts"]["continuation_transactions"]
            .as_u64()
            .unwrap()
            <= 10_000
    );
    let raw = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_4714_anchor.json"),
        "e7c33ffde6db88d103de0d4f116210e9bace52570fa8d9efcf0630762b6a5bc0",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["raw"]["trees"]["accounts"])
        .into_iter()
        .collect();
    let checked = seed::Checked::fixture_4714();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, 4458);
        verify_boundary(&db, 4714);
        let targets = expected["target"]["targets"].as_array().unwrap();
        assert_eq!(targets.len(), 2);
        assert_eq!(expected["observed"].as_object().unwrap().len(), 2);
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
            verify_expiry(&db.view().unwrap(), row, &expected);
            verify_history(&db, 4458);
            assert_eq!(db.view().unwrap().status().revision, index as u64 + 2);
            // Reopen after the first transition and both real expiry keys (5214 is final).
            let reopen = index == 0
                || targets.iter().any(|target| target["hash"] == row["hash"])
                || index + 1 == rows.len();
            if reopen {
                let status = db.view().unwrap().status();
                drop(db);
                db = Database::open(&directory.0, checked.identity().clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events.reader().info().records, 0);
                verify_row(&db, row);
                verify_expiry(&db.view().unwrap(), row, &expected);
                verify_history(&db, 4458);
                verify_boundary(&db, 4714);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (8, 8, 534, 3)
        );
        assert_eq!(
            expected["counts"]["continuation_transactions"],
            transaction_hashes.len()
        );
        assert!(2129 + transaction_hashes.len() <= 10_000);
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 5214);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 509);
        // Every original result must remain readable from the final reopened
        // database, including each historical state and transaction location.
        verify_stored_row(&view, anchor);
        for row in &rows {
            verify_stored_row(&view, row);
            verify_expiry(&view, row, &expected);
        }
        assert_eq!(
            previous["hash"],
            "5061188afc01c5d801efd07f8c20f66bc2a87bca2f96b0cc565b1bf6555d8185"
        );
        assert_eq!(
            previous["state"],
            "d8927a88416cf2d030fbc714c7e47c3a80439460068bc86e9617cfd871afc8aa"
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
            .zip([950, 0, 1, 4, 5, 5, 10, 10])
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
        verify_boundary(&db, 4714);
        verify_history(&db, 4458);
    });
}
