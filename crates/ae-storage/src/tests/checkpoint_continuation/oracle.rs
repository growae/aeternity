use super::continuation::{
    Pairs, account, advance_accounts, entries, pairs, verify_boundary, verify_history, verify_row,
    verify_stored_row,
};
use super::*;
use ae_codec::api::{self, ApiType};
use ae_tx::TransactionKind;
use std::collections::BTreeSet;

fn verify_transaction_families(
    block: &Block,
    row: &J,
    families: &mut BTreeMap<&'static str, usize>,
) {
    let expected = row["transaction_modules"].as_array().unwrap();
    assert!(row["contract_receipts"].as_array().unwrap().is_empty());
    let Block::Micro(micro) = block else {
        assert!(expected.is_empty());
        return;
    };
    assert_eq!(expected.len(), micro.transactions.len());
    for (tx, expected) in micro.transactions.iter().zip(expected) {
        assert!(tx.transaction().view().layers().is_empty());
        let module = match tx.transaction().view().kind() {
            TransactionKind::NamePreclaim => "aens_preclaim_tx",
            TransactionKind::NameClaim => "aens_claim_tx",
            TransactionKind::NameUpdate => "aens_update_tx",
            TransactionKind::OracleQuery => "aeo_query_tx",
            TransactionKind::OracleResponse => "aeo_response_tx",
            kind => panic!("unexpected captured transaction: {kind:?}"),
        };
        assert_eq!(expected, module);
        *families.entry(module).or_default() += 1;
    }
}

fn verify_oracle_state(
    view: &repo::View<Snapshot<'_>>,
    row: &J,
    target: &J,
    observed: &J,
    open: bool,
) {
    let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
    let key = hash(&target["oracle_pubkey"]).0;
    let id = hash(&target["query_id"]).0;
    let state = &observed["state"];
    let oracle = trees.oracles.oracle(key).unwrap().unwrap();
    assert_eq!(oracle.serialize().unwrap(), bytes(&state["oracle"]));
    assert_eq!(oracle.expires_by, 6399.into());
    assert_eq!(oracle.query_fee, 20000.into());
    let query = trees.oracles.query(key, id).unwrap().unwrap();
    assert_eq!(
        query.serialize().unwrap(),
        bytes(&state["query"]["encoded"])
    );
    assert_eq!(query.id, id);
    assert_eq!(
        query.sender,
        ae_types::Id::new(ae_types::IdTag::Account, key)
    );
    assert_eq!(
        query.oracle,
        ae_types::Id::new(ae_types::IdTag::Oracle, key)
    );
    assert_eq!(query.sender_nonce, 3.into());
    assert_eq!(query.query, b"binary");
    assert_eq!(query.is_open(), open);
    assert_eq!(
        query.response.as_deref(),
        if open {
            None
        } else {
            Some(b"binary".as_slice())
        }
    );
    assert_eq!(
        query.expires_by,
        if open { 5207.into() } else { 5213.into() }
    );
    assert_eq!(query.response_ttl, 1000.into());
    // The serialized query keeps its original fee after the response pays it.
    assert_eq!(query.fee, 20000.into());
    assert_eq!(state["query"]["open"], open);
    let public = &state["query"]["public"];
    for (field, kind, value) in [
        ("id", ApiType::OracleQueryId, id.as_slice()),
        ("oracle_id", ApiType::OraclePubkey, key.as_slice()),
        ("sender_id", ApiType::AccountPubkey, key.as_slice()),
        ("query", ApiType::OracleQuery, query.query.as_slice()),
        (
            "response",
            ApiType::OracleResponse,
            query.response.as_deref().unwrap_or_default(),
        ),
    ] {
        assert_eq!(public[field], api::encode(kind, value));
    }
    assert_eq!(public["fee"], 20000);
    assert_eq!(public["sender_nonce"], 3);
    assert_eq!(public["ttl"], if open { 5207 } else { 5213 });
    assert_eq!(
        public["response_ttl"],
        serde_json::json!({"type":"delta","value":1000})
    );
    assert_eq!(
        entries(trees.oracles.tree()),
        pairs(&row["oracles"]["tree"])
    );
    assert_eq!(entries(trees.oracles.tree()).len(), 2);
    assert_eq!(entries(trees.oracles.cache()), pairs(&state["cache"]));
    assert_eq!(
        entries(trees.oracles.cache()).len(),
        if open { 3 } else { 4 }
    );
}

fn verify_special(view: &repo::View<Snapshot<'_>>, row: &J, target: &J, observed: &J) {
    for phase in ["query", "response"] {
        let spec = &target[phase];
        if row["hash"] != spec["micro_hash"] {
            continue;
        }
        let open = phase == "query";
        assert_eq!(row["height"], if open { 4207 } else { 4213 });
        assert_eq!(spec["micro_index"], 0);
        assert_eq!(spec["transaction_index"], 0);
        let Block::Micro(micro) = block(row) else {
            panic!("oracle micro")
        };
        assert_eq!(micro.transactions.len(), 1);
        assert_eq!(
            micro.header.common.previous_hash,
            micro.header.common.previous_key_hash
        );
        let tx = &micro.transactions[0];
        assert_eq!(tx.hash(), hash(&spec["transaction_hash"]));
        assert_eq!(tx.encode(), bytes(&spec["signed_transaction"]));
        assert_eq!(view.location(tx.hash()).unwrap(), Some(hash(&row["hash"])));
        let observed = &observed[phase];
        assert_eq!(observed["transaction_hash"], spec["transaction_hash"]);
        assert_eq!(observed["paid_transaction_fee"], 20000);
        assert_eq!(observed["query_fee"], 20000);
        let before = &observed["account_before"];
        let after = &observed["account_after"];
        assert_eq!(
            number(&before["nonce"]),
            if open { 2.into() } else { 3.into() }
        );
        assert_eq!(
            number(&after["nonce"]),
            if open { 3.into() } else { 4.into() }
        );
        assert_eq!(
            number(&before["balance"]),
            number(&after["balance"]).add(&Unsigned::from(if open { 40000u64 } else { 0 }))
        );
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        account(&trees.accounts, &target["oracle_pubkey"], after);
        verify_oracle_state(view, row, target, observed, open);
    }
}

#[test]
fn checked_mainnet_4188_anchor_executes_query_response_through_key_4214() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_oracles.json"),
        "4043855e056a8149d086180f5d6c959ee781f75764fea3900660b2c5ff2b97f6",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "3b7bf7d772b098f1198d83664f96cbc9ac9d55298def1966333125bf8df1cccc"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(
        anchor["hash"],
        "b97b500cbaea6928b3f90d96acf8dc0e367ad0ffc7d9b1bc1ac1dd537a9905da"
    );
    let rows = expected["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 31);
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // The 620 earlier continuation proof rows are a subset of the fixed 1080
    // context blocks. These are unique declared inputs, not prefix executions.
    assert!(1080 + rows.len() <= 5500);
    assert!(
        3095 + expected["counts"]["continuation_transactions"]
            .as_u64()
            .unwrap()
            <= 10_000
    );
    let raw = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_4188.json"),
        "1e867456902aa9b159c7235b01856313ad9bd75730b3bc25de6f5855cfced4b8",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["raw"]["trees"]["accounts"])
        .into_iter()
        .collect();
    let checked = seed::Checked::fixture_4188();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, 3932);
        verify_boundary(&db, 4188);
        let target = &expected["target"];
        let observed = &expected["observed"];
        {
            let view = db.view().unwrap();
            let anchor_trees = view.trees(checked.anchor(), Default::default()).unwrap();
            assert!(
                anchor_trees
                    .oracles
                    .query(
                        hash(&target["oracle_pubkey"]).0,
                        hash(&target["query_id"]).0
                    )
                    .unwrap()
                    .is_none()
            );
        }
        let mut families = BTreeMap::new();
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
                for phase in ["query", "response"] {
                    if row["hash"] == target[phase]["micro_hash"] {
                        account(
                            &trees.accounts,
                            &target["oracle_pubkey"],
                            &observed[phase]["account_before"],
                        );
                    }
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
            verify_transaction_families(&candidate, row, &mut families);
            if let Block::Micro(micro) = &candidate {
                microblocks += 1;
                for tx in &micro.transactions {
                    assert!(transaction_hashes.insert(tx.hash()));
                }
            }
            verify_row(&db, row);
            verify_special(&db.view().unwrap(), row, target, observed);
            verify_history(&db, 3932);
            assert_eq!(db.view().unwrap().status().revision, index as u64 + 2);
            // Reopen after the first real micro, query, response, and closing key.
            let reopen = index == 0
                || row["hash"] == target["query"]["micro_hash"]
                || row["hash"] == target["response"]["micro_hash"]
                || index + 1 == rows.len();
            if reopen {
                let status = db.view().unwrap().status();
                drop(db);
                db = Database::open(&directory.0, checked.identity().clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events.reader().info().records, 0);
                verify_row(&db, row);
                verify_special(&db.view().unwrap(), row, target, observed);
                verify_history(&db, 3932);
                verify_boundary(&db, 4188);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (5, 5, 32, 4)
        );
        assert_eq!(
            expected["counts"]["continuation_transactions"],
            transaction_hashes.len()
        );
        assert!(3095 + transaction_hashes.len() <= 10_000);
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 4214);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 32);
        // Every original result must remain readable from the final reopened
        // database, including each historical state and transaction location.
        verify_stored_row(&view, anchor);
        for row in rows {
            verify_stored_row(&view, row);
        }
        assert_eq!(
            families,
            BTreeMap::from([
                ("aens_preclaim_tx", 1),
                ("aens_claim_tx", 1),
                ("aens_update_tx", 1),
                ("aeo_query_tx", 1),
                ("aeo_response_tx", 1),
            ])
        );
        // The reopened historical query stays open, the response is closed,
        // and the final state preserves both exact object/cache commitments.
        for phase in ["query", "response"] {
            let row = rows
                .iter()
                .find(|row| row["hash"] == target[phase]["micro_hash"])
                .unwrap();
            verify_special(&view, row, target, observed);
        }
        verify_oracle_state(&view, previous, target, &observed["response"], false);
        assert_eq!(
            previous["hash"],
            "d39cb156a23e1b9afe312539d81a5e865d4d21d11d11a8bd5d438d16e4d4a67f"
        );
        assert_eq!(
            previous["state"],
            "1121b1cabbb9e2a21b3975f6c153334367e2781bd6acf978603bbd3fa3c76d3c"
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
            .zip([918, 0, 1, 4, 4, 2, 10, 4])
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
        verify_boundary(&db, 4188);
        verify_history(&db, 3932);
    });
}
