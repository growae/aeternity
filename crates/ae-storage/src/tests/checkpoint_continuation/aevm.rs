use super::continuation::{
    Pairs, account, advance_accounts, entries, pairs, verify_boundary, verify_history, verify_row,
    verify_stored_row,
};
use super::*;
use ae_codec::api::{self, ApiType};
use ae_state::calls::ReturnType;
use ae_tx::TransactionKind;
use std::collections::BTreeSet;

fn verify_transaction_families(
    block: &Block,
    row: &J,
    families: &mut BTreeMap<&'static str, usize>,
) {
    let expected = row["transaction_modules"].as_array().unwrap();
    let receipts = row["contract_receipts"].as_array().unwrap();
    let Block::Micro(micro) = block else {
        assert!(expected.is_empty() && receipts.is_empty());
        return;
    };
    assert_eq!(expected.len(), micro.transactions.len());
    let mut creates = 0;
    for (tx, expected) in micro.transactions.iter().zip(expected) {
        assert!(tx.transaction().view().layers().is_empty());
        let module = match tx.transaction().view().kind() {
            TransactionKind::Spend => "aec_spend_tx",
            TransactionKind::OracleRegister => "aeo_register_tx",
            TransactionKind::OracleExtend => "aeo_extend_tx",
            TransactionKind::ContractCreate => {
                creates += 1;
                "aect_create_tx"
            }
            kind => panic!("unexpected captured transaction: {kind:?}"),
        };
        assert_eq!(expected, module);
        *families.entry(module).or_default() += 1;
    }
    assert_eq!(receipts.len(), creates);
}

fn verify_contract(
    view: &repo::View<Snapshot<'_>>,
    state: &J,
    target_row: &J,
    target: &J,
    pruned: bool,
) {
    let receipts = target_row["contract_receipts"].as_array().unwrap();
    assert_eq!(receipts.len(), 1);
    let receipt = &receipts[0];
    let public = &receipt["public"];
    assert_eq!(*public, target["public_receipt"]);
    assert_eq!(target_row["hash"], target["micro_hash"]);
    assert_eq!(receipt["transaction_hash"], target["transaction_hash"]);
    assert_eq!(target["height"], 4187);
    assert_eq!(target["micro_index"], 0);
    assert_eq!(target["transaction_index"], 0);
    let Block::Micro(micro) = block(target_row) else {
        panic!("constructor micro")
    };
    assert_eq!(micro.transactions.len(), 1);
    let tx = &micro.transactions[0];
    assert_eq!(tx.hash(), hash(&target["transaction_hash"]));
    assert_eq!(tx.encode(), bytes(&target["signed_transaction"]));
    // Its previous block is the generation key: this is micro index zero.
    assert_eq!(
        micro.header.common.previous_hash,
        micro.header.common.previous_key_hash
    );
    assert_eq!(
        view.location(tx.hash()).unwrap(),
        Some(hash(&target_row["hash"]))
    );
    let trees = view
        .trees(hash(&state["hash"]), Default::default())
        .unwrap();
    let expected_contract = &receipt["contract"];
    let key = hash(&expected_contract["pubkey"]).0;
    assert_eq!(key, hash(&target["contract_pubkey"]).0);
    let (loaded, code) = trees
        .contracts
        .lookup_with_code(key, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        loaded.contract.serialize().unwrap(),
        bytes(&expected_contract["encoded"])
    );
    assert_eq!(code, bytes(&expected_contract["code"]));
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (1, 1)
    );
    assert_eq!(expected_contract["vm_version"], 1);
    assert_eq!(expected_contract["abi_version"], 1);
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(store.len(), 2);
    assert_eq!(
        store.into_iter().collect::<Pairs>(),
        pairs(&expected_contract["store"])
    );
    assert!(
        trees
            .accounts
            .lookup(ae_types::AccountPublicKey(key))
            .unwrap()
            .is_some()
    );
    let call = trees.calls.lookup(&key, hash(&receipt["id"]).0).unwrap();
    if pruned {
        assert_eq!(state["height"], 4188);
        assert_eq!(state["kind"], "key");
        assert!(call.is_none());
        assert!(entries(trees.calls.tree()).is_empty());
        assert_eq!(pairs(&state["contracts"]), pairs(&target_row["contracts"]));
        return;
    }
    let call = call.unwrap();
    assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
    assert_eq!(call.id, hash(&receipt["id"]).0);
    assert_eq!(
        call.caller.value.as_slice(),
        api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(
        call.contract.as_slice(),
        api::decode_as(
            ApiType::ContractPubkey,
            public["contract_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(
        call.gas_used,
        Unsigned::from(public["gas_used"].as_u64().unwrap())
    );
    assert_eq!(call.gas_used, 193.into());
    assert_eq!(
        call.gas_price,
        Unsigned::from(public["gas_price"].as_u64().unwrap())
    );
    assert_eq!(
        call.nonce,
        Unsigned::from(public["caller_nonce"].as_u64().unwrap())
    );
    assert_eq!(
        call.height,
        Unsigned::from(public["height"].as_u64().unwrap())
    );
    assert_eq!(call.return_type, ReturnType::Ok);
    assert_eq!(public["return_type"], "ok");
    assert_eq!(
        call.return_value,
        api::decode_as(
            ApiType::ContractBytearray,
            public["return_value"].as_str().unwrap()
        )
        .unwrap()
    );
    assert!(call.return_value.is_empty());
    assert!(call.log.is_empty() && public["log"].as_array().unwrap().is_empty());
    assert_eq!(entries(trees.calls.tree()).len(), 1);
}

fn verify_special(view: &repo::View<Snapshot<'_>>, row: &J, target_row: &J, target: &J) {
    let modules = row["transaction_modules"].as_array().unwrap();
    for (module, height, cache_leaves) in [("aeo_register_tx", 4165, 1), ("aeo_extend_tx", 4170, 2)]
    {
        if modules.iter().any(|value| value == module) {
            assert_eq!(row["height"], height);
            assert_eq!(modules.len(), 1);
            let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
            assert_eq!(entries(trees.oracles.tree()).len(), 1);
            assert_eq!(entries(trees.oracles.cache()).len(), cache_leaves);
            // Both exact object bytes and the old/new expiry entries are
            // compared independently, including after the database reopens.
            assert_eq!(
                entries(trees.oracles.tree()),
                pairs(&row["oracles"]["tree"])
            );
            assert_eq!(
                entries(trees.oracles.cache()),
                pairs(&row["oracles"]["cache"])
            );
        }
    }
    if row["hash"] == target["micro_hash"] {
        verify_contract(view, row, target_row, target, false);
    } else if row["height"] == 4188 && row["kind"] == "key" {
        verify_contract(view, row, target_row, target, true);
    }
}

#[test]
fn checked_mainnet_4132_anchor_executes_oracles_and_aevm_through_key_4188() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_aevm.json"),
        "55c063c196b90986a4411806e26e71dc5da657eb86a3a3e1b934c58fcbe1a14c",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "87e6cb144a3194e4739968f7b9e791609d30919d8e46fd979136e50517ec90ad"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(
        anchor["hash"],
        "b323b1ce9b4b0a0887d01efe24a5cdaa8ffb68cc17ddc1a7035536117073561c"
    );
    let rows = expected["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 619);
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // The 340 earlier continuation proof rows are a subset of the fixed 517
    // context blocks. These are unique declared inputs, not prefix executions.
    assert!(517 + rows.len() <= 5500);
    assert!(
        2042 + expected["counts"]["continuation_transactions"]
            .as_u64()
            .unwrap()
            <= 10_000
    );
    let raw = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_4132.json"),
        "490c4c1fa84043861cfd8b14d1ea0a55d8a387db91d5e42940fa5f17c0563918",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["raw"]["trees"]["accounts"])
        .into_iter()
        .collect();
    let checked = seed::Checked::fixture_4132();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, 3876);
        verify_boundary(&db, 4132);
        let target = rows
            .iter()
            .find(|row| row["hash"] == expected["target"]["micro_hash"])
            .unwrap();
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
            verify_special(&db.view().unwrap(), row, target, &expected["target"]);
            verify_history(&db, 3876);
            assert_eq!(db.view().unwrap().status().revision, index as u64 + 2);
            // Persist and reopen at a real micro, both oracle mutations,
            // the constructor, and the following key that prunes its call.
            let reopen = index == 0 || [593, 599, 617, 618].contains(&index);
            if reopen {
                let status = db.view().unwrap().status();
                drop(db);
                db = Database::open(&directory.0, checked.identity().clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events.reader().info().records, 0);
                verify_row(&db, row);
                verify_special(&db.view().unwrap(), row, target, &expected["target"]);
                verify_history(&db, 3876);
                verify_boundary(&db, 4132);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (563, 1053, 1186, 5)
        );
        assert_eq!(
            expected["counts"]["continuation_transactions"],
            transaction_hashes.len()
        );
        assert!(2042 + transaction_hashes.len() <= 10_000);
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 4188);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 620);
        // Every original result must remain readable from the final reopened
        // database, including each historical state and transaction location.
        verify_stored_row(&view, anchor);
        for row in rows {
            verify_stored_row(&view, row);
        }
        assert_eq!(
            families,
            BTreeMap::from([
                ("aec_spend_tx", 1050),
                ("aeo_register_tx", 1),
                ("aeo_extend_tx", 1),
                ("aect_create_tx", 1),
            ])
        );
        // After final reopen, the old target view still has its receipt and
        // exact contract store, while the final view has pruned only the call.
        verify_contract(&view, target, target, &expected["target"], false);
        verify_contract(&view, previous, target, &expected["target"], true);
        assert_eq!(
            previous["hash"],
            "b97b500cbaea6928b3f90d96acf8dc0e367ad0ffc7d9b1bc1ac1dd537a9905da"
        );
        assert_eq!(
            previous["state"],
            "d36550cebf3488a4dfdf02b8a392dabecb89169a38b7dc958c5625a1849f3ee3"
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
            .zip([918, 0, 1, 4, 3, 1, 7, 2])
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
        verify_boundary(&db, 4132);
        verify_history(&db, 3876);
    });
}
