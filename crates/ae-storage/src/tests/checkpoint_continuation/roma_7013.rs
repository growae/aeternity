use super::continuation::{
    Pairs, account, advance_accounts, entries, pairs, verify_boundary, verify_history, verify_row,
    verify_stored_row,
};
use super::*;
use ae_codec::api::{self, ApiType};
use ae_state::calls::ReturnType;
use ae_tx::TransactionKind;
use std::collections::BTreeSet;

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

fn verify_contract_state(view: &repo::View<Snapshot<'_>>, row: &J, receipt: &J, pruned: bool) {
    let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
    let expected = &receipt["contract"];
    let public = &receipt["public"];
    let key = hash(&expected["pubkey"]).0;
    assert_eq!(
        hex::encode(key),
        "dff4b7209a66f415a64efda0aec01be1aa0c4720e134f177b70c70d82ebd1510"
    );
    let (loaded, code) = trees
        .contracts
        .lookup_with_code(key, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        loaded.contract.serialize().unwrap(),
        bytes(&expected["encoded"])
    );
    assert_eq!(code, bytes(&expected["code"]));
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (1, 1)
    );
    assert_eq!(expected["vm_version"], 1);
    assert_eq!(expected["abi_version"], 1);
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(store.len(), 2);
    assert_eq!(
        store.into_iter().collect::<Pairs>(),
        pairs(&expected["store"])
    );
    let contract_account = trees
        .accounts
        .lookup(ae_types::AccountPublicKey(key))
        .unwrap()
        .unwrap();
    let creation = public["caller_nonce"] == 18;
    assert_eq!(
        contract_account.balance(),
        &Unsigned::from(if creation && !pruned { 1u64 } else { 2u64 })
    );
    let call = trees.calls.lookup(&key, hash(&receipt["id"]).0).unwrap();
    if pruned {
        assert_eq!(row["height"], 7013);
        assert_eq!(row["kind"], "key");
        assert!(call.is_none());
        assert!(entries(trees.calls.tree()).is_empty());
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
    assert_eq!(
        call.gas_used,
        if creation { 193.into() } else { 192.into() }
    );
    assert_eq!(call.gas_price, 1.into());
    assert_eq!(
        call.gas_price,
        Unsigned::from(public["gas_price"].as_u64().unwrap())
    );
    assert_eq!(
        call.nonce,
        Unsigned::from(public["caller_nonce"].as_u64().unwrap())
    );
    assert_eq!(call.height, 7012.into());
    assert_eq!(public["height"], 7012);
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
    if creation {
        assert!(call.return_value.is_empty());
    } else {
        let mut expected = vec![0; 32];
        expected[31] = 2;
        assert_eq!(call.return_value, expected);
    }
    assert!(call.log.is_empty() && public["log"].as_array().unwrap().is_empty());
    assert_eq!(
        entries(trees.calls.tree()).len(),
        if creation { 1 } else { 2 }
    );
}

fn verify_contract_events(
    view: &repo::View<Snapshot<'_>>,
    row: &J,
    create: &J,
    call: &J,
    target: &J,
) {
    for receipt in row["contract_receipts"].as_array().unwrap() {
        let creation = row["hash"] == target["creation"]["micro_hash"];
        let expected = if creation {
            &target["creation"]
        } else {
            target
        };
        assert_eq!(row["hash"], expected["micro_hash"]);
        assert_eq!(receipt["transaction_hash"], expected["transaction_hash"]);
        assert_eq!(receipt["public"], expected["public_receipt"]);
        assert_eq!(row["height"], 7012);
        let Block::Micro(micro) = block(row) else {
            panic!("contract microblock")
        };
        assert_eq!(micro.transactions.len(), if creation { 80 } else { 1 });
        let tx = &micro.transactions[if creation { 1 } else { 0 }];
        assert_eq!(tx.hash(), hash(&expected["transaction_hash"]));
        assert_eq!(view.location(tx.hash()).unwrap(), Some(hash(&row["hash"])));
        if !creation {
            assert_eq!(tx.encode(), bytes(&target["signed_transaction"]));
            assert_eq!(receipt["id"], target["derived_call_id"]);
            assert_eq!(
                receipt["contract"],
                create["contract_receipts"][0]["contract"]
            );
        }
        verify_contract_state(view, row, receipt, false);
    }
    if row["height"] == 7013 && row["kind"] == "key" {
        let Block::Key(key) = block(row) else {
            unreachable!()
        };
        let before = view
            .require_record(Hash256(key.common.previous_hash))
            .unwrap();
        let trees = view
            .trees(Hash256(key.common.previous_hash), Default::default())
            .unwrap();
        assert_eq!(entries(trees.calls.tree()).len(), 2);
        assert_eq!(
            ae_chain::key::gas_fees(&trees.calls, 2).unwrap(),
            385.into()
        );
        assert_eq!(number(&row["fees"]), before.fees.add(&385.into()));
        assert_eq!(number(&row["fees"]), 63_831_745.into());
        assert_eq!(row["contracts"], call["contracts"]);
        for source in [create, call] {
            verify_contract_state(view, row, &source["contract_receipts"][0], true);
        }
    }
}

#[test]
fn checked_mainnet_6998_anchor_executes_aevm_create_and_call_through_key_7013() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_7013.json"),
        "29298920cd393919dc936552ff03f4d4573f3609c8974ebcbe9157b77b14f822",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "a5cdf3592ff756dc6c00b384a8d7bec6fc1ede373c4952f04027a24d2e22cbdc"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(
        anchor["hash"],
        "9617bf689c3f10220d1fb2b45e964df56bebd0c9c572792f56f988aa9336b23f"
    );
    let rows = expanded_rows(&expected);
    assert_eq!(rows.len(), 81);
    assert_eq!(anchor["fees"], "0");
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // Count the complete prior proof plus genesis, including the seed context.
    assert!(1112 + rows.len() <= 5500);
    assert_eq!(expected["counts"]["continuation_transactions"], 3587);
    let target = &expected["target"];
    let generation: Vec<_> = rows
        .iter()
        .filter(|row| row["height"] == 7012 && row["kind"] == "micro")
        .collect();
    assert_eq!(generation.len(), 23);
    let create = generation[2];
    let call = generation[4];
    assert_eq!(create["hash"], target["creation"]["micro_hash"]);
    assert_eq!(call["hash"], target["micro_hash"]);
    assert_eq!(target["creation"]["micro_index"], 2);
    assert_eq!(target["creation"]["transaction_index"], 1);
    assert_eq!(target["micro_index"], 4);
    assert_eq!(target["transaction_index"], 0);
    let raw = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_6998_anchor.json"),
        "a803e286b44c792b00534ace95e08e730296fe3fd37a847a120c86252799daf7",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["raw"]["trees"]["accounts"])
        .into_iter()
        .collect();
    let checked = seed::Checked::fixture_6998();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, 6742);
        verify_boundary(&db, 6998);
        let mut previous = anchor;
        let mut transaction_hashes = BTreeSet::new();
        let mut microblocks = 0;
        let mut changes = 0;
        let mut reopens = 0;
        let mut kinds = BTreeMap::new();
        let mut contract_microblocks = 0;
        let mut mixed_microblocks = 0;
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
            let modules = row["transaction_modules"].as_array().unwrap();
            let contains_contract = modules.iter().any(|module| module != "aec_spend_tx");
            if let Block::Micro(micro) = &candidate {
                assert_eq!(modules.len(), micro.transactions.len());
                microblocks += 1;
                max_transactions = max_transactions.max(micro.transactions.len());
                contract_microblocks += usize::from(contains_contract);
                mixed_microblocks += usize::from(
                    contains_contract && modules.iter().any(|module| module == "aec_spend_tx"),
                );
                for (tx, module) in micro.transactions.iter().zip(modules) {
                    assert!(transaction_hashes.insert(tx.hash()));
                    assert!(tx.transaction().view().layers().is_empty());
                    let expected_module = match tx.transaction().view().kind() {
                        TransactionKind::Spend => "aec_spend_tx",
                        TransactionKind::ContractCreate => "aect_create_tx",
                        TransactionKind::ContractCall => "aect_call_tx",
                        kind => panic!("unexpected historical transaction: {kind:?}"),
                    };
                    assert_eq!(module, expected_module);
                    *kinds.entry(expected_module).or_insert(0usize) += 1;
                }
            } else {
                assert!(modules.is_empty());
            }
            assert_eq!(
                row["contract_receipts"].as_array().unwrap().len(),
                modules
                    .iter()
                    .filter(|m| *m == "aect_create_tx" || *m == "aect_call_tx")
                    .count()
            );
            verify_row(&db, row);
            verify_contract_events(&db.view().unwrap(), row, create, call, target);
            verify_history(&db, 6742);
            assert_eq!(db.view().unwrap().status().revision, index as u64 + 2);
            if index == 0 || index + 1 == rows.len() || contains_contract {
                let status = db.view().unwrap().status();
                drop(db);
                db = Database::open(&directory.0, checked.identity().clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events.reader().info().records, 0);
                assert_eq!(
                    row["contract_receipts"].as_array().unwrap().len(),
                    modules
                        .iter()
                        .filter(|m| *m == "aect_create_tx" || *m == "aect_call_tx")
                        .count()
                );
                verify_row(&db, row);
                verify_contract_events(&db.view().unwrap(), row, create, call, target);
                verify_history(&db, 6742);
                verify_boundary(&db, 6998);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (66, 3587, 207, 4)
        );
        assert_eq!(
            kinds,
            BTreeMap::from([
                ("aec_spend_tx", 3585),
                ("aect_create_tx", 1),
                ("aect_call_tx", 1)
            ])
        );
        assert_eq!(
            (contract_microblocks, mixed_microblocks, max_transactions),
            (2, 1, 251)
        );
        assert!(1883 + transaction_hashes.len() <= 10_000);
        let deltas: Vec<_> = rows
            .iter()
            .flat_map(|row| row["accounts"].as_array().unwrap())
            .collect();
        assert_eq!(
            deltas
                .iter()
                .filter(|delta| delta["before"].is_null())
                .count(),
            3
        );
        assert!(deltas.iter().all(|delta| !delta["after_state"].is_null()));
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 7013);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 82);
        verify_stored_row(&view, anchor);
        for row in &rows {
            verify_stored_row(&view, row);
            verify_contract_events(&view, row, create, call, target);
        }
        assert_eq!(
            previous["hash"],
            "33bd6e48c8f144c4312bfcef6aa65988abad0841c3b2b01a2619a68507fcc3e1"
        );
        assert_eq!(
            previous["state"],
            "0449c43f118d52ca9e63aea18444c4d574a8905a8628f7f7cc40bc5cf718068d"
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
            .zip([1915, 0, 1, 8, 10, 1, 19, 1])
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
        verify_boundary(&db, 6998);
        verify_history(&db, 6742);
    });
}
