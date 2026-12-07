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
    assert_eq!(snapshots.len(), 15);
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
            TransactionKind::Spend => "aec_spend_tx",
            TransactionKind::NamePreclaim => "aens_preclaim_tx",
            TransactionKind::NameClaim => "aens_claim_tx",
            TransactionKind::NameUpdate => "aens_update_tx",
            TransactionKind::OracleRegister => "aeo_register_tx",
            TransactionKind::OracleExtend => "aeo_extend_tx",
            TransactionKind::OracleQuery => "aeo_query_tx",
            TransactionKind::OracleResponse => "aeo_response_tx",
            kind => panic!("unexpected captured transaction: {kind:?}"),
        };
        assert_eq!(expected, module);
        *families.entry(module).or_default() += 1;
    }
}

fn verify_observation(view: &repo::View<Snapshot<'_>>, row: &J, observed: &J, before: bool) {
    assert_eq!(
        observed["observation_scope"],
        "before-block and after-block; not per-transaction intermediate state"
    );
    let state = &observed[if before { "before" } else { "after_state" }];
    let h = if before {
        Hash256(block(row).header().common().previous_hash)
    } else {
        hash(&row["hash"])
    };
    let trees = view.trees(h, Default::default()).unwrap();
    let key = hash(&observed["oracle_pubkey"]).0;
    account(
        &trees.accounts,
        &observed["actor_pubkey"],
        &state["actor_account"],
    );
    account(
        &trees.accounts,
        &observed["oracle_pubkey"],
        &state["oracle_account"],
    );
    assert_eq!(entries(trees.oracles.cache()), pairs(&state["cache"]));
    let actual = trees.oracles.oracle(key).unwrap();
    let expected = &state["oracle"];
    if expected.is_null() {
        assert!(actual.is_none());
    } else {
        let oracle = actual.unwrap();
        assert_eq!(oracle.public_key, key);
        assert_eq!(oracle.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(oracle.expires_by, small_number(&expected["ttl"]));
        assert_eq!(oracle.query_fee, small_number(&expected["query_fee"]));
        let public = &expected["public"];
        assert_eq!(public["id"], api::encode(ApiType::OraclePubkey, &key));
        assert_eq!(oracle.expires_by, small_number(&public["ttl"]));
        assert_eq!(oracle.query_fee, small_number(&public["query_fee"]));
        assert_eq!(oracle.abi_version, small_number(&public["abi_version"]));
        assert_eq!(oracle.abi_version, 0.into());
        assert_eq!(
            oracle.query_format,
            public["query_format"].as_str().unwrap().as_bytes()
        );
        assert_eq!(
            oracle.response_format,
            public["response_format"].as_str().unwrap().as_bytes()
        );
    }
    if observed["query_id"].is_null() {
        assert!(state["query"].is_null());
        return;
    }
    let id = hash(&observed["query_id"]).0;
    let actual = trees.oracles.query(key, id).unwrap();
    let expected = &state["query"];
    if expected.is_null() {
        assert!(actual.is_none());
        return;
    }
    let query = actual.unwrap();
    assert_eq!(query.serialize().unwrap(), bytes(&expected["encoded"]));
    assert_eq!(query.id, id);
    assert_eq!(
        query.oracle,
        ae_types::Id::new(ae_types::IdTag::Oracle, key)
    );
    assert_eq!(query.is_open(), expected["open"].as_bool().unwrap());
    assert_eq!(query.expires_by, small_number(&expected["ttl"]));
    assert_eq!(query.fee, small_number(&expected["query_fee"]));
    let public = &expected["public"];
    assert_eq!(public["id"], api::encode(ApiType::OracleQueryId, &id));
    assert_eq!(
        public["oracle_id"],
        api::encode(ApiType::OraclePubkey, &key)
    );
    let sender: [u8; 32] = api::decode_as(
        ApiType::AccountPubkey,
        public["sender_id"].as_str().unwrap(),
    )
    .unwrap()
    .try_into()
    .unwrap();
    assert_eq!(
        query.sender,
        ae_types::Id::new(ae_types::IdTag::Account, sender)
    );
    assert_eq!(query.sender_nonce, small_number(&public["sender_nonce"]));
    assert_eq!(
        public["query"],
        api::encode(ApiType::OracleQuery, &query.query)
    );
    assert_eq!(
        public["response"],
        api::encode(
            ApiType::OracleResponse,
            query.response.as_deref().unwrap_or_default()
        )
    );
    assert_eq!(query.expires_by, small_number(&public["ttl"]));
    assert_eq!(query.fee, small_number(&public["fee"]));
    assert_eq!(public["response_ttl"]["type"], "delta");
    assert_eq!(
        query.response_ttl,
        small_number(&public["response_ttl"]["value"])
    );
}

fn verify_special(view: &repo::View<Snapshot<'_>>, row: &J, targets: &[J]) {
    for observed in row["oracle_observations"].as_array().unwrap() {
        let target = targets
            .iter()
            .find(|t| t["transaction_hash"] == observed["transaction_hash"])
            .unwrap();
        for field in [
            "transaction_hash",
            "signed_transaction",
            "height",
            "micro_hash",
            "transaction_index",
            "module",
        ] {
            assert_eq!(observed[field], target[field]);
        }
        assert_eq!(observed["micro_hash"], row["hash"]);
        assert_eq!(observed["height"], row["height"]);
        let Block::Micro(micro) = block(row) else {
            panic!("oracle micro");
        };
        let tx = &micro.transactions[observed["transaction_index"].as_u64().unwrap() as usize];
        assert_eq!(tx.hash(), hash(&observed["transaction_hash"]));
        assert_eq!(tx.encode(), bytes(&observed["signed_transaction"]));
        assert_eq!(view.location(tx.hash()).unwrap(), Some(hash(&row["hash"])));
        assert_eq!(
            tx.transaction().view().fee(),
            &small_number(&observed["transaction_fee"])
        );
        assert_eq!(
            tx.transaction().view().nonce(),
            small_number(&observed["transaction_nonce"])
        );
        let mut previous = Hash256(micro.header.common.previous_hash);
        let key = Hash256(micro.header.common.previous_key_hash);
        let mut micro_index = 0;
        while previous != key {
            let Block::Micro(parent) = view.require_block(previous).unwrap() else {
                panic!("micro predecessor");
            };
            assert_eq!(parent.header.common.previous_key_hash, key.0);
            previous = Hash256(parent.header.common.previous_hash);
            micro_index += 1;
            assert!(micro_index <= 162);
        }
        assert_eq!(target["micro_index"], micro_index);
        verify_observation(view, row, observed, true);
        verify_observation(view, row, observed, false);
    }
}

#[test]
fn checked_mainnet_4214_anchor_executes_through_key_4714() {
    let expected = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_4714.json"),
        "4ac85a5af68c932373188153da69acbe1064ea39cc002f1337fd56eb520e7795",
    );
    assert_eq!(expected["network"], "ae_mainnet");
    assert_eq!(
        expected["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(
        expected["context_sha256"],
        "0778420153bfbfd90e6a942dbf3718f287bcdf87c91c8f72708258ab75e3691b"
    );
    let anchor = &expected["anchor"];
    assert_eq!(anchor["phase"], "anchor");
    assert_eq!(
        anchor["hash"],
        "d39cb156a23e1b9afe312539d81a5e865d4d21d11d11a8bd5d438d16e4d4a67f"
    );
    let rows = expanded_rows(&expected);
    assert_eq!(rows.len(), 662);
    assert_eq!(expected["counts"]["continuation_blocks"], rows.len());
    // The 651 distinct prior proof rows are a subset of the fixed 1085
    // context blocks. These are unique declared inputs, not prefix executions.
    assert!(1085 + rows.len() <= 5500);
    assert!(
        3100 + expected["counts"]["continuation_transactions"]
            .as_u64()
            .unwrap()
            <= 10_000
    );
    let raw = checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_4214.json"),
        "eac8575ae5493401a5e66466766efb79e9724c189302bafe380e5244467215d0",
    );
    let mut accounts: BTreeMap<_, _> = pairs(&raw["raw"]["trees"]["accounts"])
        .into_iter()
        .collect();
    let checked = seed::Checked::fixture_4214();
    let directory = Temp::new();
    checked.write_new(&directory.0);
    execution::configured(|config| {
        assert!(config.fate.is_some() && config.aevm.is_some());
        let mut db = Database::open(&directory.0, checked.identity().clone()).unwrap();
        checked.verify(&db);
        verify_row(&db, anchor);
        verify_history(&db, 3958);
        verify_boundary(&db, 4214);
        let targets = expected["targets"].as_array().unwrap();
        assert_eq!(targets.len(), 9);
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
                for observed in row["oracle_observations"].as_array().unwrap() {
                    verify_observation(&view, row, observed, true);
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
            verify_special(&db.view().unwrap(), row, targets);
            verify_history(&db, 3958);
            assert_eq!(db.view().unwrap().status().revision, index as u64 + 2);
            // Reopen after the first transition, every actual oracle operation, and closing key.
            let reopen = index == 0
                || !row["oracle_observations"].as_array().unwrap().is_empty()
                || index + 1 == rows.len();
            if reopen {
                let status = db.view().unwrap().status();
                drop(db);
                db = Database::open(&directory.0, checked.identity().clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events.reader().info().records, 0);
                verify_row(&db, row);
                verify_special(&db.view().unwrap(), row, targets);
                verify_history(&db, 3958);
                verify_boundary(&db, 4214);
                reopens += 1;
            }
            previous = row;
        }
        assert_eq!(
            (microblocks, transaction_hashes.len(), changes, reopens),
            (162, 2129, 986, 11)
        );
        assert_eq!(
            expected["counts"]["continuation_transactions"],
            transaction_hashes.len()
        );
        assert!(3100 + transaction_hashes.len() <= 10_000);
        assert_eq!(expected["counts"]["account_changes"], changes);
        assert_eq!(previous["kind"], "key");
        assert_eq!(previous["height"], 4714);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, 663);
        // Every original result must remain readable from the final reopened
        // database, including each historical state and transaction location.
        verify_stored_row(&view, anchor);
        for row in &rows {
            verify_stored_row(&view, row);
            verify_special(&view, row, targets);
        }
        assert_eq!(
            families,
            BTreeMap::from([
                ("aec_spend_tx", 2117),
                ("aeo_register_tx", 2),
                ("aeo_extend_tx", 3),
                ("aens_preclaim_tx", 1),
                ("aens_claim_tx", 1),
                ("aens_update_tx", 1),
                ("aeo_query_tx", 2),
                ("aeo_response_tx", 2),
            ])
        );
        assert_eq!(
            rows.iter()
                .map(|r| r["oracle_observations"].as_array().unwrap().len())
                .sum::<usize>(),
            9
        );
        assert_eq!(
            previous["hash"],
            "602b7dd985d703d993ce82488d556adc6ade6784f8e5801ab78d100886612dd2"
        );
        assert_eq!(
            previous["state"],
            "8387b437faa98d7fcc9090284712c4cfe825a126392af9ab093cc10acad681b4"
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
            .zip([935, 0, 1, 4, 5, 6, 11, 12])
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
        verify_boundary(&db, 4214);
        verify_history(&db, 3958);
    });
}
