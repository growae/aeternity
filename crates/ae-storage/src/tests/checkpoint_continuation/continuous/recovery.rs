use super::*;
use ae_chain::publication::{Effect, Origin};
use repo::rollback::{Failure, Target};

// The native continuation records only the changed accounts. Check the
// complete account tree after each step against the previous tree plus
// those changes, including the delayed rewards on otherwise empty keys.
pub(super) fn check_accounts(view: &repo::View<Snapshot<'_>>, rows: &[J]) {
    let mut parent = view.canonical_key(7013).unwrap().unwrap();
    let initial = view.trees(parent, Default::default()).unwrap();
    let mut accounts = BTreeMap::from_iter(continuation::entries(initial.accounts.tree()));
    assert_eq!(accounts.len(), 1915);
    let mut changes = 0;
    let mut touched = BTreeSet::new();
    for (i, row) in rows.iter().enumerate() {
        if i == 26 {
            assert_eq!(Some(parent), view.canonical_key(7029).unwrap());
            assert_eq!((changes, touched.len()), (47, 15));
        }
        if i == 52 {
            assert_eq!(Some(parent), view.canonical_key(7045).unwrap());
            assert_eq!((changes, touched.len()), (82, 21));
            assert_eq!(accounts.len(), 1915);
        }
        if i == 96 {
            assert_eq!(Some(parent), view.canonical_key(7061).unwrap());
            assert_eq!((changes, touched.len()), (158, 27));
            assert_eq!(accounts.len(), 1917);
        }
        if i == 128 {
            assert_eq!(Some(parent), view.canonical_key(7077).unwrap());
            assert_eq!((changes, touched.len()), (207, 29));
            assert_eq!(accounts.len(), 1917);
        }
        if i == 157 {
            assert_eq!(Some(parent), view.canonical_key(7093).unwrap());
            assert_eq!((changes, touched.len()), (253, 33));
            assert_eq!(accounts.len(), 1919);
        }
        if i == 243 {
            assert_eq!(Some(parent), view.canonical_key(7102).unwrap());
            assert_eq!((changes, touched.len()), (575, 39));
            assert_eq!(accounts.len(), 1921);
        }
        if i == 402 {
            assert_eq!(Some(parent), view.canonical_key(7106).unwrap());
            assert_eq!((changes, touched.len()), (1196, 39));
            assert_eq!(accounts.len(), 1921);
        }
        let id = hash(&row["hash"]);
        let header = view.require_header(id).unwrap();
        assert_eq!(header.common().previous_hash, parent.0);
        let before = view.trees(parent, Default::default()).unwrap();
        let after = view.trees(id, Default::default()).unwrap();
        for delta in row["accounts"].as_array().unwrap() {
            let key = &delta["key"];
            touched.insert(bytes(key));
            continuation::account(&before.accounts, key, &delta["before"]);
            continuation::account(&after.accounts, key, &delta["after_state"]);
        }
        changes += continuation::advance_accounts(&mut accounts, row);
        assert!(
            accounts
                .iter()
                .eq(continuation::entries(after.accounts.tree())
                    .iter()
                    .map(|(key, value)| (key, value)))
        );
        parent = id;
    }
    assert_eq!((rows.len(), changes, touched.len()), (597, 1965, 39));
    assert_eq!(accounts.len(), 1921);
    check_creation(view, &rows[56], &rows[57]);
    assert_eq!(view.status().tip, Some(parent));
}

// The init call is only present before the next key prunes calls.
// Recheck the historical microstate after each rollback and reopen.
fn check_creation(view: &repo::View<Snapshot<'_>>, created: &J, next: &J) {
    assert_eq!(created["height"], 7048);
    assert_eq!(created["kind"], "micro");
    assert_eq!(created["fees"], "1655760");
    assert_eq!(next["height"], 7049);
    assert_eq!(next["kind"], "key");
    assert_eq!(next["fees"], "1655953");
    let [receipt] = created["contract_receipts"].as_array().unwrap().as_slice() else {
        panic!("expected one initialization receipt");
    };
    let tx = hash(&receipt["transaction_hash"]);
    assert_eq!(view.location(tx).unwrap(), Some(hash(&created["hash"])));
    let expected = &receipt["contract"];
    let key = hash(&expected["pubkey"]).0;
    let id = hash(&receipt["id"]).0;
    for (row, pruned) in [(next, true), (created, false)] {
        let state = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let (loaded, code) = state
            .contracts
            .lookup_with_code(key, Default::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            loaded.contract.serialize().unwrap(),
            bytes(&expected["encoded"])
        );
        assert_eq!(loaded.contract.deposit, 4u64.into());
        assert_eq!(
            (loaded.contract.version.vm, loaded.contract.version.abi),
            (1, 1)
        );
        assert_eq!(code, bytes(&expected["code"]));
        let store = loaded.store.unwrap().contents().unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(
            store.into_iter().collect::<continuation::Pairs>(),
            continuation::pairs(&expected["store"])
        );
        let account = state
            .accounts
            .lookup(ae_types::AccountPublicKey(key))
            .unwrap()
            .unwrap();
        assert_eq!(account.balance(), &Unsigned::from(1u64));
        assert_eq!(account.nonce(), &Unsigned::from(0u64));
        let call = state.calls.lookup(&key, id).unwrap();
        if pruned {
            assert!(call.is_none());
            assert!(continuation::entries(state.calls.tree()).is_empty());
        } else {
            let call = call.unwrap();
            assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
            assert_eq!(call.id, id);
            assert_eq!(call.contract, key);
            assert_eq!(call.caller.value, loaded.contract.owner.0);
            assert_eq!(call.nonce, 1u64.into());
            assert_eq!(call.height, 7048u64.into());
            assert_eq!(call.gas_used, 193u64.into());
            assert_eq!(call.gas_price, 1u64.into());
            assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
            assert!(call.return_value.is_empty() && call.log.is_empty());
        }
    }
}

pub(super) fn rollback_and_reapply(
    mut db: Database,
    directory: &Temp,
    identity: Identity,
    rows: &[J],
) {
    // Cross contract creation and stop within seven dense spend generations.
    // Key and micro hash targets scan the entire target height. Height
    // targets keep those micros on disk but detach them from the chain.
    for (key_index, height, micro_index, micro_discard, height_discard, key_discard, retained) in [
        (6, 7019, 7, 31283, 29626, 31632, 7),
        (127, 7077, 135, 25268, 25057, 28060, 9),
        (159, 7096, 162, 24006, 22544, 25053, 39),
        (203, 7101, 209, 20450, 18916, 22544, 38),
        (242, 7102, 247, 17171, 11100, 18916, 155),
        (401, 7106, 408, 8657, 2452, 11100, 154),
        (556, 7107, 558, 1754, 0, 2452, 39),
    ] {
        let key = hash(&rows[key_index]["hash"]);
        let micro = hash(&rows[micro_index]["hash"]);
        let Block::Micro(selected) = block(&rows[micro_index]) else {
            panic!()
        };
        assert_eq!(selected.header.common.height, height);
        assert_eq!(
            selected.header.common.previous_hash,
            hash(&rows[micro_index - 1]["hash"]).0
        );
        assert_eq!(selected.header.common.previous_key_hash, key.0);
        assert_eq!(selected.transactions.len(), 349);
        for (target, expected) in [
            (Target::Micro(micro), (micro_index + 1, 0, micro_discard)),
            (
                Target::Height(height),
                (key_index + 1, retained, height_discard),
            ),
            (Target::Key(key), (key_index + 1, 0, key_discard)),
        ] {
            db = round_trip(
                db,
                directory,
                &identity,
                rows,
                target,
                expected,
                key_discard,
            );
        }
    }
}

fn round_trip(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    target: Target,
    (canonical, retained, discarded): (usize, usize, usize),
    transaction_budget: usize,
) -> Database {
    let (keep, suffix) = rows.split_at(canonical);
    let (off_chain, removed) = suffix.split_at(retained);
    let id = hash(&keep.last().unwrap()["hash"]);
    let removed_transactions: BTreeSet<_> = removed
        .iter()
        .flat_map(|row| match block(row) {
            Block::Micro(m) => m
                .transactions
                .into_iter()
                .map(|tx| tx.hash())
                .collect::<Vec<_>>(),
            Block::Key(_) => vec![],
        })
        .collect();
    assert_eq!(removed_transactions.len(), discarded);

    let (old, cursor) = db.event_snapshot().unwrap();
    let reader = db.events();
    let original = old.status();
    for short in [
        repo::rollback::Limits {
            ancestry: suffix.len() - 1,
            ..Default::default()
        },
        repo::rollback::Limits {
            transactions: transaction_budget - 1,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            db.rollback(target, short),
            Err(Failure::Repository(Error::ResourceLimit))
        ));
        assert_eq!(db.view().unwrap().status(), original);
        assert_eq!(reader.cursor(), cursor);
        assert!(reader.after(&cursor, 1).unwrap().records.is_empty());
    }
    let outcome = db
        .rollback(
            target,
            repo::rollback::Limits {
                ancestry: suffix.len(),
                transactions: transaction_budget,
                ..Default::default()
            },
        )
        .unwrap();
    let change = outcome.change();
    assert_eq!(change.inserted, None);
    assert!(change.confirm.is_empty());
    let batch = reader.after(&cursor, 1).unwrap();
    assert_eq!(batch.records.len(), 1);
    assert_eq!(batch.cursor.revision(), change.revision);
    let event = &batch.records[0];
    assert_eq!(event.change(), change);
    assert_eq!(event.context().origin, Origin::Rollback);
    assert!(event.body().is_none());
    assert_eq!(
        event.effects().collect::<Vec<_>>(),
        [Effect::Reverted(change)]
    );
    assert_eq!(change.old_tip, original.tip);
    assert_eq!(change.new_tip, id);
    assert_eq!(change.ancestor, Some(id));
    assert_eq!(change.revision, original.revision + 1);
    assert!(change.attached.is_empty() && change.requeue.is_empty());
    let detached: Vec<_> = suffix.iter().rev().map(|row| hash(&row["hash"])).collect();
    assert_eq!(change.detached, detached);
    assert_eq!(
        change.removed,
        BTreeSet::from_iter(removed.iter().map(|row| hash(&row["hash"])))
            .into_iter()
            .collect::<Vec<_>>()
    );
    assert_eq!(
        change.discarded,
        removed_transactions.iter().copied().collect::<Vec<_>>()
    );
    for row in suffix {
        check_stored(&old, row, &block(row));
    }
    let rolled = db.view().unwrap().status();
    assert_eq!(rolled.tip, Some(id));
    assert_eq!(rolled.revision, change.revision);
    assert!(old.event(change.revision).unwrap().is_none());
    drop(old);
    drop(db);
    assert!(reader.info().closed);

    let db = Database::open(&directory.0, identity.clone()).unwrap();
    {
        let view = db.view().unwrap();
        assert_eq!(view.status(), rolled);
        assert_eq!(view.event(rolled.revision).unwrap().as_ref(), Some(change));
        assert!(matches!(
            db.events().after(&batch.cursor, 1),
            Err(crate::events::Error::WrongSource)
        ));
        assert_eq!(db.events().info().status, rolled);
        let key = keep.iter().rev().find(|r| r["kind"] == "key").unwrap();
        assert_eq!(view.chain_ends(2).unwrap(), [hash(&key["hash"])]);
        view.verify_tip().unwrap();
        for row in keep {
            check_stored(&view, row, &block(row));
        }
        for h in key["height"].as_u64().unwrap() + 1..=7108 {
            assert_eq!(view.canonical_key(h).unwrap(), None);
        }
        // The original height rollback leaves location rows pointing at
        // detached micros. Rust keeps the signed bytes and clears the
        // canonical locations until the branch is selected again.
        for row in off_chain {
            let h = hash(&row["hash"]);
            assert!(!view.is_canonical(h).unwrap());
            assert_eq!(view.require_record(h).unwrap().roots, roots(row));
            assert_eq!(
                view.require_block(h).unwrap().encode().unwrap(),
                bytes(&row["block"])
            );
            let Block::Micro(m) = block(row) else {
                panic!()
            };
            for tx in m.transactions {
                assert!(view.location(tx.hash()).unwrap().is_none());
                assert_eq!(
                    view.transaction(tx.hash()).unwrap().unwrap().encode(),
                    tx.encode()
                );
            }
        }
        for row in removed {
            let hash = hash(&row["hash"]);
            assert!(view.block(hash).unwrap().is_none());
            assert!(view.record(hash).unwrap().is_none());
        }
        for tx in removed_transactions {
            assert!(view.location(tx).unwrap().is_none());
            assert!(view.transaction(tx).unwrap().is_none());
        }
    }
    continuation::verify_history(&db, 0);
    execution::configured(|config| {
        let rules = execution::rules();
        let mut expected = off_chain
            .iter()
            .map(|row| hash(&row["hash"]))
            .collect::<Vec<_>>();
        for row in removed {
            let candidate = block(row);
            let update =
                ledger::prepare(&db.view().unwrap(), &candidate, config, &rules, limits()).unwrap();
            let committed = db.commit(update).unwrap();
            let change = committed.change();
            expected.push(hash(&row["hash"]));
            assert_eq!(change.attached, expected);
            let view = db.view().unwrap();
            let mut confirmed = Vec::new();
            for &h in expected.iter().rev() {
                if let Block::Micro(m) = view.require_block(h).unwrap() {
                    confirmed.extend(m.transactions.iter().map(|tx| (tx.hash(), h)));
                }
            }
            assert_eq!(change.confirm, confirmed);
            expected.clear();
            assert!(change.detached.is_empty());
            check_stored(&db.view().unwrap(), row, &candidate);
        }
    });
    drop(db);

    let db = Database::open(&directory.0, identity.clone()).unwrap();
    let view = db.view().unwrap();
    assert_eq!(
        view.status().revision,
        rolled.revision + removed.len() as u64
    );
    assert_eq!(view.status().tip, original.tip);
    assert_eq!(view.event(rolled.revision).unwrap().as_ref(), Some(change));
    assert_eq!(db.events().info().status, view.status());
    assert_eq!(view.chain_ends(2).unwrap(), [original.tip.unwrap()]);
    view.verify_tip().unwrap();
    continuation::verify_history(&db, 0);
    for row in rows {
        check_stored(&view, row, &block(row));
    }
    check_accounts(&view, rows);
    drop(view);
    db
}
