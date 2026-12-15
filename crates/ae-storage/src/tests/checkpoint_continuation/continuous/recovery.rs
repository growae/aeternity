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
    assert_eq!((rows.len(), changes, touched.len()), (52, 82, 21));
    assert_eq!(view.status().tip, Some(parent));
}

pub(super) fn rollback_and_reapply(
    mut db: Database,
    directory: &Temp,
    identity: Identity,
    rows: &[J],
) {
    // There are seven micros in generation 7019. Rolling back to the
    // height retains them off the canonical path. A key hash removes them
    // and a micro hash retains only the path ending at that micro.
    let key = hash(&rows[6]["hash"]);
    let micro = hash(&rows[7]["hash"]);
    let Block::Micro(first) = block(&rows[7]) else {
        panic!()
    };
    assert_eq!(first.header.common.height, 7019);
    assert_eq!(first.header.common.previous_hash, key.0);
    assert_eq!(first.header.common.previous_key_hash, key.0);
    assert_eq!(first.transactions.len(), 349);
    for target in [Target::Micro(micro), Target::Height(7019), Target::Key(key)] {
        db = round_trip(db, directory, &identity, rows, target);
    }
}

fn round_trip(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    target: Target,
) -> Database {
    let (canonical, retained, discarded) = match target {
        Target::Micro(_) => (8, 0, 1679),
        Target::Height(_) => (7, 7, 22),
        Target::Key(_) => (7, 0, 2028),
    };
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
    let short = repo::rollback::Limits {
        ancestry: suffix.len() - 1,
        ..Default::default()
    };
    assert!(matches!(
        db.rollback(target, short),
        Err(Failure::Repository(Error::ResourceLimit))
    ));
    assert_eq!(db.view().unwrap().status(), original);
    assert_eq!(reader.cursor(), cursor);
    assert!(reader.after(&cursor, 1).unwrap().records.is_empty());

    let outcome = db
        .rollback(
            target,
            repo::rollback::Limits {
                ancestry: suffix.len(),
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
        assert_eq!(view.chain_ends(2).unwrap(), [hash(&rows[6]["hash"])]);
        view.verify_tip().unwrap();
        for row in keep {
            check_stored(&view, row, &block(row));
        }
        for h in 7020..=7045 {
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
