// Replace one private Ceres suffix, cut it at the same key and restore the
// original. Both branches include microblocks at the cut height itself.
#[path = "canonical_ceres_competition.rs"]
mod competition;
use super::*;
use ae_chain::repository::rollback::Target;
use ae_storage::Database;
use std::collections::BTreeSet;

const CUT: usize = 249;
const BASE: (&str, &str) = (
    include_str!("../fixtures/lima_iris_ceres_canonical.json"),
    "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
);

fn key(rows: &[J], height: u64) -> Option<Hash256> {
    rows[CUT..]
        .iter()
        .find(|row| row["kind"] == "key" && row["height"] == height)
        .map(|row| hash(&row["hash"]))
}

fn transaction_hashes(row: &J) -> Vec<Hash256> {
    match block(row) {
        Block::Key(_) => vec![],
        Block::Micro(m) => m.transactions.iter().map(|tx| tx.hash()).collect(),
    }
}

fn cut(db: &Database, rows: &[J]) -> repo::Change {
    let old = db.view().unwrap();
    let root = hash(&rows[CUT]["hash"]);
    let suffix = &rows[CUT + 1..];
    let mut removed: Vec<_> = suffix.iter().map(|row| hash(&row["hash"])).collect();
    let detached = removed.iter().copied().rev().collect();
    removed.sort_unstable();
    let mut discarded: Vec<_> = suffix.iter().flat_map(transaction_hashes).collect();
    discarded.sort_unstable();
    let expected = repo::Change {
        revision: old.status().revision + 1,
        inserted: None,
        removed,
        discarded,
        old_tip: Some(hash(&rows.last().unwrap()["hash"])),
        new_tip: root,
        ancestor: Some(root),
        detached,
        attached: vec![],
        requeue: vec![],
        confirm: vec![],
    };
    let committed = db.rollback(Target::Key(root), Default::default()).unwrap();
    assert_eq!(committed.change(), &expected);
    assert!(old.event(expected.revision).unwrap().is_none());
    let view = db.view().unwrap();
    for id in &expected.removed {
        assert!(old.is_canonical(*id).unwrap());
        assert!(view.block(*id).unwrap().is_none());
        assert!(view.record(*id).unwrap().is_none());
        assert!(!view.is_canonical(*id).unwrap());
    }
    for tx in &expected.discarded {
        assert!(old.client_location(*tx).unwrap().is_some());
        assert!(view.client_location(*tx).unwrap().is_none());
        assert!(view.transaction(*tx).unwrap().is_none());
    }
    expected
}

fn histories() -> (J, J) {
    let maps = super::fixture([
        BASE,
        (
            include_str!("../fixtures/ceres_shared_maps_canonical_tail.json"),
            "54202a1ef3cb25b94782847e1c6a020bc6cfeb7a2a2787b16f6cc7ae575114cf",
        ),
    ]);
    let naming = naming_fixture(
        BASE.0,
        BASE.1,
        include_str!("../fixtures/ceres_naming_canonical_tail.json"),
        "c51a54b564053d9e42a4b104579ef25a57f19523a8aafbf1083b8ec7b1cf34b7",
    );
    (maps, naming)
}

async fn run(profile: usize) {
    let (maps, naming) = histories();
    let (lab, specification, maps) =
        Box::pin(replay_phases(maps, Protocol::Ceres, profile, None, false)).await;
    let original = maps["blocks"].as_array().unwrap().as_slice();
    let sibling = naming["blocks"].as_array().unwrap().as_slice();
    assert_eq!(original[CUT], sibling[CUT]);
    assert_eq!(original[CUT]["height"], 200);
    assert_eq!(original[CUT]["kind"], "key");
    assert_eq!((original.len(), sibling.len()), (439, 266));

    let pairs = [201, 202, 203].map(|h| {
        let a = key(original, h).unwrap();
        let b = key(sibling, h).unwrap();
        assert_ne!(a, b);
        (h, [a, b])
    });
    let original_end = key(original, 383).unwrap();
    let sibling_end = key(sibling, 203).unwrap();
    let observe = |db: &Database, rows: &[J], second_cut: bool| {
        let view = db.view().unwrap();
        let row = rows.last().unwrap();
        assert_eq!(view.status().tip, Some(hash(&row["hash"])));
        let height = row["height"].as_u64().unwrap();
        let live = key(rows, height).unwrap();
        assert_eq!(view.chain_ends(1).unwrap(), [live]);
        assert_eq!(view.canonical_key(height).unwrap(), Some(live));
        assert_eq!(view.canonical_key(height + 1).unwrap(), None);
        // Original GetChainEnds retains 383 throughout, and the naming
        // tip after the second cut. Mnesia's encounter order can differ.
        let mut markers = BTreeSet::from([original_end]);
        if second_cut {
            markers.insert(sibling_end);
        }
        if height > 200 {
            markers.insert(live);
        }
        let visible = view.client_chain_ends(markers.len()).unwrap();
        assert_eq!(visible, markers.into_iter().collect::<Vec<_>>());
        for id in visible {
            assert_eq!(view.header(id).unwrap().is_some(), id == live);
        }
        for (h, choices) in pairs {
            let selected = key(rows, h);
            assert_eq!(view.canonical_key(h).unwrap(), selected);
            for id in choices {
                assert_eq!(view.header(id).unwrap().is_some(), selected == Some(id));
                assert_eq!(view.is_canonical(id).unwrap(), selected == Some(id));
            }
        }
    };
    let inventory = |db: &Database, rows: &[J], changes: &[repo::Change]| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        assert!(db.pool_view().unwrap().members(1).unwrap().is_empty());
        for change in changes {
            assert_eq!(view.event(change.revision).unwrap().as_ref(), Some(change));
        }
        super::super::verify(db, rows.last().unwrap());
        for branch in [original, sibling] {
            let present = branch.last().unwrap()["hash"] == rows.last().unwrap()["hash"];
            for row in &branch[CUT + 1..] {
                let id = hash(&row["hash"]);
                assert_eq!(view.record(id).unwrap().is_some(), present);
                assert_eq!(view.is_canonical(id).unwrap(), present);
                if let Block::Micro(m) = block(row) {
                    for tx in m.transactions {
                        assert_eq!(
                            view.client_location(tx.hash()).unwrap(),
                            present.then_some(id)
                        );
                        assert_eq!(
                            view.transaction(tx.hash()).unwrap().map(|t| t.encode()),
                            present.then(|| tx.encode())
                        );
                    }
                }
            }
        }
        let head = hash(&rows.last().unwrap()["hash"]);
        if head == sibling_end {
            naming::verify(db, &naming);
        } else if head == original_end {
            super::verify(db, &maps);
        } else {
            assert_eq!(head, hash(&original[CUT]["hash"]));
        }
    };

    let mut active = original;
    let mut changes = Vec::new();
    let mut previous = None;
    let mut second_cut = false;
    for (branch, rollback) in [
        (original, true),
        (sibling, false),
        (sibling, true),
        (original, false),
    ] {
        let (prepared, settings) = prepared(&lab, Protocol::Ceres, &specification);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        if let Some(status) = previous {
            assert_eq!(db.view().unwrap().status(), status);
        }
        assert_eq!(db.events().info().records, 0);
        observe(&db, active, second_cut);
        inventory(&db, active, &changes);
        if rollback {
            second_cut = hash(&branch.last().unwrap()["hash"]) == sibling_end;
            active = &branch[..=CUT];
        } else {
            active = branch;
        }
        let running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let result = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            if rollback {
                changes.push(cut(&db, branch));
                observe(&db, active, second_cut);
            } else {
                for (i, row) in branch.iter().enumerate().skip(CUT + 1) {
                    let change = import(&handle, &db, row).await;
                    let id = hash(&row["hash"]);
                    assert_eq!(change.attached, [id]);
                    assert!(change.detached.is_empty() && change.requeue.is_empty());
                    let confirmed: Vec<_> = transaction_hashes(row)
                        .into_iter()
                        .map(|tx| (tx, id))
                        .collect();
                    assert_eq!(change.confirm, confirmed);
                    changes.push(change);
                    observe(&db, &branch[..=i], second_cut);
                }
            }
            inventory(&db, active, &changes);
        })
        .catch_unwind()
        .await;
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        drop((exit, handle));
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        previous = Some(db.view().unwrap().status());
        drop(db);
        assert!(weak.upgrade().is_none());
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }
    assert_eq!(changes.len(), 207);
    let (reopened, _) = prepared(&lab, Protocol::Ceres, &specification);
    let db = reopened.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), previous.unwrap());
    assert_eq!(db.events().info().records, 0);
    observe(db, original, true);
    inventory(db, original, &changes);
}

#[tokio::test]
async fn ceres_naming_branch_replacement_survives_reopen_profile_0() {
    run(0).await;
}

#[tokio::test]
async fn ceres_naming_branch_replacement_survives_reopen_profile_1() {
    run(1).await;
}
