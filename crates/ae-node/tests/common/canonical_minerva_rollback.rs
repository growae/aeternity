// Revert the canonical private chain to the last Roma microblock, then
// import the original Minerva suffix again from the reopened database.
use super::*;
use ae_chain::repository::rollback::Target;
use ae_storage::Database;

const ROMA: usize = 182;
const TIP: usize = 189;

fn check_history(db: &Database, rows: &[J], last: usize, changes: &[repo::Change]) {
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().tip, Some(hash(&rows[last]["hash"])));
    assert!(db.pool_view().unwrap().members(1).unwrap().is_empty());
    for change in changes {
        assert_eq!(view.event(change.revision).unwrap().as_ref(), Some(change));
    }
    for (i, row) in rows.iter().enumerate().skip(ROMA - 1) {
        let id = hash(&row["hash"]);
        let present = i <= last;
        assert_eq!(view.is_canonical(id).unwrap(), present);
        if present {
            // Includes the original eight collections, contract stores,
            // receipt bytes and gas, owner nonce and allocation recipient.
            verify(db, row);
        } else {
            assert!(view.block(id).unwrap().is_none());
            assert!(view.record(id).unwrap().is_none());
        }
        if row["kind"] == "key" {
            let height = row["height"].as_u64().unwrap();
            assert_eq!(view.canonical_key(height).unwrap(), present.then_some(id));
        }
        for receipt in row["receipts"].as_array().unwrap() {
            let tx = hash(&receipt["transaction_hash"]);
            assert_eq!(view.location(tx).unwrap(), present.then_some(id));
            assert_eq!(view.client_location(tx).unwrap(), present.then_some(id));
            assert_eq!(
                view.transaction(tx).unwrap().map(|value| value.encode()),
                present.then(|| bytes(&receipt["signed"]))
            );
        }
    }
    let trees = view
        .trees(hash(&rows[last]["hash"]), Default::default())
        .unwrap();
    let original = &rows[ROMA]["receipts"][0]["contract"];
    verify_contract(&trees, hash(&original["pubkey"]).0, original);
    let new = &rows[185]["receipts"][0]["contract"];
    let key = hash(&new["pubkey"]).0;
    if last == ROMA {
        assert!(!trees.contracts.is_contract(key).unwrap());
    } else {
        verify_contract(&trees, key, new);
    }
}

fn rollback(db: &Database, rows: &[J]) -> repo::Change {
    let old = db.view().unwrap();
    let target = hash(&rows[ROMA]["hash"]);
    let suffix = &rows[ROMA + 1..];
    let mut removed: Vec<_> = suffix.iter().map(|row| hash(&row["hash"])).collect();
    let detached = removed.iter().copied().rev().collect();
    removed.sort_unstable();
    let mut discarded: Vec<_> = [184usize, 185, 187]
        .map(|i| hash(&rows[i]["receipts"][0]["transaction_hash"]))
        .into();
    discarded.sort_unstable();
    let change = repo::Change {
        revision: old.status().revision + 1,
        inserted: None,
        removed,
        discarded,
        old_tip: Some(hash(&rows[TIP]["hash"])),
        new_tip: target,
        ancestor: Some(target),
        detached,
        attached: vec![],
        requeue: vec![],
        confirm: vec![],
    };
    let committed = db
        .rollback(Target::Micro(target), Default::default())
        .unwrap();
    assert_eq!(committed.change(), &change);
    assert!(old.event(change.revision).unwrap().is_none());
    // The old reader still observes all seven blocks and the second VM.
    for row in suffix {
        let id = hash(&row["hash"]);
        assert!(old.is_canonical(id).unwrap());
        assert_eq!(
            old.require_record(id).unwrap().roots.state.hash(),
            hash(&row["state"])
        );
    }
    let before = old
        .trees(hash(&rows[TIP]["hash"]), Default::default())
        .unwrap();
    snapshot(&before, &rows[TIP]["snapshot"]);
    change
}

#[tokio::test]
async fn roma_micro_rollback_reapplies_minerva_once_and_restores_aevm_receipts() {
    let input = include_bytes!("../fixtures/roma_minerva_canonical.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(input).0),
        "ada55229671b469190db2d2f9015102b77d2f5d803ff324e3973d3edd03a16f5"
    );
    let (lab, specification, fixture) = Box::pin(replay_phases(
        serde_json::from_slice(input).unwrap(),
        Protocol::Minerva,
        0,
        None,
        false,
    ))
    .await;
    let rows = fixture["blocks"].as_array().unwrap();
    assert_eq!(rows.len(), TIP + 1);
    assert_eq!(rows[ROMA]["kind"], "micro");
    assert_eq!(rows[ROMA]["height"], 180);
    assert_eq!(rows[ROMA]["owner"]["nonce"], 2);
    assert_eq!(rows[ROMA]["preset"]["balance"], "777");
    assert_eq!(rows[183]["protocol"], 2);
    assert_eq!(rows[184]["hash"], fixture["negative"]["after_hash"]);
    let once = number(&fixture["assets"]["allocation"]).add(&777.into());
    for row in &rows[ROMA + 1..] {
        assert_eq!(number(&row["preset"]["balance"]), once);
    }

    let mut changes = Vec::new();
    let mut status = None;
    for restoring in [false, true] {
        let (prepared, settings) = prepared(&lab, Protocol::Minerva, &specification);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        let execution = prepared.configured().execution().execution().clone();
        if let Some(previous) = status {
            assert_eq!(db.view().unwrap().status(), previous);
        }
        assert_eq!(db.events().info().records, 0);
        check_history(&db, rows, if restoring { ROMA } else { TIP }, &changes);
        let running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let result = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            if restoring {
                for (i, row) in rows.iter().enumerate().skip(ROMA + 1) {
                    let change = import(&handle, &db, row).await;
                    assert!(change.detached.is_empty() && change.requeue.is_empty());
                    let id = hash(&row["hash"]);
                    assert_eq!(change.attached, [id]);
                    let confirmed: Vec<_> = row["receipts"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|receipt| (hash(&receipt["transaction_hash"]), id))
                        .collect();
                    assert_eq!(change.confirm, confirmed);
                    changes.push(change);
                    if i == 184 {
                        refused(&db, &execution, &fixture["negative"]);
                    }
                }
            } else {
                // The configured owner closes the writer during shutdown.
                changes.push(rollback(&db, rows));
            }
            check_history(&db, rows, if restoring { TIP } else { ROMA }, &changes);
        })
        .catch_unwind()
        .await;
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        drop((exit, handle, execution));
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        status = Some(db.view().unwrap().status());
        drop(db);
        assert!(weak.upgrade().is_none());
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }
    assert_eq!(changes.len(), 8);
    let (reopened, _) = prepared(&lab, Protocol::Minerva, &specification);
    let db = reopened.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), status.unwrap());
    assert_eq!(db.events().info().records, 0);
    check_history(db, rows, TIP, &changes);
}
