// Reopen a captured private chain, roll back to its final pre-fork
// microblock, then import the original suffix from the reopened database.
use super::*;
use ae_chain::repository::rollback::Target;
use ae_storage::Database;

const ROMA: usize = 182;
const TIP: usize = 189;

fn last_key(rows: &[J]) -> Hash256 {
    hash(&rows.iter().rev().find(|row| row["kind"] == "key").unwrap()["hash"])
}

// In this linear fixture every rollback retains the old terminal marker.
// A later key adds itself and unmarks only its direct key predecessor.
fn check_ends(db: &Database, current: Hash256, original: Hash256, inserted_key: bool) {
    let view = db.view().unwrap();
    assert_eq!(view.chain_ends(1).unwrap(), [current]);
    let mut expected = vec![original];
    if inserted_key && current != original {
        expected.push(current);
        expected.sort_unstable();
    }
    assert_eq!(view.client_chain_ends(expected.len()).unwrap(), expected);
    assert!(view.header(current).unwrap().is_some());
    assert_eq!(
        view.header(original).unwrap().is_some(),
        current == original
    );
}

// Receipts cover only ordinary contract transactions. For histories with
// wrappers or funding Spends use the original list of signed outer transactions.
fn observations(row: &J) -> &[J] {
    row.get("transaction_observations")
        .unwrap_or(&row["receipts"])
        .as_array()
        .unwrap()
}

pub(super) fn check_history(
    db: &Database,
    rows: &[J],
    boundary: usize,
    last: usize,
    changes: &[repo::Change],
) {
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().tip, Some(hash(&rows[last]["hash"])));
    assert!(db.pool_view().unwrap().members(1).unwrap().is_empty());
    for change in changes {
        assert_eq!(view.event(change.revision).unwrap().as_ref(), Some(change));
    }
    for (i, row) in rows.iter().enumerate().skip(boundary - 1) {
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
        for observation in observations(row) {
            let tx = hash(&observation["transaction_hash"]);
            assert_eq!(view.location(tx).unwrap(), present.then_some(id));
            assert_eq!(view.client_location(tx).unwrap(), present.then_some(id));
            assert_eq!(
                view.transaction(tx).unwrap().map(|value| value.encode()),
                present.then(|| bytes(&observation["signed"]))
            );
        }
    }
}

fn minerva_contracts(db: &Database, fixture: &J, last: usize) {
    let rows = &fixture["blocks"];
    let view = db.view().unwrap();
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

pub(super) fn rollback(db: &Database, rows: &[J], boundary: usize) -> repo::Change {
    let old = db.view().unwrap();
    let target = hash(&rows[boundary]["hash"]);
    // A hash target deletes later micros at the same height. A height
    // target would retain those blocks and their client locations.
    let request = match rows[boundary]["kind"].as_str().unwrap() {
        "micro" => Target::Micro(target),
        "key" => Target::Key(target),
        other => panic!("unexpected rollback block {other}"),
    };
    let suffix = &rows[boundary + 1..];
    let mut removed: Vec<_> = suffix.iter().map(|row| hash(&row["hash"])).collect();
    let detached = removed.iter().copied().rev().collect();
    removed.sort_unstable();
    let mut discarded: Vec<_> = suffix
        .iter()
        .flat_map(observations)
        .map(|observation| hash(&observation["transaction_hash"]))
        .collect();
    let tip = rows.last().unwrap();
    discarded.sort_unstable();
    let change = repo::Change {
        revision: old.status().revision + 1,
        inserted: None,
        removed,
        discarded,
        old_tip: Some(hash(&tip["hash"])),
        new_tip: target,
        ancestor: Some(target),
        detached,
        attached: vec![],
        requeue: vec![],
        confirm: vec![],
    };
    // A short ancestry budget must not publish a partial rollback.
    let cursor = db.events().cursor();
    let short = repo::rollback::Limits {
        ancestry: suffix.len() - 1,
        ..Default::default()
    };
    assert!(matches!(
        db.rollback(request, short),
        Err(repo::rollback::Failure::Repository(
            repo::Error::ResourceLimit
        ))
    ));
    let unchanged = db.view().unwrap();
    assert_eq!(unchanged.status(), old.status());
    assert!(unchanged.event(change.revision).unwrap().is_none());
    assert_eq!(db.events().cursor(), cursor);
    drop(unchanged);
    let committed = db.rollback(request, Default::default()).unwrap();
    assert_eq!(committed.change(), &change);
    assert!(old.event(change.revision).unwrap().is_none());
    // The old reader still observes the complete pre-rollback state.
    for row in suffix {
        let id = hash(&row["hash"]);
        assert!(old.is_canonical(id).unwrap());
        assert_eq!(
            old.require_record(id).unwrap().roots.state.hash(),
            hash(&row["state"])
        );
    }
    let before = old.trees(hash(&tip["hash"]), Default::default()).unwrap();
    snapshot(&before, &tip["snapshot"]);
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

    assert_eq!(
        (ROMA + 1..=TIP)
            .filter(|&i| rows[i]["kind"] == "micro")
            .collect::<Vec<_>>(),
        [184, 185, 187]
    );
    replay_suffix(
        &(lab, specification, fixture),
        Protocol::Minerva,
        ROMA,
        1,
        minerva_contracts,
    )
    .await;
}

pub(super) fn replay_suffix(
    chain: &(Lab, Specification, J),
    protocol: Protocol,
    boundary: usize,
    expected_refusals: usize,
    check_contracts: fn(&Database, &J, usize),
) -> impl Future<Output = ()> {
    replay_rows(
        chain,
        protocol,
        chain.2["blocks"].as_array().unwrap(),
        boundary,
        expected_refusals,
        check_contracts,
    )
}

pub(super) async fn replay_rows(
    (lab, specification, fixture): &(Lab, Specification, J),
    protocol: Protocol,
    rows: &[J],
    boundary: usize,
    expected_refusals: usize,
    check_contracts: fn(&Database, &J, usize),
) {
    let tip = rows.len() - 1;
    let terminal = last_key(rows);
    let retained = last_key(&rows[..=boundary]);
    let check = |db: &Database, last, changes: &[repo::Change]| {
        check_history(db, rows, boundary, last, changes);
        check_ends(
            db,
            if last == tip { terminal } else { retained },
            terminal,
            false,
        );
        check_contracts(db, fixture, last);
    };
    let mut changes = Vec::new();
    let mut status = None;
    for restoring in [false, true] {
        let (prepared, settings) = prepared(lab, protocol, specification);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        let execution = prepared.configured().execution().execution().clone();
        if let Some(previous) = status {
            assert_eq!(db.view().unwrap().status(), previous);
        }
        assert_eq!(db.events().info().records, 0);
        check(&db, if restoring { boundary } else { tip }, &changes);
        let running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let result = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            if restoring {
                // Check direct execution on both sides of the same fork.
                // These rejected transactions never enter the pool.
                let mut refusals = 0;
                let mut check_versions = |row: &J| {
                    let extra = fixture["additional_negatives"]
                        .as_array()
                        .into_iter()
                        .flatten();
                    for negative in std::iter::once(&fixture["negative"]).chain(extra) {
                        if negative["after_hash"] == row["hash"] {
                            refused(&db, &execution, negative);
                            refusals += 1;
                        }
                    }
                };
                check_versions(&rows[boundary]);
                let mut latest = None;
                for row in &rows[boundary + 1..] {
                    let change = import(&handle, &db, row).await;
                    assert!(change.detached.is_empty() && change.requeue.is_empty());
                    let id = hash(&row["hash"]);
                    assert_eq!(change.attached, [id]);
                    let confirmed: Vec<_> = observations(row)
                        .iter()
                        .map(|observation| (hash(&observation["transaction_hash"]), id))
                        .collect();
                    assert_eq!(change.confirm, confirmed);
                    changes.push(change);
                    if row["kind"] == "key" {
                        latest = Some(id);
                    }
                    check_ends(&db, latest.unwrap_or(retained), terminal, latest.is_some());
                    check_versions(row);
                }
                assert_eq!(refusals, expected_refusals);
            } else {
                // The configured owner closes the writer during shutdown.
                changes.push(rollback(&db, rows, boundary));
            }
            check(&db, if restoring { tip } else { boundary }, &changes);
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
    assert_eq!(changes.len(), rows.len() - boundary);
    let (reopened, _) = prepared(lab, protocol, specification);
    let db = reopened.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), status.unwrap());
    assert_eq!(db.events().info().records, 0);
    check(db, tip, &changes);
}
