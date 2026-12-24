use super::*;
pub(super) mod after_mixed;
pub(super) mod batches;
mod busy;
mod channel_create;
pub(super) mod consecutive;
pub(super) mod existing_recipient;
pub(super) mod generations;
mod interrupted;
pub(super) mod issuance;
pub(super) mod maturity;
pub(super) mod nonce_boundary;
pub(super) mod payouts;
pub(super) mod pending_issuance;
pub(super) mod pooled_credits;
mod prefixes;
pub(super) mod rounding;
pub(super) mod selected;
pub(super) mod self_payments;
pub(super) mod settlement;
pub(super) mod zero_then_spend;
use repo::rollback::Target;

const START: u64 = 7353;
const CHECKPOINTS: [(u64, &str); 5] = [
    (
        7359,
        "48e9fb060389dd08b781b004847966f244b9fc87f3385899a819ed179c19b7ff",
    ),
    (
        7363,
        "c06f10f4a1ab439ce141fba367cb52a9bb0ce3a63b8936422b8630ec87b52e51",
    ),
    (
        7406,
        "869fc244187b6b95125049bd2603df9f0b4d28920e709b4da30c6d619bebbc75",
    ),
    (
        7468,
        "fbaf8c20928a7dde0060f9802ed5f5adb485a2626f8cd93eab6186612bf53dfe",
    ),
    (
        7534,
        "f2ba50fded08be4a84313f54f1130d1d576674306cb826aa652602a1044ed606",
    ),
];
const PREVIOUS_LEAVES: &str = "4c1e64f6e737c418d993d528b2eb5d145d790dafd961f8361e8cb8fa15a0a2e3";

// Keep the large block bodies out of the test executable. Each window
// begins after the previous key and ends on a key, with no injected state.
fn windows() -> Vec<J> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mainnet_spend_windows.json");
    let windows: Vec<J> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(windows.len(), CHECKPOINTS.len());
    for (window, (height, digest)) in windows.iter().zip(CHECKPOINTS) {
        assert_eq!(window["end"], height);
        assert_eq!(window["digest"], digest);
    }
    windows
}

fn rows(window: &J) -> Vec<J> {
    let end = window["end"].as_u64().unwrap();
    let file = format!("tests/fixtures/mainnet_checkpoint_{end}.json");
    let mut data = checked_json(&file, window["digest"].as_str().unwrap());
    let rows = data["rows"].as_array_mut().unwrap();
    let last = rows.last().unwrap();
    assert_eq!(last["height"], end);
    assert_eq!(last["kind"], "key");
    assert_eq!(last["hash"], window["tip"]);
    assert_eq!(last["state"], window["state"]);
    std::mem::take(rows)
}

// Run the previous rollback suite at its own tip, then reapply the removed
// suffix. This keeps the initial import continuous from either starting point.
pub(super) fn extend(
    mut db: Database,
    directory: &Temp,
    identity: &Identity,
    earlier: impl FnOnce(Database) -> Database,
) -> Database {
    let mut earlier = Some(earlier);
    let (file, digest) = *SEGMENTS.last().unwrap();
    let mut parent = checked_json(file, digest)["rows"]
        .as_array_mut()
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(parent["height"], START);
    let mut leaf_digest = PREVIOUS_LEAVES.to_owned();
    for window in windows() {
        let start = parent["height"].as_u64().unwrap();
        let mut ledger = vec![parent];
        ledger.extend(rows(&window));
        let blocks: Vec<_> = ledger.iter().map(block).collect();
        let opening = hash(&ledger[0]["hash"]);
        let (balances, revision) = {
            let view = db.view().unwrap();
            assert_eq!(view.status().tip, Some(opening));
            let state = check_stored(&view, &ledger[0], &blocks[0]);
            (
                BTreeMap::from_iter(continuation::entries(state.accounts.tree())),
                view.status().revision,
            )
        };
        execution::configured(|config| {
            for (row, candidate) in ledger.iter().zip(&blocks).skip(1) {
                anchored::insert(&db, config, row, candidate);
                continuation::verify_history(&db, 0);
            }
        });
        let status = db.view().unwrap().status();
        assert_eq!(status.revision, revision + (ledger.len() - 1) as u64);
        drop(db);
        db = Database::open(&directory.0, identity.clone()).unwrap();
        assert_eq!(db.view().unwrap().status(), status);
        let verify = |db: &Database| {
            db.view().unwrap().verify_tip().unwrap();
            anchored::verify_window(
                db,
                &ledger,
                &blocks,
                &balances,
                Some((&leaf_digest, &window)),
            )
        };
        let expected = verify(&db);
        if start == 7468 {
            prefixes::check(&db.view().unwrap(), &blocks);
        }
        let targets = if start == START {
            // 7355 contains 80 micros. Keeping 79 requires 80 ancestors
            // despite detaching only eight blocks. By height the original
            // keeps all 80 off chain until the next key is reinserted.
            assert_eq!(ledger[74]["kind"], "key");
            assert_eq!(ledger[74]["height"], 7355);
            assert_eq!(ledger[154]["height"], 7355);
            assert_eq!(ledger[155]["height"], 7356);
            [
                (Target::Micro(hash(&ledger[153]["hash"])), (154, 0, 23), 122),
                (Target::Height(7355), (75, 80, 22), 122),
            ]
        } else if start == 7359 {
            // Stop immediately after the zero-amount payment, then test
            // retaining all 120 micros off chain by selecting the height.
            assert_eq!(ledger[59]["kind"], "micro");
            assert_eq!(ledger[120]["height"], 7359);
            assert_eq!(ledger[121]["height"], 7360);
            [
                (Target::Micro(hash(&ledger[59]["hash"])), (60, 0, 169), 239),
                (Target::Height(7359), (1, 120, 106), 239),
            ]
        } else if start == 7363 {
            // Roll back across oracle expiry and then retain the first
            // post-expiry micro off chain with its seven client locations.
            assert_eq!(ledger[128]["height"], 7398);
            assert_eq!(ledger[128]["kind"], "micro");
            assert_eq!(ledger[130]["height"], 7400);
            assert_eq!(ledger[131]["kind"], "micro");
            [
                (Target::Micro(hash(&ledger[128]["hash"])), (129, 0, 16), 17),
                (Target::Height(7400), (131, 1, 9), 16),
            ]
        } else if start == 7406 {
            // Keep the microblock carrying the large fee, then retain all
            // three micros off chain by rolling back to the same height.
            assert_eq!(ledger[2]["height"], 7408);
            assert_eq!(ledger[2]["kind"], "key");
            assert_eq!(ledger[3]["kind"], "micro");
            assert_eq!(ledger[6]["height"], 7409);
            [
                (Target::Micro(hash(&ledger[3]["hash"])), (4, 0, 337), 343),
                (Target::Height(7408), (3, 3, 335), 343),
            ]
        } else {
            // The first micro at 7504 has 30 spends. A separate rollback
            // by height keeps 20 micros with 43 locations off chain at 7505.
            assert_eq!(start, 7468);
            assert_eq!(ledger[166]["height"], 7504);
            assert_eq!(ledger[166]["kind"], "key");
            assert_eq!(ledger[208]["height"], 7505);
            assert_eq!(ledger[208]["kind"], "key");
            assert_eq!(ledger[229]["height"], 7506);
            for (index, height, count) in [(167, 7504, 30), (209, 7505, 24)] {
                let Block::Micro(micro) = &blocks[index] else {
                    panic!("expected first microblock at {height}")
                };
                assert_eq!(micro.header.common.height, height);
                assert_eq!(micro.transactions.len(), count);
                assert_eq!(
                    micro.header.common.previous_hash,
                    hash(&ledger[index - 1]["hash"]).0
                );
            }
            [
                (
                    Target::Micro(hash(&ledger[167]["hash"])),
                    (168, 0, 136),
                    166,
                ),
                (Target::Height(7505), (209, 20, 51), 94),
            ]
        };
        for (target, split, budget) in targets {
            let (rolled, change) = recovery::rollback(
                db, directory, identity, &ledger, &blocks, target, split, budget,
            );
            if start == 7363 {
                let view = rolled.view().unwrap();
                if split.1 == 0 {
                    expiry::oracle(&view, change.new_tip, true);
                    assert_eq!(view.canonical_key(7400).unwrap(), None);
                } else {
                    expiry::boundary(&view);
                    expiry::oracle(&view, hash(&ledger[131]["hash"]), false);
                }
            }
            if start == 7406 {
                let view = rolled.view().unwrap();
                let first = hash(&ledger[3]["hash"]);
                let carried = view.require_record(first).unwrap().fees;
                assert_eq!(carried, number(&ledger[3]["fees"]));
                assert!(carried > Unsigned::from(u64::MAX));
                let Block::Micro(micro) = &blocks[3] else {
                    panic!("expected first microblock after key 7408")
                };
                expiry::payment_prefixes(&view, micro, &window, 2);
            }
            db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
            assert_eq!(verify(&db), expected);
        }
        let spends = usize::try_from(window["spends"].as_u64().unwrap()).unwrap();
        let (rolled, change) = recovery::rollback(
            db,
            directory,
            identity,
            &ledger,
            &blocks,
            Target::Key(opening),
            (1, 0, spends),
            spends,
        );
        if start == 7363 {
            expiry::oracle(&rolled.view().unwrap(), opening, true);
        }
        let rolled = match earlier.take() {
            Some(check) => check(rolled),
            None => rolled,
        };
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
        leaf_digest = window["leaf_digest"].as_str().unwrap().to_owned();
        parent = ledger.pop().unwrap();
    }
    assert!(earlier.is_none());
    db
}

// Read every block and transaction location again from the final database.
// Check global uniqueness across window boundaries, including the old prefix.
pub(super) fn check_final(db: &Database) {
    let windows = windows();
    let total = &windows.last().unwrap()["total"];
    let (keys, micros, transactions, roots) = check_chain(db, &windows, &SEGMENTS, 0, Vec::new());
    assert_eq!(total["keys"], keys);
    assert_eq!(total["micros"], micros);
    assert_eq!(total["transactions"], transactions);
    assert_eq!(total["roots"], roots);
    assert_eq!(db.view().unwrap().status().revision, 28_442);
}

pub(super) fn check_reopened_anchor(db: &Database) {
    let windows = windows();
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(
        view.status().tip,
        Some(hash(&windows.last().unwrap()["tip"]))
    );
    assert_eq!(view.status().revision, 4698);
    let suffix = &SEGMENTS[AFTER_7013 - 1..];
    assert_eq!(
        check_chain(db, &windows, suffix, 6999, Vec::new()),
        (536, 1876, 49_276, 2431)
    );
}

pub(super) fn through_9050() -> impl Iterator<Item = J> {
    windows()
        .into_iter()
        .flat_map(|window| rows(&window))
        .chain(pending_issuance::through_8867(&pending_issuance::window()))
        .chain(rows(&settlement::window()))
}

pub(super) fn last_key() -> J {
    rows(windows().last().unwrap()).pop().unwrap()
}

pub(super) fn check_extended(db: &Database, suffix: Vec<J>, anchor: bool) {
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (664, 1997, 49_416, 2691)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (7663, 5727, 67_077, 13_381)
        );
    }
}

fn check_chain(
    db: &Database,
    windows: &[J],
    segments: &[(&str, &str)],
    first_key: u64,
    suffix: Vec<J>,
) -> (u64, usize, usize, usize) {
    let view = db.view().unwrap();
    expiry::boundary(&view);
    let mut heights = first_key;
    let mut micros = 0;
    let mut transactions = BTreeSet::new();
    let mut roots = BTreeSet::new();
    let previous = segments.iter().map(|&(path, digest)| {
        std::mem::take(checked_json(path, digest)["rows"].as_array_mut().unwrap())
    });
    for group in previous
        .chain(windows.iter().map(rows))
        .chain(std::iter::once(suffix))
    {
        for row in group {
            let candidate = block(&row);
            check_stored(&view, &row, &candidate);
            match candidate {
                Block::Key(k) => {
                    assert_eq!(k.common.height, heights);
                    heights += 1;
                }
                Block::Micro(m) => {
                    micros += 1;
                    for tx in m.transactions {
                        assert!(transactions.insert(tx.hash()));
                    }
                }
            }
            for (i, root) in row["roots"].as_array().unwrap().iter().enumerate() {
                if root != "" {
                    roots.insert((i, hash(root)));
                }
            }
        }
    }
    assert_eq!(view.canonical_key(heights - 1).unwrap(), view.status().tip);
    (heights - first_key, micros, transactions.len(), roots.len())
}
