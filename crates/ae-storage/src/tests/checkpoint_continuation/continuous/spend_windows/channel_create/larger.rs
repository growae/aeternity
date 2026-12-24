use super::*;

const FINAL_REVISION: u64 = 3650;

fn ledger() -> (Vec<J>, Vec<Block>, J) {
    let mut fixture = checked_json(
        "tests/fixtures/mainnet_checkpoint_9750.json",
        "9d8c6909c56c8757cd130f0d19d0cb47bc0ac89c74ca22814e3462d62f525ad4",
    );
    let (mut previous, _, mut older) = matured::ledger();
    let mut rows = vec![previous.pop().unwrap()];
    rows.append(fixture["rows"].as_array_mut().unwrap());
    assert_eq!(rows.len(), 309);
    assert_eq!(rows[0]["height"], 9500);
    assert_eq!(rows[0]["kind"], "key");
    fixture["original"] = older["original"].take();
    fixture["anchor_trees"] = older["anchor_trees"].take();
    let channels = fixture["anchor_trees"]["channels"].as_array_mut().unwrap();
    channels.append(older["channels"].as_array_mut().unwrap());
    assert_eq!(channels.len(), 5);
    assert_ne!(fixture["channels"][0]["key"], fixture["channels"][1]["key"]);
    assert_eq!(
        fixture["channels"][0]["value"],
        fixture["channels"][1]["value"]
    );
    let blocks = rows.iter().map(block).collect();
    (rows, blocks, fixture)
}

pub(super) fn reopened(db: &Database) {
    let (rows, blocks, fixture) = ledger();
    super::verify(db, &rows, &blocks, &fixture, FINAL_REVISION);
}

pub(super) fn extend(directory: &Temp, identity: &Identity) {
    let (rows, blocks, fixture) = ledger();
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status().revision, 3048);
    assert_eq!(
        db.view().unwrap().status().tip,
        Some(hash(&rows[0]["hash"]))
    );
    let opening = &rows[..4];
    let candidates = &blocks[..4];
    matured::append(&db, &opening[1..], &candidates[1..]);
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status().revision, 3051);

    // Finish generation 9500 with both payments. Select the first micro,
    // the opening height and the key hash to exercise all three cut points.
    for (target, split, revision) in [
        (Target::Micro(hash(&opening[1]["hash"])), (2, 0, 1), 3054),
        (Target::Height(9500), (1, 2, 0), 3056),
        (Target::Key(hash(&opening[0]["hash"])), (1, 0, 2), 3060),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, opening, candidates, target, split, 2,
        );
        db = recovery::restore(rolled, directory, identity, opening, candidates, &change);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, revision);
        for (row, expected) in opening.iter().zip(candidates) {
            check_stored(&view, row, expected);
        }
        assert_eq!(
            view.require_record(hash(&opening[3]["hash"])).unwrap().fees,
            35_950u64.into()
        );
    }
    matured::append(&db, &rows[4..], &blocks[4..]);
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    super::verify(&db, &rows, &blocks, &fixture, 3365);

    // At 9537 the first larger channel is visible only in the detached
    // micro. At 9717 both channels survive but the first fee credit at
    // 9718 disappears, along with the 32 keys following it.
    for (height, split, budget, revision) in [
        (9537, (58, 1, 39), 40, 3616),
        (9717, (275, 1, 0), 2, FINAL_REVISION),
    ] {
        let (rolled, change) = recovery::rollback(
            db,
            directory,
            identity,
            &rows,
            &blocks,
            Target::Height(height),
            split,
            budget,
        );
        {
            let view = rolled.view().unwrap();
            assert_eq!(view.canonical_key(height + 1).unwrap(), None);
            for index in [split.0 - 1, split.0] {
                let row = &rows[index];
                assert_eq!(row["height"], height);
                let state = view.trees(hash(&row["hash"]), Default::default()).unwrap();
                assert_eq!(Roots::of(&state), roots(row));
                matured::channels(&state, &fixture, index);
                for delta in row["accounts"].as_array().unwrap() {
                    account(&state.accounts, &delta["key"], &delta["after_state"]);
                }
            }
        }
        db = recovery::restore(rolled, directory, identity, &rows, &blocks, &change);
        super::verify(&db, &rows, &blocks, &fixture, revision);
    }
}
