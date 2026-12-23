use super::*;
use ae_types::AccountPublicKey;

mod transfers;

const AFTER_9290: usize = 241;
const OPENING_TRANSFERS: usize = 245;
const FINAL_REVISION: u64 = 3048;

fn ledger() -> (Vec<J>, Vec<Block>, J) {
    let mut fixture = checked_json(
        "tests/fixtures/mainnet_checkpoint_9500.json",
        "27e6f696aece115a50adf68a7f771857179d6c5d740c46b3d51e1effe67fd522",
    );
    let mut rows = vec![
        payments::window()["rows"]
            .as_array_mut()
            .unwrap()
            .pop()
            .unwrap(),
    ];
    rows.append(fixture["rows"].as_array_mut().unwrap());
    assert_eq!(rows.len(), 865);
    assert_eq!(rows[0]["height"], 9290);
    assert_eq!(rows[0]["kind"], "key");
    // The previous two channels remain active. No microblock following key
    // 9500 belongs to this comparison.
    let mut initial = channel_window();
    let previous = initial["channel"].take();
    fixture["original"] = previous.clone();
    initial["anchor_trees"]["channels"]
        .as_array_mut()
        .unwrap()
        .push(previous);
    fixture["anchor_trees"] = initial["anchor_trees"].take();
    let blocks = rows.iter().map(block).collect();
    (rows, blocks, fixture)
}

pub(super) fn channels(state: &Trees<TreeStore<'_>, TreeStore<'_>>, fixture: &J, index: usize) {
    let mut expected = pairs(&fixture["anchor_trees"]["channels"]);
    for (leaf, at) in fixture["channels"]
        .as_array()
        .unwrap()
        .iter()
        .zip([254, 540, 616])
    {
        assert_eq!(leaf["index"], at);
        if index >= at {
            expected.push((bytes(&leaf["key"]), bytes(&leaf["value"])));
        }
    }
    expected.sort();
    assert_eq!(entries(state.channels.tree()), expected);
}

fn beneficiary(view: &repo::View<Snapshot<'_>>, height: u64) -> AccountPublicKey {
    let id = view.canonical_key(height).unwrap().unwrap();
    let Header::Key(header) = view.require_header(id).unwrap() else {
        panic!()
    };
    AccountPublicKey(header.beneficiary)
}

// A creation in generation 9155 cost 20,000. The next key closed the fee
// and the two beneficiaries are distinct. It matures 180 keys later.
fn channel_fee(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let closing = view.canonical_key(9156).unwrap().unwrap();
    let fees = view.require_record(closing).unwrap().fees;
    assert_eq!(fees, 20_000u64.into());
    let first = beneficiary(view, 9155);
    let second = beneficiary(view, 9156);
    assert_ne!(first, second);
    assert_eq!(blocks[332].header().common().height, 9335);
    assert_eq!(blocks[333].header().common().height, 9336);
    let reward = recovery::matured_subsidy(9336);
    for (payee, credit) in [
        (first, 8_000u64.into()),
        (second, reward.add(&12_000u64.into())),
    ] {
        let (balance, nonce) = existing_recipient::account(view, &blocks[332], payee).unwrap();
        assert_eq!(
            existing_recipient::account(view, &blocks[333], payee),
            Some((balance.add(&credit), nonce))
        );
    }
}

pub(super) fn verify(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block], fixture: &J) {
    assert_eq!(fixture["channels"].as_array().unwrap().len(), 3);
    let summary = &fixture["payments"];
    recovery::check_rewards(
        view,
        &rows[1..],
        210,
        number(&summary["fees"]),
        number(&summary["delayed"]),
    );
    let (same, split, fees, paid) = maturity::payouts(view, rows);
    assert_eq!((same, split), (30, 13));
    assert_eq!(fees, number(&summary["delayed"]));
    assert_eq!(
        paid,
        Unsigned::from(98_280u64).mul_u64(1_000_000_000_000_000_000)
    );
    channel_fee(view, blocks);
    transfers::verify(view, blocks, fixture);
}

fn append(db: &Database, rows: &[J], blocks: &[Block]) {
    assert_eq!(rows.len(), blocks.len());
    execution::configured(|config| {
        for (row, candidate) in rows.iter().zip(blocks) {
            anchored::insert(db, config, row, candidate);
            continuation::verify_history(db, 8794);
        }
    });
}

pub(super) fn reopened(db: &Database) {
    let (rows, blocks, fixture) = ledger();
    super::verify(db, &rows, &blocks, &fixture, FINAL_REVISION);
}

pub(super) fn extend(directory: &Temp, identity: &Identity) {
    let (rows, blocks, fixture) = ledger();
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status().revision, 1285);
    assert_eq!(
        db.view().unwrap().status().tip,
        Some(hash(&rows[0]["hash"]))
    );
    let opening = &rows[..=AFTER_9290];
    let candidates = &blocks[..=AFTER_9290];
    append(&db, &opening[1..], &candidates[1..]);
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status().revision, 1526);
    transfers::opening(&db.view().unwrap(), candidates);

    // Retain the first 120 of the previously missing micros, detach all
    // 240 by height, then remove the generation by its opening key.
    for (target, split, revision) in [
        (
            Target::Micro(hash(&opening[120]["hash"])),
            (121, 0, 120),
            1648,
        ),
        (Target::Height(9290), (1, 240, 0), 1650),
        (
            Target::Key(hash(&opening[0]["hash"])),
            (1, 0, OPENING_TRANSFERS),
            1892,
        ),
    ] {
        let (rolled, change) = recovery::rollback(
            db,
            directory,
            identity,
            opening,
            candidates,
            target,
            split,
            OPENING_TRANSFERS,
        );
        if split.1 != 0 {
            let view = rolled.view().unwrap();
            for row in &opening[1..AFTER_9290] {
                let state = view.trees(hash(&row["hash"]), Default::default()).unwrap();
                assert_eq!(Roots::of(&state), roots(row));
                for delta in row["accounts"].as_array().unwrap() {
                    account(&state.accounts, &delta["key"], &delta["after_state"]);
                }
            }
        }
        db = recovery::restore(rolled, directory, identity, opening, candidates, &change);
        let view = db.view().unwrap();
        assert_eq!(view.status().revision, revision);
        transfers::opening(&view, candidates);
    }
    append(&db, &rows[AFTER_9290 + 1..], &blocks[AFTER_9290 + 1..]);
    drop(db);
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    super::verify(&db, &rows, &blocks, &fixture, 2515);

    // Leave the two transfers at height 9335 detached. The channel fee
    // credit at key 9336 and the next two channels must disappear together.
    let (rolled, change) = recovery::rollback(
        db,
        directory,
        identity,
        &rows,
        &blocks,
        Target::Height(9335),
        (332, 1, 666),
        668,
    );
    {
        let view = rolled.view().unwrap();
        assert_eq!(view.canonical_key(9336).unwrap(), None);
        let state = view.trees(change.new_tip, Default::default()).unwrap();
        channels(&state, &fixture, 331);
        let detached = view
            .trees(hash(&rows[332]["hash"]), Default::default())
            .unwrap();
        channels(&detached, &fixture, 332);
    }
    let db = recovery::restore(rolled, directory, identity, &rows, &blocks, &change);
    super::verify(&db, &rows, &blocks, &fixture, FINAL_REVISION);
}
