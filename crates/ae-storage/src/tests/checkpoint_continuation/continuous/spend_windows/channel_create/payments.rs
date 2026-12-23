use super::*;

const FINAL_MICROS: usize = 246;
const FINAL_TRANSFERS: usize = 258;

pub(super) fn window() -> J {
    checked_json(
        "tests/fixtures/mainnet_checkpoint_9290.json",
        "1c9bdc9ebc095abd9dfcd9e876f26c5298a976abce5a4f4cb0d6944f402699f6",
    )
}

// Key 9220 had no following micros. Import through key 9290 only. The 240
// microblocks advertised for generation 9290 belong to the next interval.
pub(super) fn append(rows: &mut Vec<J>, blocks: &mut Vec<Block>, fixture: &mut J) {
    assert_eq!(rows.len(), PREFIX);
    assert_eq!(blocks.len(), PREFIX);
    let mut window = window();
    rows.append(window["rows"].as_array_mut().unwrap());
    assert_eq!(rows.len(), 815);
    blocks.extend(rows[PREFIX..].iter().map(block));
    fixture["payments"] = window["payments"].take();
}

pub(super) fn verify(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block], payments: &J) {
    assert_eq!(rows[0]["height"], 9220);
    assert_eq!(rows[0]["kind"], "key");
    assert_eq!(rows[1]["height"], 9221);
    assert_eq!(rows[1]["kind"], "key");
    distribution(view, blocks);
    recovery::check_spend_window(view, &rows[1..], payments, 9220);
    let (same, split, fees, paid) = maturity::payouts(view, rows);
    assert_eq!((same, split), (17, 5));
    assert_eq!(fees, 4_410_000_000_457_560u64.into());
    assert_eq!(
        paid,
        Unsigned::from(32_760u64).mul_u64(1_000_000_000_000_000_000)
    );

    // A key records the preceding generation's fees. The next microblock
    // starts at zero, including when a single key follows 246 micros.
    let mut carried = Unsigned::from(0u64);
    let mut total = Unsigned::from(0u64);
    for (row, candidate) in rows.iter().zip(blocks).skip(1) {
        if let Block::Micro(m) = candidate {
            assert!(!m.transactions.is_empty());
            for tx in &m.transactions {
                let wire =
                    ae_tx::WireTransaction::decode(&tx.transaction().view().encode()).unwrap();
                assert_eq!((wire.kind(), wire.version()), (Spend, 1));
                carried = carried.add(tx.transaction().view().fee());
            }
        }
        assert_eq!(number(&row["fees"]), carried);
        if matches!(candidate, Block::Key(_)) {
            total = total.add(&carried);
            carried = 0u64.into();
        }
    }
    assert_eq!(total, number(&payments["fees"]));
    assert_eq!(carried, 0u64.into());
}

pub(super) fn extend(
    directory: &Temp,
    identity: &Identity,
    mut rows: Vec<J>,
    mut blocks: Vec<Block>,
    mut fixture: J,
) {
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status().revision, 418);
    append(&mut rows, &mut blocks, &mut fixture);
    execution::configured(|config| {
        for (row, candidate) in rows.iter().zip(&blocks).skip(PREFIX) {
            anchored::insert(&db, config, row, candidate);
            continuation::verify_history(&db, 8794);
        }
    });
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    super::verify(&db, &rows, &blocks, &fixture, 1032);

    // Select the penultimate microblock, retain the full generation off
    // chain by height, then remove that generation by its key hash.
    let end = rows.len() - 1;
    let key = end - FINAL_MICROS - 1;
    assert_eq!(rows[key]["height"], 9289);
    assert_eq!(rows[key]["kind"], "key");
    assert_eq!(rows[end]["height"], 9290);
    assert_eq!(rows[end]["kind"], "key");
    let cut = hash(&rows[end - 2]["hash"]);
    let opening = hash(&rows[key]["hash"]);
    for (target, split, revision) in [
        (Target::Micro(cut), (end - 1, 0, 1), 1035),
        (Target::Height(9289), (key + 1, FINAL_MICROS, 0), 1037),
        (Target::Key(opening), (key + 1, 0, FINAL_TRANSFERS), 1285),
    ] {
        let (rolled, change) = recovery::rollback(
            db,
            directory,
            identity,
            &rows,
            &blocks,
            target,
            split,
            FINAL_TRANSFERS,
        );
        let view = rolled.view().unwrap();
        check_channel(&view, change.new_tip, &fixture, true);
        assert_eq!(view.canonical_key(9290).unwrap(), None);
        assert_eq!(view.canonical_key(9289).unwrap(), Some(opening));
        if split.1 != 0 {
            // The canonical location is cleared but all detached trees
            // and the client location remain available before restoration.
            for row in &rows[key + 1..end] {
                let id = hash(&row["hash"]);
                let state = view.trees(id, Default::default()).unwrap();
                assert_eq!(Roots::of(&state), roots(row));
                for delta in row["accounts"].as_array().unwrap() {
                    account(&state.accounts, &delta["key"], &delta["after_state"]);
                }
            }
        }
        drop(view);
        db = recovery::restore(rolled, directory, identity, &rows, &blocks, &change);
        super::verify(&db, &rows, &blocks, &fixture, revision);
    }
}

// Two consecutive micros contain the same pair of senders in reverse order.
// The second sender continues across key boundaries and also receives the
// seven matured subsidies and fees while distributing the payments.
fn distribution(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    use consecutive::spend;
    use existing_recipient::account;
    let key = blocks
        .iter()
        .position(|b| matches!(b, Block::Key(k) if k.common.height==9284))
        .unwrap();
    let first = &blocks[key + 42];
    let second = &blocks[key + 43];
    let other = spend(first, 0).sender();
    let sender = spend(first, 1).sender();
    assert_ne!(sender, other);
    assert_eq!(spend(second, 0).sender(), sender);
    assert_eq!(spend(second, 1).sender(), other);
    assert_eq!(spend(first, 0).nonce(), &372u64.into());
    assert_eq!(spend(second, 1).nonce(), &373u64.into());
    let (mut balance, mut nonce) = account(view, &blocks[key - 1], sender).unwrap();
    assert_eq!(nonce, 6227u64.into());
    let mut recipients = BTreeSet::new();
    let mut paid = Unsigned::from(0u64);
    let mut received = Unsigned::from(0u64);
    for b in &blocks[key..] {
        match b {
            Block::Key(k) => {
                let height = k.common.height;
                let due = height - 180;
                for h in [due - 1, due] {
                    let id = view.canonical_key(h).unwrap().unwrap();
                    let Header::Key(header) = view.require_header(id).unwrap() else {
                        panic!()
                    };
                    assert_eq!(header.beneficiary, sender.0);
                }
                let id = view.canonical_key(due).unwrap().unwrap();
                let fees = view.require_record(id).unwrap().fees;
                let credit = recovery::matured_subsidy(height).add(&fees);
                received = received.add(&credit);
                balance = balance.add(&credit);
            }
            Block::Micro(m) => {
                for j in 0..m.transactions.len() {
                    let tx = spend(b, j);
                    assert_ne!(tx.recipient().value, sender.0);
                    if tx.sender() != sender {
                        continue;
                    }
                    nonce = nonce.add(&1u64.into());
                    assert_eq!(tx.nonce(), &nonce);
                    assert_eq!(tx.fee(), &21_000u64.into());
                    recipients.insert(tx.recipient().value);
                    paid = paid.add(tx.amount());
                    balance = balance.checked_sub(&tx.amount().add(tx.fee())).unwrap();
                }
            }
        }
        assert_eq!(
            account(view, b, sender),
            Some((balance.clone(), nonce.clone()))
        );
    }
    assert_eq!(nonce, 6804u64.into());
    assert_eq!(recipients.len(), 577);
    assert_eq!(
        paid,
        Unsigned::from_decimal("69570088300000000000000").unwrap()
    );
    assert_eq!(
        received,
        Unsigned::from_decimal("3276000000000000081040").unwrap()
    );
}
