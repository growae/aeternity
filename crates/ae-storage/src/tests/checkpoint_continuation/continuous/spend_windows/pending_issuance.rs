use super::*;
use ae_types::AccountPublicKey;
use consecutive::spend;
use existing_recipient::account;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8867.json",
        "62db4bb276db0c16d5f6ba553021f2b7d75b290cec20f00f871475e1bcf87bc6",
    );
    assert_eq!(data["end"], 8867);
    assert_eq!(
        data["digest"],
        "3382b266d2161606ac5907e3256714e8b2d3a204352f3d229007af378c3b5a41"
    );
    data
}

fn amount(value: &str) -> Unsigned {
    Unsigned::from_decimal(value).unwrap()
}

// One account pays 791 recipients at consecutive nonces. It also receives
// twelve matured subsidies between the opening key and its final payment.
fn distributions(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let first = spend(&blocks[2], 0);
    let payer = first.sender();
    let (before, nonce) = account(view, &blocks[0], payer).unwrap();
    assert_eq!(nonce, 5_001u64.into());
    assert_eq!(first.payload().len(), 30);
    let mut nonce = 5_001u64;
    let mut total = Unsigned::from(0u64);
    let mut recipients = BTreeSet::new();
    for b in &blocks[1..] {
        let Block::Micro(m) = b else { continue };
        for j in 0..m.transactions.len() {
            let tx = spend(b, j);
            assert_ne!(tx.recipient().value, payer.0);
            if tx.sender() != payer {
                continue;
            }
            assert!(recipients.insert(tx.recipient().value));
            nonce += 1;
            assert_eq!(tx.nonce(), &nonce.into());
            assert_eq!(tx.fee(), &21_000u64.into());
            assert_eq!(tx.ttl(), &0u64.into());
            assert_eq!(tx.payload(), first.payload());
            total = total.add(tx.amount());
        }
    }
    assert_eq!((recipients.len(), nonce), (791, 5_792));
    assert_eq!(total, amount("119995729000000000000000"));
    let fees = Unsigned::from(21_000u64).mul_u64(791);
    let subsidies = amount("469000000000000000000").mul_u64(12);
    let balance = before
        .add(&subsidies)
        .checked_sub(&total.add(&fees))
        .unwrap();
    assert_eq!(balance, amount("937423372321591698091"));
    assert_eq!(
        account(view, &blocks[504], payer),
        Some((balance, nonce.into()))
    );

    // The opening generation contains 101 microblocks and two unrelated payments.
    assert_ne!(spend(&blocks[1], 0).sender(), payer);
    assert_eq!(spend(&blocks[16], 0).nonce(), &5_016u64.into());
    assert_ne!(spend(&blocks[16], 1).sender(), payer);
    assert_eq!(spend(&blocks[16], 1).nonce(), &2u64.into());
    for b in &blocks[101..=102] {
        assert_eq!(
            view.require_record(b.hash().unwrap()).unwrap().fees,
            1_050_000_002_100_000u64.into()
        );
    }
    assert_eq!(spend(&blocks[274], 0).nonce(), &5_380u64.into());
    assert_eq!(spend(&blocks[275], 0).nonce(), &5_381u64.into());

    // Two unrelated payments surround 90 consecutive payments in one block.
    let Block::Micro(batch) = &blocks[359] else {
        panic!()
    };
    assert_eq!(
        (batch.header.common.height, batch.transactions.len()),
        (8829, 92)
    );
    for j in 0..92 {
        let tx = spend(&blocks[359], j);
        if j == 0 || j == 91 {
            assert_ne!(tx.sender(), payer);
            assert_eq!(tx.fee(), &17_870u64.into());
        } else {
            assert_eq!(tx.sender(), payer);
            assert_eq!(tx.nonce(), &(5_462u64 + j as u64).into());
        }
    }
}

// At 8854 the same existing account receives 37 transfers from different
// senders. The microblock cut retains the first 17 of them.
fn credits(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let recipient = AccountPublicKey(spend(&blocks[568], 0).recipient().value);
    let (mut balance, nonce) = account(view, &blocks[566], recipient).unwrap();
    assert_eq!(nonce, 12u64.into());
    let mut senders = BTreeSet::new();
    for (i, b) in blocks[567..=587].iter().enumerate() {
        let Block::Micro(m) = b else { panic!() };
        assert_eq!(m.header.common.height, 8854);
        for j in 0..m.transactions.len() {
            let tx = spend(b, j);
            if tx.recipient().value != recipient.0 {
                continue;
            }
            assert!(senders.insert(tx.sender().0));
            assert_eq!(tx.ttl(), &8_864u64.into());
            assert_eq!(tx.fee(), &20_260u64.into());
            balance = balance.add(tx.amount());
        }
        if i == 9 {
            assert_eq!(senders.len(), 17);
        }
        assert_eq!(
            account(view, b, recipient),
            Some((balance.clone(), nonce.clone()))
        );
    }
    assert_eq!(senders.len(), 37);
    assert_eq!(balance, amount("984882534922261099756880"));
}

// The last two keys have no intervening payments. At 8867 a 468 AE reward
// enters the pending window while 469 AE from key 8687 is paid out.
fn subsidy_step(view: &repo::View<Snapshot<'_>>, blocks: &[Block], w: &J) {
    let before = after_mixed::supply_at(view, &w["supply"][47]);
    let after = after_mixed::supply_at(view, &w["supply"][48]);
    assert_eq!((before.height, after.height), (8866, 8867));
    assert_eq!(
        after.total,
        before.total.add(&amount("468000000000000000000"))
    );
    assert_eq!(
        before.pending_rewards,
        after
            .pending_rewards
            .add(&1_000_000_000_000_000_000u64.into())
    );
    for height in [8687, 8867] {
        let key = view.canonical_key(height).unwrap().unwrap();
        assert_eq!(view.require_record(key).unwrap().fees, 0u64.into());
    }
    let payer = spend(&blocks[2], 0).sender();
    let (balance, nonce) = account(view, &blocks[606], payer).unwrap();
    assert_eq!(
        account(view, &blocks[607], payer),
        Some((balance.add(&amount("469000000000000000000")), nonce))
    );
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = nonce_boundary::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 608);
    assert_eq!(ledger[0]["height"], 8819);
    assert_eq!(ledger[607]["cumulative_work"], "30795864593794910");
    let blocks: Vec<_> = ledger.iter().map(block).collect();
    selected::check_scan(&db.view().unwrap(), &ledger[0], &w);
    let (mut db, balances, revision) = after_mixed::append_observing(
        db,
        directory,
        identity,
        anchor,
        &ledger,
        &blocks,
        |db, row| selected::check_scan(&db.view().unwrap(), row, &w),
    );
    assert_eq!(balances.len(), 3226);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (3, 0));
        assert_eq!(fees, 840_000_000_035_080u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("22512000000000000000000").unwrap()
        );
        distributions(&view, &blocks);
        credits(&view, &blocks);
        subsidy_step(&view, &blocks, &w);
        anchored::verify_window(
            db,
            &ledger,
            &blocks,
            &balances,
            Some((opening["leaf_digest"].as_str().unwrap(), &w)),
        )
    };
    let expected = verify(&db);
    prefixes::check_window(
        &db.view().unwrap(),
        &blocks,
        &w["prefixes"],
        (559, 911, 8766),
    );

    // A rollback by height detaches the entire generation. The transactions
    // remain available to clients, but their locations are no longer canonical.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[576]["hash"])), (577, 0, 30), 48),
        (Target::Height(8854), (567, 21, 9), 48),
        (Target::Key(hash(&ledger[566]["hash"])), (567, 0, 48), 48),
        (
            Target::Micro(hash(&ledger[274]["hash"])),
            (275, 0, 525),
            624,
        ),
        (Target::Height(8827), (193, 164, 439), 624),
        (Target::Key(hash(&ledger[192]["hash"])), (193, 0, 624), 624),
        (Target::Micro(hash(&ledger[16]["hash"])), (17, 0, 894), 911),
        (Target::Height(8819), (1, 101, 809), 911),
        (Target::Key(hash(&ledger[0]["hash"])), (1, 0, 911), 911),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            let tip = &ledger[split.0 - 1];
            let h = tip["height"].as_u64().unwrap();
            selected::check_scan(&view, tip, &w);
            assert_eq!(
                after_mixed::supply_at(&view, &w["supply"][(h - 8819) as usize]).height,
                h
            );
            let micro = matches!(target, Target::Micro(_));
            let tip_block = &blocks[split.0 - 1];
            let (key, count, keep) = match h {
                8819 => {
                    let sender = spend(&blocks[2], 0).sender();
                    let (value, n) = if micro {
                        ("114711017172321607994091", 5016u64)
                    } else {
                        ("115305152372321608309091", 5001)
                    };
                    assert_eq!(
                        account(&view, tip_block, sender),
                        Some((amount(value), n.into()))
                    );
                    (0, 101, 16)
                }
                8827 => {
                    let sender = spend(&blocks[2], 0).sender();
                    let (value, n) = if micro {
                        ("68257791672321600350091", 5380u64)
                    } else {
                        ("80010576772321602429091", 5281)
                    };
                    assert_eq!(
                        account(&view, tip_block, sender),
                        Some((amount(value), n.into()))
                    );
                    (192, 164, 82)
                }
                8854 => {
                    let receiver = AccountPublicKey(spend(&blocks[568], 0).recipient().value);
                    let balance = if micro {
                        "940076739725081099756880"
                    } else {
                        "914002934700001099756880"
                    };
                    assert_eq!(
                        account(&view, tip_block, receiver),
                        Some((amount(balance), 12u64.into()))
                    );
                    (566, 21, 10)
                }
                _ => panic!(),
            };
            for (j, b) in blocks[key + 1..=key + count].iter().enumerate() {
                let Block::Micro(m) = b else { panic!() };
                assert_eq!(m.header.common.height, h);
                let id = b.hash().unwrap();
                let canonical = micro && j < keep;
                let stored = canonical || matches!(target, Target::Height(_));
                assert_eq!(view.is_canonical(id).unwrap(), canonical);
                assert_eq!(view.record(id).unwrap().is_some(), stored);
                for tx in &m.transactions {
                    assert_eq!(view.location(tx.hash()).unwrap(), canonical.then_some(id));
                    assert_eq!(
                        view.client_location(tx.hash()).unwrap(),
                        stored.then_some(id)
                    );
                }
            }
        }
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
    }
    assert_eq!(db.view().unwrap().status().revision, revision + 3411);
    db
}

pub(super) fn through_8867(w: &J) -> Vec<J> {
    let mut suffix = nonce_boundary::through_8819(&nonce_boundary::window());
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8867(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 30567 } else { 54311 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8819, 8867, "93407530822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1869, 5638, 54871, 7537)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8868, 9368, 72532, 18227)
        );
    }
}
