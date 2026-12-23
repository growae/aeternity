use super::*;
use ae_types::AccountPublicKey;
use consecutive::spend;
use existing_recipient::account;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8630.json",
        "db797068e35152a6bbf20988f5d7c39eb3469072ec3e30d9c0b174f633d62981",
    );
    assert_eq!(data["end"], 8630);
    assert_eq!(
        data["digest"],
        "d9f76669ea3c82c15fb7661419a4ddbc2d9a7c869b2c2f66984032a923987f36"
    );
    data
}

fn amount(value: &str) -> Unsigned {
    Unsigned::from_decimal(value).unwrap()
}

// At 8539 all but the sixth transfer pay one existing account. At 8540
// the recipient uses nonce 11 to fund a previously absent account.
fn credits(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let batch = &blocks[12];
    let Block::Micro(m) = batch else { panic!() };
    assert_eq!((m.header.common.height, m.transactions.len()), (8539, 14));
    let receiver = AccountPublicKey(spend(batch, 0).recipient().value);
    let mut senders = BTreeSet::new();
    let mut total = Unsigned::from(0u64);
    for j in 0..14 {
        let tx = spend(batch, j);
        assert!(senders.insert(tx.sender().0));
        assert_eq!(tx.recipient().value == receiver.0, j != 5);
        if j != 5 {
            total = total.add(tx.amount());
        }
    }
    assert_eq!(total, amount("40161378608300100000000"));
    let start = amount("840967567393700999797400");
    assert_eq!(
        account(view, &blocks[11], receiver),
        Some((start.clone(), 10u64.into()))
    );
    let credited = start.add(&total);
    for b in &blocks[12..=13] {
        assert_eq!(
            account(view, b, receiver),
            Some((credited.clone(), 10u64.into()))
        );
    }
    let outgoing = spend(&blocks[14], 0);
    assert_eq!(outgoing.sender(), receiver);
    assert_eq!(outgoing.nonce(), &11u64.into());
    assert_eq!(outgoing.amount(), &100_000_000_000_000_000u64.into());
    assert_eq!(outgoing.fee(), &20_260u64.into());
    let new = AccountPublicKey(outgoing.recipient().value);
    assert_eq!(account(view, &blocks[13], new), None);
    assert_eq!(
        account(view, &blocks[14], new),
        Some((outgoing.amount().clone(), 0u64.into()))
    );
    let remaining = credited
        .checked_sub(&outgoing.amount().add(outgoing.fee()))
        .unwrap();
    assert_eq!(
        account(view, &blocks[14], receiver),
        Some((remaining, 11u64.into()))
    );
}

// One of the fourteen senders receives two payments from one account
// before sending another 25,998 AE to the same recipient at 8617.
fn repayment(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let first = spend(&blocks[12], 8);
    let sender = first.sender();
    let middle = spend(&blocks[36], 1);
    let following = spend(&blocks[84], 0);
    assert_eq!(middle.sender(), following.sender());
    assert_eq!(middle.recipient().value, sender.0);
    assert_eq!(following.recipient().value, sender.0);
    assert_eq!(middle.nonce(), &3u64.into());
    assert_eq!(following.nonce(), &4u64.into());
    assert_eq!(middle.amount(), &amount("20000000000000000000000"));
    assert_eq!(following.amount(), &amount("5997999999999998982130"));
    let last = spend(&blocks[136], 0);
    assert_eq!(last.sender(), sender);
    assert_eq!(last.recipient().value, first.recipient().value);
    assert_eq!(last.amount(), &amount("25998000000000000000000"));
    assert_eq!(last.fee(), &20_260u64.into());
    for (i, balance, nonce) in [
        (11, "5001000000000000000000", 0u64),
        (12, "999999979740", 1),
        (36, "20000000000999999979740", 1),
        (84, "25998000000999998961870", 1),
        (135, "25998000000999998961870", 1),
        (136, "999998941610", 2),
    ] {
        assert_eq!(
            account(view, &blocks[i], sender),
            Some((amount(balance), nonce.into()))
        );
    }
    let receiver = AccountPublicKey(first.recipient().value);
    assert_eq!(
        account(view, &blocks[136], receiver),
        Some((amount("911093034701001099777140"), 11u64.into()))
    );
}

// Three successive nonces pay the same recipient, with the 8585
// microblock cut separating the first two payments.
fn consecutive_nonces(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let initial = spend(&blocks[85], 0);
    let sender = initial.sender();
    let recipient = AccountPublicKey(initial.recipient().value);
    let mut balance = amount("947000000000000000000");
    let mut credits = amount("1998373300000000359280");
    for (i, n, value) in [
        (85, 1u64, "1000000000000000000"),
        (86, 2, "945000000000000000000"),
        (92, 3, "900000000000000000"),
    ] {
        let tx = spend(&blocks[i], 0);
        assert_eq!(tx.sender(), sender);
        assert_eq!(tx.recipient().value, recipient.0);
        assert_eq!(tx.nonce(), &n.into());
        assert_eq!(tx.amount(), &amount(value));
        assert_eq!(tx.fee(), &20_000u64.into());
        assert_eq!(
            account(view, &blocks[i - 1], sender),
            Some((balance.clone(), (n - 1).into()))
        );
        balance = balance.checked_sub(&tx.amount().add(tx.fee())).unwrap();
        credits = credits.add(tx.amount());
        assert_eq!(
            account(view, &blocks[i], sender),
            Some((balance.clone(), n.into()))
        );
        assert_eq!(
            account(view, &blocks[i], recipient),
            Some((credits.clone(), 9u64.into()))
        );
    }
    assert_eq!(balance, 99_999_999_999_940_000u64.into());
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = self_payments::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 150);
    assert_eq!(ledger[0]["height"], 8530);
    assert_eq!(ledger[149]["cumulative_work"], "27236798071308213");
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
    assert_eq!(balances.len(), 3181);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (47, 21));
        assert_eq!(fees, 40_231_800_021_445_100u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("46900000000000000000000").unwrap()
        );
        credits(&view, &blocks);
        repayment(&view, &blocks);
        consecutive_nonces(&view, &blocks);
        anchored::verify_window(
            db,
            &ledger,
            &blocks,
            &balances,
            Some((opening["leaf_digest"].as_str().unwrap(), &w)),
        )
    };
    let expected = verify(&db);
    prefixes::check_window(&db.view().unwrap(), &blocks, &w["prefixes"], (49, 64, 157));

    // A rollback by height detaches the entire generation. The transactions
    // remain available to clients, but their locations are no longer canonical.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[135]["hash"])), (136, 0, 1), 4),
        (Target::Height(8617), (133, 4, 0), 4),
        (Target::Key(hash(&ledger[132]["hash"])), (133, 0, 4), 4),
        (Target::Micro(hash(&ledger[85]["hash"])), (86, 0, 20), 22),
        (Target::Height(8585), (84, 3, 19), 22),
        (Target::Key(hash(&ledger[83]["hash"])), (84, 0, 22), 22),
        (Target::Micro(hash(&ledger[12]["hash"])), (13, 0, 48), 62),
        (Target::Height(8539), (12, 1, 48), 62),
        (Target::Key(hash(&ledger[11]["hash"])), (12, 0, 62), 62),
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
                after_mixed::supply_at(&view, &w["supply"][(h - 8530) as usize]).height,
                h
            );
            let micro = matches!(target, Target::Micro(_));
            let tip_block = &blocks[split.0 - 1];
            let (key, count, keep) = match h {
                8539 => {
                    let receiver = AccountPublicKey(spend(&blocks[12], 0).recipient().value);
                    let balance = if micro {
                        "881128946002001099797400"
                    } else {
                        "840967567393700999797400"
                    };
                    assert_eq!(
                        account(&view, tip_block, receiver),
                        Some((amount(balance), 10u64.into()))
                    );
                    (11, 1, 1)
                }
                8585 => {
                    let sender = spend(&blocks[85], 0).sender();
                    let (value, n) = if micro {
                        ("945999999999999980000", 1u64)
                    } else {
                        ("947000000000000000000", 0)
                    };
                    assert_eq!(
                        account(&view, tip_block, sender),
                        Some((amount(value), n.into()))
                    );
                    let returning = spend(&blocks[12], 8).sender();
                    let balance = if micro {
                        "25998000000999998961870"
                    } else {
                        "20000000000999999979740"
                    };
                    assert_eq!(
                        account(&view, tip_block, returning),
                        Some((amount(balance), 1u64.into()))
                    );
                    (83, 3, 2)
                }
                8617 => {
                    let receiver = AccountPublicKey(spend(&blocks[12], 0).recipient().value);
                    let balance = if micro {
                        "885095034701001099777140"
                    } else {
                        "881128846002001099777140"
                    };
                    assert_eq!(
                        account(&view, tip_block, receiver),
                        Some((amount(balance), 11u64.into()))
                    );
                    // All later blocks are empty keys. A height rollback
                    // keeps four payments addressable but none canonical.
                    if matches!(target, Target::Height(_)) {
                        assert_eq!((split.1, split.2), (4, 0));
                    }
                    (132, 4, 3)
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
    assert_eq!(db.view().unwrap().status().revision, revision + 807);
    db
}

pub(super) fn through_8630(w: &J) -> Vec<J> {
    let mut suffix = self_payments::through_8530(&self_payments::window());
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8630(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 25302 } else { 49046 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8530, 8630, "93296378822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1632, 4990, 53860, 6652)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8631, 8720, 71521, 17342)
        );
    }
}
