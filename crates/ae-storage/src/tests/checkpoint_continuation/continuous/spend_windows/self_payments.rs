use super::*;
use ae_types::AccountPublicKey;
use consecutive::spend;
use existing_recipient::account;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8530.json",
        "da8a3a5809377647d9c6540d92d8e934aafa48974c79321264cac889ed864c21",
    );
    assert_eq!(data["end"], 8530);
    assert_eq!(
        data["digest"],
        "db20af73b16e6262b95b9e7fe277fd29d3a7bc7c374a3427c5fff5465e6a6cc1"
    );
    data
}

fn amount(value: &str) -> Unsigned {
    Unsigned::from_decimal(value).unwrap()
}

// On two successive generations the sender pays itself. Both fees and
// nonces must stick. The third payment sends the same amount to a peer.
fn self_payments(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let owner = spend(&blocks[86], 0).sender();
    let mut balance = amount("180453625569999981920");
    assert_eq!(
        account(view, &blocks[85], owner),
        Some((balance.clone(), 1u64.into()))
    );
    for (index, nonce, value) in [
        (86, 2u64, "180400000000000000000"),
        (91, 3, "180450000000000000000"),
        (97, 4, "180450000000000000000"),
    ] {
        let tx = spend(&blocks[index], 0);
        assert_eq!(tx.sender(), owner);
        assert_eq!(tx.recipient().value == owner.0, nonce < 4);
        assert_eq!(tx.amount(), &amount(value));
        assert_eq!(tx.fee(), &18_080u64.into());
        assert_eq!(tx.nonce(), &nonce.into());
        assert_eq!(
            account(view, &blocks[index - 1], owner),
            Some((balance.clone(), (nonce - 1).into()))
        );
        balance = balance.checked_sub(tx.fee()).unwrap();
        if nonce == 4 {
            balance = balance.checked_sub(tx.amount()).unwrap();
            let recipient = AccountPublicKey(tx.recipient().value);
            let (before, n) = account(view, &blocks[index - 1], recipient).unwrap();
            assert_eq!(
                account(view, &blocks[index], recipient),
                Some((before.add(tx.amount()), n))
            );
        }
        assert_eq!(
            account(view, &blocks[index], owner),
            Some((balance.clone(), nonce.into()))
        );
    }
    assert_eq!(balance, 3_625_569_999_927_680u64.into());
}

// Nineteen payments arrive over eleven microblocks. The cut at 8457
// ends the three-credit block immediately before two further credits.
fn credits(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let recipient = AccountPublicKey(spend(&blocks[72], 0).recipient().value);
    let mut expected = amount("768159503517019999837920");
    let mut senders = BTreeSet::new();
    for (i, width) in [1, 1, 2, 2, 1, 1, 2, 3, 2, 2, 2].into_iter().enumerate() {
        let candidate = &blocks[72 + i];
        let Block::Micro(m) = candidate else { panic!() };
        assert_eq!(m.header.common.height, 8457);
        assert_eq!(m.transactions.len(), width);
        for j in 0..width {
            let tx = spend(candidate, j);
            assert_eq!(tx.recipient().value, recipient.0);
            assert_ne!(tx.sender(), recipient);
            assert!(senders.insert(tx.sender().0));
            expected = expected.add(tx.amount());
        }
        assert_eq!(
            account(view, candidate, recipient),
            Some((expected.clone(), 8u64.into()))
        );
    }
    assert_eq!(senders.len(), 19);
    assert_eq!(expected, amount("848131281293700999837920"));
}

fn consecutive_nonces(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let sender = spend(&blocks[173], 1).sender();
    let mut nonce = 4904u64;
    for (i, b) in blocks.iter().enumerate() {
        if let Block::Micro(m) = b {
            for j in 0..m.transactions.len() {
                let tx = spend(b, j);
                if tx.sender() == sender {
                    nonce += 1;
                    assert_eq!(tx.nonce(), &nonce.into());
                }
            }
        }
        assert_eq!(
            account(view, b, sender).unwrap().1,
            nonce.into(),
            "block {i}"
        );
    }
    assert_eq!(nonce, 5001);
    let Block::Micro(last) = &blocks[298] else {
        panic!()
    };
    assert_eq!(last.transactions.len(), 12);
    assert_ne!(spend(&blocks[298], 0).sender(), sender);
    for j in 1..12 {
        assert_eq!(spend(&blocks[298], j).sender(), sender);
        assert_eq!(spend(&blocks[298], j).nonce(), &(4990 + j as u64).into());
    }
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = existing_recipient::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 307);
    assert_eq!(ledger[0]["height"], 8430);
    assert_eq!(ledger[306]["cumulative_work"], "25919218603192386");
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
    assert_eq!(balances.len(), 3136);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (29, 7));
        assert_eq!(fees, 1_011_671_000_014_026_400u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("46900000000000000000000").unwrap()
        );
        credits(&view, &blocks);
        self_payments(&view, &blocks);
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
    prefixes::check_window(
        &db.view().unwrap(),
        &blocks,
        &w["prefixes"],
        (206, 265, 431),
    );

    // A rollback by height detaches the entire generation. The transactions
    // remain available to clients, but their locations are no longer canonical.
    for (target, split, budget) in [
        (
            Target::Micro(hash(&ledger[173]["hash"])),
            (174, 0, 117),
            153,
        ),
        (Target::Height(8486), (139, 68, 84), 153),
        (Target::Key(hash(&ledger[138]["hash"])), (139, 0, 153), 153),
        (Target::Micro(hash(&ledger[91]["hash"])), (92, 0, 179), 183),
        (Target::Height(8460), (88, 4, 179), 183),
        (Target::Key(hash(&ledger[87]["hash"])), (88, 0, 183), 183),
        (Target::Micro(hash(&ledger[79]["hash"])), (80, 0, 191), 207),
        (Target::Height(8457), (69, 15, 184), 207),
        (Target::Key(hash(&ledger[68]["hash"])), (69, 0, 207), 207),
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
                after_mixed::supply_at(&view, &w["supply"][(h - 8430) as usize]).height,
                h
            );
            let micro = matches!(target, Target::Micro(_));
            let tip_block = &blocks[split.0 - 1];
            let (key, count, keep) = match h {
                8457 => {
                    let receiver = AccountPublicKey(spend(&blocks[79], 0).recipient().value);
                    let balance = if micro {
                        "815073592405019999837920"
                    } else {
                        "768159503517019999837920"
                    };
                    assert_eq!(
                        account(&view, tip_block, receiver),
                        Some((amount(balance), 8u64.into()))
                    );
                    (68, 15, 11)
                }
                8460 => {
                    let sender = spend(&blocks[91], 0).sender();
                    let (value, n) = if micro {
                        ("180453625569999945760", 3u64)
                    } else {
                        ("180453625569999963840", 2)
                    };
                    assert_eq!(
                        account(&view, tip_block, sender),
                        Some((amount(value), n.into()))
                    );
                    // All four microblocks survive a height rollback, but
                    // the second self-payment is then off the active chain.
                    assert_eq!(
                        split.1,
                        if matches!(target, Target::Height(_)) {
                            4
                        } else {
                            0
                        }
                    );
                    (87, 4, 4)
                }
                8486 => {
                    let owner = spend(&blocks[173], 1).sender();
                    assert_eq!(
                        account(&view, tip_block, owner).unwrap().1,
                        Unsigned::from(if micro { 4939u64 } else { 4905 })
                    );
                    (138, 68, 35)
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
    assert_eq!(db.view().unwrap().status().revision, revision + 2053);
    db
}

pub(super) fn through_8530(w: &J) -> Vec<J> {
    let mut suffix = existing_recipient::through_8430(&existing_recipient::window());
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8530(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 24495 } else { 48239 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8430, 8530, "93249478822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1532, 4941, 53796, 6503)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8531, 8671, 71457, 17193)
        );
    }
}
