use super::*;
use ae_types::AccountPublicKey;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8401.json",
        "401e13e1748407ce8c479538cf54dbc9b4226cfbc972eac580f41a1823e39505",
    );
    assert_eq!(data["end"], 8401);
    assert_eq!(
        data["digest"],
        "90cfd48edc6d95e03498d4204dbfab2d1036bf92eb5a8c0b02d4c334995bf56e"
    );
    assert_eq!(data["scans"].as_array().unwrap().len(), 37);
    data
}

pub(super) fn spend(block: &Block, index: usize) -> &ae_tx::Spend {
    let Block::Micro(m) = block else { panic!() };
    let ae_tx::TransactionLeaf::Spend(p) = m.transactions[index].transaction().view().leaf() else {
        panic!()
    };
    p
}

// At 8374 the fourth payment creates a new account at zero. The next
// payment credits it in the very same microblock, hiding that intermediate
// account from queries based solely on the committed root.
fn creation(view: &repo::View<Snapshot<'_>>, blocks: &[Block], w: &J, cut: Option<Target>) {
    let block = &blocks[123];
    let Block::Micro(m) = block else { panic!() };
    assert_eq!((m.header.common.height, m.transactions.len()), (8374, 5));
    let zero = spend(block, 3);
    let paid = spend(block, 4);
    assert_eq!(zero.sender(), paid.sender());
    assert_eq!(zero.recipient(), paid.recipient());
    assert_eq!(zero.amount(), &0u64.into());
    assert_eq!(
        paid.amount(),
        &Unsigned::from_decimal("172000000000000000000").unwrap()
    );
    assert_eq!((zero.nonce(), paid.nonce()), (&2u64.into(), &3u64.into()));
    assert_eq!(zero.fee(), &18_080u64.into());
    assert_eq!(paid.fee(), zero.fee());
    let key = Hash256(m.header.common.previous_hash);
    assert_eq!(key, blocks[122].hash().unwrap());
    let recipient = AccountPublicKey(zero.recipient().value);
    let prior = view.trees(key, Default::default()).unwrap().accounts;
    assert!(prior.lookup(recipient).unwrap().is_none());
    let sender = prior.lookup(zero.sender()).unwrap().unwrap();
    assert_eq!(sender.nonce(), &1u64.into());
    let id = block.hash().unwrap();
    if let Some(target) = cut {
        let canonical = matches!(target, Target::Micro(_));
        let stored = !matches!(target, Target::Key(_));
        let top = view.status().tip.unwrap();
        assert_eq!(top, if canonical { id } else { key });
        let active = view.trees(top, Default::default()).unwrap().accounts;
        assert_eq!(active.lookup(recipient).unwrap().is_some(), canonical);
        for tx in &m.transactions[3..] {
            assert_eq!(view.location(tx.hash()).unwrap(), canonical.then_some(id));
            assert_eq!(
                view.client_location(tx.hash()).unwrap(),
                stored.then_some(id)
            );
        }
        if !stored {
            assert!(view.record(id).unwrap().is_none());
            return;
        }
    }
    // A height rollback retains a detached block. Check every prefix
    // against its original root and account bytes even in that state.
    if cut.is_some() {
        expiry::payment_prefixes(view, m, w, 3);
    }
    let after = view.trees(id, Default::default()).unwrap().accounts;
    let receiver = after.lookup(recipient).unwrap().unwrap();
    assert_eq!(receiver.nonce(), &0u64.into());
    assert_eq!(receiver.balance(), paid.amount());
    let sent = after.lookup(zero.sender()).unwrap().unwrap();
    assert_eq!(sent.nonce(), paid.nonce());
    assert_eq!(
        sender.balance(),
        &sent
            .balance()
            .add(zero.fee())
            .add(paid.fee())
            .add(paid.amount())
    );
}

// One sender spends in 116 consecutive microblocks. It pays itself at
// nonce 446, while a second sender pays someone else in the same block.
fn self_payment(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let p = spend(&blocks[242], 1);
    assert_eq!(p.sender().0, p.recipient().value);
    assert_eq!(p.nonce(), &446u64.into());
    assert_eq!(p.ttl(), &8389u64.into());
    assert_eq!(p.fee(), &20_000u64.into());
    assert_eq!(p.amount(), &1_275_287_000_000_000_000u64.into());
    let balance = |i: usize| {
        view.trees(blocks[i].hash().unwrap(), Default::default())
            .unwrap()
            .accounts
            .lookup(p.sender())
            .unwrap()
            .unwrap()
    };
    let previous = balance(241);
    let after = balance(242);
    assert_eq!(previous.nonce(), &445u64.into());
    assert_eq!(after.nonce(), p.nonce());
    assert_eq!(previous.balance(), &after.balance().add(p.fee()));
    assert_ne!(spend(&blocks[242], 0).sender(), p.sender());
}

fn sender_history(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let first = spend(&blocks[242], 0).sender();
    let second = spend(&blocks[242], 1).sender();
    let mut expected = [Unsigned::from(0u64), Unsigned::from(0u64)];
    let mut nonces = [4628u64, 347];
    let mut recipients = [BTreeSet::new(), BTreeSet::new()];
    for (i, block) in blocks.iter().enumerate() {
        let accounts = view
            .trees(block.hash().unwrap(), Default::default())
            .unwrap()
            .accounts;
        let mut sent = [0usize; 2];
        match block {
            Block::Key(key) if i > 0 => {
                // The first sender gets the closing share at 8373 and
                // only the opening share at 8390. Neither key pays both.
                let h = key.common.height;
                let fees = match h {
                    8373 => 10_722u64,
                    8376 | 8392 => 17_940,
                    8378 | 8395 => 17_870,
                    8386 => 81_040,
                    8390 => 7_148,
                    8401 => 18_080,
                    _ => 0,
                };
                expected[0] = expected[0].add(&fees.into());
                let who = match h {
                    8370 | 8382 => Some(1),
                    8372 | 8380 | 8390 | 8399 => None,
                    _ => Some(0),
                };
                if let Some(j) = who {
                    expected[j] = expected[j].add(&recovery::matured_subsidy(h));
                }
            }
            Block::Key(_) => {}
            Block::Micro(m) => {
                for index in 0..m.transactions.len() {
                    let p = spend(block, index);
                    assert_ne!(p.recipient().value, first.0);
                    assert_eq!(p.recipient().value == second.0, (i, index) == (242, 1));
                    if i == 262 {
                        assert_eq!(m.header.common.height, 8380);
                        assert_eq!(m.transactions.len(), 26);
                        assert_eq!(p.sender() == first, (1..=24).contains(&index));
                    }
                    let j = if p.sender() == first {
                        0
                    } else if p.sender() == second {
                        1
                    } else {
                        continue;
                    };
                    assert_eq!(p.fee(), &[21_000u64, 20_000][j].into());
                    assert_eq!(p.ttl(), &[0u64, 8389][j].into());
                    assert_eq!(p.payload().len(), [30, 0][j]);
                    assert!(recipients[j].insert(p.recipient().value));
                    nonces[j] += 1;
                    sent[j] += 1;
                    assert_eq!(p.nonce(), &nonces[j].into());
                    expected[j] = expected[j].checked_sub(&p.amount().add(p.fee())).unwrap();
                    if p.sender().0 == p.recipient().value {
                        expected[j] = expected[j].add(p.amount());
                    }
                }
            }
        }
        assert_eq!(sent[1], usize::from((144..=259).contains(&i)));
        if i == 262 {
            assert_eq!((sent[0], nonces[0]), (24, 4708));
        }
        for (j, sender) in [first, second].into_iter().enumerate() {
            let account = accounts.lookup(sender).unwrap().unwrap();
            if i == 0 {
                expected[j] = account.balance().clone();
            }
            assert_eq!(account.balance(), &expected[j]);
            assert_eq!(account.nonce(), &nonces[j].into());
        }
    }
    assert_eq!(nonces, [4751, 463]);
    assert_eq!(recipients.map(|set| set.len()), [123, 116]);
}
pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = zero_then_spend::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 356);
    assert_eq!(ledger[0]["height"], 8365);
    assert_eq!(ledger[355]["cumulative_work"], "24290724081360467");
    let blocks: Vec<_> = ledger.iter().map(block).collect();
    selected::check_scan(&db.view().unwrap(), &ledger[0], &w);
    let (mut db, balances, revision) = after_mixed::append_observing(
        db,
        directory,
        identity,
        anchor,
        &ledger,
        &blocks,
        |db, row| {
            selected::check_scan(&db.view().unwrap(), row, &w);
        },
    );
    assert_eq!(balances.len(), 3001);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (6, 2));
        assert_eq!(fees, 206_480u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("16884000000000000000000").unwrap()
        );
        sender_history(&view, &blocks);
        creation(&view, &blocks, &w, None);
        self_payment(&view, &blocks);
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
        (319, 442, 881),
    );

    // Select the mixed batch, self-payment or zero transfer. Compare
    // their canonical, detached and discarded states after each reopen.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[262]["hash"])), (263, 0, 76), 102),
        (Target::Height(8380), (262, 48, 29), 102),
        (Target::Key(hash(&ledger[261]["hash"])), (262, 0, 102), 102),
        (
            Target::Micro(hash(&ledger[242]["hash"])),
            (243, 0, 137),
            282,
        ),
        (Target::Height(8379), (139, 122, 102), 282),
        (Target::Key(hash(&ledger[138]["hash"])), (139, 0, 282), 282),
        (
            Target::Micro(hash(&ledger[123]["hash"])),
            (124, 0, 292),
            297,
        ),
        (Target::Height(8374), (123, 3, 290), 297),
        (Target::Key(hash(&ledger[122]["hash"])), (123, 0, 297), 297),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            let tip = &ledger[split.0 - 1];
            let h = tip["height"].as_u64().unwrap();
            selected::check_scan(&view, tip, &w);
            let supply = after_mixed::supply_at(&view, &w["supply"][(h - 8365) as usize]);
            assert_eq!(supply.height, h);
            let (count, keep) = match h {
                8380 => {
                    let sender = spend(&blocks[262], 1).sender();
                    let nonce = if matches!(target, Target::Micro(_)) {
                        4708u64
                    } else {
                        4684
                    };
                    let active = view
                        .trees(hash(&tip["hash"]), Default::default())
                        .unwrap()
                        .accounts;
                    assert_eq!(
                        active.lookup(sender).unwrap().unwrap().nonce(),
                        &nonce.into()
                    );
                    (48, 1)
                }
                8379 => {
                    let sender = spend(&blocks[242], 1).sender();
                    let nonce = if matches!(target, Target::Micro(_)) {
                        446u64
                    } else {
                        347
                    };
                    let active = view
                        .trees(hash(&tip["hash"]), Default::default())
                        .unwrap()
                        .accounts;
                    assert_eq!(
                        active.lookup(sender).unwrap().unwrap().nonce(),
                        &nonce.into()
                    );
                    if !matches!(target, Target::Key(_)) {
                        self_payment(&view, &blocks);
                    }
                    (122, 104)
                }
                8374 => {
                    creation(&view, &blocks, &w, Some(target));
                    (3, 1)
                }
                _ => panic!(),
            };
            let generation: Vec<_> = ledger
                .iter()
                .filter(|r| r["height"] == h && r["kind"] == "micro")
                .collect();
            assert_eq!(generation.len(), count);
            for (i, row) in generation.into_iter().enumerate() {
                let id = hash(&row["hash"]);
                let canonical = matches!(target, Target::Micro(_)) && i < keep;
                assert_eq!(view.is_canonical(id).unwrap(), canonical);
                assert_eq!(
                    view.record(id).unwrap().is_some(),
                    canonical || matches!(target, Target::Height(_))
                );
            }
        }
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
    }
    assert_eq!(db.view().unwrap().status().revision, revision + 1717);
    db
}

pub(super) fn through_8401(w: &J) -> Vec<J> {
    let mut suffix = zero_then_spend::through_8365(&zero_then_spend::window());
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8401(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 21427 } else { 45171 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8365, 8401, "93188977822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1403, 4543, 53314, 5976)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8402, 8273, 70975, 16666)
        );
    }
}
