use super::*;
use ae_types::AccountPublicKey;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8430.json",
        "d19733c3651e68fd21ec85e172f04158477e192bf0a4ff6b74e5ab9c6fda6e12",
    );
    assert_eq!(data["end"], 8430);
    assert_eq!(
        data["digest"],
        "7579ef5be85fa51b71d0bffc3e130085e6aafa48647b4fd248018f7a94f52756"
    );
    data
}

pub(super) fn account(
    view: &repo::View<Snapshot<'_>>,
    block: &Block,
    key: AccountPublicKey,
) -> Option<(Unsigned, Unsigned)> {
    view.trees(block.hash().unwrap(), Default::default())
        .unwrap()
        .accounts
        .lookup(key)
        .unwrap()
        .map(|a| (a.balance().clone(), a.nonce().clone()))
}

// The first transfer at 8410 creates the recipient. The zero transfer
// two generations later must leave the existing balance and nonce intact.
// The third transfer is separated from it by an unrelated microblock.
fn transfers(view: &repo::View<Snapshot<'_>>, blocks: &[Block], through: usize) {
    let first = consecutive::spend(&blocks[117], 0);
    let zero = consecutive::spend(&blocks[128], 0);
    let last = consecutive::spend(&blocks[130], 0);
    let sender = first.sender();
    let recipient = AccountPublicKey(first.recipient().value);
    let ae = |n: u64| Unsigned::from(n).mul_u64(1_000_000_000_000_000_000);
    for (i, p) in [first, zero, last].into_iter().enumerate() {
        assert_eq!(p.sender(), sender);
        assert_eq!(p.recipient().value, recipient.0);
        assert_eq!(p.nonce(), &Unsigned::from(i as u64 + 1));
        assert_eq!(p.amount(), &ae([10, 0, 833][i]));
    }
    assert_eq!(zero.fee(), &17_870u64.into());
    assert_eq!(zero.ttl(), &10_000u64.into());
    assert!(account(view, &blocks[116], recipient).is_none());
    let mut expected = account(view, &blocks[116], sender).unwrap().0;
    let mut nonce = 0u64;
    for i in 117..=through {
        if let Some(p) = match i {
            117 => Some(first),
            128 => Some(zero),
            130 => Some(last),
            _ => None,
        } {
            expected = expected.checked_sub(&p.amount().add(p.fee())).unwrap();
            nonce += 1;
        }
        let (balance, n) = account(view, &blocks[i], sender).unwrap();
        assert_eq!(balance, expected);
        assert_eq!(n, Unsigned::from(nonce));
        assert_eq!(
            account(view, &blocks[i], recipient),
            Some((ae(if i == 130 { 843 } else { 10 }), 0u64.into()))
        );
    }
}

// Three spends have a TTL larger than a 32-bit field. The second payment
// charges ten times the fee of the other two.
fn wide_ttl(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let mut observed = Vec::new();
    for (i, b) in blocks.iter().enumerate() {
        let Block::Micro(m) = b else { continue };
        for j in 0..m.transactions.len() {
            let tx = consecutive::spend(b, j);
            if tx.ttl() > &Unsigned::from(u64::from(u32::MAX)) {
                observed.push((i, j));
            }
        }
    }
    assert_eq!(observed, [(9, 1), (11, 0), (150, 0)]);
    let first = consecutive::spend(&blocks[9], 1);
    let sender = first.sender();
    let receiver = AccountPublicKey(first.recipient().value);
    let mut balance = account(view, &blocks[8], sender).unwrap().0;
    assert!(account(view, &blocks[8], receiver).is_none());
    let mut received = Unsigned::from(0u64);
    for (k, (i, j)) in observed.into_iter().enumerate() {
        let tx = consecutive::spend(&blocks[i], j);
        let nonce = Unsigned::from(k as u64 + 1);
        assert_eq!(tx.ttl(), &((1u64 << 53) - 1).into());
        assert_eq!(tx.nonce(), &nonce);
        assert_eq!(tx.fee(), &[17_000u64, 170_000, 17_000][k].into());
        assert_eq!(tx.sender(), sender);
        assert_eq!(tx.recipient().value, receiver.0);
        balance = balance.checked_sub(&tx.amount().add(tx.fee())).unwrap();
        received = received.add(tx.amount());
        assert_eq!(
            account(view, &blocks[i], sender),
            Some((balance.clone(), nonce))
        );
        assert_eq!(
            account(view, &blocks[i], receiver),
            Some((received.clone(), 0u64.into()))
        );
    }
    assert_eq!(balance, 84_759_999_796_000u64.into());
    assert_eq!(
        received,
        Unsigned::from_decimal("492725000000000000000").unwrap()
    );
}

fn sender_history(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let sender = consecutive::spend(&blocks[70], 0).sender();
    let (mut balance, opening) = account(view, &blocks[0], sender).unwrap();
    assert_eq!(opening, 4751u64.into());
    let mut nonce = 4751u64;
    let mut recipients = BTreeSet::new();
    for block in &blocks[1..] {
        match block {
            Block::Key(k) => {
                let h = k.common.height;
                let fees = match h {
                    8410 => 18_080u64,
                    8427 => 36_160,
                    8430 => 17_870,
                    _ => 0,
                };
                if h != 8406 {
                    balance = balance.add(&recovery::matured_subsidy(h)).add(&fees.into());
                }
            }
            Block::Micro(m) => {
                for i in 0..m.transactions.len() {
                    let p = consecutive::spend(block, i);
                    assert_ne!(p.recipient().value, sender.0);
                    if p.sender() != sender {
                        continue;
                    }
                    nonce += 1;
                    assert_eq!(p.nonce(), &nonce.into());
                    assert_eq!(p.fee(), &21_000u64.into());
                    assert!(recipients.insert(p.recipient().value));
                    balance = balance.checked_sub(&p.amount().add(p.fee())).unwrap();
                }
            }
        }
        assert_eq!(
            account(view, block, sender),
            Some((balance.clone(), nonce.into()))
        );
    }
    assert_eq!((nonce, recipients.len()), (4904, 153));
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = consecutive::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 222);
    assert_eq!(ledger[0]["height"], 8401);
    assert_eq!(ledger[221]["cumulative_work"], "24594564126783224");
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
    assert_eq!(balances.len(), 3091);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (3, 0));
        assert_eq!(fees, 72_110u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("13601000000000000000000").unwrap()
        );
        sender_history(&view, &blocks);
        transfers(&view, &blocks, 130);
        wide_ttl(&view, &blocks);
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
        (192, 217, 309),
    );

    // A rollback by height detaches the entire generation. The transactions
    // remain available to clients, but their locations are no longer canonical.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[191]["hash"])), (192, 0, 32), 55),
        (Target::Height(8427), (169, 46, 9), 55),
        (Target::Key(hash(&ledger[168]["hash"])), (169, 0, 55), 55),
        (Target::Micro(hash(&ledger[129]["hash"])), (130, 0, 81), 83),
        (Target::Height(8412), (128, 3, 80), 83),
        (Target::Key(hash(&ledger[127]["hash"])), (128, 0, 83), 83),
        (Target::Micro(hash(&ledger[70]["hash"])), (71, 0, 136), 148),
        (Target::Height(8405), (70, 37, 99), 148),
        (Target::Key(hash(&ledger[69]["hash"])), (70, 0, 148), 148),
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
                after_mixed::supply_at(&view, &w["supply"][(h - 8401) as usize]).height,
                h
            );
            let micro = matches!(target, Target::Micro(_));
            let (key, count, keep, nonce) = match h {
                8405 => (69, 37, 1, if micro { 4818u64 } else { 4806 }),
                8412 => {
                    // A rollback to the second microblock leaves the zero
                    // payment canonical. By height all three remain readable.
                    let through = match target {
                        Target::Micro(_) => 129,
                        Target::Height(_) => 130,
                        Target::Key(_) => 127,
                    };
                    transfers(&view, &blocks, through);
                    let payer = consecutive::spend(&blocks[128], 0).sender();
                    let active = account(&view, &blocks[split.0 - 1], payer).unwrap();
                    assert_eq!(active.1, Unsigned::from(if micro { 2u64 } else { 1 }));
                    (127, 3, 2, 4855)
                }
                8427 => (168, 46, 23, if micro { 4875 } else { 4855 }),
                _ => panic!(),
            };
            let sender = consecutive::spend(&blocks[70], 0).sender();
            let active = account(&view, &blocks[split.0 - 1], sender).unwrap();
            assert_eq!(active.1, Unsigned::from(nonce));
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
    assert_eq!(db.view().unwrap().status().revision, revision + 1015);
    db
}

pub(super) fn through_8430(w: &J) -> Vec<J> {
    let mut suffix = consecutive::through_8401(&consecutive::window());
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8430(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 22442 } else { 46186 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8401, 8430, "93202578822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1432, 4735, 53531, 6197)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8431, 8465, 71192, 16887)
        );
    }
}
