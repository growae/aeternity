use super::*;
use ae_types::AccountPublicKey;
use consecutive::spend;
use existing_recipient::account;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_9050.json",
        "44956faf6e9f7d3638afba32acfdb47afcb179956047bebcc69438a8257a05ec",
    );
    assert_eq!(data["end"], 9050);
    assert_eq!(
        data["digest"],
        "b83b7f78fb614ced19b3bdf165de1796a8f53ff525c78c6fb492b8d3a5dffc3c"
    );
    data
}

fn amount(value: &str) -> Unsigned {
    Unsigned::from_decimal(value).unwrap()
}

// A four-payment microblock opens generation 8909. Eight unrelated spends
// share later microblocks. The first 80 microblocks retain 83 of the 163
// consecutive payments by the beneficiary of key 8868.
fn distribution(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let payer = spend(&blocks[72], 0).sender();
    let (before, nonce) = account(view, &blocks[71], payer).unwrap();
    assert_eq!(nonce, 5797u64.into());
    let mut recipients = BTreeSet::new();
    let mut amount_sent = Unsigned::from(0u64);
    let mut others = 0;
    for (i, b) in blocks[72..=231].iter().enumerate() {
        let Block::Micro(m) = b else { panic!() };
        assert_eq!(m.header.common.height, 8909);
        if i == 0 {
            assert_eq!(m.transactions.len(), 4);
        }
        for j in 0..m.transactions.len() {
            let tx = spend(b, j);
            assert_ne!(tx.recipient().value, payer.0);
            if tx.sender() != payer {
                others += 1;
                continue;
            }
            assert!(recipients.insert(tx.recipient().value));
            assert_eq!(tx.nonce(), &(5797u64 + recipients.len() as u64).into());
            assert_eq!(tx.fee(), &21_000u64.into());
            amount_sent = amount_sent.add(tx.amount());
        }
        if i == 79 || i == 159 {
            let (n, other, paid) = if i == 79 {
                (83, 3, "10993847400000000000000")
            } else {
                (163, 8, "19710977500000000000000")
            };
            assert_eq!((recipients.len(), others), (n, other));
            assert_eq!(amount_sent, amount(paid));
            let debited = amount_sent.add(&Unsigned::from(21_000u64).mul_u64(n as u64));
            assert_eq!(
                account(view, b, payer),
                Some((
                    before.checked_sub(&debited).unwrap(),
                    (5797u64 + n as u64).into()
                ))
            );
        }
    }
    assert_eq!(spend(&blocks[152], 0).nonce(), &5_881u64.into());
    assert_eq!(spend(&blocks[233], 1).nonce(), &5_961u64.into());
}

// The first half ends at nonce 501. An unrelated transaction precedes
// nonce 527 in the only two-transaction block of this generation.
fn short_ttl(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let payer = spend(&blocks[471], 0).sender();
    let mut recipients = BTreeSet::new();
    let mut total = Unsigned::from(0u64);
    for (index, b) in blocks[471..=544].iter().enumerate() {
        let Block::Micro(m) = b else { panic!() };
        let slot = usize::from(index == 62);
        assert_eq!(
            (m.header.common.height, m.transactions.len()),
            (8972, slot + 1)
        );
        let tx = spend(b, slot);
        assert_eq!(tx.sender(), payer);
        assert!(recipients.insert(tx.recipient().value));
        assert_eq!(tx.nonce(), &(465u64 + index as u64).into());
        assert_eq!(tx.ttl(), &8_982u64.into());
        assert_eq!(tx.fee(), &20_000u64.into());
        total = total.add(tx.amount());
    }
    assert_eq!(total, amount("3257755676999999987712"));
    let other = spend(&blocks[533], 0);
    assert_ne!(other.sender(), payer);
    assert_eq!(other.fee(), &18_080u64.into());
    assert_eq!(
        view.require_record(blocks[507].hash().unwrap())
            .unwrap()
            .fees,
        740_000u64.into()
    );
    assert_eq!(
        view.require_record(blocks[545].hash().unwrap())
            .unwrap()
            .fees,
        1_498_080u64.into()
    );
}

// At 8975 an unrelated spend has already incurred fees in this generation.
// A zero transfer is followed by a payment from the same sender.
fn zero_then_credit(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let zero = spend(&blocks[556], 0);
    let next = spend(&blocks[557], 0);
    let recipient = AccountPublicKey(zero.recipient().value);
    assert_eq!(next.recipient().value, recipient.0);
    assert_eq!(zero.sender(), next.sender());
    assert_eq!(zero.amount(), &0u64.into());
    assert_eq!(next.amount(), &amount("82818734000000000000"));
    let (original, nonce) = account(view, &blocks[555], recipient).unwrap();
    assert_eq!(original, amount("704581489479001082130"));
    assert_eq!(
        account(view, &blocks[556], recipient),
        Some((original.clone(), nonce.clone()))
    );
    assert_eq!(
        account(view, &blocks[557], recipient),
        Some((original.add(next.amount()), nonce))
    );
    let mut balance = account(view, &blocks[555], zero.sender()).unwrap().0;
    for (index, tx, n, fees) in [
        (556, zero, 4u64, 210_000_000_017_870u64),
        (557, next, 5, 210_000_000_035_740),
    ] {
        assert_eq!(tx.nonce(), &n.into());
        assert_eq!(tx.fee(), &17_870u64.into());
        balance = balance.checked_sub(&tx.amount().add(tx.fee())).unwrap();
        assert_eq!(
            account(view, &blocks[index], tx.sender()),
            Some((balance.clone(), n.into()))
        );
        assert_eq!(
            view.require_record(blocks[index].hash().unwrap())
                .unwrap()
                .fees,
            fees.into()
        );
    }
}

// For both high-volume senders, find a spend that depends on the matured
// credits. The canonical balance covers the debit. Removing those earlier
// credits leaves less than the amount plus the fee.
fn credited_spends(view: &repo::View<Snapshot<'_>>, blocks: &[Block], ledger: &[J]) {
    for (i, n, expected) in [
        (170usize, 5_899u64, "15946001680000000000000"),
        (553, 577, "1876000000000000000000"),
    ] {
        let tx = spend(&blocks[i], 0);
        let sender = tx.sender();
        assert_eq!(tx.nonce(), &n.into());
        let mut credited = Unsigned::from(0u64);
        for row in &ledger[1..i] {
            if row["kind"] != "key" {
                continue;
            }
            for delta in row["accounts"].as_array().unwrap() {
                if hash(&delta["key"]).0 == sender.0 {
                    let after = number(&delta["after_state"]["balance"]);
                    let before = number(&delta["before"]["balance"]);
                    credited = credited.add(&after.checked_sub(&before).unwrap());
                }
            }
        }
        assert_eq!(credited, amount(expected));
        let debit = tx.amount().add(tx.fee());
        let (prior, nonce) = account(view, &blocks[i - 1], sender).unwrap();
        assert_eq!(nonce, (n - 1).into());
        assert!(
            prior
                .checked_sub(&credited)
                .unwrap()
                .checked_sub(&debit)
                .is_err()
        );
        assert_eq!(
            account(view, &blocks[i], sender),
            Some((prior.checked_sub(&debit).unwrap(), n.into()))
        );
    }
}

// The smaller subsidy first leaves the 180-key pending window at 9047.
// The next two keys settle fees charged by the first four microblocks of
// this replay. The beneficiaries reverse their roles between those payouts.
fn settlement(view: &repo::View<Snapshot<'_>>, blocks: &[Block], w: &J) {
    let key = |i: usize, h: u64| {
        let Block::Key(header) = &blocks[i] else {
            panic!()
        };
        assert_eq!(header.common.height, h);
        assert_eq!(
            view.canonical_key(h).unwrap(),
            Some(blocks[i].hash().unwrap())
        );
        AccountPublicKey(header.beneficiary)
    };
    let a = key(0, 8867);
    let b = key(2, 8868);
    assert_ne!(a, b);
    assert_eq!(a, key(6, 8869));
    assert_eq!(b, spend(&blocks[72], 0).sender());
    let fees = |i: usize| view.require_record(blocks[i].hash().unwrap()).unwrap().fees;
    assert_eq!(fees(0), 0u64.into());
    assert_eq!(fees(1), 17_870u64.into());
    assert_eq!(fees(2), fees(1));
    assert_eq!(fees(5), 1_050_000_000_018_080u64.into());
    assert_eq!(fees(6), fees(5));
    let credit = |i: usize, recipient, coins: u64, fee: u64| {
        let (prior, nonce) = account(view, &blocks[i - 1], recipient).unwrap();
        let paid = Unsigned::from(coins)
            .mul_u64(1_000_000_000_000_000_000)
            .add(&fee.into());
        assert_eq!(
            account(view, &blocks[i], recipient),
            Some((prior.add(&paid), nonce))
        );
    };
    for (i, h) in [(723, 9046), (724, 9047), (727, 9048), (728, 9049)] {
        key(i, h);
    }
    credit(723, b, 469, 210_000_000_000_000);
    credit(724, a, 468, 0);
    credit(727, a, 0, 7_148);
    credit(727, b, 468, 10_722);
    credit(728, b, 0, 420_000_000_007_232);
    credit(728, a, 468, 630_000_000_010_848);
    let previous = after_mixed::supply_at(view, &w["supply"][179]);
    let current = after_mixed::supply_at(view, &w["supply"][180]);
    assert_eq!((previous.height, current.height), (9046, 9047));
    assert_eq!(
        current.total,
        previous.total.add(&amount("468000000000000000000"))
    );
    assert_eq!(current.pending_rewards, previous.pending_rewards);
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = pending_issuance::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 731);
    assert_eq!(ledger[0]["height"], 8867);
    assert_eq!(ledger[730]["cumulative_work"], "33598334641638098");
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
    assert_eq!(balances.len(), 3305);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (36, 12));
        assert_eq!(fees, 13_990_000_020_187_840u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("85823000000000000000000").unwrap()
        );
        distribution(&view, &blocks);
        short_ttl(&view, &blocks);
        zero_then_credit(&view, &blocks);
        credited_spends(&view, &blocks, &ledger);
        settlement(&view, &blocks, &w);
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
        (547, 713, 2599),
    );

    // A rollback by height detaches the entire generation. The transactions
    // remain available to clients, but their locations are no longer canonical.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[725]["hash"])), (726, 0, 2), 3),
        (Target::Height(9047), (725, 2, 1), 3),
        (Target::Key(hash(&ledger[724]["hash"])), (725, 0, 3), 3),
        (
            Target::Micro(hash(&ledger[507]["hash"])),
            (508, 0, 219),
            256,
        ),
        (Target::Height(8972), (471, 74, 181), 256),
        (Target::Key(hash(&ledger[470]["hash"])), (471, 0, 256), 256),
        (
            Target::Micro(hash(&ledger[151]["hash"])),
            (152, 0, 597),
            683,
        ),
        (Target::Height(8909), (72, 160, 512), 683),
        (Target::Key(hash(&ledger[71]["hash"])), (72, 0, 683), 683),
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
                after_mixed::supply_at(&view, &w["supply"][(h - 8867) as usize]).height,
                h
            );
            let micro = matches!(target, Target::Micro(_));
            let tip_block = &blocks[split.0 - 1];
            // Check the account before the generation and after the retained prefix.
            let (key, count, keep, payment, prior, retained) = match h {
                9047 => (
                    724usize,
                    2usize,
                    1usize,
                    (725usize, 0usize),
                    ("148443599999999928520", 4u64),
                    ("443599999999910650", 5u64),
                ),
                8972 => (
                    470usize,
                    74usize,
                    37usize,
                    (471usize, 0usize),
                    ("8425691304599998373056", 464u64),
                    ("6842289499599997633056", 501u64),
                ),
                8909 => (
                    71usize,
                    160usize,
                    80usize,
                    (72usize, 0usize),
                    ("30235839492321591628171", 5797u64),
                    ("19241992092321589885171", 5880u64),
                ),
                _ => panic!(),
            };
            let payer = spend(&blocks[payment.0], payment.1).sender();
            let (value, nonce) = if micro { retained } else { prior };
            assert_eq!(
                account(&view, tip_block, payer),
                Some((amount(value), nonce.into()))
            );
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
    assert_eq!(db.view().unwrap().status().revision, revision + 3160);
    db
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let mut suffix = pending_issuance::through_8867(&pending_issuance::window());
    suffix.extend(rows(&w));
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 33727 } else { 57471 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8867, 9050, "93493174822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (2052, 6185, 55584, 8267)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (9051, 9915, 73245, 18957)
        );
    }
}
