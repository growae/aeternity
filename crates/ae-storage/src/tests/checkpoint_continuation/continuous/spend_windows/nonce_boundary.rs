use super::*;
use ae_codec::headers::Header;
use ae_types::AccountPublicKey;
use consecutive::spend;
use existing_recipient::account;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8819.json",
        "903b95591dbf5e9fcc19109406fa7f7d8bf57f01e145f4f08e86233ffd0baa1f",
    );
    assert_eq!(data["end"], 8819);
    assert_eq!(
        data["digest"],
        "d41cf184ddc39d7c1e862d8da0b5699fc14b37ece01187ded90dc035c9c2e708"
    );
    data
}

fn amount(value: &str) -> Unsigned {
    Unsigned::from_decimal(value).unwrap()
}

// The self-payment at 8637 charges only its fee. The fee closes at 8638
// and joins the subsidy exactly 180 keys later in this same window.
fn self_payment(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let tx = spend(&blocks[8], 0);
    let sender = tx.sender();
    assert_eq!(sender.0, tx.recipient().value);
    assert_eq!(tx.nonce(), &3u64.into());
    assert_eq!(tx.amount(), &500_000_000_000_000_000u64.into());
    assert_eq!(tx.fee(), &17_940u64.into());
    assert_eq!(tx.ttl(), &10_000u64.into());
    let (balance, nonce) = account(view, &blocks[7], sender).unwrap();
    assert_eq!(nonce, 2u64.into());
    assert_eq!(
        account(view, &blocks[8], sender),
        Some((balance.checked_sub(tx.fee()).unwrap(), 3u64.into()))
    );
    for b in &blocks[8..=9] {
        assert_eq!(
            &view.require_record(b.hash().unwrap()).unwrap().fees,
            tx.fee()
        );
    }
    let beneficiary = |i: usize, height: u64| {
        let Header::Key(header) = view.require_header(blocks[i].hash().unwrap()).unwrap() else {
            panic!()
        };
        assert_eq!(header.common.height, height);
        AccountPublicKey(header.beneficiary)
    };
    let payee = beneficiary(7, 8637);
    assert_eq!(payee, beneficiary(9, 8638));
    assert_eq!(
        view.canonical_key(8818).unwrap(),
        Some(blocks[277].hash().unwrap())
    );
    let (before, nonce) = account(view, &blocks[276], payee).unwrap();
    let expected = before.add(&amount("469000000000000000000")).add(tx.fee());
    assert_eq!(account(view, &blocks[277], payee), Some((expected, nonce)));
}

// Two 8699 microblocks create and then credit one previously absent account.
fn repeated_recipient(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let first = spend(&blocks[74], 0);
    let sender = first.sender();
    let recipient = AccountPublicKey(first.recipient().value);
    assert_eq!(account(view, &blocks[73], recipient), None);
    let mut balance = amount("2910049900000000000000");
    let mut credits = Unsigned::from(0u64);
    for (i, n, value) in [
        (74, 1u64, "100000000000000000000"),
        (75, 2, "2810000000000000000000"),
    ] {
        let tx = spend(&blocks[i], 0);
        assert_eq!(tx.sender(), sender);
        assert_eq!(tx.recipient().value, recipient.0);
        assert_eq!(tx.nonce(), &n.into());
        assert_eq!(tx.amount(), &amount(value));
        assert_eq!(tx.fee(), &840_000_000_000_000u64.into());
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
            Some((credits.clone(), 0u64.into()))
        );
    }
    assert_eq!(balance, 48_220_000_000_000_000u64.into());
}

// One sender pays 72 recipients over the first 61 microblocks at 8802.
// The 31st microblock ends on nonce 255. The next widens the account nonce.
fn nonce_width(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let sender = spend(&blocks[200], 0).sender();
    let mut balance = amount("40834015579710033638156");
    let mut nonce = 218u64;
    assert_eq!(
        account(view, &blocks[199], sender),
        Some((balance.clone(), nonce.into()))
    );
    let mut recipients = BTreeSet::new();
    let mut total = Unsigned::from(0u64);
    for b in &blocks[200..=260] {
        let Block::Micro(m) = b else { panic!() };
        assert_eq!(m.header.common.height, 8802);
        for j in 0..m.transactions.len() {
            let tx = spend(b, j);
            nonce += 1;
            assert_eq!(tx.sender(), sender);
            assert_eq!(tx.nonce(), &nonce.into());
            assert!(recipients.insert(tx.recipient().value));
            assert_eq!(tx.fee(), &20_000u64.into());
            assert_eq!(tx.ttl(), &0u64.into());
            total = total.add(tx.amount());
            balance = balance.checked_sub(&tx.amount().add(tx.fee())).unwrap();
        }
        assert_eq!(
            account(view, b, sender),
            Some((balance.clone(), nonce.into()))
        );
    }
    assert_eq!((nonce, recipients.len()), (290, 72));
    assert_eq!(total, amount("29203024289800000000000"));
    assert_eq!(balance, amount("11630991289910032198156"));
    for (i, j, n, image) in [
        (230, 1, 255u64, "cf0a0181ff8a037e0e9e34290897f06c"),
        (231, 0, 256, "d00a018201008a037183175240d9c5be4c"),
    ] {
        assert_eq!(spend(&blocks[i], j).nonce(), &n.into());
        let trees = view
            .trees(blocks[i].hash().unwrap(), Default::default())
            .unwrap();
        let current = trees.accounts.lookup(sender).unwrap().unwrap();
        assert_eq!(hex::encode(current.serialize().unwrap()), image);
    }
    let last = spend(&blocks[261], 0);
    assert_ne!(last.sender(), sender);
    assert_eq!(last.nonce(), &4u64.into());
    assert_eq!(last.amount(), &15_000_000_000_000_000_000u64.into());
    assert_eq!(
        account(view, &blocks[261], sender),
        Some((balance, nonce.into()))
    );
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = pooled_credits::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 279);
    assert_eq!(ledger[0]["height"], 8630);
    assert_eq!(ledger[278]["cumulative_work"], "30076222511040440");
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
    assert_eq!(balances.len(), 3195);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (47, 24));
        assert_eq!(fees, 13_680_000_024_829_680u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("88641000000000000000000").unwrap()
        );
        self_payment(&view, &blocks);
        repeated_recipient(&view, &blocks);
        nonce_width(&view, &blocks);
        anchored::verify_window(
            db,
            &ledger,
            &blocks,
            &balances,
            Some((opening["leaf_digest"].as_str().unwrap(), &w)),
        )
    };
    let expected = verify(&db);
    for i in [50, 173, 174] {
        assert_eq!(spend(&blocks[i], 0).ttl(), &9_007_199_254_740_991u64.into());
    }
    prefixes::check_window(&db.view().unwrap(), &blocks, &w["prefixes"], (89, 100, 111));

    // A rollback by height detaches the entire generation. The transactions
    // remain available to clients, but their locations are no longer canonical.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[230]["hash"])), (231, 0, 36), 73),
        (Target::Height(8802), (200, 62, 0), 73),
        (Target::Key(hash(&ledger[199]["hash"])), (200, 0, 73), 73),
        (Target::Micro(hash(&ledger[74]["hash"])), (75, 0, 95), 96),
        (Target::Height(8699), (74, 2, 94), 96),
        (Target::Key(hash(&ledger[73]["hash"])), (74, 0, 96), 96),
        (Target::Micro(hash(&ledger[8]["hash"])), (9, 0, 99), 100),
        (Target::Height(8637), (8, 1, 99), 100),
        (Target::Key(hash(&ledger[7]["hash"])), (8, 0, 100), 100),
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
                after_mixed::supply_at(&view, &w["supply"][(h - 8630) as usize]).height,
                h
            );
            let micro = matches!(target, Target::Micro(_));
            let tip_block = &blocks[split.0 - 1];
            let (key, count, keep) = match h {
                8637 => {
                    let sender = spend(&blocks[8], 0).sender();
                    let (value, n) = if micro {
                        ("999999999999946320", 3u64)
                    } else {
                        ("999999999999964260", 2)
                    };
                    assert_eq!(
                        account(&view, tip_block, sender),
                        Some((amount(value), n.into()))
                    );
                    (7, 1, 1)
                }
                8699 => {
                    let first = spend(&blocks[74], 0);
                    let recipient = AccountPublicKey(first.recipient().value);
                    let (value, n) = if micro {
                        ("2810049060000000000000", 1u64)
                    } else {
                        ("2910049900000000000000", 0)
                    };
                    assert_eq!(
                        account(&view, tip_block, first.sender()),
                        Some((amount(value), n.into()))
                    );
                    assert_eq!(
                        account(&view, tip_block, recipient),
                        micro.then(|| (first.amount().clone(), 0u64.into()))
                    );
                    (73, 2, 1)
                }
                8802 => {
                    let sender = spend(&blocks[200], 0).sender();
                    let (value, n) = if micro {
                        ("16492442538610032898156", 255u64)
                    } else {
                        ("40834015579710033638156", 218)
                    };
                    assert_eq!(
                        account(&view, tip_block, sender),
                        Some((amount(value), n.into()))
                    );
                    // Height keeps all 62 microblocks and 73 payment
                    // locations available to clients off the canonical chain.
                    if matches!(target, Target::Height(_)) {
                        assert_eq!((split.1, split.2), (62, 0));
                    }
                    (199, 62, 31)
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
    assert_eq!(db.view().unwrap().status().revision, revision + 1854);
    db
}

pub(super) fn through_8819(w: &J) -> Vec<J> {
    let mut suffix = pooled_credits::through_8630(&pooled_credits::window());
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8819(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 27156 } else { 50900 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8630, 8819, "93385019822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1821, 5079, 53960, 6930)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8820, 8809, 71621, 17620)
        );
    }
}
