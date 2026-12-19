use super::*;
use ae_codec::headers::Header;
use ae_types::AccountPublicKey;

const OPENING_DIGEST: &str = "d01b1212dda9f1f2d82d715cf4584155b3deeb6c2c1bf4f42955552b74c82247";

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8000.json",
        "fdcf209431f1431afad76f65e33aa01df4aa85818d6d9515d956bf6db290e209",
    );
    assert_eq!(data["end"], 8000);
    assert_eq!(
        data["digest"],
        "47e99173db822856a500a8b5ac32f29b9a673e8c5a194968bcaae14c6dbb91b4"
    );
    assert_eq!(data["zero_prefixes"].as_array().unwrap().len(), 4);
    data
}

fn rewards(view: &repo::View<Snapshot<'_>>, window: &J) {
    let points: Vec<_> = window["supply"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| after_mixed::supply_at(view, row))
        .collect();
    assert_eq!(
        points.iter().map(|x| x.height).collect::<Vec<_>>(),
        [7918, 7945, 7946, 7949, 7950, 7974, 7975, 7999, 8000]
    );
    let ae = Unsigned::from(1_000_000_000_000_000_000u64);
    assert_eq!(points[8].total, points[0].total.add(&ae.mul_u64(82 * 469)));
    for i in [2usize, 4, 6, 8] {
        let before = &points[i - 1];
        let after = &points[i];
        let matured = view.canonical_key(after.height - 180).unwrap().unwrap();
        let due = view.require_record(matured).unwrap().fees;
        let added = view.require_record(after.key).unwrap().fees;
        assert_eq!(
            after.pending_rewards.add(&ae).add(&due),
            before.pending_rewards.add(&added)
        );
        assert_eq!(after.total, before.total.add(&ae.mul_u64(469)));
    }
    // The first beneficiary receives the floor of 40%. At 7946 the
    // remaining fraction goes to the beneficiary of the matured key.
    for (i, fee, share) in [(2usize, 330_876u64, 132_350u64), (8, 18_080, 7_232)] {
        let id = points[i].key;
        let maturity = points[i].height - 180;
        let beneficiary = |height| {
            let h = view.canonical_key(height).unwrap().unwrap();
            let Header::Key(k) = view.require_header(h).unwrap() else {
                panic!()
            };
            AccountPublicKey(k.beneficiary)
        };
        let mature = view.canonical_key(maturity).unwrap().unwrap();
        assert_eq!(view.require_record(mature).unwrap().fees, fee.into());
        let first = beneficiary(maturity - 1);
        let second = beneficiary(maturity);
        assert_ne!(first, second);
        let parent = Hash256(view.require_header(id).unwrap().common().previous_hash);
        let prior = view.trees(parent, Default::default()).unwrap().accounts;
        let current = view.trees(id, Default::default()).unwrap().accounts;
        for (address, amount) in [
            (first, Unsigned::from(share)),
            (second, ae.mul_u64(470).add(&(fee - share).into())),
        ] {
            let before = prior.lookup(address).unwrap().unwrap();
            let after = current.lookup(address).unwrap().unwrap();
            assert_eq!(after.nonce(), before.nonce());
            assert_eq!(after.balance(), &before.balance().add(&amount));
        }
    }
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let window = window();
    let mut ledger = vec![rows(&generations::window()).pop().unwrap()];
    ledger.extend(rows(&window));
    assert_eq!(ledger.len(), 373);
    assert_eq!(ledger[0]["height"], 7918);
    assert_eq!(ledger[372]["cumulative_work"], "19350737297089960");
    let blocks: Vec<_> = ledger.iter().map(block).collect();
    let opening = hash(&ledger[0]["hash"]);
    let (mut db, balances, revision) =
        after_mixed::append(db, directory, identity, anchor, &ledger, &blocks);
    assert_eq!(balances.len(), 2426);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        rewards(&view, &window);
        anchored::verify_window(
            db,
            &ledger,
            &blocks,
            &balances,
            Some((OPENING_DIGEST, &window)),
        )
    };
    let expected = verify(&db);
    prefixes::check_window(
        &db.view().unwrap(),
        &blocks,
        &window["prefixes"],
        (290, 568, 3734),
    );
    for (i, height, count) in [(292usize, 7974, 51), (300, 7976, 42), (356, 7993, 23)] {
        let Block::Micro(batch) = &blocks[i] else {
            panic!()
        };
        assert_eq!(
            (batch.header.common.height, batch.transactions.len()),
            (height, count)
        );
    }
    let Block::Micro(wide) = &blocks[176] else {
        panic!()
    };
    assert_eq!(wide.header.common.height, 7949);
    assert_eq!(wide.transactions.len(), 1);
    let ae_tx::TransactionLeaf::Spend(payment) = wide.transactions[0].transaction().view().leaf()
    else {
        panic!()
    };
    assert_eq!(payment.ttl(), &9_007_199_254_740_991u64.into());
    for (target, split, budget) in [
        (
            Target::Micro(hash(&ledger[292]["hash"])),
            (293, 0, 132),
            183,
        ),
        (
            Target::Micro(hash(&ledger[176]["hash"])),
            (177, 0, 300),
            347,
        ),
        (Target::Height(7949), (138, 40, 299), 347),
        (Target::Height(7945), (120, 4, 382), 388),
        (Target::Key(hash(&ledger[119]["hash"])), (120, 0, 388), 388),
        (Target::Key(opening), (1, 0, 568), 568),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            if split.0 == 120 {
                // The first 7945 micro records a zero balance for a new account.
                // A height target keeps that state off chain. A key target deletes it.
                assert_eq!(view.canonical_key(7946).unwrap(), None);
                after_mixed::supply_at(&view, &window["supply"][1]);
                let id = hash(&ledger[120]["hash"]);
                let Block::Micro(m) = &blocks[120] else {
                    panic!()
                };
                let ae_tx::TransactionLeaf::Spend(zero) =
                    m.transactions[1].transaction().view().leaf()
                else {
                    panic!()
                };
                assert_eq!(zero.amount(), &0u64.into());
                let account = AccountPublicKey(zero.recipient().value);
                assert!(
                    view.trees(change.new_tip, Default::default())
                        .unwrap()
                        .accounts
                        .lookup(account)
                        .unwrap()
                        .is_none()
                );
                assert!(!view.is_canonical(id).unwrap());
                if split.1 == 0 {
                    assert!(view.record(id).unwrap().is_none());
                } else {
                    let retained = view
                        .trees(id, Default::default())
                        .unwrap()
                        .accounts
                        .lookup(account)
                        .unwrap()
                        .unwrap();
                    assert_eq!(retained.serialize().unwrap(), [0xc4, 0x0a, 1, 0, 0]);
                }
            }
            if matches!(split.0, 138 | 177) {
                assert_eq!(view.canonical_key(7950).unwrap(), None);
                after_mixed::supply_at(&view, &window["supply"][3]);
                let id = hash(&ledger[176]["hash"]);
                assert_eq!(view.is_canonical(id).unwrap(), split.0 == 177);
                assert_eq!(
                    view.require_record(id).unwrap().fees,
                    7_770_000_000_810_700u64.into()
                );
                assert_eq!(
                    view.trees(id, Default::default()).unwrap().roots().hash(),
                    hash(&ledger[176]["state"])
                );
            }
        }
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
    }
    assert_eq!(db.view().unwrap().status().revision, revision + 1723);
    db
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let window = window();
    let mut suffix = issuance::through_7867(&issuance::window());
    suffix.extend(rows(&generations::window()));
    suffix.extend(rows(&window));
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 12_300 } else { 36_044 });
    assert_eq!(view.status().tip, Some(hash(&window["tip"])));
    rewards(&view, &window);
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1002, 3140, 51_305, 4172)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8001, 6870, 68_966, 14_862)
        );
    }
}
