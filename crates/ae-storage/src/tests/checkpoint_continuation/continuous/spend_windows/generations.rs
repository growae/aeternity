use super::*;
use ae_codec::headers::Header;
use ae_types::AccountPublicKey;

const OPENING_DIGEST: &str = "63dcb7717647971a2f8f7bc507c466bb2f577cc1a18477a469c18eaa4fffa940";

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_7918.json",
        "a544966384afd36edc75a8e1570f19891dd3afdc310a7f002ab59ccd64f3c094",
    );
    assert_eq!(data["end"], 7918);
    assert_eq!(
        data["digest"],
        "1a9c06dc3da453bd5cc63c2867334e042cb73a99bbe45dcb2e7fa7d454e57e2f"
    );
    data
}

fn rewards(view: &repo::View<Snapshot<'_>>, window: &J) -> AccountPublicKey {
    let points: Vec<_> = window["supply"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| after_mixed::supply_at(view, row))
        .collect();
    assert_eq!(
        points.iter().map(|x| x.height).collect::<Vec<_>>(),
        [7867, 7868, 7869, 7899, 7900, 7903, 7904, 7918]
    );
    let ae = Unsigned::from(1_000_000_000_000_000_000u64);
    // All new keys issue 469 AE. The 180-key delay still releases 470 AE.
    assert_eq!(points[7].total, points[0].total.add(&ae.mul_u64(51 * 469)));
    let beneficiary = |height| {
        let hash = view.canonical_key(height).unwrap().unwrap();
        let Header::Key(key) = view.require_header(hash).unwrap() else {
            panic!()
        };
        AccountPublicKey(key.beneficiary)
    };
    let credit = |id: Hash256, address: AccountPublicKey, amount: Unsigned| {
        let parent = Hash256(view.require_header(id).unwrap().common().previous_hash);
        let balance = |block| {
            view.trees(block, Default::default())
                .unwrap()
                .accounts
                .lookup(address)
                .unwrap()
                .unwrap()
        };
        let before = balance(parent);
        let after = balance(id);
        assert_eq!(before.nonce(), after.nonce());
        assert_eq!(after.balance(), &before.balance().add(&amount));
    };
    for (i, due) in [(2usize, 1_000_000_000_000u64), (4, 17_000), (6, 0)] {
        let before = &points[i - 1];
        let after = &points[i];
        let matured = view.canonical_key(after.height - 180).unwrap().unwrap();
        assert_eq!(view.require_record(matured).unwrap().fees, due.into());
        let added = view.require_record(after.key).unwrap().fees;
        assert_eq!(
            after.pending_rewards.add(&ae).add(&due.into()),
            before.pending_rewards.add(&added)
        );
        assert_eq!(after.total, before.total.add(&ae.mul_u64(469)));
    }
    // At 7869 the fee splits between two beneficiaries. At 7900 the same
    // beneficiary owns both keys, so both shares reach one account.
    let sender = beneficiary(7689);
    assert_ne!(beneficiary(7688), sender);
    credit(points[2].key, beneficiary(7688), 400_000_000_000u64.into());
    credit(
        points[2].key,
        sender,
        ae.mul_u64(470).add(&600_000_000_000u64.into()),
    );
    assert_eq!(beneficiary(7719), beneficiary(7720));
    credit(
        points[4].key,
        beneficiary(7720),
        ae.mul_u64(470).add(&17_000u64.into()),
    );
    credit(points[7].key, beneficiary(7738), ae.mul_u64(470));
    sender
}

fn payments(blocks: &[Block], sender: AccountPublicKey) {
    let mut nonce = 3343u64;
    let mut recipients = BTreeSet::new();
    let mut amount = Unsigned::from(0u64);
    let mut generation = (0usize, 0usize, 0usize);
    let mut fees = Unsigned::from(0u64);
    for block in blocks {
        let Block::Micro(m) = block else { continue };
        let selected = m.header.common.height == 7903;
        if selected {
            generation.0 += 1;
            generation.1 += m.transactions.len();
        }
        for tx in &m.transactions {
            let ae_tx::TransactionLeaf::Spend(p) = tx.transaction().view().leaf() else {
                panic!()
            };
            if selected {
                fees = fees.add(p.fee());
            }
            if p.sender() == sender {
                nonce += 1;
                generation.2 += usize::from(selected);
                assert_eq!(p.nonce(), &nonce.into());
                assert_eq!(p.fee(), &21_000u64.into());
                assert!(recipients.insert(p.recipient().value));
                amount = amount.add(p.amount());
            }
        }
    }
    assert_eq!(generation, (173, 198, 179));
    assert_eq!(fees, 840_000_004_081_400u64.into());
    assert_eq!((nonce, recipients.len()), (3528, 185));
    assert_eq!(
        amount,
        Unsigned::from_decimal("20709021200000000000000").unwrap()
    );
    let Block::Micro(batch) = &blocks[112] else {
        panic!()
    };
    assert_eq!(
        (batch.header.common.height, batch.transactions.len()),
        (7898, 65)
    );
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let window = window();
    let mut ledger = vec![rows(&issuance::window()).pop().unwrap()];
    ledger.extend(rows(&window));
    assert_eq!(ledger.len(), 403);
    assert_eq!(ledger[0]["height"], 7867);
    assert_eq!(ledger[402]["cumulative_work"], "18405295459889434");
    let blocks: Vec<_> = ledger.iter().map(block).collect();
    let opening = hash(&ledger[0]["hash"]);
    let (mut db, balances, revision) =
        after_mixed::append(db, directory, identity, anchor, &ledger, &blocks);
    assert_eq!(balances.len(), 2302);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        payments(&blocks, rewards(&view, &window));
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
        (351, 484, 2843),
    );
    // The same generation can remain canonical through its last micro,
    // be retained off chain by height, or be removed by rolling back to its key.
    for (target, split, budget) in [
        (
            Target::Micro(hash(&ledger[300]["hash"])),
            (301, 0, 125),
            323,
        ),
        (Target::Height(7903), (128, 173, 125), 323),
        (Target::Key(hash(&ledger[127]["hash"])), (128, 0, 323), 323),
        (
            Target::Micro(hash(&ledger[112]["hash"])),
            (113, 0, 333),
            398,
        ),
        (Target::Key(hash(&ledger[13]["hash"])), (14, 0, 472), 472),
        (Target::Key(opening), (1, 0, 484), 484),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            if split.0 == 14 {
                assert_eq!(view.canonical_key(7869).unwrap(), None);
                after_mixed::supply_at(&view, &window["supply"][1]);
            }
            if matches!(split.0, 128 | 301) {
                assert_eq!(view.canonical_key(7904).unwrap(), None);
                after_mixed::supply_at(&view, &window["supply"][5]);
                let id = hash(&ledger[300]["hash"]);
                if split.0 == 128 && split.1 == 0 {
                    assert!(view.record(id).unwrap().is_none());
                } else {
                    assert_eq!(view.is_canonical(id).unwrap(), split.0 == 301);
                    assert_eq!(
                        view.trees(id, Default::default()).unwrap().roots().hash(),
                        hash(&ledger[300]["state"])
                    );
                    assert_eq!(
                        view.require_record(id).unwrap().fees,
                        840_000_004_081_400u64.into()
                    );
                }
            }
        }
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
    }
    assert_eq!(db.view().unwrap().status().revision, revision + 1968);
    db
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let window = window();
    let mut suffix = issuance::through_7867(&issuance::window());
    suffix.extend(rows(&window));
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 10_577 } else { 34_321 });
    assert_eq!(view.status().tip, Some(hash(&window["tip"])));
    rewards(&view, &window);
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (920, 2850, 50_737, 3800)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (7919, 6580, 68_398, 14_490)
        );
    }
}
