use super::*;
use ae_types::AccountPublicKey;

const OPENING_DIGEST: &str = "b1f334de062185addc067f5e58821e1582a20b36c669a1991371b395859566bf";

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_7867.json",
        "032674a00db27b7c1ac879b2f3c3f9b42103ebe547f82b62c7ffe6b2ef3995d8",
    );
    assert_eq!(data["end"], 7867);
    assert_eq!(
        data["digest"],
        "cc3ae17cbc8522f7781c66d12045d7a5ea61f30cb42fcba894208629e71f8fc7"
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
    let [opening, before, paid, prior, reduced, closing] = points.as_slice() else {
        panic!()
    };
    assert_eq!(
        points.iter().map(|p| p.height).collect::<Vec<_>>(),
        [7833, 7840, 7841, 7843, 7844, 7867]
    );
    // The 7660 call survives two more micros, clears at 7661 and pays out at 7841.
    let sender = payouts::settlement(
        view,
        before,
        paid,
        &[(5, 1335)],
        (1_709_210, 1335),
        (684_218, 0),
    );

    // At 7844 the pending window gains 469 AE and the new fees, and drops
    // the 470 AE settled at 7664. Only the new subsidy increases total supply.
    let ae = Unsigned::from(1_000_000_000_000_000_000u64);
    let fees = view.require_record(reduced.key).unwrap().fees;
    assert_eq!(fees, 210_000u64.into());
    assert_eq!(
        reduced.pending_rewards.add(&ae),
        prior.pending_rewards.add(&fees)
    );
    assert_eq!(reduced.total, prior.total.add(&ae.mul_u64(469)));
    assert_eq!(prior.total, opening.total.add(&ae.mul_u64(10 * 470)));
    assert_eq!(closing.total, prior.total.add(&ae.mul_u64(24 * 469)));
    sender
}

fn payments(view: &repo::View<Snapshot<'_>>, blocks: &[Block], sender: AccountPublicKey) {
    let mut pairs = BTreeMap::new();
    let mut recipients = BTreeSet::new();
    let mut nonce = 2882u64;
    let mut total = Unsigned::from(0u64);
    let mut self_payments = Vec::new();
    for (i, block) in blocks.iter().enumerate() {
        let Block::Micro(m) = block else { continue };
        for (j, signed) in m.transactions.iter().enumerate() {
            let ae_tx::TransactionLeaf::Spend(p) = signed.transaction().view().leaf() else {
                panic!()
            };
            let recipient = AccountPublicKey(p.recipient().value);
            *pairs.entry((p.sender(), recipient)).or_insert(0usize) += 1;
            if p.sender() == sender {
                nonce += 1;
                assert_eq!(p.nonce(), &nonce.into());
                assert!(recipients.insert(recipient));
                assert_eq!(p.fee(), &21_000u64.into());
                assert_eq!(p.ttl(), &0u64.into());
                total = total.add(p.amount());
            }
            if p.sender() == recipient {
                self_payments.push((i, j));
                assert_eq!(m.header.common.height, 7842);
                assert_eq!(p.nonce(), &1u64.into());
                assert_eq!(p.ttl(), &10_000u64.into());
                assert_eq!(p.amount(), &100_000_000_000_000u64.into());
                assert_eq!(p.fee(), &210_000_000_000_000u64.into());
                let balance = |id| {
                    view.trees(id, Default::default())
                        .unwrap()
                        .accounts
                        .lookup(recipient)
                        .unwrap()
                        .unwrap()
                };
                let before = balance(Hash256(m.header.common.previous_hash));
                let after = balance(block.hash().unwrap());
                assert_eq!(before.balance(), &after.balance().add(p.fee()));
                assert_eq!(after.nonce(), p.nonce());
            }
        }
    }
    assert_eq!(self_payments, [(199, 1)]);
    assert_eq!((nonce, recipients.len()), (3343, 461));
    assert_eq!(
        total,
        Unsigned::from_decimal("81236173400000000000000").unwrap()
    );
    let mut repeated: Vec<_> = pairs.into_values().filter(|n| *n > 1).collect();
    repeated.sort_unstable();
    assert_eq!(repeated, [2, 2, 2, 2, 2, 2, 4, 7]);
    // A second sender closes each large batch after 98 and 60 consecutive payments.
    for (index, height, size) in [(127usize, 7839, 99usize), (170, 7842, 61)] {
        let Block::Micro(m) = &blocks[index] else {
            panic!()
        };
        assert_eq!(
            (m.header.common.height, m.transactions.len()),
            (height, size)
        );
        for (j, tx) in m.transactions.iter().enumerate() {
            let ae_tx::TransactionLeaf::Spend(p) = tx.transaction().view().leaf() else {
                panic!()
            };
            assert_eq!(p.sender() == sender, j + 1 < size);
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
    let mut ledger = vec![rows(&payouts::window()).pop().unwrap()];
    ledger.extend(rows(&window));
    assert_eq!(ledger.len(), 326);
    assert_eq!(ledger[0]["height"], 7833);
    assert_eq!(ledger[325]["cumulative_work"], "17948524783494652");
    let blocks: Vec<_> = ledger.iter().map(block).collect();
    let opening = hash(&ledger[0]["hash"]);
    let (mut db, balances, revision) =
        after_mixed::append(db, directory, identity, anchor, &ledger, &blocks);
    assert_eq!(balances.len(), 2252);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        payments(&view, &blocks, rewards(&view, &window));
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
        (291, 508, 7797),
    );
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[251]["hash"])), (252, 0, 66), 76),
        (Target::Height(7843), (251, 1, 66), 76),
        (
            Target::Micro(hash(&ledger[199]["hash"])),
            (200, 0, 126),
            217,
        ),
        (Target::Key(hash(&ledger[167]["hash"])), (168, 0, 217), 217),
        (
            Target::Micro(hash(&ledger[127]["hash"])),
            (128, 0, 256),
            355,
        ),
        (Target::Height(7839), (127, 40, 217), 355),
        (Target::Height(7833), (1, 120, 355), 508),
        (Target::Key(opening), (1, 0, 508), 508),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            if split.0 == 168 {
                assert_eq!(view.canonical_key(7841).unwrap(), None);
                after_mixed::supply_at(&view, &window["supply"][1]);
            }
            if split.0 == 251 {
                assert_eq!(view.canonical_key(7844).unwrap(), None);
                after_mixed::supply_at(&view, &window["supply"][3]);
            }
            if split.1 > 0 {
                let last = &ledger[split.0 + split.1 - 1];
                let id = hash(&last["hash"]);
                assert!(!view.is_canonical(id).unwrap());
                assert_eq!(
                    view.trees(id, Default::default()).unwrap().roots().hash(),
                    hash(&last["state"])
                );
                assert_eq!(view.require_record(id).unwrap().fees, number(&last["fees"]));
            }
        }
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
    }
    assert_eq!(db.view().unwrap().status().revision, revision + 1652);
    db
}

pub(super) fn through_7867(window: &J) -> Vec<J> {
    let (mut suffix, _) = mixed::ledger();
    suffix.remove(0);
    suffix.extend(rows(&after_mixed::window()));
    suffix.extend(rows(&payouts::window()));
    suffix.extend(rows(window));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let window = window();
    let suffix = through_7867(&window);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 8609 } else { 32_353 });
    assert_eq!(view.status().tip, Some(hash(&window["tip"])));
    rewards(&view, &window);
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (869, 2499, 50_253, 3398)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (7868, 6229, 67_914, 14_088)
        );
    }
}
