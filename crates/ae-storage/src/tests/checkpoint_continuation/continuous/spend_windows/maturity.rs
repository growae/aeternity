use super::*;
use ae_codec::headers::Header;

const OPENING_DIGEST: &str = "4633fd68d7f2ee81ce9672041e9d0d03e57c2985a8d5209828ce1cc866937702";

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8174.json",
        "dfd1539df68f867593571ac85c96f3efa158c682827141739d3626fc859cb905",
    );
    assert_eq!(data["end"], 8174);
    assert_eq!(
        data["digest"],
        "916fa795be07ec45520bedea9a057d2ae44c77e312be566bc7b0666044919417"
    );
    data
}

// Reconstruct both shares from the beneficiaries of the old generation.
// When the two keys pay the same account there is just one balance delta.
pub(super) fn payouts(
    view: &repo::View<Snapshot<'_>>,
    ledger: &[J],
) -> (usize, usize, Unsigned, Unsigned) {
    let beneficiary = |h| {
        let key = view.canonical_key(h).unwrap().unwrap();
        let Header::Key(header) = view.require_header(key).unwrap() else {
            panic!()
        };
        header.beneficiary
    };
    let mut paid = Unsigned::from(0u64);
    let mut fees_paid = Unsigned::from(0u64);
    let mut same = 0;
    let mut split = 0;
    for row in ledger.iter().skip(1).filter(|r| r["kind"] == "key") {
        let h = row["height"].as_u64().unwrap();
        let due = h - 180;
        let earlier = beneficiary(due - 1);
        let later = beneficiary(due);
        let key = view.canonical_key(due).unwrap().unwrap();
        let fees = view.require_record(key).unwrap().fees;
        let reward = recovery::matured_subsidy(h);
        let first = fees.mul_u64(2).div_rem_u64(5).unwrap().0;
        let second = reward.add(&fees.checked_sub(&first).unwrap());
        if fees != 0u64.into() {
            if earlier == later {
                same += 1
            } else {
                split += 1
            }
        }
        let mut expected = BTreeMap::new();
        if earlier == later {
            expected.insert(later, first.add(&second));
        } else {
            if first != 0u64.into() {
                expected.insert(earlier, first);
            }
            expected.insert(later, second);
        }
        for delta in row["accounts"].as_array().unwrap() {
            let account = hash(&delta["key"]).0;
            let before = &delta["before"];
            let after = &delta["after_state"];
            let (prior, nonce) = if before.is_null() {
                (0u64.into(), 0u64.into())
            } else {
                (number(&before["balance"]), number(&before["nonce"]))
            };
            let change = number(&after["balance"]).checked_sub(&prior).unwrap();
            assert_eq!(number(&after["nonce"]), nonce);
            assert_eq!(
                expected.remove(&account),
                Some(change),
                "payout at height {h}"
            );
        }
        assert!(expected.is_empty());
        fees_paid = fees_paid.add(&fees);
        paid = paid.add(&reward);
    }
    (same, split, fees_paid, paid)
}

pub(super) fn supply(view: &repo::View<Snapshot<'_>>, w: &J, start: u64, end: u64, total: &str) {
    let points = w["supply"].as_array().unwrap();
    assert_eq!(points.len(), (end - start + 1) as usize);
    let mut previous = after_mixed::supply_at(view, &points[0]);
    assert_eq!(previous.height, start);
    let issued = Unsigned::from(469u64).mul_u64(1_000_000_000_000_000_000);
    for row in &points[1..] {
        let current = after_mixed::supply_at(view, row);
        assert_eq!(current.height, previous.height + 1);
        assert_eq!(current.total, previous.total.add(&issued));
        let h = current.height;
        let due = view.canonical_key(h - 180).unwrap().unwrap();
        let settled = view.require_record(due).unwrap().fees;
        let charged = view.require_record(current.key).unwrap().fees;
        // Issuance changed at 7844, but the pending window sheds its
        // last 470 AE reward at 8023. At 8024 only fees change its sum.
        let reduction = if h < 8024 {
            1_000_000_000_000_000_000u64
        } else {
            0
        };
        assert_eq!(
            previous.pending_rewards.add(&charged),
            current.pending_rewards.add(&settled).add(&reduction.into()),
            "pending at {h}"
        );
        previous = current;
    }
    assert_eq!(previous.height, end);
    assert_eq!(previous.total, Unsigned::from_decimal(total).unwrap());
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let mut ledger = vec![rows(&rounding::window()).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 496);
    assert_eq!(ledger[0]["height"], 8000);
    assert_eq!(ledger[495]["cumulative_work"], "21466186140560437");
    let blocks: Vec<_> = ledger.iter().map(block).collect();
    let (mut db, balances, revision) =
        after_mixed::append(db, directory, identity, anchor, &ledger, &blocks);
    assert_eq!(balances.len(), 2674);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        let (same, split, fees_paid, paid) = payouts(&view, &ledger);
        assert_eq!((same, split), (81, 29));
        assert_eq!(fees_paid, 406_595_000_032_788_370u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("81629000000000000000000").unwrap()
        );
        anchored::verify_window(db, &ledger, &blocks, &balances, Some((OPENING_DIGEST, &w)))
    };
    let expected = verify(&db);
    prefixes::check_window(
        &db.view().unwrap(),
        &blocks,
        &w["prefixes"],
        (321, 410, 1301),
    );
    // Keep the 16 micros at height 8023 on chain, retain them off
    // chain, then delete them by key hash. Each cut reuses the same DB.
    let last_8023 = hash(&ledger[84]["hash"]);
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[435]["hash"])), (436, 0, 20), 40),
        (Target::Height(8072), (228, 49, 173), 222),
        (Target::Key(hash(&ledger[85]["hash"])), (86, 0, 341), 341),
        (Target::Micro(hash(&ledger[84]["hash"])), (85, 0, 341), 358),
        (Target::Height(8023), (69, 16, 341), 358),
        (Target::Key(hash(&ledger[68]["hash"])), (69, 0, 358), 358),
        (Target::Key(hash(&ledger[0]["hash"])), (1, 0, 410), 410),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let v = rolled.view().unwrap();
            let height = ledger[split.0 - 1]["height"].as_u64().unwrap();
            let key = after_mixed::supply_at(&v, &w["supply"][(height - 8000) as usize]);
            assert_eq!(key.height, height);
            if height == 8023 {
                let keep = matches!(target, Target::Micro(_));
                assert_eq!(v.is_canonical(last_8023).unwrap(), keep);
                assert_eq!(
                    v.record(last_8023).unwrap().is_some(),
                    keep || split.1 == 16
                );
                assert_eq!(v.canonical_key(8024).unwrap(), None);
            }
        }
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
    }
    assert_eq!(db.view().unwrap().status().revision, revision + 2935);
    db
}

pub(super) fn through_8174(w: &J) -> Vec<J> {
    let mut suffix = issuance::through_7867(&issuance::window());
    suffix.extend(rows(&generations::window()));
    suffix.extend(rows(&rounding::window()));
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8174(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 15235 } else { 38979 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    supply(&view, &w, 8000, 8174, "93082514822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1176, 3461, 51715, 4667)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8175, 7191, 69376, 15357)
        );
    }
}
