use super::*;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8350.json",
        "38edc046a60cffc1f2bec4003ff07a9766c0a14847dfde72d9050e181b1e14f8",
    );
    assert_eq!(data["end"], 8350);
    assert_eq!(
        data["digest"],
        "85627b5096189b4a94055c6db80b681d91532ae076f399c8fa50b96f3907ab17"
    );
    assert_eq!(data["scans"].as_array().unwrap().len(), 7);
    data
}

// The same account sends the first 62 payments at 8344 and the first 73
// at 8346. Both intervening key rewards credit that sender. Only the first
// also releases fees, paid by one transaction in generation 8164.
fn sender_history(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let Block::Micro(first) = &blocks[1] else {
        panic!()
    };
    let ae_tx::TransactionLeaf::Spend(payment) = first.transactions[0].transaction().view().leaf()
    else {
        panic!()
    };
    let sender = payment.sender();
    let account = |block: &Block| {
        view.trees(block.hash().unwrap(), Default::default())
            .unwrap()
            .accounts
            .lookup(sender)
            .unwrap()
            .unwrap()
    };
    let opening = account(&blocks[0]);
    let mut balance = opening.balance().clone();
    let mut nonce = 3818u64;
    assert_eq!(opening.nonce(), &nonce.into());
    let mut recipients = BTreeSet::new();
    for (i, block) in blocks.iter().enumerate().skip(1) {
        match block {
            Block::Key(key) => {
                let height = key.common.height;
                if height != 8347 {
                    balance = balance.add(&recovery::matured_subsidy(height));
                }
                if height == 8345 {
                    balance = balance.add(&170_000u64.into());
                }
            }
            Block::Micro(micro) => {
                let batch = match i {
                    1 => Some((8344, 62, 3818)),
                    123 => Some((8346, 73, 3999)),
                    _ => None,
                };
                if let Some(expected) = batch {
                    assert_eq!(
                        (micro.header.common.height, micro.transactions.len(), nonce),
                        expected
                    );
                }
                for tx in &micro.transactions {
                    let ae_tx::TransactionLeaf::Spend(p) = tx.transaction().view().leaf() else {
                        panic!()
                    };
                    assert_ne!(p.recipient().value, sender.0);
                    if batch.is_some() {
                        assert_eq!(p.sender(), sender);
                    }
                    if p.sender() == sender {
                        assert!(recipients.insert(p.recipient().value));
                        nonce += 1;
                        assert_eq!(p.nonce(), &nonce.into());
                        balance = balance.checked_sub(&p.amount().add(p.fee())).unwrap();
                    }
                }
            }
        }
        let actual = account(block);
        assert_eq!(actual.balance(), &balance);
        assert_eq!(actual.nonce(), &nonce.into());
    }
    assert_eq!((nonce, recipients.len()), (4275, 457));
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = selected::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 327);
    assert_eq!(ledger[0]["height"], 8344);
    assert_eq!(ledger[326]["cumulative_work"], "23745117445722455");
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
    assert_eq!(balances.len(), 2867);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (1, 0));
        assert_eq!(fees, 170_000u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("2814000000000000000000").unwrap()
        );
        sender_history(&view, &blocks);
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
        (320, 475, 5021),
    );

    // At 8348 keep 60 of 120 micros. At the other two heights keep only
    // the opening batch. A height cut keeps every micro off chain while
    // a cut by key hash removes the entire generation after the key.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[264]["hash"])), (265, 0, 64), 133),
        (Target::Height(8348), (205, 120, 0), 133),
        (Target::Key(hash(&ledger[204]["hash"])), (205, 0, 133), 133),
        (
            Target::Micro(hash(&ledger[123]["hash"])),
            (124, 0, 217),
            290,
        ),
        (Target::Height(8346), (123, 40, 177), 290),
        (Target::Key(hash(&ledger[122]["hash"])), (123, 0, 290), 290),
        (Target::Micro(hash(&ledger[1]["hash"])), (2, 0, 413), 475),
        (Target::Height(8344), (1, 120, 290), 475),
        (Target::Key(hash(&ledger[0]["hash"])), (1, 0, 475), 475),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            let tip = &ledger[split.0 - 1];
            let h = tip["height"].as_u64().unwrap();
            selected::check_scan(&view, tip, &w);
            let supply = after_mixed::supply_at(&view, &w["supply"][(h - 8344) as usize]);
            assert_eq!(supply.height, h);
            let (count, keep) = match h {
                8348 => (120, 60),
                8346 => (40, 1),
                8344 => (120, 1),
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
    assert_eq!(db.view().unwrap().status().revision, revision + 1949);
    db
}

pub(super) fn through_8350(w: &J) -> Vec<J> {
    let mut suffix = selected::through_8344(&selected::window());
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8350(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 18329 } else { 42073 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8344, 8350, "93165058822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1352, 3961, 52436, 5343)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8351, 7691, 70097, 16033)
        );
    }
}
