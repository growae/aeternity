use super::*;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8365.json",
        "9673a217f825000379805216a1c1f308a79a03306e24eaf9ccdeed92aaf43040",
    );
    assert_eq!(data["end"], 8365);
    assert_eq!(
        data["digest"],
        "05ac5e236f4b25fcb5b05b843c76df6668f585e0eceaa614938b04c095122011"
    );
    assert_eq!(data["scans"].as_array().unwrap().len(), 16);
    data
}

// At 8361 the sender pays only the fee. Its next nonce transfers 288 AE
// to the same existing account at 8364. Neither account changes in between.
fn payment_pair(view: &repo::View<Snapshot<'_>>, blocks: &[Block], cut: Option<Target>) {
    let Block::Micro(first) = &blocks[257] else {
        panic!()
    };
    let Block::Micro(later) = &blocks[276] else {
        panic!()
    };
    assert_eq!(
        (first.header.common.height, first.transactions.len()),
        (8361, 1)
    );
    assert_eq!(
        (later.header.common.height, later.transactions.len()),
        (8364, 6)
    );
    let ae_tx::TransactionLeaf::Spend(zero) = first.transactions[0].transaction().view().leaf()
    else {
        panic!()
    };
    let ae_tx::TransactionLeaf::Spend(paid) = later.transactions[3].transaction().view().leaf()
    else {
        panic!()
    };
    assert_eq!(zero.sender(), paid.sender());
    assert_eq!(zero.recipient(), paid.recipient());
    assert_eq!(zero.nonce(), &2u64.into());
    assert_eq!(paid.nonce(), &3u64.into());
    assert_eq!(zero.amount(), &0u64.into());
    assert_eq!(
        paid.amount(),
        &Unsigned::from_decimal("288000000000000000000").unwrap()
    );
    assert_eq!(zero.fee(), &18_080u64.into());
    assert_eq!(paid.fee(), zero.fee());
    let accounts = |index: usize| {
        let trees = view
            .trees(blocks[index].hash().unwrap(), Default::default())
            .unwrap();
        let sender = trees.accounts.lookup(zero.sender()).unwrap().unwrap();
        let recipient = trees
            .accounts
            .lookup(ae_types::AccountPublicKey(zero.recipient().value))
            .unwrap()
            .unwrap();
        (sender, recipient)
    };
    if let Some(target) = cut {
        let top = if matches!(target, Target::Micro(_)) {
            257
        } else {
            255
        };
        assert_eq!(view.status().tip, Some(blocks[top].hash().unwrap()));
        assert_eq!(
            view.location(first.transactions[0].hash()).unwrap(),
            (top == 257).then(|| blocks[257].hash().unwrap())
        );
        assert!(
            view.transaction(later.transactions[3].hash())
                .unwrap()
                .is_none()
        );
        if matches!(target, Target::Key(_)) {
            assert!(
                view.transaction(first.transactions[0].hash())
                    .unwrap()
                    .is_none()
            );
            return;
        }
    }
    // A height rollback retains the detached microblock and its state.
    let before = accounts(256);
    let after = accounts(257);
    assert_eq!(before.0.nonce(), &1u64.into());
    assert_eq!(after.0.nonce(), zero.nonce());
    assert_eq!(before.0.balance(), &after.0.balance().add(zero.fee()));
    assert_eq!(before.1, after.1);
    if cut.is_none() {
        assert_eq!(accounts(275), after);
        let final_pair = accounts(276);
        assert_eq!(final_pair.0.nonce(), paid.nonce());
        assert_eq!(
            after.0.balance(),
            &final_pair.0.balance().add(paid.amount()).add(paid.fee())
        );
        assert_eq!(after.1.nonce(), final_pair.1.nonce());
        assert_eq!(
            final_pair.1.balance(),
            &after.1.balance().add(paid.amount())
        );
    }
}

// The main sender shares the first three large microblocks with other
// senders. Its rewards include only the closing fee share at 8353.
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
    let mut nonce = 4275u64;
    assert_eq!(opening.nonce(), &nonce.into());
    let mut recipients = BTreeSet::new();
    for (i, block) in blocks.iter().enumerate().skip(1) {
        match block {
            Block::Key(key) => {
                let height = key.common.height;
                if height != 8352 {
                    balance = balance.add(&recovery::matured_subsidy(height));
                }
                let fees = match height {
                    8353 => 10_848u64,
                    8356 => 17_870,
                    8364 => 51_000,
                    _ => 0,
                };
                balance = balance.add(&fees.into());
            }
            Block::Micro(micro) => {
                let prior = nonce;
                for tx in &micro.transactions {
                    let ae_tx::TransactionLeaf::Spend(p) = tx.transaction().view().leaf() else {
                        panic!()
                    };
                    assert_ne!(p.recipient().value, sender.0);
                    if p.sender() == sender {
                        assert!(recipients.insert(p.recipient().value));
                        nonce += 1;
                        assert_eq!(p.nonce(), &nonce.into());
                        balance = balance.checked_sub(&p.amount().add(p.fee())).unwrap();
                    }
                }
                let expected = match i {
                    1 => Some((8350, 63, 4275, 58)),
                    42 => Some((8351, 28, 4372, 24)),
                    123 => Some((8352, 49, 4475, 45)),
                    _ => None,
                };
                if let Some(batch) = expected {
                    assert_eq!(
                        (
                            micro.header.common.height,
                            micro.transactions.len(),
                            prior,
                            nonce - prior
                        ),
                        batch
                    );
                }
            }
        }
        let actual = account(block);
        assert_eq!(actual.balance(), &balance);
        assert_eq!(actual.nonce(), &nonce.into());
    }
    assert_eq!((nonce, recipients.len()), (4628, 353));
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = batches::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 279);
    assert_eq!(ledger[0]["height"], 8350);
    assert_eq!(ledger[278]["cumulative_work"], "23926871879953169");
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
    assert_eq!(balances.len(), 2940);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        selected::check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (2, 1));
        assert_eq!(fees, 86_950u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("7035000000000000000000").unwrap()
        );
        sender_history(&view, &blocks);
        payment_pair(&view, &blocks, None);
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
        (263, 436, 4018),
    );

    // Keep the zero payment, half the split-fee generation, or the
    // opening batch. Compare each with cuts by height and key hash.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[257]["hash"])), (258, 0, 22), 25),
        (Target::Height(8361), (256, 15, 9), 25),
        (Target::Key(hash(&ledger[255]["hash"])), (256, 0, 25), 25),
        (Target::Micro(hash(&ledger[195]["hash"])), (196, 0, 84), 127),
        (Target::Height(8353), (164, 64, 48), 127),
        (Target::Key(hash(&ledger[163]["hash"])), (164, 0, 127), 127),
        (Target::Micro(hash(&ledger[1]["hash"])), (2, 0, 373), 436),
        (Target::Height(8350), (1, 40, 331), 436),
        (Target::Key(hash(&ledger[0]["hash"])), (1, 0, 436), 436),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            let tip = &ledger[split.0 - 1];
            let h = tip["height"].as_u64().unwrap();
            selected::check_scan(&view, tip, &w);
            let supply = after_mixed::supply_at(&view, &w["supply"][(h - 8350) as usize]);
            assert_eq!(supply.height, h);
            let (count, keep) = match h {
                8361 => {
                    payment_pair(&view, &blocks, Some(target));
                    (15, 2)
                }
                8353 => (64, 32),
                8350 => (40, 1),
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
    assert_eq!(db.view().unwrap().status().revision, revision + 1381);
    db
}

pub(super) fn through_8365(w: &J) -> Vec<J> {
    let mut suffix = batches::through_8350(&batches::window());
    suffix.extend(rows(w));
    suffix
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8365(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 19710 } else { 43454 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    selected::check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8350, 8365, "93172093822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1367, 4224, 52872, 5621)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8366, 7954, 70533, 16311)
        );
    }
}
