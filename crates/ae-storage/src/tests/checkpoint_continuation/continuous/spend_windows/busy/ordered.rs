use super::*;
use existing_recipient::account as balance;

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::ordered::roma_10243_to_10380_preserves_ordered_batches_and_self_payments";

fn ae(units: u64) -> Unsigned {
    Unsigned::from(units).mul_u64(1_000_000_000_000_000_000)
}

// At 10306 transaction 15 funds transaction 20. The intermediary's
// opening balance cannot cover even the principal. Only the second fee
// and its nonce survive as changes to this account in the committed tree.
fn forwarded(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let block = &blocks[222];
    let Block::Micro(m) = block else { panic!() };
    assert_eq!((m.header.common.height, m.transactions.len()), (10306, 33));
    let received = consecutive::spend(block, 14);
    let sent = consecutive::spend(block, 19);
    let middle = sent.sender();
    assert_eq!(received.recipient().value, middle.0);
    assert_eq!(received.amount(), &ae(1862));
    assert_eq!(sent.amount(), received.amount());
    assert_eq!(sent.fee(), &20_260u64.into());
    let (opening, nonce) = balance(view, &blocks[221], middle).unwrap();
    assert_eq!(opening, 999_999_964_236u64.into());
    assert_eq!(nonce, 5u64.into());
    assert!(opening.checked_sub(sent.amount()).is_err());
    let funded = opening.add(received.amount());
    let remaining = funded.checked_sub(&sent.amount().add(sent.fee())).unwrap();
    assert_eq!(remaining, opening.checked_sub(sent.fee()).unwrap());
    assert_eq!(balance(view, block, middle), Some((remaining, 6u64.into())));
    assert_eq!(
        view.require_record(block.hash().unwrap()).unwrap().fees,
        661_830u64.into()
    );
}

fn batch(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let block = &blocks[272];
    let Block::Micro(m) = block else { panic!() };
    assert_eq!((m.header.common.height, m.transactions.len()), (10329, 47));
    let mut senders = BTreeSet::new();
    let mut recipients = BTreeMap::<_, usize>::new();
    let sender = consecutive::spend(block, 6).sender();
    for i in 0..47 {
        let tx = consecutive::spend(block, i);
        senders.insert(tx.sender());
        *recipients.entry(tx.recipient().value).or_default() += 1;
        if (6..44).contains(&i) {
            assert_eq!(tx.sender(), sender);
            assert_eq!(tx.nonce(), &(9514 + i as u64).into());
        }
    }
    assert_eq!((senders.len(), recipients.len()), (8, 44));
    let mut repeats: Vec<_> = recipients
        .into_values()
        .filter(|&count| count > 1)
        .collect();
    repeats.sort();
    assert_eq!(repeats, [2, 3]);
    assert_eq!(
        view.require_record(block.hash().unwrap()).unwrap().fees,
        965_430u64.into()
    );
}

// Both of the preceding window's long payment runs resume here.
// Check every intervening nonce, including gaps between generations.
fn resumed(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    for (i, j, first, last, fee) in [
        (1, 0, 921u64, 969u64, 20_000u64),
        (49, 1, 9448, 9760, 21_000),
    ] {
        let sender = consecutive::spend(&blocks[i], j).sender();
        assert_eq!(
            balance(view, &blocks[0], sender).unwrap().1,
            (first - 1).into()
        );
        let mut next = first;
        for block in &blocks[1..] {
            let Block::Micro(m) = block else { continue };
            for index in 0..m.transactions.len() {
                let tx = consecutive::spend(block, index);
                if tx.sender() == sender {
                    assert_eq!(tx.nonce(), &next.into());
                    assert_eq!(tx.fee(), &fee.into());
                    next += 1;
                }
            }
        }
        assert_eq!(next, last + 1);
        assert_eq!(
            balance(view, blocks.last().unwrap(), sender).unwrap().1,
            last.into()
        );
    }
}

// Two self payments in one micro and a third in the next generation
// charge fees only. The fourth payment sends the full amount elsewhere.
fn self_then_outgoing(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let sender = consecutive::spend(&blocks[455], 0).sender();
    let (mut funds, nonce) = balance(view, &blocks[454], sender).unwrap();
    assert_eq!(nonce, 4u64.into());
    let mut next = 5u64;
    for i in 455..=459 {
        if let Block::Micro(m) = &blocks[i] {
            for j in 0..m.transactions.len() {
                let tx = consecutive::spend(&blocks[i], j);
                if i == 458 {
                    assert_ne!(tx.sender(), sender);
                    assert_ne!(tx.recipient().value, sender.0);
                    continue;
                }
                assert_eq!(tx.sender(), sender);
                assert_eq!(tx.nonce(), &next.into());
                assert_eq!(tx.amount(), &ae(239));
                assert_eq!(tx.fee(), &18_080u64.into());
                funds = funds.checked_sub(tx.fee()).unwrap();
                if i == 459 {
                    let recipient = AccountPublicKey(tx.recipient().value);
                    assert_ne!(sender, recipient);
                    let (prior, nonce) = balance(view, &blocks[i - 1], recipient).unwrap();
                    assert_eq!(
                        balance(view, &blocks[i], recipient),
                        Some((prior.add(tx.amount()), nonce))
                    );
                    funds = funds.checked_sub(tx.amount()).unwrap();
                } else {
                    assert_eq!(tx.recipient().value, sender.0);
                }
                next += 1;
            }
        }
        assert_eq!(
            balance(view, &blocks[i], sender),
            Some((funds.clone(), (next - 1).into()))
        );
    }
    assert_eq!(next, 9);
    assert_eq!(funds, 521_839_999_999_927_680u64.into());
}

fn check(db: &Database, blocks: &[Block], revision: u64) {
    let view = db.view().unwrap();
    assert_eq!(view.status().revision, revision);
    assert_eq!(
        view.status().tip,
        Some(blocks.last().unwrap().hash().unwrap())
    );
    forwarded(&view, blocks);
    if blocks.len() > 272 {
        batch(&view, blocks);
    }
    if blocks.len() == 480 {
        resumed(&view, blocks);
        self_then_outgoing(&view, blocks);
    }
}

#[test]
fn roma_10243_to_10380_preserves_ordered_batches_and_self_payments() {
    let (checked, anchor) = seed::Checked::fixture_10243();
    let fixture = checked_json(
        "tests/fixtures/mainnet_checkpoint_10380.json",
        "0bb1f258003b90d05b1a6a63ac5e57ee8603fc04baf079dc29ddda998d84edda",
    );
    let window = replay::Window::new(
        anchor,
        fixture,
        10380,
        480,
        "66dad307d030ffb2368a201c28b18db203dcc0d333d9de90bf2331e22f71b6ed",
        "460b1b16ea543be939b9b6bd5c8ee51f83930e035d5c3e8684044bf2970dd585",
    );
    let cuts = [
        (232, window.key(221), (222, 0, 48), 48, 243),
        (334, window.micro(272), (273, 0, 62), 109, 407),
        (334, Target::Height(10329), (272, 61, 0), 109, 409),
        (480, window.micro(455), (456, 0, 8), 10, 580),
        (480, Target::Height(10365), (457, 3, 5), 8, 601),
        (480, window.key(456), (457, 0, 8), 8, 625),
    ];
    window.run(checked, 555, &cuts, check);
}
