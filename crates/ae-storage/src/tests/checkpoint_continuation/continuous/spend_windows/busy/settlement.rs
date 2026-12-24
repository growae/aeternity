use super::*;
use ae_protocol::coinbase;
use existing_recipient::account as balance;

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::settlement::roma_10000_to_10235_preserves_matured_fees_and_dense_generations";
const RESTORED: u64 = 1079;

fn key(view: &repo::View<Snapshot<'_>>, h: u64) -> (Hash256, AccountPublicKey) {
    let id = view.canonical_key(h).unwrap().unwrap();
    let Header::Key(header) = view.require_header(id).unwrap() else {
        panic!()
    };
    (id, AccountPublicKey(header.beneficiary))
}

// Issuance had already dropped to 467 AE at key 9829. The last payout
// of 468 AE is at 10008. Both fee shares in these cases reach one account.
fn credits(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let unit = Unsigned::from(1_000_000_000_000_000_000u64);
    for (i, at, subsidy, fees) in [
        (8, 10008u64, 468, 0u64),
        (9, 10009, 467, 1_050_100_000_017_870),
        (10, 10010, 467, 320_000_001_429_110),
        (185, 10175, 467, 20_000),
    ] {
        if i >= blocks.len() {
            continue;
        }
        let mature = at - 180;
        let (settled, recipient) = key(view, mature);
        assert_eq!(recipient, key(view, mature - 1).1);
        assert_eq!(view.require_record(settled).unwrap().fees, fees.into());
        assert_eq!(coinbase::mining_reward(&at.into()), unit.mul_u64(467));
        let reward = unit.mul_u64(subsidy);
        assert_eq!(coinbase::mining_reward(&mature.into()), reward);
        assert_eq!(blocks[i].hash().unwrap(), key(view, at).0);
        let (funds, nonce) = balance(view, &blocks[i - 1], recipient).unwrap();
        let expected = funds.add(&reward).add(&fees.into());
        assert_eq!(
            balance(view, &blocks[i], recipient),
            Some((expected, nonce))
        );
    }
}

// Key 9995 closes exactly one doubly signed channel creation. Its 8,000
// and 12,000 fee shares are paid together at 10175, without releasing
// the two stakes or changing any serialized channel data.
fn channel_fee(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let (closing, beneficiary) = key(view, 9995);
    let (generation, first) = key(view, 9994);
    assert_eq!(beneficiary, first);
    let parent = Hash256(view.require_header(closing).unwrap().common().previous_hash);
    let Block::Micro(m) = view.require_block(parent).unwrap() else {
        panic!()
    };
    assert_eq!(Hash256(m.header.common.previous_hash), generation);
    assert_eq!(m.transactions.len(), 1);
    let signed = &m.transactions[0];
    assert_eq!(signed.signatures().len(), 2);
    assert_eq!(view.location(signed.hash()).unwrap(), Some(parent));
    let tx = signed.transaction().view();
    assert_eq!(tx.kind(), ChannelCreate);
    assert_eq!(tx.nonce(), 8u64.into());
    assert_eq!(tx.fee(), &20_000u64.into());
    let (id, value) = seed::Checked::channel_9994();
    let id: [u8; 32] = id.try_into().unwrap();
    for i in [0, 184, 185, blocks.len() - 1] {
        let state = view
            .trees(blocks[i].hash().unwrap(), Default::default())
            .unwrap();
        let channel = state.channels.lookup(id).unwrap().unwrap();
        assert!(channel.is_active());
        assert_eq!(channel.channel_amount, 2000u64.into());
        assert_eq!(channel.serialize().unwrap(), value);
    }
}

fn distributions(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    // An initial batch of six or thirteen payments precedes a sequence
    // of single-payment micros. The sender's nonce continues across 10231.
    for (start, end, h, first, last, total) in [
        (256, 370, 10230, 8680u64, 8797u64, "15105076700000000000000"),
        (371, 532, 10232, 8798, 8969, "24186380200000000000000"),
    ] {
        if end >= blocks.len() {
            continue;
        }
        let (leader, sender) = key(view, h);
        assert_eq!(leader, blocks[start].hash().unwrap());
        assert_eq!(key(view, h + 1).0, blocks[end].hash().unwrap());
        let (mut funds, mut nonce) = balance(view, &blocks[start], sender).unwrap();
        assert_eq!(nonce, (first - 1).into());
        let mut recipients = BTreeSet::new();
        let mut amount = Unsigned::from(0u64);
        let mut fees = Unsigned::from(0u64);
        for (j, block) in blocks[start + 1..end].iter().enumerate() {
            let Block::Micro(m) = block else { panic!() };
            assert_eq!(m.header.common.height, h);
            let width = match (h, j) {
                (10230, 0) => 6,
                (10232, 0) => 13,
                _ => 1,
            };
            assert_eq!(m.transactions.len(), width);
            for k in 0..width {
                let tx = consecutive::spend(block, k);
                assert_eq!(tx.sender(), sender);
                assert_ne!(tx.recipient().value, sender.0);
                assert!(recipients.insert(tx.recipient().value));
                nonce = nonce.add(&1u64.into());
                assert_eq!(tx.nonce(), &nonce);
                assert_eq!(tx.fee(), &21_000u64.into());
                fees = fees.add(tx.fee());
                amount = amount.add(tx.amount());
                funds = funds.checked_sub(&tx.amount().add(tx.fee())).unwrap();
            }
            assert_eq!(
                view.require_record(block.hash().unwrap()).unwrap().fees,
                fees
            );
            assert_eq!(
                balance(view, block, sender),
                Some((funds.clone(), nonce.clone()))
            );
        }
        assert_eq!(nonce, last.into());
        assert_eq!(recipients.len() as u64, last - first + 1);
        assert_eq!(amount, Unsigned::from_decimal(total).unwrap());
        assert_eq!(
            view.require_record(blocks[end].hash().unwrap())
                .unwrap()
                .fees,
            fees
        );
    }
}

fn check(db: &Database, blocks: &[Block], revision: u64) {
    let view = db.view().unwrap();
    assert_eq!(view.status().revision, revision);
    assert_eq!(
        view.status().tip,
        Some(blocks.last().unwrap().hash().unwrap())
    );
    credits(&view, blocks);
    if blocks.len() > 185 {
        channel_fee(&view, blocks);
    }
    distributions(&view, blocks);
}

#[test]
fn roma_10000_to_10235_preserves_matured_fees_and_dense_generations() {
    let (checked, anchor) = seed::Checked::fixture_10000();
    let window = replay::Window::new(
        anchor,
        seed::Checked::payments_10235(),
        10235,
        557,
        "20f76fc9a881fb8953ec3c067ddf5f1a21ba54c93da537d987e4698c2362a47b",
        "4e2408a1f8c5887546110b758a8b1580cf6264bc3a6bcc121542859af7066dae",
    );
    // Roll back across both payouts. Each dense generation then exercises
    // partial retention by micro hash and full detachment by height.
    // Selecting the 10232 key also removes all 172 payments in its micros.
    let cuts = [
        (90, Target::Height(10008), (9, 0, 2), 2, 172),
        (245, Target::Height(10174), (185, 0, 5), 5, 388),
        (371, window.micro(312), (313, 0, 57), 118, 573),
        (371, Target::Height(10230), (257, 113, 0), 118, 575),
        (557, window.micro(451), (452, 0, 125), 217, 867),
        (557, Target::Height(10232), (372, 160, 45), 217, 893),
        (557, window.key(371), (372, 0, 217), 217, RESTORED),
    ];
    window.run(checked, 761, &cuts, check);
}
