use super::*;
use existing_recipient::account as balance;

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::carry::roma_10380_preserves_payment_order_and_delayed_credit";

// The sender last spent in the first micro of generation 10336. The
// checkpoint retains that signed transaction and its location, while
// historical account reads stop at the 10380 state floor.
fn prior_run(view: &repo::View<Snapshot<'_>>, sender: AccountPublicKey) {
    let id = hash(&json!(
        "123827e4bffe3da0f4d04c6fb375c703a578fa0612be6c499d37c0998f0440c2"
    ));
    let block = view.require_block(id).unwrap();
    let Block::Micro(m) = &block else { panic!() };
    assert_eq!((m.header.common.height, m.transactions.len()), (10336, 14));
    assert_eq!(
        view.canonical_key(10336).unwrap(),
        Some(Hash256(m.header.common.previous_hash))
    );
    let last = consecutive::spend(&block, 13);
    assert_eq!(last.sender(), sender);
    assert_eq!(last.nonce(), &9760u64.into());
    let tx = m.transactions[13].hash();
    assert_eq!(view.location(tx).unwrap(), Some(id));
    assert_eq!(view.client_location(tx).unwrap(), Some(id));
    assert!(matches!(
        view.trees(id, Default::default()),
        Err(Error::Pruned {
            height: 10336,
            floor: 10380
        })
    ));
}

fn check(db: &Database, blocks: &[Block], revision: u64) {
    let view = db.view().unwrap();
    assert_eq!(blocks.len(), 84);
    assert_eq!(view.status().revision, revision);
    assert_eq!(view.status().tip, Some(blocks[83].hash().unwrap()));
    let Block::Key(opening) = &blocks[0] else {
        panic!()
    };
    let Block::Key(closing) = &blocks[83] else {
        panic!()
    };
    assert_eq!(
        (opening.common.height, closing.common.height),
        (10380, 10381)
    );
    let sender = consecutive::spend(&blocks[2], 0).sender();
    prior_run(&view, sender);
    assert_ne!(opening.beneficiary, sender.0);
    assert_eq!(closing.beneficiary, sender.0);
    let (mut funds, mut nonce) = balance(&view, &blocks[0], sender).unwrap();
    assert_eq!(nonce, 9760u64.into());
    assert_eq!(
        funds,
        Unsigned::from_decimal("17720121111421583666667").unwrap()
    );

    // A separate payment of 50 AE precedes the 81-payment distribution.
    // Track this sender across every committed state, including the first
    // micro and the midpoint used for partial rollback.
    let mut fees = Unsigned::from(0u64);
    let mut total = Unsigned::from(0u64);
    let mut recipients = BTreeSet::new();
    for (i, block) in blocks[1..83].iter().enumerate() {
        let Block::Micro(m) = block else { panic!() };
        assert_eq!((m.header.common.height, m.transactions.len()), (10380, 1));
        let tx = consecutive::spend(block, 0);
        assert!(recipients.insert(tx.recipient().value));
        assert_ne!(tx.recipient().value, sender.0);
        if i == 0 {
            assert_ne!(tx.sender(), sender);
            assert_eq!(tx.nonce(), &5u64.into());
            assert_eq!(
                tx.amount(),
                &Unsigned::from_decimal("50000000000000000000").unwrap()
            );
            assert_eq!(tx.fee(), &17_870u64.into());
        } else {
            assert_eq!(tx.sender(), sender);
            nonce = nonce.add(&1u64.into());
            assert_eq!(tx.nonce(), &nonce);
            assert_eq!(tx.fee(), &21_000u64.into());
            funds = funds.checked_sub(&tx.amount().add(tx.fee())).unwrap();
            total = total.add(tx.amount());
        }
        fees = fees.add(tx.fee());
        assert_eq!(
            view.require_record(block.hash().unwrap()).unwrap().fees,
            fees
        );
        assert_eq!(
            balance(&view, block, sender),
            Some((funds.clone(), nonce.clone()))
        );
        if i == 40 {
            assert_eq!(nonce, 9800u64.into());
            assert_eq!(fees, 857_870u64.into());
        }
    }
    assert_eq!(nonce, 9841u64.into());
    assert_eq!(
        total,
        Unsigned::from_decimal("13408361300000000000000").unwrap()
    );
    assert_eq!(fees, 1_718_870u64.into());
    assert_eq!(
        view.require_record(blocks[83].hash().unwrap())
            .unwrap()
            .fees,
        fees
    );

    // The closing beneficiary also earned the subsidy 180 keys ago.
    // Its balance rises by exactly 467 AE. The 10380 fees stay pending.
    let due = view.canonical_key(10201).unwrap().unwrap();
    let Header::Key(mature) = view.require_header(due).unwrap() else {
        panic!()
    };
    assert_eq!(mature.common.height + 180, closing.common.height);
    assert_eq!(mature.beneficiary, sender.0);
    assert_eq!(view.require_record(due).unwrap().fees, 0u64.into());
    let subsidy = Unsigned::from(467u64).mul_u64(1_000_000_000_000_000_000);
    assert_eq!(
        balance(&view, &blocks[83], sender),
        Some((funds.add(&subsidy), nonce))
    );
}

#[test]
fn roma_10380_preserves_payment_order_and_delayed_credit() {
    let (checked, anchor) = seed::Checked::fixture_10380();
    let fixture = checked_json(
        "tests/fixtures/mainnet_checkpoint_10381.json",
        "19dfe29bf2511d9866e4f94d4d80d49a6552160243879c87c5f41238e1374b13",
    );
    let window = replay::Window::new(
        anchor,
        fixture,
        10381,
        84,
        "525df0c76fdeac135a0707b7e4dd8b286f8a05ba0d24f333b0a1e5e75f00f9b0",
        "ddeac4ac2992d83fd7afc17267ac68e0fff99a96298f9597ccce56c452fd35e5",
    );
    // At micro 41 the retained generation and detached suffix are both
    // 42 blocks deep. A height cut retains all 82 micros off chain, while
    // selecting the key hash discards their transaction indexes.
    let cuts = [
        (84, window.micro(41), (42, 0, 41), 82, 127),
        (84, Target::Height(10380), (1, 82, 0), 82, 129),
        (84, window.key(0), (1, 0, 82), 82, 213),
    ];
    window.run(checked, 84, &cuts, check);
}
