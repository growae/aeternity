use super::*;
use ae_state::channels::{Nonce, channel_id};
use ae_tx::{
    TransactionKind, TransactionLeaf,
    channels::{ChannelTransaction, Operation},
};
use existing_recipient::account as balance;

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::lifecycle::roma_10381_to_10650_preserves_channel_closure_and_reopening";
const OPEN: usize = 182;
const CLOSE: usize = 185;
const AGAIN: usize = 189;
const ORIGINAL: &str = "7a9575ecaf86a220c40f5c90ceedc34b67d14b78f29faf93a68ff5256727365c";
const REPLACEMENT: &str = "de36820342c654d013c814d63a264b6fe0bdc552015871fb57e049ea21b4cc8d";
const VALUE: &str = "f8773a01a1016ab81dd54d49b84d3b41219cf14eefad27027efe6f1c4996069642142f51d59aa101913952c59fcb575d26f5a39eedf9658d9eb9c657be0b0f6050e18a6ffc253b4f830186a082c35082c3500ac0a03076fd6f6757a2fa16ca10dfd7691524fc1734b096b92ce9c0f06f3056cd8b3401000300";

pub(super) fn kind(index: usize) -> Option<TransactionKind> {
    match index {
        OPEN | AGAIN => Some(ChannelCreate),
        CLOSE => Some(ChannelCloseMutual),
        _ => None,
    }
}

fn id(key: &str) -> [u8; 32] {
    hex::decode(key).unwrap().try_into().unwrap()
}

// The two openings have identical serialized channel values. Only the
// creator nonce changes the key. Compare every unrelated leaf as well.
type Leaves = Vec<(Vec<u8>, Vec<u8>)>;
pub(super) fn transition(index: usize, before: Leaves, after: Leaves) {
    let mut expected = BTreeMap::from_iter(before);
    let value = hex::decode(VALUE).unwrap();
    if index == CLOSE {
        assert_eq!(expected.remove(&id(ORIGINAL).to_vec()), Some(value));
    } else {
        let key = if index == OPEN { ORIGINAL } else { REPLACEMENT };
        assert!(expected.insert(id(key).to_vec(), value).is_none());
    }
    assert_eq!(expected.into_iter().collect::<Vec<_>>(), after);
}

fn transaction(block: &Block) -> &ChannelTransaction {
    let Block::Micro(m) = block else { panic!() };
    assert_eq!(m.transactions.len(), 1);
    let signed = &m.transactions[0];
    assert_eq!(signed.signatures().len(), 2);
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!()
    };
    assert_eq!(tx.fee(), &20_000u64.into());
    tx
}

fn actions(blocks: &[Block]) {
    let create = transaction(&blocks[OPEN]);
    let second = transaction(&blocks[AGAIN]);
    assert_eq!(create.operation(), second.operation());
    let Operation::Create {
        initiator,
        responder,
        initiator_amount,
        responder_amount,
        reserve,
        lock_period,
        ..
    } = create.operation()
    else {
        panic!()
    };
    assert_eq!(initiator_amount, &50_000u64.into());
    assert_eq!(responder_amount, initiator_amount);
    assert_eq!(reserve, &10u64.into());
    assert_eq!(lock_period, &3u64.into());
    for (tx, nonce, key) in [(create, 2u64, ORIGINAL), (second, 4, REPLACEMENT)] {
        assert_eq!(tx.nonce(), &nonce.into());
        assert_eq!(
            channel_id(*initiator, Nonce::Number(tx.nonce()), *responder).0,
            id(key)
        );
    }
    let close = transaction(&blocks[CLOSE]);
    assert_eq!(close.nonce(), &3u64.into());
    let Operation::CloseMutual {
        channel,
        from,
        initiator_amount,
        responder_amount,
    } = close.operation()
    else {
        panic!()
    };
    assert_eq!(*channel, id(ORIGINAL));
    assert_eq!(from.value, initiator.0);
    assert_eq!(initiator_amount, &39_993u64.into());
    assert_eq!(responder_amount, &40_002u64.into());
    let distributed = initiator_amount.add(responder_amount).add(close.fee());
    assert_eq!(distributed.add(&5u64.into()), 100_000u64.into());
}

fn state(view: &repo::View<Snapshot<'_>>, blocks: &[Block], i: usize) {
    let Operation::Create {
        initiator,
        responder,
        ..
    } = transaction(&blocks[OPEN]).operation()
    else {
        panic!()
    };
    let block = &blocks[i];
    let trees = view
        .trees(block.hash().unwrap(), Default::default())
        .unwrap();
    for (key, present) in [
        (ORIGINAL, (OPEN..CLOSE).contains(&i)),
        (REPLACEMENT, i >= AGAIN),
    ] {
        let entry = trees.channels.lookup(id(key)).unwrap();
        assert_eq!(entry.is_some(), present, "channel at row {i}");
        if let Some(c) = entry {
            assert!(c.is_active());
            assert_eq!(c.serialize().unwrap(), hex::decode(VALUE).unwrap());
        }
    }
    // The mutual close credits both participants from channel funds.
    // Five units remain after the fee and go to the locked-coins account.
    let (left, right, nonce, locked) = if i < OPEN {
        (9_999_930_000u64, 9_999_950_000u64, 1u64, 27u64)
    } else if i < CLOSE {
        (9_999_860_000, 9_999_900_000, 2, 27)
    } else if i < AGAIN {
        (9_999_899_993, 9_999_940_002, 3, 32)
    } else {
        (9_999_829_993, 9_999_890_002, 4, 32)
    };
    for (party, amount, n) in [
        (*initiator, left, nonce),
        (*responder, right, 0),
        (AccountPublicKey([0; 32]), locked, 0),
    ] {
        assert_eq!(
            balance(view, block, party),
            Some((amount.into(), n.into())),
            "account at row {i}"
        );
    }
}

// The event journal follows stored blocks. A height cut keeps the
// detached micro and its event, while a key hash cut removes both.
fn journal(view: &repo::View<Snapshot<'_>>, blocks: &[Block], canonical: usize, retained: usize) {
    for i in [OPEN, CLOSE, AGAIN] {
        let block = &blocks[i];
        let h = block.hash().unwrap();
        let Block::Micro(m) = block else { panic!() };
        let tx = m.transactions[0].hash();
        let stored = i < canonical + retained;
        assert_eq!(view.location(tx).unwrap(), (i < canonical).then_some(h));
        assert_eq!(view.client_location(tx).unwrap(), stored.then_some(h));
        let events = view.channel_events(h).unwrap();
        if stored {
            let events = events.unwrap();
            assert_eq!(events.len(), 1);
            let event = &events[0];
            assert_eq!(event.transaction, tx);
            assert_eq!(event.kind, kind(i).unwrap());
            assert_eq!(
                event.channel,
                id(if i == AGAIN { REPLACEMENT } else { ORIGINAL })
            );
            state(view, blocks, i);
        } else {
            assert!(events.is_none());
            assert!(view.block(h).unwrap().is_none());
        }
    }
}

fn rolled(db: &Database, blocks: &[Block], canonical: usize, retained: usize) {
    if blocks.len() <= AGAIN {
        return;
    }
    let view = db.view().unwrap();
    assert_eq!(
        view.status().tip,
        Some(blocks[canonical - 1].hash().unwrap())
    );
    state(&view, blocks, canonical - 1);
    journal(&view, blocks, canonical, retained);
}

// Key 10561 pays the previous checkpoint's 10380 fees. Later payouts
// settle both channel opens and the mutual close. The first opening
// shares its generation with two spends. The close splits its fee.
fn payouts(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let beneficiary = |h: u64| {
        let key = view.canonical_key(h).unwrap().unwrap();
        let Header::Key(header) = view.require_header(key).unwrap() else {
            panic!()
        };
        (key, AccountPublicKey(header.beneficiary))
    };
    for (i, due, first, second, split) in [
        (359, 10381u64, 687_548u64, 1_031_322u64, true),
        (434, 10448, 22_380, 33_570, false),
        (436, 10450, 8_000, 12_000, true),
        (440, 10453, 8_000, 12_000, false),
    ] {
        if i >= blocks.len() {
            continue;
        }
        let (_, earlier) = beneficiary(due - 1);
        let (key, later) = beneficiary(due);
        assert_eq!(earlier != later, split);
        assert_eq!(
            view.require_record(key).unwrap().fees,
            (first + second).into()
        );
        assert_eq!(blocks[i].hash().unwrap(), beneficiary(due + 180).0);
        let credit = |who, amount: Unsigned| {
            let (funds, nonce) = balance(view, &blocks[i - 1], who).unwrap();
            assert_eq!(
                balance(view, &blocks[i], who),
                Some((funds.add(&amount), nonce))
            );
        };
        if split {
            credit(earlier, first.into());
        }
        let subsidy = Unsigned::from(467u64).mul_u64(1_000_000_000_000_000_000);
        credit(
            later,
            subsidy.add(&if split { second } else { first + second }.into()),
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
    let sender = consecutive::spend(&blocks[50], 0).sender();
    let Block::Micro(m) = &blocks[50] else {
        panic!()
    };
    assert_eq!((m.header.common.height, m.transactions.len()), (10391, 33));
    for j in 0..33 {
        let tx = consecutive::spend(&blocks[50], j);
        assert_eq!(tx.sender(), sender);
        assert_eq!(tx.nonce(), &(718 + j as u64).into());
    }
    assert_eq!(
        balance(&view, &blocks[78], sender).unwrap().1,
        778u64.into()
    );
    if blocks.len() <= AGAIN {
        return;
    }
    actions(blocks);
    journal(&view, blocks, blocks.len(), 0);
    for i in [OPEN - 1, CLOSE - 1, AGAIN - 1, blocks.len() - 1] {
        state(&view, blocks, i);
    }
    payouts(&view, blocks);
}

#[test]
fn roma_10381_to_10650_preserves_channel_closure_and_reopening() {
    let (checked, anchor) = seed::Checked::fixture_10381();
    let fixture = checked_json(
        "tests/fixtures/mainnet_checkpoint_10650.json",
        "221ffc3ae730edefc4dca743c1517c5041dd7e54156da86457708a3616274b34",
    );
    let window = replay::Window::new(
        anchor,
        fixture,
        10650,
        458,
        "bedd808c5a0d42eb4bf698e31f1813a6d16b65d17287225d4f8d21b548bce9b2",
        "ce5a5b30018443157cc2dd5869059e2b0308244b9df5c24d9a4f3ba10e621fa2",
    );
    let cuts = [
        (80, window.micro(50), (51, 0, 28), 61, 110),
        (191, window.micro(181), (182, 0, 3), 5, 231),
        (191, Target::Height(10447), (181, 2, 2), 5, 240),
        (191, Target::Height(10449), (185, 1, 1), 2, 246),
        (191, window.key(184), (185, 0, 2), 2, 253),
        (191, Target::Height(10452), (189, 1, 0), 1, 255),
        (191, window.key(188), (189, 0, 1), 1, 258),
        (367, Target::Height(10560), (359, 0, 1), 1, 443),
        (458, Target::Height(10593), (395, 2, 4), 6, 596),
        (458, Target::Height(10627), (434, 0, 1), 1, 621),
    ];
    window.run_with_rollback(checked, 534, &cuts, check, rolled);
}
