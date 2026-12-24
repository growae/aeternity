use super::*;
use ae_protocol::coinbase;
use ae_state::channels::{Nonce, channel_id};
use ae_tx::{
    TransactionKind, TransactionLeaf,
    channels::{ChannelTransaction, Operation},
};
use existing_recipient::account as balance;

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::deposit::roma_10650_to_10774_preserves_deposit_and_mixed_creation";
const CREATE: usize = 267;
const DEPOSIT: usize = 843;
const CLOSE: usize = 857;
const CHANNEL: &str = "ad49f430da1748066ac7e0e922b0718b8fd30733ada5216178c9651434fad888";
const FUNDED: &str = "f8783a01a101c54301722d5d070b3e8e0034ec47ab453f49b82fb0bb3b4896592d4e97f58244a1018dd9d4d4c32c3c7d0c6864844c97f31b05aac0d1b2925ea21e97778cad7fbb06830315108203e88203e881c8c0a0774e735f478c7ca226d6211176c7296f1b21ec9987641d4dcdde1cffdf47580c0b000a00";

fn key() -> [u8; 32] {
    hex::decode(CHANNEL).unwrap().try_into().unwrap()
}

pub(super) fn kind(i: usize) -> Option<TransactionKind> {
    match i {
        CREATE => Some(ChannelCreate),
        DEPOSIT => Some(TransactionKind::ChannelDeposit),
        CLOSE => Some(ChannelCloseMutual),
        _ => None,
    }
}

type Leaves = Vec<(Vec<u8>, Vec<u8>)>;

// The same participants opened a channel at 9994. Its raw value is
// identical to the initial value at 10719, under a different key.
pub(super) fn transition(i: usize, before: Leaves, after: Leaves) {
    let mut expected = BTreeMap::from_iter(before);
    let (sibling, opening) = seed::Checked::channel_9994();
    let id = key().to_vec();
    assert_ne!(id, sibling);
    assert_eq!(expected.get(&sibling), Some(&opening));
    let funded = hex::decode(FUNDED).unwrap();
    match i {
        CREATE => assert!(expected.insert(id, opening).is_none()),
        DEPOSIT => assert_eq!(expected.insert(id, funded), Some(opening)),
        CLOSE => assert_eq!(expected.remove(&id), Some(funded)),
        _ => unreachable!(),
    }
    assert_eq!(expected.into_iter().collect::<Vec<_>>(), after);
}

fn transaction(block: &Block) -> &ChannelTransaction {
    let Block::Micro(m) = block else { panic!() };
    let TransactionLeaf::Channel(tx) = m.transactions[0].transaction().leaf() else {
        panic!()
    };
    tx
}

// Creation precedes an unrelated spend in the same micro. Four distinct
// account images change, and only the first transaction emits a channel event.
fn mixed(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let before = &blocks[CREATE - 1];
    let after = &blocks[CREATE];
    let payment = consecutive::spend(after, 1);
    let sender = payment.sender();
    let recipient = AccountPublicKey(payment.recipient().value);
    let amount = Unsigned::from_decimal("569467600000000000000").unwrap();
    assert_eq!(payment.amount(), &amount);
    assert_eq!(payment.fee(), &21_000u64.into());
    assert_eq!(payment.nonce(), &10_083u64.into());
    let (left, nonce) = balance(view, before, sender).unwrap();
    assert_eq!(nonce, 10_082u64.into());
    let debit = amount.add(payment.fee());
    assert_eq!(
        balance(view, after, sender),
        Some((left.checked_sub(&debit).unwrap(), 10_083u64.into()))
    );
    let (right, n) = balance(view, before, recipient).unwrap();
    assert_eq!(
        balance(view, after, recipient),
        Some((right.add(&amount), n))
    );
    let fees = |block: &Block| view.require_record(block.hash().unwrap()).unwrap().fees;
    assert_eq!(fees(after), fees(before).add(&61_000u64.into()));
    assert_eq!(fees(after), 3_931_400u64.into());
}

fn state(view: &repo::View<Snapshot<'_>>, blocks: &[Block], i: usize) {
    let create = transaction(&blocks[CREATE]);
    let Operation::Create {
        initiator,
        responder,
        state_hash,
        ..
    } = create.operation()
    else {
        panic!()
    };
    let here = &blocks[i];
    let trees = view
        .trees(here.hash().unwrap(), Default::default())
        .unwrap();
    let (sibling, raw) = seed::Checked::channel_9994();
    let prior = trees
        .channels
        .lookup(sibling.try_into().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(prior.serialize().unwrap(), raw);
    let channel = trees.channels.lookup(key()).unwrap();
    assert_eq!(channel.is_some(), (CREATE..CLOSE).contains(&i));
    if let Some(c) = channel {
        assert!(c.is_active());
        assert_eq!((c.initiator, c.responder), (*initiator, *responder));
        // A deposit increases the total without rewriting the last
        // distribution to participants. The off-chain round jumps to 11.
        assert_eq!(c.initiator_amount, 1_000u64.into());
        assert_eq!(c.responder_amount, 1_000u64.into());
        assert_eq!(c.channel_reserve, 200u64.into());
        if i < DEPOSIT {
            assert_eq!(c.round, 1u64.into());
            assert_eq!(c.channel_amount, 2_000u64.into());
            assert_eq!(c.state_hash.as_slice(), state_hash);
            assert_eq!(c.serialize().unwrap(), raw);
        } else {
            let Operation::Deposit { state_hash, .. } = transaction(&blocks[DEPOSIT]).operation()
            else {
                panic!()
            };
            assert_eq!(c.round, 11u64.into());
            assert_eq!(c.channel_amount, 202_000u64.into());
            assert_eq!(c.state_hash.as_slice(), state_hash);
            assert_eq!(c.serialize().unwrap(), hex::decode(FUNDED).unwrap());
        }
    }
    let (left, nonce, right, locked) = if i < CREATE {
        (886_960u64, 8u64, 926_960u64, 32u64)
    } else if i < DEPOSIT {
        (845_960, 9, 925_960, 32)
    } else if i < CLOSE {
        (595_960, 10, 925_960, 32)
    } else {
        (776_960, 11, 925_960, 1_032)
    };
    for (party, amount, n) in [
        (*initiator, left, nonce),
        (*responder, right, 1),
        (AccountPublicKey([0; 32]), locked, 0),
    ] {
        assert_eq!(
            balance(view, here, party),
            Some((amount.into(), n.into())),
            "row {i}"
        );
    }
}

fn actions(blocks: &[Block]) {
    let create = transaction(&blocks[CREATE]);
    let Operation::Create {
        initiator,
        responder,
        state_hash: opening,
        ..
    } = create.operation()
    else {
        panic!()
    };
    assert_eq!(create.nonce(), &9u64.into());
    assert_eq!(create.fee(), &40_000u64.into());
    assert_eq!(
        channel_id(*initiator, Nonce::Number(create.nonce()), *responder).0,
        key()
    );
    if blocks.len() <= CLOSE {
        return;
    }
    let deposit = transaction(&blocks[DEPOSIT]);
    let Operation::Deposit {
        channel,
        from,
        amount,
        state_hash,
        round,
    } = deposit.operation()
    else {
        panic!()
    };
    assert_eq!(*channel, key());
    assert_eq!(from, initiator);
    assert_ne!(state_hash, opening);
    assert_eq!(round, &11u64.into());
    assert_eq!(amount, &200_000u64.into());
    assert_eq!(deposit.nonce(), &10u64.into());
    assert_eq!(deposit.ttl(), &10_846u64.into());
    assert_eq!(deposit.fee(), &50_000u64.into());
    let close = transaction(&blocks[CLOSE]);
    let Operation::CloseMutual {
        channel,
        from,
        initiator_amount,
        responder_amount,
    } = close.operation()
    else {
        panic!()
    };
    assert_eq!(*channel, key());
    assert_eq!(from.value, initiator.0);
    assert_eq!(close.nonce(), &11u64.into());
    assert_eq!(close.fee(), &20_000u64.into());
    assert_eq!(initiator_amount, &181_000u64.into());
    assert_eq!(responder_amount, &0u64.into());
    assert_eq!(
        initiator_amount.add(close.fee()).add(&1_000u64.into()),
        202_000u64.into()
    );
}

fn journal(view: &repo::View<Snapshot<'_>>, blocks: &[Block], canonical: usize, retained: usize) {
    for i in [CREATE, DEPOSIT, CLOSE] {
        if i >= blocks.len() {
            continue;
        }
        let block = &blocks[i];
        let Block::Micro(m) = block else { panic!() };
        assert_eq!(m.transactions.len(), if i == CREATE { 2 } else { 1 });
        let h = block.hash().unwrap();
        let stored = i < canonical + retained;
        for tx in &m.transactions {
            assert_eq!(
                view.location(tx.hash()).unwrap(),
                (i < canonical).then_some(h)
            );
            assert_eq!(
                view.client_location(tx.hash()).unwrap(),
                stored.then_some(h)
            );
        }
        let events = view.channel_events(h).unwrap();
        if stored {
            let events = events.unwrap();
            assert_eq!(events.len(), 1);
            let event = &events[0];
            assert_eq!(event.transaction, m.transactions[0].hash());
            assert_eq!(event.kind, kind(i).unwrap());
            assert_eq!(event.channel, key());
            state(view, blocks, i);
            if i == CREATE {
                mixed(view, blocks);
            }
        } else {
            assert!(events.is_none());
            assert!(view.block(h).unwrap().is_none());
        }
    }
}

fn rolled(db: &Database, blocks: &[Block], canonical: usize, retained: usize) {
    let view = db.view().unwrap();
    assert_eq!(
        view.status().tip,
        Some(blocks[canonical - 1].hash().unwrap())
    );
    state(&view, blocks, canonical - 1);
    journal(&view, blocks, canonical, retained);
}

// Subsidies at 10744 and 10745 are scheduled at 467 and 466 AE. Both
// blocks still credit 467 AE because the payout follows 180 keys later.
fn rewards(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let unit = Unsigned::from(1_000_000_000_000_000_000u64);
    let beneficiary = |h: u64| {
        let key = view.canonical_key(h).unwrap().unwrap();
        let Header::Key(header) = view.require_header(key).unwrap() else {
            panic!()
        };
        (key, AccountPublicKey(header.beneficiary))
    };
    for (i, h, scheduled, fees) in [
        (30, 10678u64, 467, 200_000_000_000_000u64),
        (824, 10744, 467, 0),
        (825, 10745, 466, 0),
    ] {
        if i >= blocks.len() {
            continue;
        }
        let due = h - 180;
        let (key, later) = beneficiary(due);
        let (_, earlier) = beneficiary(due - 1);
        assert_eq!(blocks[i].hash().unwrap(), beneficiary(h).0);
        assert_eq!(view.require_record(key).unwrap().fees, fees.into());
        assert_eq!(coinbase::mining_reward(&h.into()), unit.mul_u64(scheduled));
        let reward = coinbase::mining_reward(&due.into());
        assert_eq!(reward, unit.mul_u64(467));
        let credit = |party, amount: Unsigned| {
            let (funds, nonce) = balance(view, &blocks[i - 1], party).unwrap();
            assert_eq!(
                balance(view, &blocks[i], party),
                Some((funds.add(&amount), nonce))
            );
        };
        if fees != 0 {
            assert_ne!(earlier, later);
            credit(earlier, 80_000_000_000_000u64.into());
        }
        credit(later, reward.add(&(fees * 3 / 5).into()));
    }
}

fn check(db: &Database, blocks: &[Block], revision: u64) {
    let view = db.view().unwrap();
    assert_eq!(view.status().revision, revision);
    assert_eq!(
        view.status().tip,
        Some(blocks.last().unwrap().hash().unwrap())
    );
    actions(blocks);
    journal(&view, blocks, blocks.len(), 0);
    for i in [CREATE - 1, DEPOSIT - 1, CLOSE - 1, blocks.len() - 1] {
        if i < blocks.len() {
            state(&view, blocks, i);
        }
    }
    rewards(&view, blocks);
}

#[test]
fn roma_10650_to_10774_preserves_deposit_and_mixed_creation() {
    let (checked, anchor) = seed::Checked::fixture_10650();
    let fixture = checked_json(
        "tests/fixtures/mainnet_checkpoint_10774.json",
        "8365c147f3f86dc7c98a17ef88a845dc26ba227ff91ba60afcb9693b3daa5a4f",
    );
    let window = replay::Window::new(
        anchor,
        fixture,
        10774,
        984,
        "1ff19c8d5db424bf42916d5429a0a6f2d0214a0928e980498e61dd6b4bdb48af",
        "94cf650ed3d72c127abd3f963c9248508ab12cfd6feb4a79ac040171eb5faafe",
    );
    // Retain all 309 micros from 10719 then remove the mixed micro
    // by rolling back to its parent. Repeat both modes around the close.
    let cuts = [
        (395, Target::Height(10719), (85, 309, 0), 314, 397),
        (479, window.micro(266), (267, 0, 249), 434, 694),
        (860, window.micro(842), (843, 0, 11), 18, 1093),
        (860, Target::Height(10749), (836, 9, 9), 18, 1109),
        (860, Target::Height(10754), (853, 6, 0), 6, 1111),
        (860, window.key(852), (853, 0, 6), 6, 1119),
        (984, Target::Height(10772), (954, 28, 0), 33, 1246),
    ];
    window.run_with_rollback(checked, 1243, &cuts, check, rolled);
}
