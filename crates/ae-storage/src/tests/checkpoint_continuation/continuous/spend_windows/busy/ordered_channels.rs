use super::*;
use ae_execution::{Context, transactions::batch};
use ae_protocol::coinbase;
use ae_state::channels::{Nonce, channel_id};
use ae_tx::{TransactionKind, TransactionLeaf, channels::Operation};
use existing_recipient::account as balance;

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::ordered_channels::roma_10774_to_11285_preserves_channel_order_and_delayed_subsidy";

// Row, transaction position, sender nonce, nonce of the channel being
// opened or closed. The last close follows 119 spends in the same micro.
const ACTIONS: &[(usize, usize, u64, u64)] = &[
    (770, 0, 5, 5),
    (772, 0, 6, 6),
    (772, 1, 7, 6),
    (772, 2, 8, 5),
    (776, 0, 9, 9),
    (777, 0, 10, 10),
    (844, 0, 11, 11),
    (1358, 119, 12, 10),
];

fn channel(nonce: u64) -> [u8; 32] {
    let text = match nonce {
        5 => "0964a48acbd4d50ebff61ed5cb1245bbb33c9a52526400af869d79d392bee3b2",
        6 => "c037ebcb12ce6947fc2d8e810a2d7e321a05bc893db299e2f496593daa1bf5df",
        9 => "21f05474de79be63f9632a02e21eb2087a0b4b321bb62f0e2f443d627bfb7354",
        10 => "7fbc1bab6769ee28985468361ea5f5bfc028a43a7526b9f0b3179f30a997d199",
        11 => "718c02f1e74d9085d907effaf978b5cc0ec17f5f5195f3e07af7bd12c36556b5",
        _ => unreachable!(),
    };
    hex::decode(text).unwrap().try_into().unwrap()
}

pub(super) fn kind(i: usize, pos: usize) -> Option<TransactionKind> {
    ACTIONS
        .iter()
        .find(|&&(r, j, _, _)| (r, j) == (i, pos))
        .map(|&(_, _, nonce, opening)| {
            if nonce == opening {
                ChannelCreate
            } else {
                ChannelCloseMutual
            }
        })
}

type Leaves = Vec<(Vec<u8>, Vec<u8>)>;
pub(super) fn transition(i: usize, before: Leaves, after: Leaves) {
    let mut expected = BTreeMap::from_iter(before);
    for &(_, _, nonce, opening) in ACTIONS.iter().filter(|a| a.0 == i) {
        let raw = hex::decode(seed::Checked::CHANNEL_10452_VALUE).unwrap();
        let key = channel(opening).to_vec();
        if nonce == opening {
            assert!(expected.insert(key, raw).is_none());
        } else {
            assert_eq!(expected.remove(&key), Some(raw));
        }
    }
    assert_eq!(expected.into_iter().collect::<Vec<_>>(), after);
}

// In 10904 the middle channel is opened and immediately closed, so it
// never appears in a committed tree. Re-execute the prefixes to observe
// its exact lifetime and the credit to locked funds from each closure.
fn prefixes(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let Block::Micro(m) = &blocks[772] else {
        panic!()
    };
    assert_eq!((m.header.common.height, m.transactions.len()), (10904, 3));
    let expected = [
        "91aade9c4d978d9e309aa94753363d9bf24eb1b5168be7bb55a6964f3b42b3e1",
        "f3426828cc63f4d3ae0e1276b577b5fc2ef8f178a3fc6cfb583777bcca46a202",
        "55c29783d654ea1968ba32c1bdddc891e6ee7015ec0e867ec8c78f8b39e3b810",
        "29ca1ee8c2e1e73db107eb6b0b07461d2fb6568fdc1e1805ef127bd775cdf8c9",
    ];
    let parent = view
        .trees(blocks[771].hash().unwrap(), Default::default())
        .unwrap();
    let context = Context::transaction(10904, ae_protocol::Protocol::Roma);
    execution::configured(|config| {
        for (n, root) in expected.iter().enumerate() {
            let mut state = parent.clone();
            if n > 0 {
                let receipt = batch::apply_micro(
                    &m.transactions[..n],
                    &mut state,
                    &context,
                    config,
                    execution::rules().admission.configured_gas_limit,
                    0.into(),
                )
                .unwrap();
                assert_eq!(receipt.fees, num_bigint::BigInt::from(20_000 * n));
            }
            assert_eq!(hex::encode(state.roots().hash().0), *root);
            assert_eq!(state.channels.lookup(channel(5)).unwrap().is_some(), n < 3);
            assert_eq!(state.channels.lookup(channel(6)).unwrap().is_some(), n == 1);
            let locked = state
                .accounts
                .lookup(AccountPublicKey([0; 32]))
                .unwrap()
                .unwrap();
            assert_eq!(locked.balance(), &[1032u64, 1032, 1037, 1042][n].into());
        }
    });
}

fn parties(blocks: &[Block]) -> (AccountPublicKey, AccountPublicKey) {
    let Block::Micro(m) = &blocks[770] else {
        panic!()
    };
    let TransactionLeaf::Channel(tx) = m.transactions[0].transaction().leaf() else {
        panic!()
    };
    let Operation::Create {
        initiator,
        responder,
        ..
    } = tx.operation()
    else {
        panic!()
    };
    (*initiator, *responder)
}

fn state(view: &repo::View<Snapshot<'_>>, blocks: &[Block], i: usize) {
    let block = &blocks[i];
    let trees = view
        .trees(block.hash().unwrap(), Default::default())
        .unwrap();
    let (mut left, mut right, mut locked, mut current) =
        (9_999_829_993u64, 9_999_890_002u64, 1032u64, 4u64);
    let mut live = BTreeSet::new();
    for &(_, _, nonce, opening) in ACTIONS.iter().take_while(|a| a.0 <= i) {
        current += 1;
        assert_eq!(nonce, current);
        if opening == nonce {
            assert!(live.insert(opening));
            left -= 70_000;
            right -= 50_000;
        } else {
            assert!(live.remove(&opening));
            left += 39_993;
            right += 40_002;
            locked += 5;
        }
    }
    for nonce in [5, 6, 9, 10, 11] {
        let stored = trees.channels.lookup(channel(nonce)).unwrap();
        assert_eq!(
            stored.is_some(),
            live.contains(&nonce),
            "nonce {nonce}, row {i}"
        );
        if let Some(channel) = stored {
            assert_eq!(
                hex::encode(channel.serialize().unwrap()),
                seed::Checked::CHANNEL_10452_VALUE
            );
        }
    }
    let (a, b) = parties(blocks);
    for (who, funds, nonce) in [
        (a, left, current),
        (b, right, 0),
        (AccountPublicKey([0; 32]), locked, 0),
    ] {
        assert_eq!(
            balance(view, block, who),
            Some((funds.into(), nonce.into())),
            "row {i}"
        );
    }
}

fn journal(view: &repo::View<Snapshot<'_>>, blocks: &[Block], canonical: usize, retained: usize) {
    let (a, b) = parties(blocks);
    for i in [770, 772, 776, 777, 844, 1358] {
        if i >= blocks.len() {
            continue;
        }
        let Block::Micro(m) = &blocks[i] else {
            panic!()
        };
        let id = blocks[i].hash().unwrap();
        let stored = i < canonical + retained;
        for tx in &m.transactions {
            assert_eq!(
                view.location(tx.hash()).unwrap(),
                (i < canonical).then_some(id)
            );
            assert_eq!(
                view.client_location(tx.hash()).unwrap(),
                stored.then_some(id)
            );
        }
        let events = view.channel_events(id).unwrap();
        if !stored {
            assert!(events.is_none() && view.block(id).unwrap().is_none());
            continue;
        }
        let events = events.unwrap();
        let expected = ACTIONS.iter().filter(|a| a.0 == i);
        assert_eq!(events.len(), expected.clone().count());
        for (event, &(_, pos, nonce, opening)) in events.iter().zip(expected) {
            let signed = &m.transactions[pos];
            assert_eq!(event.transaction, signed.hash());
            assert_eq!(event.kind, kind(i, pos).unwrap());
            assert_eq!(event.channel, channel(opening));
            let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
                panic!()
            };
            assert_eq!(tx.fee(), &20_000u64.into());
            assert_eq!(tx.nonce(), &nonce.into());
            match tx.operation() {
                Operation::Create {
                    initiator,
                    responder,
                    ..
                } => {
                    assert_eq!((*initiator, *responder), (a, b));
                    assert_eq!(
                        channel_id(a, Nonce::Number(tx.nonce()), b).0,
                        channel(nonce)
                    );
                }
                Operation::CloseMutual {
                    channel: closed,
                    from,
                    initiator_amount,
                    responder_amount,
                } => {
                    assert_eq!(*closed, channel(opening));
                    assert_eq!(from.value, a.0);
                    assert_eq!(initiator_amount, &39_993u64.into());
                    assert_eq!(responder_amount, &40_002u64.into());
                }
                _ => panic!(),
            }
        }
        state(view, blocks, i);
        if i == 772 {
            prefixes(view, blocks);
        }
    }
}

fn rewards(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let unit = Unsigned::from(1_000_000_000_000_000_000u64);
    let beneficiary = |h: u64| {
        let id = view.canonical_key(h).unwrap().unwrap();
        let Header::Key(header) = view.require_header(id).unwrap() else {
            panic!()
        };
        (id, AccountPublicKey(header.beneficiary))
    };
    // 10925 first pays the reduced 466 AE subsidy. At 11085 the
    // 10904 batch pays all three fees to two separate beneficiaries.
    for (i, h, subsidy, fees) in [
        (798, 10918u64, 467, 210_000_000_018_080u64),
        (806, 10924, 467, 0),
        (808, 10925, 466, 0),
        (823, 10935, 466, 210_000_000_091_900),
        (1035, 11085, 466, 60_000),
        (1124, 11165, 466, 0),
    ] {
        if i >= blocks.len() {
            continue;
        }
        let due = h - 180;
        let (id, later) = beneficiary(due);
        let (_, earlier) = beneficiary(due - 1);
        assert_eq!(blocks[i].hash().unwrap(), beneficiary(h).0);
        assert_eq!(view.require_record(id).unwrap().fees, fees.into());
        let reward = unit.mul_u64(subsidy);
        assert_eq!(coinbase::mining_reward(&due.into()), reward);
        assert_eq!(coinbase::mining_reward(&h.into()), unit.mul_u64(466));
        let credit = |party, amount: Unsigned| {
            let existing = balance(view, &blocks[i - 1], party);
            assert_eq!(existing.is_none(), h == 11165);
            let (funds, nonce) = existing.unwrap_or_else(|| (0u64.into(), 0u64.into()));
            assert_eq!(
                balance(view, &blocks[i], party),
                Some((funds.add(&amount), nonce))
            );
        };
        if h == 11085 {
            assert_ne!(earlier, later);
            credit(earlier, 24_000u64.into());
            credit(later, reward.add(&36_000u64.into()));
        } else {
            if fees > 0 {
                assert_eq!(earlier, later);
            }
            credit(later, reward.add(&fees.into()));
        }
    }
}

fn rolled(db: &Database, blocks: &[Block], canonical: usize, retained: usize) {
    let view = db.view().unwrap();
    state(&view, blocks, canonical - 1);
    journal(&view, blocks, canonical, retained);
}

fn check(db: &Database, blocks: &[Block], revision: u64) {
    let view = db.view().unwrap();
    assert_eq!(view.status().revision, revision);
    assert_eq!(
        view.status().tip,
        Some(blocks.last().unwrap().hash().unwrap())
    );
    journal(&view, blocks, blocks.len(), 0);
    state(&view, blocks, blocks.len() - 1);
    if blocks.len() > 1358 {
        for (i, count, fees) in [(1357, 344, 7_233_000u64), (1358, 127, 9_870_930)] {
            let Block::Micro(m) = &blocks[i] else {
                panic!()
            };
            assert_eq!(
                (m.header.common.height, m.transactions.len()),
                (11206, count)
            );
            assert_eq!(
                view.require_record(blocks[i].hash().unwrap()).unwrap().fees,
                fees.into()
            );
        }
    }
    rewards(&view, blocks);
}

#[test]
fn roma_10774_to_11285_preserves_channel_order_and_delayed_subsidy() {
    let (checked, anchor) = seed::Checked::fixture_10774();
    let tip = "f731fb6762b759c26dda81c539545f785e4ea42c805b52bf6922959e75616a81";
    let fixture = seed::Checked::compact_window(&anchor, 11285, tip);
    let window = replay::Window::new(
        anchor,
        fixture,
        11285,
        1916,
        tip,
        "d7675aa55eed83187e95657aaf6e8dd7f67a9440c1b9d60aafeb818648ca5b95",
    );
    let cuts = [
        (774, Target::Height(10904), (772, 1, 0), 3, 776),
        (774, window.key(771), (772, 0, 3), 3, 779),
        (780, window.micro(776), (777, 0, 2), 3, 789),
        (1364, window.micro(1357), (1358, 0, 131), 475, 1380),
        (1364, Target::Height(11206), (1357, 6, 0), 475, 1382),
        (1916, Target::Height(11284), (1834, 81, 0), 99, 1936),
    ];
    window.run_with_rollback(checked, 1934, &cuts, check, rolled);
}
