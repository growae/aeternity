use super::*;
use existing_recipient::account as balance;

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::interleaved::roma_10235_to_10243_preserves_interleaved_payment_sequences";

// No sender pays the same recipient twice. Ten recipients get paid by
// both long runs. Reconcile the subsidy and the transfers independently
// between the opening and closing states, without using account deltas.
fn flows(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let first = &blocks[0];
    let last = blocks.last().unwrap();
    let mut senders = BTreeMap::<_, Vec<_>>::new();
    let mut incoming = BTreeMap::<_, Vec<_>>::new();
    let mut rewards = BTreeMap::<_, u64>::new();
    let mut mixed = 0;
    for block in &blocks[1..] {
        match block {
            Block::Key(key) => {
                let due = view
                    .canonical_key(key.common.height - 180)
                    .unwrap()
                    .unwrap();
                let Header::Key(paid) = view.require_header(due).unwrap() else {
                    panic!()
                };
                assert_eq!(view.require_record(due).unwrap().fees, 0u64.into());
                *rewards
                    .entry(AccountPublicKey(paid.beneficiary))
                    .or_default() += 467;
            }
            Block::Micro(m) => {
                let mut batch = BTreeSet::new();
                for i in 0..m.transactions.len() {
                    let tx = consecutive::spend(block, i);
                    batch.insert(tx.sender());
                    senders
                        .entry(tx.sender())
                        .or_default()
                        .push((m.header.common.height, tx));
                    incoming
                        .entry(AccountPublicKey(tx.recipient().value))
                        .or_default()
                        .push(tx);
                }
                mixed += usize::from(batch.len() > 1);
            }
        }
    }
    assert_eq!((senders.len(), incoming.len(), mixed), (5, 582, 126));
    let unit = Unsigned::from(1_000_000_000_000_000_000u64);
    let mut sequences = Vec::new();
    for (&sender, run) in &senders {
        assert!(!incoming.contains_key(&sender));
        let (opening, nonce) = balance(view, first, sender).unwrap();
        let from = nonce.to_u64().unwrap() + 1;
        let mut distinct = BTreeSet::new();
        let mut generations = BTreeSet::new();
        let mut spent = Unsigned::from(0u64);
        for (i, (height, tx)) in run.iter().enumerate() {
            assert_eq!(tx.nonce(), &(from + i as u64).into());
            assert!(distinct.insert(tx.recipient().value));
            generations.insert(*height);
            spent = spent.add(tx.amount()).add(tx.fee());
        }
        let to = from + run.len() as u64 - 1;
        let subsidy = rewards.remove(&sender).unwrap_or_default();
        let funds = opening
            .add(&unit.mul_u64(subsidy))
            .checked_sub(&spent)
            .unwrap();
        assert_eq!(balance(view, last, sender), Some((funds, to.into())));
        sequences.push((from, to, generations.len(), subsidy));
    }
    sequences.sort();
    assert_eq!(
        sequences,
        [
            (3, 3, 1, 0),
            (8, 8, 1, 0),
            (23, 24, 2, 0),
            (767, 920, 5, 1401),
            (9014, 9447, 7, 1868)
        ]
    );
    assert_eq!(rewards.len(), 1);
    let (beneficiary, credit) = rewards.into_iter().next().unwrap();
    assert_eq!(credit, 467);
    assert!(!incoming.contains_key(&beneficiary));
    let (prior, nonce) = balance(view, first, beneficiary).unwrap();
    assert_eq!(
        balance(view, last, beneficiary),
        Some((prior.add(&unit.mul_u64(credit)), nonce))
    );

    let initial = view
        .trees(first.hash().unwrap(), Default::default())
        .unwrap()
        .accounts;
    let closing = view
        .trees(last.hash().unwrap(), Default::default())
        .unwrap()
        .accounts;
    let mut shared = 0;
    let mut created = 0;
    for (recipient, credits) in incoming {
        let (mut funds, nonce) = initial
            .lookup(recipient)
            .unwrap()
            .map(|a| (a.balance().clone(), a.nonce().clone()))
            .unwrap_or_else(|| {
                created += 1;
                (0u64.into(), 0u64.into())
            });
        if credits.len() == 2 {
            assert_ne!(credits[0].sender(), credits[1].sender());
            shared += 1;
        } else {
            assert_eq!(credits.len(), 1);
        }
        for tx in credits {
            funds = funds.add(tx.amount());
        }
        let paid = closing.lookup(recipient).unwrap().unwrap();
        assert_eq!((paid.balance(), paid.nonce()), (&funds, &nonce));
    }
    assert_eq!((shared, created), (10, 24));
}

fn check(db: &Database, blocks: &[Block], revision: u64) {
    let view = db.view().unwrap();
    assert_eq!(view.status().revision, revision);
    assert_eq!(
        view.status().tip,
        Some(blocks.last().unwrap().hash().unwrap())
    );
    assert_eq!(blocks[114].header().common().height, 10236);
    for i in [113, 114] {
        assert_eq!(
            view.require_record(blocks[i].hash().unwrap()).unwrap().fees,
            2_537_340u64.into()
        );
    }
    if blocks.len() == 115 {
        return;
    }
    let Block::Micro(m) = &blocks[358] else {
        panic!()
    };
    assert_eq!((m.header.common.height, m.transactions.len()), (10241, 16));
    for (start, count, nonce) in [(0, 6, 861u64), (6, 10, 9390)] {
        let sender = consecutive::spend(&blocks[358], start).sender();
        for i in 0..count {
            let tx = consecutive::spend(&blocks[358], start + i);
            assert_eq!(tx.sender(), sender);
            assert_eq!(tx.nonce(), &(nonce + i as u64).into());
        }
    }
    assert_eq!(
        view.require_record(blocks[358].hash().unwrap())
            .unwrap()
            .fees,
        330_000u64.into()
    );
    flows(&view, blocks);
}

#[test]
fn roma_10235_to_10243_preserves_interleaved_payment_sequences() {
    let (checked, anchor) = seed::Checked::fixture_10235();
    let fixture = seed::Checked::payments_10243();
    let window = replay::Window::new(
        anchor,
        fixture,
        10243,
        426,
        "a5b14cc40b47de3f3b3a6f66546ebc99cfc169dfae304e40a4e5c6265bee23b3",
        "e7a64a9a0049239f861e78ebcecd3dba9d21353681a89f7fca94d6897c1c958b",
    );
    // Retain all 113 opening micros, then test three different cuts
    // through generation 10241. Its first micro holds both nonce runs.
    let cuts = [
        (115, Target::Height(10235), (1, 113, 0), 121, 117),
        (426, window.micro(358), (359, 0, 102), 118, 496),
        (426, Target::Height(10241), (358, 65, 6), 118, 500),
        (426, window.key(357), (358, 0, 118), 118, 569),
    ];
    window.run(checked, 428, &cuts, check);
}
