use super::*;
use ae_types::IdTag;
use consecutive::spend;
use existing_recipient::account as balance;

// The sender finished generation 9289 at nonce 6804. Its next 240
// payments cross the old fixture boundary without an intervening key.
pub(super) fn opening(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    assert_eq!(blocks.len(), 242);
    let sender = beneficiary(view, 9289);
    let (mut funds, mut nonce) = balance(view, &blocks[0], sender).unwrap();
    assert_eq!(nonce, 6804u64.into());
    let mut recipients = BTreeSet::new();
    let mut total = Unsigned::from(0u64);
    let mut count = 0;
    for block in &blocks[1..AFTER_9290] {
        let Block::Micro(m) = block else { panic!() };
        assert_eq!(m.header.common.height, 9290);
        for j in 0..m.transactions.len() {
            let tx = spend(block, j);
            count += 1;
            assert_ne!(tx.recipient().value, sender.0);
            if tx.sender() != sender {
                continue;
            }
            nonce = nonce.add(&1u64.into());
            assert_eq!(&nonce, tx.nonce());
            assert_eq!(tx.fee(), &21_000u64.into());
            funds = funds.checked_sub(&tx.amount().add(tx.fee())).unwrap();
            total = total.add(tx.amount());
            recipients.insert(tx.recipient().value);
        }
        assert_eq!(
            balance(view, block, sender),
            Some((funds.clone(), nonce.clone()))
        );
    }
    assert_eq!(count, OPENING_TRANSFERS);
    assert_eq!(recipients.len(), 240);
    assert_eq!(nonce, 7044u64.into());
    assert_eq!(
        total,
        Unsigned::from_decimal("42699004100000000000000").unwrap()
    );
    let settled = view
        .require_record(blocks[AFTER_9290].hash().unwrap())
        .unwrap();
    assert_eq!(settled.fees, 630_000_005_075_950u64.into());
    assert_eq!(
        settled.fees,
        view.require_record(blocks[AFTER_9290 - 1].hash().unwrap())
            .unwrap()
            .fees
    );
}

fn creation(
    view: &repo::View<Snapshot<'_>>,
    id: Hash256,
    tx: &ae_tx::ChannelTransaction,
    leaf: &J,
    original: &ae_state::channels::Channel,
    larger: bool,
) -> ae_state::channels::Channel {
    let Operation::Create {
        initiator,
        responder,
        initiator_amount,
        responder_amount,
        reserve,
        lock_period,
        state_hash,
        ..
    } = tx.operation()
    else {
        panic!("create")
    };
    let key = channel_id(*initiator, Nonce::Number(tx.nonce()), *responder);
    assert_eq!(key, hash(&leaf["key"]));
    let state = view.trees(id, Default::default()).unwrap();
    let channel = state.channels.lookup(key.0).unwrap().unwrap();
    assert_eq!(channel.serialize().unwrap(), bytes(&leaf["value"]));
    assert_eq!(channel.initiator, *initiator);
    assert_eq!(channel.responder, *responder);
    assert_eq!(&channel.initiator_amount, initiator_amount);
    assert_eq!(&channel.responder_amount, responder_amount);
    assert_eq!(&channel.channel_reserve, reserve);
    assert_eq!(&channel.lock_period, lock_period);
    assert_eq!(channel.state_hash, state_hash.as_slice());
    assert!(channel.is_active());
    // The same participants increased the stake and reserve one hundredfold
    // from nonce six. All older channels keep their original terms.
    let mut expected = original.clone();
    expected.public_key = key.0;
    if larger {
        assert_ne!(channel.state_hash, original.state_hash);
        expected.state_hash = state_hash.to_vec();
        expected.channel_amount = 2_000u64.into();
        expected.initiator_amount = 1_000u64.into();
        expected.responder_amount = 1_000u64.into();
        expected.channel_reserve = 200u64.into();
    } else {
        assert_eq!(channel.channel_amount, 20u64.into());
    }
    assert_eq!(channel, expected);
    channel
}

pub(super) fn verify(view: &repo::View<Snapshot<'_>>, blocks: &[Block], fixture: &J) {
    let larger = blocks[0].header().common().height == 9500;
    let (positions, first_nonce): (&[(usize, usize)], u64) = if larger {
        (&[(58, 0), (145, 0)], 6)
    } else {
        opening(view, &blocks[..=AFTER_9290]);
        (&[(254, 0), (540, 0), (616, 1)], 3)
    };
    let previous = view
        .trees(blocks[0].hash().unwrap(), Default::default())
        .unwrap();
    let original = previous
        .channels
        .lookup(hash(&fixture["original"]["key"]).0)
        .unwrap()
        .unwrap();
    assert_eq!(
        original.serialize().unwrap(),
        bytes(&fixture["original"]["value"])
    );
    let mut fees = Unsigned::from(0u64);
    let mut amount = Unsigned::from(0u64);
    let mut count = 0;
    let mut created = 0;
    let mut absent = BTreeSet::new();
    let mut self_payments = Vec::new();
    let mut zeros = Vec::new();
    for (i, block) in blocks.iter().enumerate().skip(1) {
        let id = block.hash().unwrap();
        let stored = view.require_record(id).unwrap();
        let Block::Micro(m) = block else {
            assert_eq!(stored.fees, fees);
            fees = 0u64.into();
            continue;
        };
        assert!(!m.transactions.is_empty());
        let prior = view
            .trees(Hash256(m.header.common.previous_hash), Default::default())
            .unwrap();
        let after = view.trees(id, Default::default()).unwrap();
        let initial = |key| {
            prior
                .accounts
                .lookup(key)
                .unwrap()
                .map_or((Unsigned::from(0u64), Unsigned::from(0u64)), |a| {
                    (a.balance().clone(), a.nonce().clone())
                })
        };
        let mut expected = BTreeMap::new();
        for (j, signed) in m.transactions.iter().enumerate() {
            let tx = signed.transaction().view();
            fees = fees.add(tx.fee());
            let wire = ae_tx::WireTransaction::decode(&tx.encode()).unwrap();
            assert_eq!(wire.version(), 1);
            let sender = tx.origin().unwrap();
            let (funds, nonce) = expected.entry(sender).or_insert_with(|| initial(sender));
            *nonce = nonce.add(&1u64.into());
            assert_eq!(*nonce, tx.nonce());
            *funds = funds.checked_sub(tx.fee()).unwrap();
            match tx.leaf() {
                TransactionLeaf::Spend(p) => {
                    assert_eq!(signed.signatures().len(), 1);
                    assert_eq!(p.recipient().tag, IdTag::Account);
                    let dest = AccountPublicKey(p.recipient().value);
                    *funds = funds.checked_sub(p.amount()).unwrap();
                    amount = amount.add(p.amount());
                    if sender == dest {
                        self_payments.push((i, j));
                    }
                    if p.amount() == &0u64.into() {
                        zeros.push((i, j));
                        let old = prior.accounts.lookup(dest).unwrap().unwrap();
                        assert_eq!(after.accounts.lookup(dest).unwrap(), Some(old));
                    }
                    let (credit, _) = expected.entry(dest).or_insert_with(|| {
                        if prior.accounts.lookup(dest).unwrap().is_none() {
                            assert!(absent.insert(dest));
                        }
                        initial(dest)
                    });
                    *credit = credit.add(p.amount());
                    count += 1;
                }
                TransactionLeaf::Channel(t) => {
                    assert_eq!(signed.signatures().len(), 2);
                    assert_eq!((i, j), positions[created]);
                    let leaf = &fixture["channels"][created];
                    assert!(
                        prior
                            .channels
                            .lookup(hash(&leaf["key"]).0)
                            .unwrap()
                            .is_none()
                    );
                    let channel = creation(view, id, t, leaf, &original, larger);
                    assert_eq!(t.fee(), &20_000u64.into());
                    assert_eq!(t.nonce(), &((first_nonce + created as u64).into()));
                    *funds = funds.checked_sub(&channel.initiator_amount).unwrap();
                    let (other, _) = expected
                        .entry(channel.responder)
                        .or_insert_with(|| initial(channel.responder));
                    *other = other.checked_sub(&channel.responder_amount).unwrap();
                    created += 1;
                }
                _ => panic!("unexpected transaction at {i}:{j}"),
            }
        }
        for (key, (funds, nonce)) in expected {
            let actual = after.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(actual.balance(), &funds);
            assert_eq!(actual.nonce(), &nonce);
        }
        assert_eq!(fees, stored.fees);
    }
    if larger {
        assert_eq!((count, created, absent.len()), (58, 2, 9));
        assert!(zeros.is_empty());
        assert!(self_payments.is_empty());
    } else {
        assert_eq!((count, created, absent.len()), (965, 3, 87));
        assert_eq!(zeros, [(256, 0)]);
        assert_eq!(self_payments, [(656, 0)]);
    }
    assert_eq!(count, fixture["payments"]["spends"].as_u64().unwrap());
    assert_eq!(amount, number(&fixture["payments"]["amount"]));
    assert_eq!(fees, 0u64.into());
}
