use super::*;

// The generation at 17,874 pays its beneficiaries at 18,054. Two
// consecutive keys without micros separate these three reward credits.
fn payouts(view: &repo::View<Snapshot<'_>>, rows: &[J], canonical: usize, payer: AccountPublicKey) {
    let [a, b, c] =
        [(17_873, 0u64), (17_874, 1_200_000), (17_875, 2_200_000)].map(|(height, fees)| {
            let id = view.canonical_key(height).unwrap().unwrap();
            let ae_codec::headers::Header::Key(header) = view.require_header(id).unwrap() else {
                panic!("maturity key")
            };
            assert_eq!(view.require_record(id).unwrap().fees, fees.into());
            AccountPublicKey(header.beneficiary)
        });
    assert_eq!(a, payer);
    assert_eq!(a, c);
    assert_ne!(a, b);
    let unit = Unsigned::from(1_000_000_000_000_000_000u64);
    for (i, height, left, right) in [
        (1619, 18_053, unit.mul_u64(458), 0u64.into()),
        (
            1620,
            18_054,
            480_000u64.into(),
            unit.mul_u64(457).add(&720_000u64.into()),
        ),
        (
            1621,
            18_055,
            unit.mul_u64(457).add(&1_320_000u64.into()),
            880_000u64.into(),
        ),
    ] {
        let id = hash(&rows[i]["hash"]);
        assert_eq!(
            view.canonical_key(height).unwrap(),
            (i < canonical).then_some(id)
        );
        if i >= canonical {
            continue;
        }
        let parent = hash(&rows[i - 1]["hash"]);
        assert_eq!(
            view.require_header(id).unwrap().common().previous_hash,
            parent.0
        );
        if height > 18_053 {
            assert_eq!(view.require_record(id).unwrap().fees, 0u64.into());
        }
        let before = view.trees(parent, Default::default()).unwrap();
        let after = view.trees(id, Default::default()).unwrap();
        for (key, expected) in [(a, left), (b, right)] {
            let old = before.accounts.lookup(key).unwrap().unwrap();
            let next = after.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(old.nonce(), next.nonce());
            assert_eq!(
                old.balance().add(&expected),
                *next.balance(),
                "height {height}"
            );
        }
    }
}

pub(super) fn check(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block]) {
    // Rollback to the key hides all 80 micros, even when the original
    // transactions remain queryable via their retained block locations.
    if blocks.len() <= 192 {
        return;
    }
    let Block::Micro(m) = &blocks[192] else {
        panic!()
    };
    assert_eq!(m.header.common.height, 17_949);
    assert_eq!(m.transactions.len(), 321);
    let spend = |i| consecutive::spend(&blocks[192], i);
    let payer = spend(0).sender();
    let mut recipients = BTreeSet::new();
    let mut total = Unsigned::from(0u64);
    for pos in 0..320usize {
        let tx = spend(pos);
        assert_eq!(tx.sender(), payer);
        assert_eq!(tx.nonce(), &(30_962u64 + pos as u64).into());
        assert_eq!(tx.fee(), &21_000u64.into());
        assert!(recipients.insert(tx.recipient().value));
        total = total.add(tx.amount()).add(tx.fee());
    }
    let grant = spend(320);
    assert_ne!(grant.sender(), payer);
    assert_eq!(grant.nonce(), &7_605u64.into());
    assert_eq!(grant.fee(), &20_000u64.into());
    assert_eq!(grant.amount(), &10_000_000_000_000_000u64.into());
    assert!(recipients.insert(grant.recipient().value));
    let parent = view
        .trees(hash(&rows[191]["hash"]), Default::default())
        .unwrap();
    let after = view
        .trees(hash(&rows[192]["hash"]), Default::default())
        .unwrap();
    let start = parent.accounts.lookup(payer).unwrap().unwrap();
    let end = after.accounts.lookup(payer).unwrap().unwrap();
    assert_eq!(start.nonce(), &30_961u64.into());
    assert_eq!(end.nonce(), &31_281u64.into());
    assert_eq!(end.balance().add(&total), *start.balance());
    assert_eq!(number(&rows[192]["fees"]), 6_740_000u64.into());

    // Position 235 refills an existing empty account. Its next debit at
    // 17,956-55 spends the entire credit including the 17,870 fee.
    let credit = spend(235);
    let account = AccountPublicKey(credit.recipient().value);
    let opening = parent.accounts.lookup(account).unwrap().unwrap();
    assert_eq!(opening.nonce(), &1u64.into());
    assert_eq!(opening.balance(), &0u64.into());
    assert_eq!(credit.amount(), &11_751_900_000_000_000_000u64.into());
    let current = view
        .trees(hash(&rows[blocks.len() - 1]["hash"]), Default::default())
        .unwrap();
    let observed = current.accounts.lookup(account).unwrap().unwrap();
    if blocks.len() <= 670 {
        assert_eq!(observed.balance(), credit.amount());
        assert_eq!(observed.nonce(), &1u64.into());
    } else {
        let debit = consecutive::spend(&blocks[670], 2);
        assert_eq!(debit.sender(), account);
        assert_eq!(debit.fee(), &17_870u64.into());
        assert_eq!(debit.amount().add(debit.fee()), *credit.amount());
        assert_eq!(observed.balance(), &0u64.into());
        assert_eq!(observed.nonce(), &2u64.into());
    }
    payouts(view, rows, blocks.len(), payer);
    if blocks.len() != rows.len() {
        return;
    }
    // Swap the final two payments from the same sender. The previous
    // 318 valid debits must not leak out of this rejected strict batch.
    execution::configured(|config| {
        let mut reversed = m.transactions.clone();
        reversed.swap(318, 319);
        let mut trees = parent.clone();
        let error = batch::apply_micro(
            &reversed,
            &mut trees,
            &Context::transaction(17_949, ae_protocol::Protocol::Roma),
            config,
            execution::rules().admission.configured_gas_limit,
            0.into(),
        )
        .err()
        .unwrap();
        assert_eq!(error.index, 318);
        assert!(matches!(error.failure,batch::Failure::Transaction(cause)
            if matches!(*cause,ae_execution::transactions::Error::Primitive(ae_execution::Error::NonceTooHigh))));
        assert_eq!(Roots::of(&trees), Roots::of(&parent));
    });
}
