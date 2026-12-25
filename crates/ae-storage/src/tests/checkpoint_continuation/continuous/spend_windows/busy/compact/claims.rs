use super::*;
use ae_state::names::hashing;
use ae_tx::NameOperation;

// The unusually large fee was paid in a microblock at 17965, collected at
// 17966 and split between two different beneficiaries 180 keys later.
fn payout(view: &repo::View<Snapshot<'_>>, rows: &[J], canonical: usize, transaction: Hash256) {
    let beneficiary = |height| {
        let id = view.canonical_key(height).unwrap().unwrap();
        let ae_codec::headers::Header::Key(header) = view.require_header(id).unwrap() else {
            panic!("reward key")
        };
        AccountPublicKey(header.beneficiary)
    };
    let micro = view.location(transaction).unwrap().unwrap();
    assert_eq!(view.require_header(micro).unwrap().common().height, 17_965);
    let signed = view.transaction(transaction).unwrap().unwrap();
    let TransactionLeaf::Spend(tx) = signed.transaction().leaf() else {
        panic!("historical fee")
    };
    assert_eq!(signed.hash(), transaction);
    assert_eq!(tx.fee(), &5_000_000_000_000_000u64.into());
    assert_eq!(
        view.require_record(micro).unwrap().fees,
        tx.fee().add(&40_000u64.into())
    );
    let collected = view.canonical_key(17_966).unwrap().unwrap();
    assert_eq!(
        view.require_record(collected).unwrap().fees,
        tx.fee().add(&94_870u64.into())
    );

    let id = hash(&rows[837]["hash"]);
    assert_eq!(
        view.canonical_key(18_146).unwrap(),
        (canonical > 837).then_some(id)
    );
    if canonical <= 837 {
        return;
    }
    // This key's own bucket is much smaller and matures separately.
    assert_eq!(view.require_record(id).unwrap().fees, 840_000u64.into());
    let before = view
        .trees(hash(&rows[836]["hash"]), Default::default())
        .unwrap();
    let after = view.trees(id, Default::default()).unwrap();
    let a = beneficiary(17_965);
    let b = beneficiary(17_966);
    assert_ne!(a, b);
    let subsidy = Unsigned::from(1_000_000_000_000_000_000u64).mul_u64(457);
    for (key, credit) in [
        (a, Unsigned::from(2_000_000_000_037_948u64)),
        (b, subsidy.add(&3_000_000_000_056_922u64.into())),
    ] {
        let prior = before.accounts.lookup(key).unwrap().unwrap();
        let next = after.accounts.lookup(key).unwrap().unwrap();
        assert_eq!(prior.nonce(), next.nonce());
        assert_eq!(prior.balance().add(&credit), *next.balance());
    }
}

pub(super) fn check(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block], history: &J) {
    let canonical = blocks.len();
    payout(view, rows, canonical, hash(&history["large_fee"]));
    let tip = view
        .trees(hash(&rows[canonical - 1]["hash"]), Default::default())
        .unwrap();
    let marker = |key: &J| {
        tip.names
            .cache()
            .get(&Nibbles::from_bytes(&bytes(key)))
            .unwrap()
    };
    // These names were already revoked at the opening key. The end of the
    // protection period removes both the raw record and its expiry entry.
    let expired = history["protected"].as_array().unwrap();
    assert_eq!(expired.len(), 4);
    for (event, height) in expired.iter().zip([18_107u64, 18_111, 18_134, 18_154]) {
        let i = index(&event["row"]);
        assert_eq!(rows[i]["height"], height);
        let name = tip.names.name(hash(&event["key"]).0).unwrap();
        let present = i >= canonical;
        assert_eq!(
            marker(&event["cache"]),
            present.then(|| Value::Bytes(vec![0]))
        );
        assert_eq!(name.is_some(), present);
        if let Some(name) = name {
            assert_eq!(name.status.as_slice(), b"revoked");
            assert_eq!(name.expires_by, (height - 1).into());
            assert_eq!(name.client_ttl, 1u64.into());
            assert_eq!(name.pointers.len(), 1);
            assert_eq!(name.serialize().unwrap(), bytes(&event["before"]));
        }
    }
    // The shared journal also checks that the old commitment marker
    // survives consumption. The name marker exists only after the claim.
    for event in history["consumed"].as_array().unwrap() {
        let claimed = index(&event["row"]) < canonical;
        assert_eq!(
            marker(&event["name_cache"]),
            claimed.then(|| Value::Bytes(vec![0]))
        );
    }
    if canonical <= 1718 {
        return;
    }
    let Block::Micro(m) = &blocks[1718] else {
        panic!()
    };
    assert_eq!(m.header.common.height, 18_199);
    assert_eq!(m.transactions.len(), 204);
    let parent = view
        .trees(hash(&rows[1717]["hash"]), Default::default())
        .unwrap();
    let after = view
        .trees(hash(&rows[1718]["hash"]), Default::default())
        .unwrap();
    let mut owners = BTreeSet::new();
    let mut created = BTreeMap::<u64, usize>::new();
    for signed in &m.transactions {
        let TransactionLeaf::Name(tx) = signed.transaction().leaf() else {
            panic!()
        };
        let NameOperation::Claim {
            name,
            salt,
            name_fee: None,
        } = tx.operation()
        else {
            panic!()
        };
        let owner = tx.account();
        assert!(owners.insert(owner));
        let key = hashing::commitment_hash(name, salt).unwrap().0;
        let old = parent.names.commitment(key).unwrap().unwrap();
        *created.entry(old.created.to_u64().unwrap()).or_default() += 1;
        assert_eq!(old.owner.value, owner.0);
        assert!(after.names.commitment(key).unwrap().is_none());
        let id = hashing::name_hash(name).0;
        assert!(parent.names.name(id).unwrap().is_none());
        let claimed = after.names.name(id).unwrap().unwrap();
        assert_eq!(claimed.owner.value, owner.0);
        assert_eq!(claimed.expires_by, 68_199u64.into());
        let prior = parent.accounts.lookup(owner).unwrap().unwrap();
        let next = after.accounts.lookup(owner).unwrap().unwrap();
        assert_eq!(prior.nonce(), &1u64.into());
        assert_eq!(next.nonce(), &2u64.into());
        assert_eq!(tx.fee(), &20_000u64.into());
        assert_eq!(next.balance().add(&20_003u64.into()), *prior.balance());
    }
    assert_eq!(created, BTreeMap::from([(18_191, 100), (18_193, 104)]));
    assert_eq!(
        after
            .accounts
            .lookup(AccountPublicKey::ZERO)
            .unwrap()
            .unwrap()
            .balance(),
        &124_817u64.into()
    );
    if canonical != rows.len() {
        return;
    }
    // Positions 1 and 2 were preclaimed at 18191, position 3 at 18193.
    // Change only the execution height on this three-claim slice. The
    // early third claim must undo the first two debits, locks and markers.
    execution::configured(|config| {
        let apply = |height, trees: &mut _| {
            batch::apply_micro(
                &m.transactions[1..4],
                trees,
                &Context::transaction(height, ae_protocol::Protocol::Roma),
                config,
                execution::rules().admission.configured_gas_limit,
                0.into(),
            )
        };
        let mut candidate = parent.clone();
        let error = apply(18_193, &mut candidate).err().unwrap();
        assert_eq!(error.index, 2);
        assert!(matches!(error.failure,batch::Failure::Transaction(cause)
            if matches!(*cause,ae_execution::transactions::Error::Primitive(
                ae_execution::Error::Naming(ae_execution::names::Failure::CommitmentDeltaTooSmall)))));
        assert_eq!(Roots::of(&candidate), Roots::of(&parent));
        let applied = apply(18_194, &mut candidate).unwrap();
        assert_eq!(applied.fees, num_bigint::BigInt::from(60_000u64));
        let locked = AccountPublicKey::ZERO;
        assert_eq!(
            parent.accounts.lookup(locked).unwrap().unwrap().balance(),
            &124_205u64.into()
        );
        assert_eq!(
            candidate
                .accounts
                .lookup(locked)
                .unwrap()
                .unwrap()
                .balance(),
            &124_214u64.into()
        );
    });
}
