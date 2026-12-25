use super::*;

// The distribution account receives delayed generation fees between its
// own payments. Verify its running balance and nonce at every restored tip
// without applying the reward twice when two beneficiaries coincide.
pub(super) fn check(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block], sample: &J) {
    let opening = view
        .trees(hash(&rows[0]["hash"]), Default::default())
        .unwrap();
    let tip = view
        .trees(hash(&rows[blocks.len() - 1]["hash"]), Default::default())
        .unwrap();
    let beneficiary = AccountPublicKey(hash(&sample["beneficiary"]).0);
    let grants = AccountPublicKey(hash(&sample["grants"]).0);
    let first = opening.accounts.lookup(beneficiary).unwrap().unwrap();
    let mut balance = first.balance().clone();
    let mut nonce = first.nonce().to_u64().unwrap();
    let mut earned = Unsigned::from(0u64);
    let mut reward_keys = 0;
    let mut payments = BTreeMap::new();
    let mut grant_nonce = 5689u64;
    let mut onward = BTreeSet::new();
    let mut funded = 0;
    let mut drained = 0;
    for (i, block) in blocks.iter().enumerate().skip(1) {
        let Block::Micro(micro) = block else {
            // The independent maturity check binds these credits to both
            // historical beneficiaries and the fees recorded 180 keys ago.
            for change in rows[i]["accounts"].as_array().unwrap() {
                if change["key"] != sample["beneficiary"] {
                    continue;
                }
                let before = &change["before"];
                let after = &change["after_state"];
                assert_eq!(number(&before["balance"]), balance);
                assert_eq!(number(&before["nonce"]), nonce.into());
                assert_eq!(after["nonce"], before["nonce"]);
                let next = number(&after["balance"]);
                earned = earned.add(&next.checked_sub(&balance).unwrap());
                balance = next;
                reward_keys += 1;
            }
            continue;
        };
        for signed in &micro.transactions {
            let TransactionLeaf::Spend(tx) = signed.transaction().leaf() else {
                panic!()
            };
            let owner = tx.sender();
            let cost = tx.amount().add(tx.fee());
            if owner == grants {
                grant_nonce += 1;
                assert_eq!(tx.nonce(), &grant_nonce.into());
                assert_eq!(tx.amount(), &10_000_000_000_000_000u64.into());
                assert_eq!(tx.fee(), &20_000u64.into());
            } else if owner == beneficiary {
                nonce += 1;
                assert_eq!(tx.nonce(), &nonce.into());
                assert_eq!(tx.fee(), &21_000u64.into());
                balance = balance.checked_sub(&cost).unwrap();
                assert!(
                    payments
                        .insert(tx.recipient().value, (i, tx.amount()))
                        .is_none()
                );
            } else {
                // Eight senders cannot afford their debit from the opening
                // balance. For each, bind the specific earlier signed credit
                // to the subsequent debit, including its transaction fee.
                assert!(onward.insert(owner));
                let old = opening.accounts.lookup(owner).unwrap().unwrap();
                let mut available = old.balance().clone();
                if let Some(&(credit_row, amount)) = payments.get(&owner.0) {
                    assert!(credit_row < i && available < cost);
                    available = available.add(amount);
                    funded += 1;
                }
                let remaining = available.checked_sub(&cost).unwrap();
                let observed = tip.accounts.lookup(owner).unwrap().unwrap();
                assert_eq!(observed.balance(), &remaining);
                assert_eq!(tx.nonce(), &old.nonce().add(&1u64.into()));
                assert_eq!(observed.nonce(), tx.nonce());
                if remaining == 0u64.into() {
                    assert!(matches!(i, 1138 | 1166));
                    drained += 1;
                }
            }
        }
    }
    let last = tip.accounts.lookup(beneficiary).unwrap().unwrap();
    assert_eq!(last.balance(), &balance);
    assert_eq!(last.nonce(), &nonce.into());
    assert_eq!(
        tip.accounts.lookup(grants).unwrap().unwrap().nonce(),
        &grant_nonce.into()
    );
    if blocks.len() == rows.len() {
        assert_eq!((grant_nonce, nonce, payments.len()), (7481, 30713, 447));
        assert_eq!((onward.len(), funded, drained), (11, 8, 2));
        assert_eq!(reward_keys, 52);
        assert_eq!(earned, number(&sample["rewards"]));
        assert_eq!(balance, number(&sample["closing"]));
    }

    // The previous window answered its query in 17875-0. Retain all four
    // expiry keys, including the two superseded deadlines, and ensure the
    // already returned deposit does not pay out again on reopen.
    let id = hash(&sample["query"]).0;
    let operator = hash(&sample["operator"]).0;
    assert_eq!(entries(opening.oracles.tree()), entries(tip.oracles.tree()));
    assert_eq!(
        entries(opening.oracles.cache()),
        entries(tip.oracles.cache())
    );
    assert_eq!(entries(tip.oracles.cache()).len(), 4);
    let query = tip.oracles.query(operator, id).unwrap().unwrap();
    assert_eq!(query.response.as_deref(), Some(b"true".as_slice()));
    assert_eq!(query.expires_by, 18_875u64.into());
    assert_eq!(query.fee, 20_000u64.into());
    assert_eq!(
        tip.oracles.oracle(operator).unwrap().unwrap().expires_by,
        20_108u64.into()
    );
    let account = tip
        .accounts
        .lookup(AccountPublicKey(operator))
        .unwrap()
        .unwrap();
    assert_eq!(account.serialize().unwrap(), bytes(&sample["account"]));
    assert_eq!(account.nonce(), &16_411u64.into());
}
