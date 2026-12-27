use super::*;

// The 79 microblocks after Roma key 19,802 contain 104 consecutive
// payments from one account and one from a second sender. Offer the whole
// generation to the original selection algorithm on the same frozen state.
#[test]
fn roma_generation_resumes_packed_nonces_and_preserves_the_other_sender() {
    let data: J = serde_json::from_str(include_str!("../fixtures/roma_payouts.json")).unwrap();
    let txs: Vec<_> = data["txs"].as_array().unwrap().iter().map(tx).collect();
    let block = Hash256(
        hex::decode(data["block"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    );
    let (payer, accounts) = lookup_for(&data, &txs);
    assert_eq!(accounts[&payer].nonce, 35_387_u64.into());
    let ids: BTreeMap<_, _> = txs.iter().enumerate().map(|(i, t)| (t.hash(), i)).collect();
    assert_eq!(ids.len(), 105);
    let lookup = |key| Ok(accounts.get(&key).cloned());
    let load = |missing: Option<usize>| {
        let mut pool = Pool::new(config(), Limits::default(), 19_802);
        let entries: Vec<_> = txs
            .iter()
            .enumerate()
            .rev()
            .filter(|(i, _)| Some(*i) != missing)
            .map(|(_, t)| t.clone())
            .collect();
        pool.reconcile(
            Reconcile {
                key_top: false,
                requeue: &entries,
                confirmed: &[],
            },
            lookup,
            Default::default(),
        )
        .unwrap();
        assert_eq!(pool.sizes(), (entries.len(), 0));
        pool
    };
    let select = |pool: &mut Pool, packed: &mut BTreeSet<Hash256>, max_gas| {
        let candidate = pool
            .candidate(
                CandidateRequest {
                    block,
                    height: 19_802,
                    protocol: Protocol::Roma,
                    max_gas,
                    ignore: packed,
                    options: SelectOptions::default(),
                },
                lookup,
                || 0,
            )
            .unwrap();
        assert!(!candidate.expired);
        let selected: Vec<_> = candidate
            .transactions
            .iter()
            .map(|t| {
                assert!(packed.insert(t.hash()));
                ids[&t.hash()]
            })
            .collect();
        assert_eq!(pool.sizes(), (pool.len() - packed.len(), packed.len()));
        json!([candidate.gas_left, selected])
    };
    let mut pool = load(None);
    let mut packed = BTreeSet::new();
    let mut start = 0;
    let gas = data["gas"].as_array().unwrap();
    assert_eq!(gas.len(), 79);
    for (i, budget) in gas.iter().enumerate() {
        let end = data["ends"][i].as_u64().unwrap();
        let mut expected: Vec<_> = (start..end).collect();
        // The independent sender was included first on chain. With both
        // transactions ready, OTP returns the two in account order.
        if i == 35 {
            assert_eq!(expected, [60, 61]);
            expected.reverse();
        }
        assert_eq!(
            select(&mut pool, &mut packed, budget.as_u64().unwrap()),
            json!([0, expected]),
            "micro {i}"
        );
        start = end;
    }
    assert_eq!(packed.len(), 105);
    pool.revisit();
    packed.clear();
    assert_eq!(select(&mut pool, &mut packed, 6_000_000), data["limits"][4]);

    // One unit short of the first batch still leaves room for the
    // smaller independent transfer. A gap blocks only the affected run.
    let first = gas[0].as_u64().unwrap();
    for (name, missing, budgets) in [
        ("limits", None, &[15_000, first - 1, first, 6_000_000][..]),
        ("hole", Some(24), &[6_000_000, 6_000_000][..]),
    ] {
        let mut pool = load(missing);
        packed.clear();
        for (i, &budget) in budgets.iter().enumerate() {
            assert_eq!(
                select(&mut pool, &mut packed, budget),
                data[name][i],
                "{name} pass {i}"
            );
        }
        pool.revisit();
        packed.clear();
        assert_eq!(
            select(&mut pool, &mut packed, 6_000_000),
            data[name][budgets.len()]
        );
    }
}
