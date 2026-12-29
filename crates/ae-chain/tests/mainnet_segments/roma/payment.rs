use super::super::reuse::{prestate, root};
use super::*;
use ae_chain::execution;

fn parent<'a>(previous: &'a Header, keys: &'a [KeyHeader], fees: BigInt) -> Parent<'a> {
    let end = keys.len();
    Parent {
        headers: Context {
            previous,
            previous_key: &keys[end - 1],
            recent_keys: &keys[end - 18..],
        },
        previous_generation: PreviousGeneration::Found(&keys[end - 2]),
        fees,
        reported_fraud: false,
    }
}

// The reward for key 23,406 matures at 23,586. Both fee shares go to
// the same account here, while the preceding award paid two accounts.
#[test]
fn roma_delayed_subsidy_change_spans_four_name_microblocks() {
    let net = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&net);
    let (keys, generations) = decode_blocks(include_bytes!("../../fixtures/mainnet_roma_449.rlp"));
    assert_eq!(keys.len(), 183);
    assert_eq!(
        hex::encode(hash(keys.last().unwrap()).0),
        "fb6f26b133b58bc70cc1c361cbfe24485ee1afdb3cbfb98b98175754cb2fff2e"
    );
    let mut history = key_history(23_404, &keys, &net);

    // Recover the two fee totals from signed bodies. The next two
    // generations also have to close without a fraud report.
    for (i, count) in [16, 14, 0, 7].into_iter().enumerate() {
        let blocks = &generations[i];
        assert_eq!(blocks.len(), count);
        validate(&keys[i], &keys[i + 1], blocks, &net);
        let mut fees = 0u64;
        for block in blocks {
            let [signed] = block.transactions.as_slice() else {
                panic!("expected one transaction")
            };
            let tx = signed.transaction().view();
            signed
                .verify_signers(&[tx.origin().unwrap()], &net, Protocol::Roma, false)
                .unwrap();
            fees += tx.fee().to_u64().unwrap();
        }
        assert_eq!(fees, 20_000 * count as u64);
        let record = history.get_mut(&hash(&keys[i + 1])).unwrap();
        record.fees = Some(fees.into());
        record.reported_fraud = Some(false);
    }

    let proof: Value =
        serde_json::from_slice(include_bytes!("../../fixtures/mainnet_roma_449.json")).unwrap();
    let mut previous = Header::Key(keys[180].clone());
    let mut state = prestate(&proof, &previous);
    let mut step = 0;
    for (i, (first, second, total)) in [
        (
            128_000u64,
            "450000000000000192000",
            "229800754404418857447760",
        ),
        (112_000, "449000000000000168000", "230249754404418857727760"),
    ]
    .into_iter()
    .enumerate()
    {
        let cut = 181 + i;
        let key = &keys[cut];
        let blocks = &generations[cut - 1];
        let rules = transition::Rules::new(rules(key.time), ae_protocol::MAINNET_GENESIS_HASH);
        let mut fees = BigInt::ZERO;
        let kinds = [
            TransactionKind::NamePreclaim,
            TransactionKind::NamePreclaim,
            TransactionKind::NameClaim,
            TransactionKind::NameUpdate,
        ];
        assert_eq!(blocks.len(), i * kinds.len());
        for (block, kind) in blocks.iter().zip(kinds) {
            assert_eq!(block.transactions.len(), 1);
            assert_eq!(block.transactions[0].transaction().view().kind(), kind);
            let parent = parent(&previous, &keys[..cut], fees);
            let applied =
                execution::pow_micro(block, &mut state, &parent, &config, &rules.admission)
                    .unwrap();
            assert!(!applied.reported_fraud());
            fees = applied.fees().clone();
            previous = Header::Micro(block.header.clone());
            assert_eq!(state.roots().hash().0, previous.common().state_hash);
            assert_eq!(state.names.cache_root_hash(), root(&proof["expiry"][step]));
            step += 1;
        }
        let parent = parent(&previous, &keys[..cut], fees);
        // Fees closed now belong to a later award. Substituting them
        // for the earlier fees must fail without consuming the parent.
        if i == 1 {
            let mut wrong = history.clone();
            wrong.get_mut(&hash(&keys[i + 1])).unwrap().fees = Some(80_000u64.into());
            let before = state.roots();
            let expiry = state.names.cache_root_hash();
            assert!(matches!(
                transition::pow_key(key, &mut state, &parent, &wrong, &config, &rules),
                Err(transition::Error::StateHash { actual, expected })
                    if expected.0 == key.common.state_hash && actual != expected
            ));
            assert_eq!(state.roots(), before);
            assert_eq!(state.names.cache_root_hash(), expiry);
        }
        let applied =
            transition::pow_key(key, &mut state, &parent, &history, &config, &rules).unwrap();
        let award = applied.reward().unwrap();
        assert_eq!(
            (award.first, award.second),
            (hash(&keys[i]), hash(&keys[i + 1]))
        );
        let left = AccountPublicKey(keys[i].beneficiary);
        let right = AccountPublicKey(keys[i + 1].beneficiary);
        assert_eq!(left == right, i == 1);
        assert_eq!(
            award.beneficiaries,
            vec![(left, first.into()), (right, amount(second))]
        );
        let beneficiary = state.accounts.lookup(right).unwrap().unwrap();
        assert_eq!(beneficiary.balance(), &amount(total));
        assert_eq!(beneficiary.nonce(), &45_089u64.into());
        assert_eq!(
            applied.closed_generation_fees(),
            &((i as u64) * 80_000).into()
        );
        previous = Header::Key(key.clone());
        assert_eq!(state.roots().hash().0, key.common.state_hash);
        assert_eq!(state.names.cache_root_hash(), root(&proof["expiry"][step]));
        step += 1;
    }
    assert_eq!(step, 6);
}
