use super::reward_cases::{amount, check, check_root, hash, key_history, seed};
use super::*;
use ae_chain::{
    execution::{Parent, PreviousGeneration},
    key as transition, rewards,
};
use ae_codec::rlp::{self, Rlp};
use ae_execution::transactions;
use ae_protocol::Protocol;
use ae_state::Trees;
use ae_trie::MemoryStore;
use ae_tx::TransactionKind;
use ae_types::AccountPublicKey;

#[path = "roma/payment.rs"]
mod payment;

const FIRST: u64 = 18_560;
const GRANTS: usize = 32;

// One list of encoded blocks. Every key is present. Microblock bodies cover
// the fee and fraud-report generations and the later settlement generations.
fn decode_blocks(input: &[u8]) -> (Vec<KeyHeader>, Vec<Vec<MicroBlock>>) {
    let Rlp::List(images) = rlp::decode(input).unwrap() else {
        panic!("expected block list");
    };
    let mut keys = Vec::new();
    let mut generations: Vec<Vec<MicroBlock>> = Vec::new();
    for image in images {
        let Rlp::Bytes(raw) = image else {
            panic!("expected serialized block");
        };
        let block = Block::decode(raw, DecodeConfig::default()).unwrap();
        assert_eq!(block.encode().unwrap(), raw);
        match block {
            Block::Key(k) => {
                keys.push(k);
                generations.push(Vec::new());
            }
            Block::Micro(b) => {
                assert_eq!(b.header.common.height, keys.last().unwrap().common.height);
                generations.last_mut().unwrap().push(b);
            }
        }
    }
    (keys, generations)
}

fn blocks() -> (Vec<KeyHeader>, Vec<Vec<MicroBlock>>) {
    let (keys, generations) = decode_blocks(include_bytes!("../fixtures/mainnet_roma_rewards.rlp"));
    assert_eq!(keys.len(), 213);
    assert!(keys.iter().all(|k| k.common.version == 1));
    assert!(generations[34..180].iter().all(Vec::is_empty));
    assert!(generations.last().unwrap().is_empty());
    assert_eq!(
        hex::encode(hash(keys.last().unwrap()).0),
        "62d347d5df43d57e653499bc653f39db87cf0a1fa3250df0f91e5e86aa0b6258"
    );
    (keys, generations)
}

fn validate(
    leader: &KeyHeader,
    closing: &KeyHeader,
    blocks: &[MicroBlock],
    net: &NetworkProfile,
) -> Header {
    let mut previous = Header::Key(leader.clone());
    for block in blocks {
        let current = Header::Micro(block.header.clone());
        let time = block.header.time;
        let ctx = Context {
            previous: &previous,
            previous_key: leader,
            recent_keys: &[],
        };
        headers::validate_header(&current, net, time, &ctx, &Checkpoints::new()).unwrap();
        admission::validate_pow_micro(block, net, Some(&previous), &rules(time)).unwrap();
        assert!(block.header.proof_of_fraud.is_none());
        previous = current;
    }
    assert_eq!(closing.common.previous_hash, previous.hash().unwrap().0);
    previous
}

fn projected(accounts: &Value) -> Trees {
    let mut state = Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    seed(&mut state, accounts);
    state
}

// Execute the unusually expensive spend on the two accounts captured at
// its exact position in the mixed block. The other transactions are names.
fn expensive_spend(block: &MicroBlock, accounts: &Value, net: &NetworkProfile) {
    assert_eq!(block.header.common.height, FIRST);
    assert_eq!(block.transactions.len(), 298);
    let signed = &block.transactions[205];
    assert_eq!(signed.transaction().view().kind(), TransactionKind::Spend);
    assert_eq!(
        hex::encode(signed.hash().0),
        "ec3b328b500990d0abe5cb8e769edb133b0cbb545513f7f1fcd62f16458e1b77"
    );
    assert_eq!(accounts.as_array().unwrap().len(), 2);
    let mut state = projected(accounts);
    let result = transactions::batch::apply_micro(
        std::slice::from_ref(signed),
        &mut state,
        &ae_execution::Context::transaction(FIRST, Protocol::Roma),
        &transactions::Config::primitives(net),
        rules(block.header.time).configured_gas_limit,
        BigInt::ZERO,
    )
    .unwrap();
    assert_eq!(result.fees, BigInt::from(10_000_000_000_000_000u64));
    check(&state, accounts);
}

fn fee_history(
    keys: &[KeyHeader],
    generations: &[Vec<MicroBlock>],
    net: &NetworkProfile,
) -> rewards::History {
    let mut history = key_history(FIRST, keys, net);
    let mut counts = [0usize; 3];
    // The final two generations complete the reporting window. For these
    // three transaction kinds the signed fee is the entire fee contribution.
    for (i, blocks) in generations[..GRANTS + 2].iter().enumerate() {
        validate(&keys[i], &keys[i + 1], blocks, net);
        let mut fees = 0u64;
        for signed in blocks.iter().flat_map(|b| &b.transactions) {
            let tx = signed.transaction().view();
            signed
                .verify_signers(&[tx.origin().unwrap()], net, Protocol::Roma, false)
                .unwrap();
            counts[match tx.kind() {
                TransactionKind::Spend => 0,
                TransactionKind::NamePreclaim => 1,
                TransactionKind::NameClaim => 2,
                other => panic!("unexpected source transaction {other:?}"),
            }] += 1;
            fees = fees.checked_add(tx.fee().to_u64().unwrap()).unwrap();
        }
        let record = history.get_mut(&hash(&keys[i + 1])).unwrap();
        record.fees = Some(fees.into());
        record.reported_fraud = Some(false);
    }
    assert_eq!(counts, [4, 1298, 2478]);
    assert_eq!(
        generations[..GRANTS + 2]
            .iter()
            .map(Vec::len)
            .sum::<usize>(),
        527
    );
    history
}

#[test]
fn roma_carries_the_large_spend_fee_through_the_first_456_ae_payout() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/mainnet_roma_rewards.json")).unwrap();
    let net = NetworkProfile::mainnet();
    let (keys, generations) = blocks();
    expensive_spend(&generations[0][0], &data["special"], &net);
    let history = fee_history(&keys, &generations, &net);
    let config = transactions::Config::primitives(&net);
    let mut state = projected(&data["opening"]);
    check_root(&state, &data["start"]);
    assert_eq!(data["opening"].as_array().unwrap().len(), 8);
    assert_eq!(data["closing"].as_array().unwrap().len(), 9);
    let grants = data["grants"].as_array().unwrap();
    assert_eq!(grants.len(), GRANTS);
    let mut micro_roots = data["micro_roots"].as_array().unwrap().iter();
    let mut spent = 0;
    for (i, expected) in grants.iter().enumerate() {
        let cut = i + 181;
        let leader = &keys[cut - 1];
        let key = &keys[cut];
        let input = &generations[cut - 1];
        let previous = validate(leader, key, input, &net);
        let mut fees = BigInt::ZERO;
        for block in input {
            spent += block.transactions.len();
            fees = transactions::batch::apply_micro(
                &block.transactions,
                &mut state,
                &ae_execution::Context::transaction(leader.common.height, Protocol::Roma),
                &config,
                rules(block.header.time).configured_gas_limit,
                fees,
            )
            .unwrap()
            .fees;
            check_root(&state, micro_roots.next().unwrap());
        }
        let parent = Parent {
            headers: Context {
                previous: &previous,
                previous_key: leader,
                recent_keys: &keys[cut - 18..cut],
            },
            previous_generation: PreviousGeneration::Found(&keys[cut - 2]),
            fees,
            reported_fraud: false,
        };
        headers::validate_header(
            &Header::Key(key.clone()),
            &net,
            key.time,
            &parent.headers,
            &Checkpoints::new(),
        )
        .unwrap();
        let limits = transition::Rules::new(rules(key.time), ae_protocol::MAINNET_GENESIS_HASH);
        let prepared =
            transition::prepare(&state, key, &parent, &history, &config, &limits).unwrap();
        // The settling parent carries its own fees forward. The award
        // instead comes from the generation closed 180 keys earlier.
        assert_eq!(prepared.fees(), &expected["carry"].as_u64().unwrap().into());
        let award = prepared.reward().unwrap();
        assert_eq!(
            (award.first, award.second),
            (hash(&keys[i]), hash(&keys[i + 1]))
        );
        assert_eq!(
            history[&award.second].fees,
            Some(expected["fees"].as_u64().unwrap().into())
        );
        let first = amount(expected["first"].as_str().unwrap());
        let second = amount(expected["second"].as_str().unwrap());
        // Preserve both ordered credits even where the beneficiaries coincide.
        assert_eq!(
            award.beneficiaries,
            vec![
                (AccountPublicKey(keys[i].beneficiary), first.clone()),
                (AccountPublicKey(keys[i + 1].beneficiary), second.clone()),
            ]
        );
        assert_eq!(
            award.distribution,
            rewards::Distribution {
                first,
                second,
                locked: BigInt::ZERO
            }
        );
        state = prepared.into_trees();
        check_root(&state, &expected["root"]);
    }
    assert_eq!(spent, 4);
    assert!(micro_roots.next().is_none());
    check(&state, &data["closing"]);
}

// The 19,302 reward matures at 19,482. Both payouts below have a common
// beneficiary for the two fee shares and an empty settling generation.
#[test]
fn roma_first_455_ae_payouts_reproduce_both_mainnet_state_hashes() {
    let net = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&net);
    let (keys, generations) = decode_blocks(include_bytes!("../fixtures/mainnet_roma_455.rlp"));
    assert_eq!(keys.len(), 183);
    assert_eq!(
        hex::encode(hash(keys.last().unwrap()).0),
        "685ca853d841cf22e01445ecbb3c36755f3360cc6dd96582f6a38f180de1dce5"
    );
    let mut history = key_history(19_301, &keys, &net);
    assert_eq!(
        ae_protocol::coinbase::mining_reward(&19_301u64.into()),
        amount("456000000000000000000")
    );
    assert_eq!(
        ae_protocol::coinbase::mining_reward(&19_302u64.into()),
        amount("455000000000000000000")
    );

    // Verify all four source generations, including the two closing the
    // fraud reporting window. The intervening generations supply keys only.
    for (i, (micros, spends, expected)) in [
        (40, 63, 1_260_000u64),
        (40, 59, 1_180_000),
        (0, 0, 0),
        (0, 0, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let blocks = &generations[i];
        assert_eq!(blocks.len(), micros);
        validate(&keys[i], &keys[i + 1], blocks, &net);
        let mut fees = 0u64;
        let mut count = 0;
        for signed in blocks.iter().flat_map(|b| &b.transactions) {
            let tx = signed.transaction().view();
            assert_eq!(tx.kind(), TransactionKind::Spend);
            signed
                .verify_signers(&[tx.origin().unwrap()], &net, Protocol::Roma, false)
                .unwrap();
            fees = fees.checked_add(tx.fee().to_u64().unwrap()).unwrap();
            count += 1;
        }
        assert_eq!((count, fees), (spends, expected));
        let record = history.get_mut(&hash(&keys[i + 1])).unwrap();
        record.fees = Some(fees.into());
        record.reported_fraud = Some(false);
    }

    let proof: Value =
        serde_json::from_slice(include_bytes!("../fixtures/mainnet_roma_455.json")).unwrap();
    let mut state = super::reuse::prestate(&proof, &Header::Key(keys[180].clone()));
    for (i, (first, second)) in [
        (504_000u64, "455000000000000756000"),
        (472_000, "455000000000000708000"),
    ]
    .into_iter()
    .enumerate()
    {
        let cut = 181 + i;
        let key = &keys[cut];
        let leader = &keys[cut - 1];
        let previous = validate(leader, key, &generations[cut - 1], &net);
        assert!(generations[cut - 1].is_empty());
        let parent = Parent {
            headers: Context {
                previous: &previous,
                previous_key: leader,
                recent_keys: &keys[cut - 18..cut],
            },
            previous_generation: PreviousGeneration::Found(&keys[cut - 2]),
            fees: BigInt::ZERO,
            reported_fraud: false,
        };
        let rules = transition::Rules::new(rules(key.time), ae_protocol::MAINNET_GENESIS_HASH);
        // An empty settling generation must not erase the older generation's
        // fees. A failed transition must leave the parent available for retry.
        let fee = history
            .get_mut(&hash(&keys[i + 1]))
            .unwrap()
            .fees
            .replace(0u64.into());
        let prior = state.roots();
        assert!(matches!(
            transition::pow_key(key,&mut state,&parent,&history,&config,&rules),
            Err(transition::Error::StateHash {actual,expected}) if expected.0 == key.common.state_hash && actual != expected
        ));
        assert_eq!(state.roots(), prior);
        history.get_mut(&hash(&keys[i + 1])).unwrap().fees = fee;
        let applied =
            transition::pow_key(key, &mut state, &parent, &history, &config, &rules).unwrap();
        let award = applied.reward().unwrap();
        assert_eq!(
            (award.first, award.second),
            (hash(&keys[i]), hash(&keys[i + 1]))
        );
        assert_eq!(keys[i].beneficiary, keys[i + 1].beneficiary);
        let beneficiary = AccountPublicKey(keys[i].beneficiary);
        assert_eq!(
            award.beneficiaries,
            vec![(beneficiary, first.into()), (beneficiary, amount(second))]
        );
        assert_eq!(applied.closed_generation_fees(), &0u64.into());
        assert_eq!(applied.hash(), hash(key));
        assert_eq!(state.roots().hash().0, key.common.state_hash);
    }
}

// Use real key headers and the beneficiary's historical balances. Only the
// fee, reporting and payment windows are empty. No other account is seeded.
#[test]
fn roma_first_454_ae_payouts_match_the_mainnet_beneficiary_balance() {
    use ae_state::accounts::Account;

    let net = NetworkProfile::mainnet();
    let (keys, _) = decode_blocks(include_bytes!("../fixtures/mainnet_roma_454.rlp"));
    assert_eq!(keys.len(), 184);
    assert_eq!(
        hex::encode(hash(keys.last().unwrap()).0),
        "1054bc3967999c9c19e3ed9958c4a04196326046e2010d832254d7b6a6e1185d"
    );
    let mut history = key_history(20_001, &keys, &net);
    // Direct previous-hash links prove that no microblocks contributed fees
    // or reports in the windows used by these three awards.
    for i in (0..5).chain(180..183) {
        validate(&keys[i], &keys[i + 1], &[], &net);
        if i < 5 {
            let record = history.get_mut(&hash(&keys[i + 1])).unwrap();
            record.fees = Some(0u64.into());
            record.reported_fraud = Some(false);
        }
    }
    let schedule = rewards::Schedule {
        history: &history,
        delay: ae_protocol::coinbase::REWARD_DELAY,
        policy: &rewards::Policy::for_network(&net, None),
        max_history: 181,
        genesis_hash: ae_protocol::MAINNET_GENESIS_HASH,
    };

    let owner = AccountPublicKey(keys[1].beneficiary);
    let mut account = Account::new(owner, amount("65717293115039489005929"));
    account.set_nonce(6_819u64.into());
    let mut state = Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    state.accounts.enter(&account).unwrap();
    for (i, (subsidy, balance)) in [
        ("455000000000000000000", "66172293115039489005929"),
        ("454000000000000000000", "66626293115039489005929"),
        ("454000000000000000000", "67080293115039489005929"),
    ]
    .into_iter()
    .enumerate()
    {
        let key = &keys[181 + i];
        assert_eq!(key.common.height, 20_182 + i as u64);
        let award = rewards::grant(&mut state, key, false, &schedule)
            .unwrap()
            .unwrap();
        assert_eq!(award.first, hash(&keys[i]));
        assert_eq!(award.second, hash(&keys[i + 1]));
        assert_eq!(award.distribution.first, 0u64.into());
        assert_eq!(award.distribution.second, amount(subsidy));
        assert_eq!(award.distribution.locked, BigInt::ZERO);
        assert_eq!(AccountPublicKey(keys[i + 1].beneficiary), owner);
        let paid = state.accounts.lookup(owner).unwrap().unwrap();
        assert_eq!(paid.balance(), &amount(balance));
        assert_eq!(paid.nonce(), account.nonce());
    }
}

// The six consensus roots at the last microblock of 20,108 are identical
// for a live database and an exported tree. Only the live oracle index
// schedules the final oracle for removal at the following key.
#[test]
fn roma_key_20109_requires_the_historical_oracle_expiry_index() {
    use super::reuse::{prestate, root};
    use ae_state::transport::{ExpiryKeys, Limits};

    let net = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&net);
    let proof: Value =
        serde_json::from_slice(include_bytes!("../fixtures/oracle_20109.json")).unwrap();
    let previous = header(&proof["previous"]);
    let (mut keys, _) = decode_blocks(include_bytes!("../fixtures/roma_context_19928.rlp"));
    let (later, _) = decode_blocks(include_bytes!("../fixtures/mainnet_roma_454.rlp"));
    keys.extend(later.into_iter().take(109));
    assert_eq!(keys.len(), 182);
    let mut history = key_history(19_928, &keys, &net);
    for i in 0..3 {
        validate(&keys[i], &keys[i + 1], &[], &net);
        let record = history.get_mut(&hash(&keys[i + 1])).unwrap();
        record.fees = Some(0u64.into());
        record.reported_fraud = Some(false);
    }
    let key = &keys[181];
    assert_eq!(
        hex::encode(hash(key).0),
        "49a9ce26e29a96b1ee7a24e18b6ff608c3aa31ec8df452bb233b5b8898d3205c"
    );
    let parent = Parent {
        headers: Context {
            previous: &previous,
            previous_key: &keys[180],
            recent_keys: &keys[163..181],
        },
        previous_generation: PreviousGeneration::Found(&keys[179]),
        fees: 3_040_000u64.into(),
        reported_fraud: false,
    };
    let rules = transition::Rules::new(rules(key.time), ae_protocol::MAINNET_GENESIS_HASH);
    let mut state = prestate(&proof, &previous);
    let oracle = bytes(&proof["oracle"]).try_into().unwrap();
    assert_eq!(
        state.oracles.oracle(oracle).unwrap().unwrap().expires_by,
        20_108u64.into()
    );

    // Round-trip only the oracle subtree. All other trees, including the
    // name expiry index, stay fixed for the failed transition.
    let mut isolated =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    isolated.oracles = state.oracles.clone();
    let encoded = isolated.serialize_to_binary(Limits::default()).unwrap();
    let imported = Trees::deserialize_from_binary(
        &encoded,
        MemoryStore::default(),
        MemoryStore::default(),
        Default::default(),
    )
    .unwrap();
    let mut attempt = state.clone();
    attempt.oracles = imported.oracles;
    assert_eq!(attempt.roots(), state.roots());
    let rebuilt = attempt.oracles.cache_root_hash();
    assert_eq!(rebuilt, root(&proof["imported"]));
    assert_ne!(rebuilt, state.oracles.cache_root_hash());
    let error =
        transition::pow_key(key, &mut attempt, &parent, &history, &config, &rules).unwrap_err();
    let transition::Error::StateHash { actual, expected } = error else {
        panic!("expected the original exported-state mismatch");
    };
    assert_eq!(Some(actual), root(&proof["mismatch"]));
    assert_eq!(expected.0, key.common.state_hash);
    assert_eq!(attempt.roots(), state.roots());
    assert_eq!(attempt.oracles.cache_root_hash(), rebuilt);
    assert_eq!(
        attempt.names.cache_root_hash(),
        state.names.cache_root_hash()
    );

    // Repeat with the same six-tree bytes and the original oracle deadlines.
    let keys: Vec<Vec<u8>> = isolated
        .oracles
        .cache()
        .iter()
        .map(|entry| {
            let (key, marker) = entry.unwrap();
            assert_eq!(marker, ae_trie::Value::Bytes(vec![0]));
            let (pairs, tail) = key.as_slice().as_chunks::<2>();
            assert!(tail.is_empty());
            pairs.iter().map(|[hi, lo]| (hi << 4) | lo).collect()
        })
        .collect();
    let restored = Trees::deserialize_with_expiry_indexes(
        &encoded,
        &isolated.roots(),
        ExpiryKeys {
            root: None,
            keys: &[],
        },
        ExpiryKeys {
            root: root(&proof["roots"][7]),
            keys: &keys,
        },
        Limits::default(),
    )
    .unwrap();
    attempt.oracles = restored.oracles;
    let replay =
        transition::pow_key(key, &mut attempt, &parent, &history, &config, &rules).unwrap();
    let applied = transition::pow_key(key, &mut state, &parent, &history, &config, &rules).unwrap();
    assert_eq!(applied.hash(), hash(key));
    assert_eq!(applied.closed_generation_fees(), &3_040_000u64.into());
    assert_eq!(replay.hash(), applied.hash());
    assert_eq!(attempt.roots(), state.roots());
    assert_eq!(
        attempt.oracles.cache_root_hash(),
        state.oracles.cache_root_hash()
    );
    assert_eq!(
        attempt.names.cache_root_hash(),
        state.names.cache_root_hash()
    );
    assert_eq!(state.roots().hash(), expected);
    assert_eq!(state.oracles.root_hash(), None);
    assert_eq!(state.oracles.cache_root_hash(), None);
    assert!(state.oracles.oracle(oracle).unwrap().is_none());
}
