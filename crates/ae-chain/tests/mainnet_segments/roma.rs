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

const FIRST: u64 = 18_560;
const GRANTS: usize = 32;

// One list of encoded blocks. Every key is present. Microblock bodies cover
// the fee and fraud-report generations and the later settlement generations.
fn blocks() -> (Vec<KeyHeader>, Vec<Vec<MicroBlock>>) {
    let Rlp::List(images) =
        rlp::decode(include_bytes!("../fixtures/mainnet_roma_rewards.rlp")).unwrap()
    else {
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
