use super::reward_cases::{amount, check, check_root, hash, key_history, owner, seed};
use super::*;
use ae_chain::{
    execution::{Parent, PreviousGeneration},
    key as transition, rewards,
};
use ae_execution::transactions;
use ae_state::Trees;
use ae_trie::MemoryStore;
use ae_tx::{SignedTransaction, Transaction};

const FIRST: u64 = 941_699;

fn projected(accounts: &Value) -> Trees {
    let mut state = Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    seed(&mut state, accounts);
    state
}

// Replay complete signed spends when the bodies are present. For the two
// later fraud-report windows only the signed micro headers are needed.
fn generation(
    leader: &KeyHeader,
    blocks: &Value,
    mut accounts: Option<&mut Trees>,
    net: &NetworkProfile,
) -> (Header, BigInt, usize) {
    let mut previous = Header::Key(leader.clone());
    let rows = blocks.as_array().unwrap();

    let height = leader.common.height;
    let ctx = ae_execution::Context::transaction(height, net.protocol_at(height).unwrap());
    let config = transactions::Config::primitives(net);
    let mut fees = BigInt::ZERO;
    let mut count = 0;
    for row in rows {
        let current = header(&row["header"]);
        let Header::Micro(m) = &current else {
            panic!("expected a microblock")
        };
        headers::validate_header(
            &current,
            net,
            m.time,
            &Context {
                previous: &previous,
                previous_key: leader,
                recent_keys: &[],
            },
            &Checkpoints::new(),
        )
        .unwrap();
        assert!(m.proof_of_fraud.is_none());
        if let Some(state) = accounts.as_deref_mut() {
            let body = MicroBlock {
                header: m.clone(),
                proof: None,
                transactions: row["transactions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|tx| SignedTransaction::<Transaction>::decode(&bytes(tx)).unwrap())
                    .collect(),
            };
            let policy = rules(m.time);
            admission::validate_pow_micro(&body, net, Some(&previous), &policy).unwrap();
            count += body.transactions.len();
            fees = transactions::batch::apply_micro(
                &body.transactions,
                state,
                &ctx,
                &config,
                policy.configured_gas_limit,
                fees,
            )
            .unwrap()
            .fees;
            check_root(state, &row["root"]);
        }
        previous = current;
    }

    (previous, fees, count)
}

// The fee windows overlap the fraud-report windows. Generation 941700
// both earns fees for the second award and reports on the first miner.
fn complete_history(data: &Value, keys: &[KeyHeader], net: &NetworkProfile) -> rewards::History {
    let mut history = key_history(FIRST, keys, net);
    for (i, n) in [18, 1, 6, 7].into_iter().enumerate() {
        let blocks = &data["generations"][i];
        assert_eq!(blocks.as_array().unwrap().len(), n);
        let mut accounts = data["spends"].get(i).map(projected);
        let (previous, fees, count) = generation(&keys[i], blocks, accounts.as_mut(), net);
        let closing = &keys[i + 1];
        assert_eq!(closing.common.previous_hash, previous.hash().unwrap().0);
        let record = history.get_mut(&hash(closing)).unwrap();
        if i > 0 {
            record.reported_fraud = Some(false);
        }
        if let Some(state) = &accounts {
            assert_eq!(count, [21, 1][i]);
            let rows = &data["spends"][i];
            assert_eq!(rows.as_array().unwrap().len(), [14, 1][i]);
            if i == 0 {
                // The Ceres self-spend reuses the sender from the end of Iris.
                let first = &data["spends"][1][0];
                let prior = state.accounts.lookup(owner(first)).unwrap().unwrap();
                assert_eq!(prior.nonce(), &13_043_894u64.into());
                assert_eq!(
                    prior.balance(),
                    &amount(first["before"]["balance"].as_str().unwrap())
                );
                assert_eq!(
                    prior.nonce(),
                    &first["before"]["nonce"].as_u64().unwrap().into()
                );
            }
            assert_eq!(
                fees,
                BigInt::from([393_460_000_000_000u64, 19_320_000_000_000][i])
            );
            check(state, &data["spends"][i]);
            record.fees = Some(u64::try_from(fees).unwrap().into());
        }
    }
    history
}

#[test]
fn ceres_settles_the_last_iris_and_first_ceres_generations_in_order() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/mainnet_ceres_rewards.json")).unwrap();
    let net = NetworkProfile::mainnet();
    let keys: Vec<_> = data["keys"].as_array().unwrap().iter().map(key).collect();
    assert_eq!(keys.len(), 183);
    assert_eq!(
        hex::encode(hash(keys.last().unwrap()).0),
        "84dd7cdd0108819c3e82ef0430bd9536bb469a7cac70f51b7d1f9a2a65cf951b"
    );
    assert_eq!(data["spends"].as_array().unwrap().len(), 2);
    let history = complete_history(&data, &keys, &net);
    let config = transactions::Config::primitives(&net);
    // Carry the same seven accounts across both full payout generations.
    // Projected roots omit all other mainnet accounts and subtrees.
    let accounts = &data["credits"];
    assert_eq!(accounts.as_array().unwrap().len(), 7);
    let mut state = projected(accounts);
    check_root(&state, &data["start"]);
    for i in 0..2 {
        let cut = i + 181;
        let k = &keys[cut];
        assert_eq!(k.common.height, 941_880 + i as u64);
        let input = &data["payouts"][i];
        let blocks = &input["blocks"];
        assert_eq!(blocks.as_array().unwrap().len(), 25);
        let (previous, fees, count) = generation(&keys[cut - 1], blocks, Some(&mut state), &net);
        assert_eq!(count, 25);
        let expected = [476_660_000_000_000u64, 482_800_000_000_000][i];
        assert_eq!(fees, BigInt::from(expected));
        let parent = Parent {
            headers: Context {
                previous: &previous,
                previous_key: &keys[cut - 1],
                recent_keys: &keys[cut - 18..cut],
            },
            previous_generation: PreviousGeneration::Found(&keys[cut - 2]),
            fees,
            reported_fraud: false,
        };
        headers::validate_header(
            &Header::Key(k.clone()),
            &net,
            k.time,
            &parent.headers,
            &Checkpoints::new(),
        )
        .unwrap();
        let limits = transition::Rules::new(rules(k.time), ae_protocol::MAINNET_GENESIS_HASH);
        let prepared = transition::prepare(&state, k, &parent, &history, &config, &limits).unwrap();
        assert_eq!(prepared.fees(), &expected.into());
        let award = prepared.reward().unwrap();
        assert_eq!(
            (award.first, award.second),
            (hash(&keys[i]), hash(&keys[i + 1]))
        );
        let (first, second) = [
            ("157384000000000", "56000236076000000000"),
            ("7728000000000", "56000011592000000000"),
        ][i];
        assert_eq!(
            award.distribution,
            rewards::Distribution {
                first: amount(first),
                second: amount(second),
                locked: BigInt::ZERO
            }
        );
        let shared = owner(&accounts[1]);
        if i == 0 {
            assert_eq!(
                award.beneficiaries,
                vec![
                    (owner(&accounts[0]), amount("140229144000000")),
                    (shared, amount("49896210343716000000")),
                    (owner(&accounts[2]), amount("6104042887140000000")),
                ]
            );
        } else {
            // Both fee shares reach the same account. Its balance alone would
            // hide a wrong split or a reversal of the beneficiary order.
            assert_eq!(
                award.beneficiaries,
                vec![
                    (shared, amount("7728000000000")),
                    (shared, amount("56000011592000000000")),
                ]
            );
        }
        state = prepared.into_trees();
        check_root(&state, &input["root"]);
    }
    check(&state, accounts);
}
