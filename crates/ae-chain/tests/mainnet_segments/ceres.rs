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
pub(super) fn generation(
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

// Fee inputs are generation fee closures, including call gas. Derive
// the delayed payout with the earning protocol, even after Ceres.
fn credit_generation(
    state: &mut Trees,
    window: &Value,
    i: usize,
    height: u64,
    net: &NetworkProfile,
) {
    use ae_protocol::coinbase;
    use ae_types::{AccountPublicKey, Unsigned};
    let paid = &window["credits"][i];
    let first = key(&window["earning_keys"][i]);
    let second = key(&window["earning_keys"][i + 1]);
    assert_eq!(first.hash().unwrap().0, second.common.previous_key_hash);
    assert_eq!(first.common.height + 1, second.common.height);
    assert_eq!(second.common.height + coinbase::REWARD_DELAY, height);
    for header in [&first, &second] {
        headers::validate_standalone(&Header::Key(header.clone()), net, header.time).unwrap();
    }
    let distribution = rewards::calculate(
        false,
        false,
        &Unsigned::from(paid["fees"].as_u64().unwrap()),
        &coinbase::mining_reward(&second.common.height.into()),
        &coinbase::fraud_reward(&first.common.height.into()),
        false,
    );
    assert_eq!(distribution.locked, BigInt::ZERO);
    let policy = rewards::Policy::for_network(net, None);
    let ((a, b), dev) = policy.split(
        &distribution.first,
        &distribution.second,
        first.common.version.try_into().unwrap(),
    );
    assert_eq!(a, amount(paid["first"].as_str().unwrap()));
    assert_eq!(b, amount(paid["second"].as_str().unwrap()));
    assert_eq!(dev.len(), 1);
    assert_eq!(dev[0].1, amount(paid["protocol_share"].as_str().unwrap()));
    let mut credited = Unsigned::from(0u64);
    for (who, share) in [
        (AccountPublicKey(first.beneficiary), a),
        (AccountPublicKey(second.beneficiary), b),
    ]
    .into_iter()
    .chain(dev)
    {
        // Only accounts participating in this four-generation projection are retained.
        if state.accounts.lookup(who).unwrap().is_some() {
            assert_eq!(who, owner(paid));
            rewards::credit(&mut state.accounts, who, &share).unwrap();
            credited = credited.add(&share);
        }
    }
    assert_eq!(credited, amount(paid["value"].as_str().unwrap()));
}

// Carry touched accounts through four complete generations at each fork.
// Compare independently calculated delayed credits and signed spends on
// this projection. Other mainnet subtrees are outside its roots.
#[test]
fn signed_spends_cross_iris_and_ceres_without_resetting_the_accounts() {
    let data: [Value; 2] =
        serde_json::from_slice(include_bytes!("../fixtures/mainnet_activation_spends.json"))
            .unwrap();
    let archived: Value =
        serde_json::from_slice(include_bytes!("../fixtures/mainnet_ceres_rewards.json")).unwrap();
    let net = NetworkProfile::mainnet();
    for (window, (first, accounts, sizes, tx_count)) in data.iter().zip([
        (441_442u64, 15, [7, 4, 12, 22], 75),
        (941_698, 14, [20, 18, 1, 6], 49),
    ]) {
        assert_eq!(window["first"], first);
        let images = &window["accounts"];
        assert_eq!(images.as_array().unwrap().len(), accounts);
        let mut state = projected(images);
        let segment = |height| rows().iter().find(|r| r["height"] == height).unwrap();
        let mut recent: Vec<_> = segment(first + 1)["recent"]
            .as_array()
            .unwrap()
            .iter()
            .map(key)
            .collect();
        assert_eq!(recent.len(), 18);
        let mut total = 0;
        for (i, size) in sizes.into_iter().enumerate() {
            let leader = recent.last().unwrap();
            let height = first + i as u64;
            assert_eq!(leader.common.height, height);
            if i != 0 {
                credit_generation(&mut state, window, i - 1, height, &net);
            }
            let batch = &window["generations"][i];
            assert_eq!(batch.as_array().unwrap().len(), size);
            // These two generations are also used in the Ceres reward test.
            // Reuse the signed bytes with roots for the larger account set.
            let mut existing;
            let blocks = if (941_699..=941_700).contains(&height) {
                existing = archived["generations"][(height - FIRST) as usize].clone();
                assert_eq!(existing.as_array().unwrap().len(), size);
                for j in 0..size {
                    existing[j]["root"] = batch[j].clone();
                }
                &existing
            } else {
                batch
            };
            let (previous, fees, count) = generation(leader, blocks, Some(&mut state), &net);
            assert_eq!(count, window["transactions"][i].as_u64().unwrap() as usize);
            assert_eq!(fees, BigInt::from(window["fees"][i].as_u64().unwrap()));
            total += count;
            let next = if i == 3 {
                key(&window["closing"])
            } else {
                key(&segment(height + 1)["key"])
            };
            let context = Context {
                previous: &previous,
                previous_key: leader,
                recent_keys: &recent[i..],
            };
            headers::validate_header(
                &Header::Key(next.clone()),
                &net,
                next.time,
                &context,
                &Checkpoints::new(),
            )
            .unwrap();
            recent.push(next);
        }
        assert_eq!(total, tx_count);
        check(&state, images);
    }
}
