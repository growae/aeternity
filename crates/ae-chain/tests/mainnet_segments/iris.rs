use super::reward_cases::{amount, check, check_root, hash, key_history, owner, seed};
use super::*;
use ae_chain::rewards;
use ae_state::Trees;
use ae_trie::MemoryStore;
use ae_types::AccountPublicKey;
use std::collections::BTreeMap;

// Generation N closes at key N+1. The next two generations determine
// which fraud reports apply to this pair of beneficiaries.
fn earning_history(data: &Value, keys: &[KeyHeader], net: &NetworkProfile) -> rewards::History {
    let mut history = key_history(441_262, keys, net);
    let mut gas_used: BTreeMap<String, u64> =
        serde_json::from_value(data["gas_used"].clone()).unwrap();
    assert_eq!(gas_used.len(), 3);
    let mut count = 0;
    for (i, rows) in data["earning"].as_array().unwrap().iter().enumerate() {
        let leader = &keys[i];
        let mut previous = Header::Key(leader.clone());
        let mut fees = 0u64;
        for row in rows.as_array().unwrap() {
            let current = if i < 3 {
                let body = micro(row);
                let policy = rules(body.header.time);
                admission::validate_pow_micro(&body, net, Some(&previous), &policy).unwrap();
                for signed in &body.transactions {
                    let tx = signed.transaction();
                    fees += tx.view().declared_deep_fee().to_u64().unwrap();
                    if let ae_tx::TransactionLeaf::Contract(call) = tx.leaf() {
                        let gas = gas_used.remove(&hex::encode(signed.hash().0)).unwrap();
                        assert!(gas <= call.gas().to_u64().unwrap());
                        fees += gas * call.gas_price().to_u64().unwrap();
                    }
                    count += 1;
                }
                Header::Micro(body.header)
            } else {
                // The final two generations are only needed for their reports.
                header(row)
            };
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
            previous = current;
        }
        let next = &keys[i + 1];
        assert_eq!(next.common.previous_hash, previous.hash().unwrap().0);
        let row = history.get_mut(&hash(next)).unwrap();
        row.reported_fraud = Some(false);
        if i < 3 {
            row.fees = Some(fees.into());
        }
    }
    assert_eq!(count, 268);
    assert!(gas_used.is_empty());
    history
}

// The roots below cover all 15 spend participants and the two additional
// reward recipients. Other mainnet accounts are outside this projection.
#[test]
fn delayed_rewards_across_iris_include_all_recipients_and_preserve_spends() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/mainnet_iris_rewards.json")).unwrap();
    let spends: Value =
        serde_json::from_slice(include_bytes!("../fixtures/mainnet_activation_spends.json"))
            .unwrap();
    let window = &spends[0];
    let net = NetworkProfile::mainnet();
    let keys: Vec<_> = window["earning_keys"]
        .as_array()
        .unwrap()
        .iter()
        .chain(data["keys"].as_array().unwrap())
        .map(key)
        .collect();
    assert_eq!(keys.len(), 184);
    let history = earning_history(&data, &keys, &net);
    let policy = rewards::Policy::for_network(&net, None);
    let schedule = rewards::Schedule {
        history: &history,
        delay: ae_protocol::coinbase::REWARD_DELAY,
        policy: &policy,
        max_history: 181,
        genesis_hash: ae_protocol::MAINNET_GENESIS_HASH,
    };
    let mut state = Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    seed(&mut state, &window["accounts"]);
    seed(&mut state, &data["extra"]);
    let mut total = 0;
    for i in 0..4 {
        let k = &keys[180 + i];
        assert_eq!(k.common.height, 441_442 + i as u64);
        let views = &data["states"][i];
        assert_eq!(views["height"], k.common.height);
        if i > 0 {
            let paid = &window["credits"][i - 1];
            let record = &history[&hash(&keys[i])];
            assert_eq!(
                record.fees.as_ref().unwrap().to_u64(),
                Ok(paid["fees"].as_u64().unwrap())
            );
            let award = rewards::grant(&mut state, k, false, &schedule)
                .unwrap()
                .unwrap();
            assert_eq!(award.first, hash(&keys[i - 1]));
            assert_eq!(award.second, hash(&keys[i]));
            assert_eq!(award.distribution.locked, BigInt::ZERO);
            let first = AccountPublicKey(keys[i - 1].beneficiary);
            let second = AccountPublicKey(keys[i].beneficiary);
            assert_eq!(second, owner(paid));
            assert_eq!(first == second, i >= 2);
            assert_eq!(
                award.beneficiaries,
                vec![
                    (first, amount(paid["first"].as_str().unwrap())),
                    (second, amount(paid["second"].as_str().unwrap())),
                    (
                        owner(&data["protocol"]),
                        amount(paid["protocol_share"].as_str().unwrap())
                    ),
                ]
            );
        }
        check_root(&state, &views["leader"]);
        let mut blocks = window["generations"][i].clone();
        let roots = views["roots"].as_array().unwrap();
        assert_eq!(blocks.as_array().unwrap().len(), roots.len());
        for (block, root) in blocks.as_array_mut().unwrap().iter_mut().zip(roots) {
            block["root"] = root.clone();
        }
        let (previous, fees, count) = super::ceres::generation(k, &blocks, Some(&mut state), &net);
        assert_eq!(fees, BigInt::from(window["fees"][i].as_u64().unwrap()));
        assert_eq!(count, window["transactions"][i].as_u64().unwrap() as usize);
        total += count;
        let next = if i == 3 {
            key(&window["closing"])
        } else {
            keys[181 + i].clone()
        };
        assert_eq!(next.common.previous_hash, previous.hash().unwrap().0);
    }
    assert_eq!(total, 75);
    check(&state, &window["accounts"]);
    check(&state, &data["extra"]);
}
