// Carry three real signed calls over the Iris and Ceres boundaries in every
// ordered partition. Only the key contexts are from those heights. The
// reconstructed state and the transaction placement are synthetic.
use ae_chain::{
    admission::PowRules,
    execution::{Parent, PreviousGeneration},
    key, rewards,
};
use ae_codec::headers::{Header, HeaderMode, KeyHeader};
use ae_consensus::headers;
use ae_execution::transactions::{self, batch};
use ae_state::Trees;
use ae_types::{Hash256, Unsigned};
use num_bigint::BigInt;
use serde_json::{Value as J, json};

#[path = "carried_calls/generalized.rs"]
mod generalized;
#[path = "../../ae-execution/tests/support/historical_event.rs"]
mod historical_event;
#[path = "../../ae-execution/tests/support/historical_receipt.rs"]
mod historical_receipt;
#[path = "../../ae-execution/tests/support/old_contracts.rs"]
mod old_contracts;
use old_contracts::*;

const ORDER: [&str; 3] = ["fate_vm5_add_poll", "aevm_vm4_counter", "fate_vm5_delegate"];

fn key_header(encoded: &J) -> KeyHeader {
    let Header::Key(k) = Header::decode(&bytes(encoded), HeaderMode::ProofOfWork).unwrap() else {
        panic!("key context required")
    };
    k
}

// Account and contract writes come from the original same-height batch.
// The native transition runs independently checked each write after pruning
// and supplied the intermediate roots for the carried states.
fn apply_changes(expected: &mut J, step: &J, root: &J) {
    for update in step["changes"].as_array().unwrap() {
        let name = update[0].as_str().unwrap();
        let entries = expected[name].as_array_mut().unwrap();
        let leaf = json!({"key":update[1],"value":update[2]});
        match entries.iter_mut().find(|x| x["key"] == update[1]) {
            Some(old) => {
                assert_ne!(name, "calls");
                *old = leaf;
            }
            None => {
                assert_eq!(name, "calls");
                entries.push(leaf);
            }
        }
    }
    expected["state_root"] = root.clone();
}

fn admission(current: &KeyHeader) -> PowRules {
    PowRules {
        edge_bits: Default::default(),
        now_ms: current.time,
        micro_cycle_ms: 3000,
        configured_gas_limit: 6_000_000.into(),
        body_limits: Default::default(),
    }
}

fn prepare(
    state: &Trees,
    context: &J,
    parent_fees: BigInt,
    count: usize,
    config: &transactions::Config<'_>,
    closed: u64,
) -> key::Prepared {
    let current = key_header(&context["key"]);
    let previous = Header::decode(&bytes(&context["previous"]), HeaderMode::ProofOfWork).unwrap();
    let recent: Vec<_> = context["recent"]
        .as_array()
        .unwrap()
        .iter()
        .map(key_header)
        .collect();
    let prior = recent.last().unwrap();
    assert_eq!(previous.common().height + 1, current.common.height);
    assert_eq!(previous.common().version, prior.common.version);
    assert_eq!(
        Header::Key(prior.clone()).hash().unwrap().0,
        current.common.previous_key_hash
    );
    let parent = Parent {
        headers: headers::Context {
            previous: &previous,
            previous_key: prior,
            recent_keys: &recent,
        },
        previous_generation: PreviousGeneration::Unavailable,
        fees: parent_fees,
        reported_fraud: false,
    };
    // Match aec_trees:perform_pre_transformations without paying a reward
    // from an unrelated public generation into these eight compact accounts.
    let mut rules = key::Rules::new(admission(&current), Hash256([0; 32]));
    rules.reward_delay = current.common.height;
    let before = state.roots();
    let history = rewards::History::new();
    if count > 0 {
        rules.max_calls = count - 1;
        assert!(matches!(
            key::prepare(state, &current, &parent, &history, config, &rules),
            Err(key::Error::GasFees(key::GasFeesError::ResourceLimit))
        ));
        assert_eq!(state.roots(), before);
    }
    rules.max_calls = count;
    let ready = key::prepare(state, &current, &parent, &history, config, &rules).unwrap();
    assert_eq!(state.roots(), before);
    assert_eq!(ready.fees().to_u64().unwrap(), closed);
    assert!(ready.reward().is_none());
    assert!(ready.trees().calls.root_hash().is_none());
    ready
}

fn replay(path: &J, profile: &J, segments: &J, mixed: &J, old: &J) -> (Trees, [Unsigned; 2]) {
    let mut closed_fees = [0.into(), 0.into()];
    let fork = path["fork"].as_u64().unwrap();
    let mut state = trees(&mixed["initial"]);
    let mut expected = mixed["initial"].clone();
    let mut fees = BigInt::ZERO;
    let mut start = 0;
    let mut gas = 0;
    let mut total_fees = 0;
    assert_eq!(path["rows"].as_array().unwrap().len(), 3);
    for (i, row) in path["rows"].as_array().unwrap().iter().enumerate() {
        let height = fork - 1 + i as u64;
        let segment = segments["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["height"] == height)
            .unwrap();
        let reference = mixed["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["height"] == height)
            .unwrap();
        let sources = ORDER.map(|origin| {
            old["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["height"] == height && r["origin"] == origin)
                .unwrap()
        });
        for source in sources {
            assert_eq!(source["context_key"], segment["key"]);
            assert_eq!(source["key_hash"], reference["key_hash"]);
            assert_eq!(source["protocol"], segment["protocol"]);
        }
        let roots = row["roots"].as_array().unwrap();
        let end = start + roots.len();
        assert_eq!(path["parts"][i], roots.len());
        let steps = &reference["steps"].as_array().unwrap()[start..end];
        let body: Vec<_> = sources[start..end]
            .iter()
            .map(|s| decode_signed(&s["steps"][0]))
            .collect();
        let budget: u64 = steps.iter().map(|s| s["gas"].as_u64().unwrap()).sum();
        gas += budget;
        let closed = row["closed"].as_u64().unwrap();
        if i > 0 {
            total_fees += closed;
        }
        fees = configured(sources[0], profile, |ctx, config| {
            let count = expected["calls"].as_array().unwrap().len();
            let ready = prepare(&state, segment, fees, count, config, closed);
            if i > 0 {
                closed_fees[i - 1] = ready.fees().clone();
            }
            state = ready.into_trees();
            expected["calls"] = json!([]);
            expected["state_root"] = row["start"].clone();
            let opening = sorted_snapshot(&expected);
            assert_eq!(snapshot(&state), opening);
            if !body.is_empty() {
                let error = batch::apply_micro(
                    &body,
                    &mut state,
                    ctx,
                    config,
                    (budget - 1).into(),
                    0.into(),
                )
                .unwrap_err();
                assert_eq!(error.index, body.len() - 1);
                assert!(matches!(error.failure, batch::Failure::GasLimitExceeded));
                assert_eq!(snapshot(&state), opening);
            }
            let mut sequential = state.clone();
            let result =
                batch::apply_micro(&body, &mut state, ctx, config, budget.into(), 0.into())
                    .unwrap();
            assert_eq!(result.transactions.remaining_gas, Some(0.into()));
            assert!(result.transactions.rejected.is_empty());
            assert_eq!(result.transactions.accepted.len(), steps.len());
            let mut events = Vec::new();
            for (j, (slot, receipt)) in result.transactions.accepted.iter().enumerate() {
                assert_eq!(*slot, j);
                let step = &steps[j];
                let original = &sources[start + j]["steps"][0];
                assert_eq!(step["hash"], original["hash"]);
                historical_receipt::check_receipt(receipt, original);
                events.extend_from_slice(step["events"].as_array().unwrap());
                let single =
                    transactions::execute_signed(&body[j], &mut sequential, ctx, config).unwrap();
                historical_receipt::check_receipt(&single, original);
                apply_changes(&mut expected, step, &roots[j]);
                assert_eq!(snapshot(&sequential), sorted_snapshot(&expected));
            }
            assert_eq!(
                result
                    .transactions
                    .events
                    .iter()
                    .map(event)
                    .collect::<Vec<_>>(),
                events
            );
            assert_eq!(snapshot(&state), sorted_snapshot(&expected));
            assert_eq!(
                result.fees,
                steps
                    .iter()
                    .map(|s| BigInt::from(s["fee"].as_u64().unwrap()))
                    .sum::<BigInt>()
            );
            result.fees
        });
        start = end;
    }
    assert_eq!(start, 3);
    let closing = fees + BigInt::from(key::gas_fees(&state.calls, 3).unwrap().to_u64().unwrap());
    let last = path["closing"].as_u64().unwrap();
    assert_eq!(closing, BigInt::from(last));
    let before = path["parts"][0].as_u64().unwrap();
    let cost = match (fork, before) {
        (441_444, 3) => (825_717, 2_944_717_000_000_000),
        (441_444, 1 | 2) => (827_780, 2_946_780_000_000_000),
        _ => (836_731, 2_955_731_000_000_000),
    };
    assert_eq!((gas, total_fees + last), cost);
    (state, closed_fees)
}

fn fixtures() -> (J, J, J, J) {
    let segments: J = serde_json::from_str(include_str!("fixtures/mainnet_segments.json")).unwrap();
    let mixed: J = serde_json::from_str(include_str!(
        "../../ae-execution/tests/fixtures/old_contract_mixed_calls.json"
    ))
    .unwrap();
    let old: J = serde_json::from_str(include_str!(
        "../../ae-execution/tests/fixtures/old_contract_fork_contexts.json"
    ))
    .unwrap();
    let fixture: J =
        serde_json::from_str(include_str!("fixtures/old_contract_transitions.json")).unwrap();
    (segments, mixed, old, fixture)
}

fn profiles<'a>(fixture: &'a J, mixed: &'a J, old: &'a J) -> Vec<&'a J> {
    let mut profiles = Vec::new();
    for input in [fixture, mixed, old] {
        for profile in input["profiles"].as_array().unwrap() {
            if !profiles.contains(&profile) {
                profiles.push(profile);
            }
        }
    }
    assert_eq!(profiles.len(), 4);
    profiles
}

#[test]
fn carried_calls_preserve_state_and_close_generation_fees_across_iris_and_ceres() {
    let (segments, mixed, old, fixture) = fixtures();
    let profiles = profiles(&fixture, &mixed, &old);
    let mut paths = fixture["paths"].as_array().unwrap().iter();
    for fork in [441_444u64, 941_700] {
        for a in 0..=3 {
            for b in a..=3 {
                let path = paths.next().unwrap();
                assert_eq!(path["fork"], fork);
                assert_eq!(path["parts"], json!([a, b - a, 3 - b]));
                for &profile in &profiles {
                    replay(path, profile, &segments, &mixed, &old);
                }
            }
        }
    }
    assert!(paths.next().is_none());
}

// Candidate-state rewards only. The opening and closing headers are public.
// The extra links model the delay without replaying intervening generations.
fn pay_ceres(
    mut state: Trees,
    boundary: &[KeyHeader; 3],
    fees: [Unsigned; 2],
    roots: &[String; 2],
) {
    use ae_protocol::NetworkProfile;
    use ae_state::accounts::Account;
    use ae_types::AccountPublicKey;

    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let hash = |h: &KeyHeader| Header::Key(h.clone()).hash().unwrap();
    let amount = |n: u128| Unsigned::from_decimal(&n.to_string()).unwrap();
    let developer = AccountPublicKey([
        172, 241, 128, 85, 116, 104, 119, 143, 197, 105, 4, 192, 224, 207, 200, 138, 230, 84, 111,
        38, 89, 33, 239, 21, 201, 183, 185, 209, 19, 60, 109, 136,
    ]);
    // The last two keys have the same beneficiary. Both entries in the
    // second award must reach this account, on top of its first payment.
    let first = AccountPublicKey(boundary[0].beneficiary);
    let shared = AccountPublicKey(boundary[1].beneficiary);
    assert_ne!(first, shared);
    assert_eq!(shared.0, boundary[2].beneficiary);
    assert_eq!(boundary[0].common.version, 5);
    assert_eq!(boundary[1].common.version, 6);
    for key in [first, shared, developer] {
        assert!(state.accounts.lookup(key).unwrap().is_none());
    }

    let mut keys = boundary.to_vec();
    while keys.last().unwrap().common.height < 941_881 {
        let mut next = keys.last().unwrap().clone();
        let parent = hash(&next);
        next.common.previous_key_hash = parent.0;
        next.common.previous_hash = parent.0;
        next.common.height += 1;
        next.time += 180_000;
        next.common.state_hash = [0; 32];
        next.seal = [0; 42];
        keys.push(next);
    }
    assert_eq!(keys.len(), 183);
    let mut history = rewards::History::new();
    let mut expected = state.clone();
    let mut shared_balance = 0u128;
    for (index, pair) in keys.windows(2).enumerate() {
        let [prior, current] = pair else {
            unreachable!()
        };
        history.insert(
            hash(prior),
            rewards::Record {
                header: prior.clone(),
                fees: match index {
                    1 | 2 => Some(fees[index - 1].clone()),
                    _ => None,
                },
                reported_fraud: Some(false),
            },
        );
        if index < 180 {
            continue;
        }
        let i = index - 180;
        assert_eq!(current.common.height, 941_880 + i as u64);
        let previous = Header::Key(prior.clone());
        let parent = Parent {
            headers: headers::Context {
                previous: &previous,
                previous_key: prior,
                recent_keys: &keys[index - 17..=index],
            },
            previous_generation: PreviousGeneration::Unavailable,
            fees: BigInt::ZERO,
            reported_fraud: false,
        };
        let mut rules = key::Rules::new(admission(current), Hash256([0; 32]));
        assert_eq!(rules.reward_delay, 180);
        rules.max_reward_history = 181;
        let ready = key::prepare(&state, current, &parent, &history, &config, &rules).unwrap();
        assert_eq!(ready.fees(), &Unsigned::from(0));
        let award = ready.reward().unwrap();
        assert_eq!(award.first, hash(&boundary[i]));
        assert_eq!(award.second, hash(&boundary[i + 1]));

        // aec_chain_state:calc_rewards and aec_dev_reward:split_int.
        // Both closing heights pay 56 AE. Only generation 941,699
        // opens under Iris, despite both payouts occurring in Ceres.
        let fee = u128::from(fees[i].to_u64().unwrap());
        let a = fee * 4 / 10;
        let b = 56_000_000_000_000_000_000 + fee - a;
        assert_eq!(award.distribution.first, amount(a));
        assert_eq!(award.distribution.second, amount(b));
        assert_eq!(award.distribution.locked, BigInt::ZERO);
        let credits = if i == 0 {
            let da = a * 109 / 1000;
            let db = b * 109 / 1000;
            if a > 0 {
                expected
                    .accounts
                    .enter(&Account::new(first, amount(a - da)))
                    .unwrap();
            }
            expected
                .accounts
                .enter(&Account::new(developer, amount(da + db)))
                .unwrap();
            shared_balance = b - db;
            vec![
                (first, amount(a - da)),
                (shared, amount(b - db)),
                (developer, amount(da + db)),
            ]
        } else {
            shared_balance += a + b;
            vec![(shared, amount(a)), (shared, amount(b))]
        };
        assert_eq!(award.beneficiaries, credits);
        expected
            .accounts
            .enter(&Account::new(shared, amount(shared_balance)))
            .unwrap();
        state = ready.into_trees();
        assert_eq!(snapshot(&state), snapshot(&expected));
        assert_eq!(
            hex::encode(state.roots().hash().0),
            roots[i],
            "payout {}",
            current.common.height
        );
    }
}

// Original reward and account credit functions applied to the compact
// post-call trees. Rows count calls before activation, columns are payouts.
fn reward_roots(group: &str) -> [[String; 2]; 4] {
    let mut fixture: J =
        serde_json::from_str(include_str!("fixtures/carried_reward_roots.json")).unwrap();
    serde_json::from_value(fixture[group].take()).unwrap()
}

fn ceres_reward_cases(check: impl Fn(Trees, &[KeyHeader; 3], [Unsigned; 2], usize)) {
    let (segments, mixed, old, fixture) = fixtures();
    let boundary = [941_699u64, 941_700, 941_701].map(|height| {
        let row = segments["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["height"] == height)
            .unwrap();
        key_header(&row["key"])
    });
    // All four allocations of the three calls between the two generations.
    // Use the actual closed fees from preparation for the reward history.
    let cost = 2_955_731_000_000_000u64;
    for (count, before) in [0, 464_484_000_000_000, 2_498_136_000_000_000, cost]
        .into_iter()
        .enumerate()
    {
        let parts = json!([count, 3 - count, 0]);
        let path = fixture["paths"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["fork"] == 941_700 && r["parts"] == parts)
            .unwrap();
        for profile in profiles(&fixture, &mixed, &old) {
            let (state, fees) = replay(path, profile, &segments, &mixed, &old);
            assert_eq!(
                fees,
                [Unsigned::from(before), Unsigned::from(cost - before)]
            );
            check(state, &boundary, fees, count);
        }
    }
}

#[test]
fn ceres_mixed_calls_pay_the_opening_protocol_share_after_180_keys() {
    let roots = reward_roots("primary");
    ceres_reward_cases(|state, boundary, fees, count| {
        pay_ceres(state, boundary, fees, &roots[count]);
    });
}

#[test]
fn ceres_synthetic_fee_rounds_each_beneficiary_contribution_separately() {
    let roots = reward_roots("rounding");
    ceres_reward_cases(|state, boundary, [before, after], count| {
        // Synthetic control only. Eleven extra aettos become four and seven.
        // Rounding 109/1000 of the combined amount would pay one extra
        // aetto to the developer. The two separate contributions stay flat.
        let adjusted = before.add(&Unsigned::from(11));
        pay_ceres(state, boundary, [adjusted, after], &roots[count]);
    });
}
