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
use ae_types::Hash256;
use num_bigint::BigInt;
use serde_json::{Value as J, json};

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

fn prepare(
    state: &Trees,
    context: &J,
    parent_fees: BigInt,
    count: usize,
    config: &transactions::Config<'_>,
    closed: u64,
) -> Trees {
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
    let admission = PowRules {
        edge_bits: Default::default(),
        now_ms: current.time,
        micro_cycle_ms: 3000,
        configured_gas_limit: 6_000_000.into(),
        body_limits: Default::default(),
    };
    // Match aec_trees:perform_pre_transformations without paying a reward
    // from an unrelated public generation into these eight compact accounts.
    let mut rules = key::Rules::new(admission, Hash256([0; 32]));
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
    ready.into_trees()
}

fn replay(path: &J, profile: &J, segments: &J, mixed: &J, old: &J) {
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
            state = prepare(&state, segment, fees, count, config, closed);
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
}

#[test]
fn carried_calls_preserve_state_and_close_generation_fees_across_iris_and_ceres() {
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
    let mut profiles = Vec::new();
    for input in [&fixture, &mixed, &old] {
        for profile in input["profiles"].as_array().unwrap() {
            if !profiles.contains(&profile) {
                profiles.push(profile);
            }
        }
    }
    assert_eq!(profiles.len(), 4);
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
