use super::*;
use ae_tx::TransactionKind::{ContractCall, GaMeta, Spend};

fn check_limits(
    state: &Trees,
    context: &J,
    profile: &J,
    signed: &[SignedTransaction<Transaction>],
    step: &J,
) {
    with_config(context, profile, |ctx, cfg| {
        let trials = step["trials"].as_array().unwrap();
        assert_eq!(trials.len(), 5);
        for trial in trials {
            let mut cut = state.clone();
            let opts = Options {
                gas_limit: Some(trial["cap"].as_u64().unwrap().into()),
                tx_events: true,
                ..Default::default()
            };
            let result = batch::apply(signed, &mut cut, ctx, &cfg, &opts).unwrap();
            let accepted = result.accepted.iter().map(|(i, _)| *i).collect::<Vec<_>>();
            assert_eq!(json!(accepted), trial["accepted"]);
            let rejected = result
                .rejected
                .iter()
                .map(|(index, rejection)| {
                    let reason = transactions::reasons::rejection(rejection).unwrap();
                    assert!(!reason.tuple);
                    json!([index, reason.tag])
                })
                .collect::<Vec<_>>();
            assert_eq!(json!(rejected), trial["rejected"]);
            assert_eq!(
                result.remaining_gas,
                Some(trial["remaining"].as_u64().unwrap().into())
            );
            assert_eq!(cut.roots().hash().0, key(&trial["root"]));
            let events = result
                .events
                .iter()
                .map(historical_event::event)
                .collect::<Vec<_>>();
            assert_eq!(json!(events), trial["events"]);
        }
    });
}

// Both signed bodies are complete. The roots cover just their participants
// and contract stores. Skipping a confirmation can invalidate authorization
// or leave a nonce gap while independent spends still fit.
#[test]
fn iris_and_ceres_gas_limits_preserve_independent_spends() {
    let cases: [J; 2] =
        serde_json::from_str(include_str!("../../../fixtures/mainnet_fate_mixed.json")).unwrap();
    let kinds: [&[_]; 2] = [
        &[ContractCall, Spend, GaMeta],
        &[ContractCall, ContractCall, Spend, Spend, Spend],
    ];
    for profile in DATA["profiles"].as_array().unwrap() {
        for (case, expected_kinds) in cases.iter().zip(kinds) {
            let mut state = trees(&case["opening"]);
            let step = &case["step"];
            let signed = body(case);
            let actual = signed
                .iter()
                .map(|tx| tx.transaction().view().kind())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected_kinds);
            check_limits(&state, &case["context"], profile, &signed, step);
            check_changes(&mut state, case, profile, &signed);
        }
    }
}
