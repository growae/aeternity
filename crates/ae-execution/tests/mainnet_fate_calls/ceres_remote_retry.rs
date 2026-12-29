use super::*;
use ae_state::calls::ReturnType;
use transactions::batch;

fn check_counter(state: &Trees, contract: &J, expected: &J) {
    let mut path = bytes(contract);
    path.extend([0x10, 0, 1]);
    assert_eq!(
        state
            .contracts
            .tree()
            .get(&Nibbles::from_bytes(&path))
            .unwrap(),
        Some(Value::Bytes(bytes(expected)))
    );
}

// A successful remote call used 23,319 gas earlier at this height. At the
// new counters, limits of 23,318 and 23,319 both fail. Both GAs commit their
// authorizations, but the application counters stay put until the retries.
#[test]
fn ceres_remote_failures_advance_both_ga_counters_and_allow_recovery() {
    let fixture: J =
        serde_json::from_str(include_str!("../fixtures/ceres_ga_remote.json")).unwrap();
    let retry: J =
        serde_json::from_str(include_str!("../fixtures/ceres_remote_retry.json")).unwrap();
    let history = fixture["history"].as_array().unwrap();
    let mut image = fixture["initial"].clone();
    let mut height = None;
    for row in &history[..7] {
        let current = row["height"].as_u64().unwrap();
        if height.replace(current) != Some(current) {
            image["calls"] = json!([]);
        }
        image = sponsored::apply_changes(&image, &row["changes"]);
    }
    assert_eq!(image["state_root"], history[7]["before"]);
    let initial = trees(&image);
    let parent = key(&retry["parent"]);
    let prior = initial
        .calls
        .lookup(&parent, key(&retry["prior_success_id"]))
        .unwrap()
        .unwrap();
    assert_eq!(prior.return_type, ReturnType::Ok);
    assert_eq!(prior.gas_used, 23_319u64.into());
    assert_eq!(prior.log.len(), 3);

    let groups = [&retry, &history[8]];
    let body: Vec<_> = groups
        .iter()
        .flat_map(|row| row["signed"].as_array().unwrap())
        .map(|v| {
            let raw = bytes(v);
            let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
            assert_eq!(signed.encode(), raw);
            signed
        })
        .collect();
    assert_eq!(body.len(), 4);
    for profile in DATA["profiles"].as_array().unwrap() {
        with_config(&history[7], profile, |context, config| {
            let mut state = initial.clone();
            let mut fees = 0.into();
            for (i, signed) in body.iter().enumerate() {
                let step = &retry["steps"][i];
                let group = groups[i / 2];
                let gas = group["gas"][i % 2].as_u64().unwrap();
                let result = batch::apply_micro(
                    std::slice::from_ref(signed),
                    &mut state,
                    context,
                    &config,
                    gas.into(),
                    fees,
                )
                .unwrap();
                fees = result.fees;
                assert_eq!(fees, (4_000_000_000_000_000u64 * (i as u64 + 1)).into());
                let tx = result.transactions;
                assert!(tx.rejected.is_empty());
                assert_eq!(tx.accepted.len(), 1);
                assert_eq!(tx.accepted[0].1.transaction_hash, Some(signed.hash()));
                assert_eq!(tx.accepted[0].1.gas, gas.into());
                assert_eq!(tx.remaining_gas, Some(0.into()));
                let (first, second) = group["events"]
                    .as_array()
                    .unwrap()
                    .split_at(group["prefix_events"].as_u64().unwrap() as usize);
                assert_eq!(
                    tx.events
                        .iter()
                        .map(historical_event::event)
                        .collect::<Vec<_>>(),
                    if i % 2 == 0 { first } else { second }
                );

                assert_eq!(hex::encode(state.roots().hash().0), step["state"]);
                let app = state
                    .calls
                    .lookup(&parent, key(&step["id"]))
                    .unwrap()
                    .unwrap();
                assert_eq!(app.serialize().unwrap(), bytes(&step["call"]));
                assert_eq!(app.gas_used, number(&step["vm_gas"]));
                assert_eq!(
                    app.return_type,
                    if i < 2 {
                        ReturnType::Error
                    } else {
                        ReturnType::Ok
                    }
                );
                assert_eq!(app.log.len(), if i < 2 { 0 } else { 3 });
                for ga in retry["auth"].as_array().unwrap() {
                    check_counter(&state, ga, &step["counter"]);
                }
                for name in ["parent", "child"] {
                    check_counter(&state, &retry[name], &step[name]);
                }
            }
        });
    }
}
