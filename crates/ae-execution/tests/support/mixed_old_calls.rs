// Three historical calls placed together under each fork context. The
// initial tree merges disjoint accounts and contracts. It is a compact
// execution witness, independent of the real transactions at these heights.
use super::*;
use ae_execution::contracts::Event as ContractEvent;
use num_bigint::{BigInt, Sign};
use transactions::batch::{self, Failure, Options, Rejection};

fn event(e: &batch::Event) -> J {
    let transactions::Event::Contract(ContractEvent::Delta {
        account,
        amount,
        debit,
        info,
    }) = &e.value
    else {
        panic!("unexpected mixed call event {e:?}")
    };
    let n = BigInt::from_bytes_be(
        if *debit { Sign::Minus } else { Sign::Plus },
        amount.as_bytes(),
    );
    json!([
        hex::encode(e.transaction_hash.0),
        e.transaction_type.native_name(),
        info,
        hex::encode(account.0),
        n.to_string()
    ])
}

// Apply only the native leaf changes associated with accepted transactions.
// Both registry calls update the same store key. The second must see the first.
fn expected(initial: &J, row: &J, branch: &str, accepted: &[usize]) -> J {
    let mut state = initial.clone();
    for &index in accepted {
        for change in row["steps"][index]["changes"].as_array().unwrap() {
            let tree = change[0].as_str().unwrap();
            let entries = state[tree].as_array_mut().unwrap();
            let leaf = json!({"key":change[1], "value":change[2]});
            if let Some(existing) = entries.iter_mut().find(|v| v["key"] == change[1]) {
                assert_ne!(tree, "calls");
                *existing = leaf;
            } else {
                assert_eq!(tree, "calls");
                entries.push(leaf);
            }
        }
    }
    state["state_root"] = row["roots"][branch].clone();
    sorted_snapshot(&state)
}

fn check_batch(
    result: &batch::Receipt,
    row: &J,
    sources: &[&J; 3],
    accepted: &[usize],
    remaining: u64,
) {
    assert_eq!(result.remaining_gas, Some(remaining.into()));
    assert_eq!(result.accepted.len(), accepted.len());
    let mut events = Vec::new();
    for ((index, receipt), &i) in result.accepted.iter().zip(accepted) {
        assert_eq!(*index, i);
        let step = &row["steps"][i];
        let original = &sources[i]["steps"][0];
        assert_eq!(step["hash"], original["hash"]);
        assert_eq!(
            hex::encode(receipt.transaction_hash.unwrap().0),
            step["hash"]
        );
        assert_eq!(receipt.gas, number(&step["gas"]));
        historical_receipt::check_receipt(receipt, original);
        events.extend_from_slice(step["events"].as_array().unwrap());
    }
    assert_eq!(result.events.iter().map(event).collect::<Vec<_>>(), events);
}

fn replay(row: &J, initial: &J, sources: [&J; 3], profile: &J) {
    let body = sources.map(|r| decode_signed(&r["steps"][0]));
    let gas = row["gas"].as_u64().unwrap();
    let pair = row["pair_gas"].as_u64().unwrap();
    let before = sorted_snapshot(initial);
    let mut state = trees(initial);
    configured(sources[0], profile, |context, config| {
        for (i, signed) in body.iter().enumerate() {
            let price = signed
                .transaction()
                .view()
                .pricing(&context.height.into(), context.protocol);
            assert_eq!(
                price.gas_limit,
                BigInt::from(row["steps"][i]["reservation"].as_u64().unwrap())
            );
        }
        // A strict micro must discard even the successful prefix. Without
        // strict mode the original runner can still accept the last call.
        for (limit, rejected, branch, accepted, left) in [
            (pair, 1, "pair", [0, 2], 0),
            (
                gas - 1,
                2,
                "prefix",
                [0, 1],
                row["steps"][2]["gas"].as_u64().unwrap() - 1,
            ),
        ] {
            let err =
                batch::apply_micro(&body, &mut state, context, config, limit.into(), 0.into())
                    .unwrap_err();
            assert_eq!(err.index, rejected);
            assert!(matches!(err.failure, Failure::GasLimitExceeded));
            assert_eq!(snapshot(&state), before);

            let mut selected = state.clone();
            let options = Options {
                tx_events: true,
                gas_limit: Some(limit.into()),
                ..Options::default()
            };
            let result = batch::apply(&body, &mut selected, context, config, &options).unwrap();
            assert!(matches!(result.rejected.as_slice(),
                [(i, Rejection::Failure(Failure::GasLimitExceeded))] if *i == rejected));
            check_batch(&result, row, &sources, &accepted, left);
            assert_eq!(
                snapshot(&selected),
                expected(initial, row, branch, &accepted)
            );
        }
        let final_state = expected(initial, row, "exact", &[0, 1, 2]);
        for limit in [gas, 6_000_000] {
            let mut next = state.clone();
            let result =
                batch::apply_micro(&body, &mut next, context, config, limit.into(), 0.into())
                    .unwrap();
            assert_eq!(result.fees, BigInt::from(row["fees"].as_u64().unwrap()));
            assert!(result.transactions.rejected.is_empty());
            check_batch(&result.transactions, row, &sources, &[0, 1, 2], limit - gas);
            for (i, tx) in body.iter().enumerate() {
                let fee =
                    transactions::accounting::deep_fee(tx.transaction().view(), &next).unwrap();
                assert_eq!(fee, BigInt::from(row["steps"][i]["fee"].as_u64().unwrap()));
            }
            assert_eq!(snapshot(&next), final_state);
        }
    });
}

#[test]
fn mixed_fate_aevm_batches_preserve_fork_gas_refunds_and_selection() {
    let mixed: J =
        serde_json::from_str(include_str!("../fixtures/old_contract_mixed_calls.json")).unwrap();
    let rows = mixed["rows"].as_array().unwrap();
    let heights = [441_443u64, 441_444, 441_445, 941_699, 941_700, 941_701];
    assert_eq!(rows.len(), heights.len());
    let fresh = mixed["profiles"].as_array().unwrap();
    assert_eq!(fresh.len(), 2);
    let mut profiles = Vec::new();
    for profile in fresh.iter().chain(DATA["profiles"].as_array().unwrap()) {
        if !profiles.contains(&profile) {
            profiles.push(profile);
        }
    }
    for (row, height) in rows.iter().zip(heights) {
        assert_eq!(row["height"], height);
        let (gas, pair) = if height < 441_444 {
            (825_717u64, 371_065u64)
        } else {
            (836_731, 382_079)
        };
        assert_eq!(row["gas"], gas);
        assert_eq!(row["pair_gas"], pair);
        assert_eq!(row["fees"], 2_938_920_000_000_000u64);
        let sources =
            ["fate_vm5_add_poll", "aevm_vm4_counter", "fate_vm5_delegate"].map(|origin| {
                let old = DATA["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|r| r["height"] == height && r["origin"] == origin)
                    .unwrap();
                assert_eq!(old["key_hash"], row["key_hash"]);
                assert_eq!(old["protocol"], row["protocol"]);
                old
            });
        context(sources[0]);
        for &profile in &profiles {
            replay(row, &mixed["initial"], sources, profile);
        }
    }
}
