use super::*;
use ae_protocol::Protocol;
use historical_event::event;
use transactions::batch::{self, Failure, Options, Rejection};

// The original snapshots have only insertions and replacements across
// each transaction group. Calls are pruned separately at each new key.
pub(super) fn apply_changes(previous: &J, changes: &J) -> J {
    let mut state = previous.clone();
    for tree in [
        "accounts",
        "contracts",
        "calls",
        "names",
        "name_expiry",
        "oracles",
        "oracle_expiry",
    ] {
        let rows = state[tree].as_array_mut().unwrap();
        if matches!(tree, "names" | "name_expiry" | "oracles" | "oracle_expiry")
            && changes.get(tree).is_none()
        {
            assert!(rows.is_empty());
            continue;
        }
        for entry in changes[tree].as_array().unwrap() {
            if let Some(old) = rows.iter_mut().find(|row| row["key"] == entry["key"]) {
                assert_ne!(tree, "calls");
                *old = entry.clone();
            } else {
                rows.push(entry.clone());
            }
        }
    }
    state["state_root"] = changes["state_root"].clone();
    sorted_snapshot(&state)
}

fn check_receipts(
    result: &batch::Receipt,
    body: &[SignedTransaction<Transaction>],
    row: &J,
    count: usize,
    left: u64,
) {
    assert_eq!(result.remaining_gas, Some(left.into()));
    assert_eq!(result.accepted.len(), count);
    for (i, (index, receipt)) in result.accepted.iter().enumerate() {
        assert_eq!(*index, i);
        assert_eq!(receipt.transaction_hash, Some(body[i].hash()));
        assert_eq!(receipt.gas, number(&row["gas"][i]));
    }
    let expected = row["events"].as_array().unwrap();
    let end = if count == body.len() {
        expected.len()
    } else {
        row["prefix_events"].as_u64().unwrap() as usize
    };
    assert_eq!(
        result.events.iter().map(event).collect::<Vec<_>>(),
        expected[..end]
    );
}

// Synthetic carried ledger using a Lima FATE1 authorization counter and
// projected MapTest state. The first Iris write and first Ceres read each
// have one gas too little, followed by an exact-gas call. The invalid ABI
// in Ceres fails inside a successful authorization and pays no inner fee.
#[test]
fn sponsored_map_writes_and_reads_preserve_ga_state_across_iris_and_ceres() {
    let fixture: J =
        serde_json::from_str(include_str!("../fixtures/sponsored_map_forks.json")).unwrap();
    let history = fixture["history"].as_array().unwrap();
    assert_eq!(
        history
            .iter()
            .map(|v| v["height"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [441_443, 441_444, 441_445, 941_699, 941_700, 941_701]
    );
    check_history(&fixture, None);
}

// Five transaction groups over two key heights. The same name successively
// has a raw pointer, a contract id, an account id, raw data and a contract id.
// The GA stores AUTH_TX fields and its counter even when the inner call fails.
#[test]
fn ceres_named_calls_follow_pointer_updates_inside_sponsored_ga_batches() {
    let fixture: J =
        serde_json::from_str(include_str!("../fixtures/ceres_named_ga_map.json")).unwrap();
    let history = fixture["history"].as_array().unwrap();
    assert_eq!(
        history
            .iter()
            .map(|r| r["height"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [941_700, 941_700, 941_700, 941_701, 941_701]
    );
    check_history(&fixture, None);
}

// Reuse the five Ceres groups, varying the sponsored rewrite's signed gas
// limit. Ceres commits at both limits. With Arcus and Salus the 4,602 call
// fails and the final named read returns the old values. One more gas
// commits the replacement. Both later schedules share the same results.
#[test]
fn named_ga_rewrite_crosses_the_later_store_cost_boundary() {
    let fixture: J =
        serde_json::from_str(include_str!("../fixtures/ceres_named_ga_map.json")).unwrap();
    let cases: J =
        serde_json::from_str(include_str!("../fixtures/named_ga_store_cost.json")).unwrap();
    for limit in ["4602", "4603"] {
        let case = &cases[limit];
        for (variant, protocol) in [
            ("ceres", None),
            ("later", Some(Protocol::Arcus)),
            ("later", Some(Protocol::Salus)),
        ] {
            let mut input = fixture.clone();
            let history = input["history"].as_array_mut().unwrap();
            history[3]["signed"][2] = case["rewrite"].clone();
            let overrides = case[variant].as_array().unwrap();
            assert_eq!(overrides.len(), 2);
            for (row, expected) in history[3..].iter_mut().zip(overrides) {
                assert_eq!(row["height"], 941_701);
                for (field, value) in expected.as_object().unwrap() {
                    assert!(matches!(
                        field.as_str(),
                        "before" | "gas" | "events" | "prefix" | "changes"
                    ));
                    row[field] = value.clone();
                }
            }
            check_history(&input, protocol.map(|p| (941_701, p)));
        }
    }
}

// Ceres with nested authorizations. The GA persists both AUTH_TX values,
// including each unresolved spend recipient. The payer becomes the name
// owner and hands it back before revocation. Failed leaves still leave the
// successful authorizations and their gas charges in the state.
#[test]
fn ceres_nested_ga_spends_follow_name_ownership_and_revocation() {
    let mut fixture: J =
        serde_json::from_str(include_str!("../fixtures/ceres_nested_ga_name.json")).unwrap();
    let history = fixture["history"].as_array().unwrap();
    assert_eq!(
        history
            .iter()
            .map(|r| r["height"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [941_700, 941_700, 941_700, 941_701, 941_701, 941_701]
    );
    check_history(&fixture, None);

    // Keep the signed transactions and their Ceres key inputs constant.
    // Only the protocol in the second transaction context changes. The
    // original Arcus and Salus runs agree with each other. In both cases
    // authorization gas, refunds and successful wrapper size gas differ
    // from Ceres, but the same name, expiry and contract writes survive.
    for row in &mut fixture["history"].as_array_mut().unwrap()[3..] {
        let later = row["later"].take();
        assert_ne!(row["gas"], later["gas"]);
        for key in ["gas", "before", "prefix", "events"] {
            row[key] = later[key].clone();
        }
        for key in ["accounts", "calls", "state_root"] {
            row["changes"][key] = later[key].clone();
        }
    }
    for protocol in [Protocol::Arcus, Protocol::Salus] {
        check_history(&fixture, Some((941_701, protocol)));
    }
}

// Two generalized accounts sponsor each other and themselves.
// A stale inner counter preserves only the outer authorization and its charge.
// The owner changes the oracle pointer while the first query is open.
// The oracle can still answer it, and only unanswered queries refund.
#[test]
fn two_ga_payers_preserve_named_oracle_escrow_and_refunds() {
    let fixture: J =
        serde_json::from_str(include_str!("../fixtures/ceres_ga_oracles.json")).unwrap();
    assert_eq!(fixture["history"].as_array().unwrap().len(), 9);
    assert_eq!(
        fixture["pruning"].as_array().unwrap().last().unwrap()["through"],
        941_735
    );
    check_history(&fixture, None);
}

// Repack all six groups at the second height into one candidate. Each of
// the two payers can pay for its own authorization despite the stale inner
// counter. At Ceres the second one is cheaper, so a one-gas cut switches
// which payer is charged. The later schedules reverse their cost order.
#[test]
fn oracle_candidate_reconsiders_the_other_payer_after_a_gas_rejection() {
    let fixture: J =
        serde_json::from_str(include_str!("../fixtures/ceres_ga_oracles.json")).unwrap();
    let history = fixture["history"].as_array().unwrap();
    let body = |groups: &[J]| {
        groups
            .iter()
            .flat_map(|row| row["signed"].as_array().unwrap())
            .map(|s| SignedTransaction::<Transaction>::decode(&bytes(s)).unwrap())
            .collect::<Vec<_>>()
    };
    let (first, second) = history.split_at(3);
    let initial = body(first);
    let signed = body(second);
    assert_eq!(signed.len(), 14);
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut opening = trees(&fixture["initial"]);
        with_config(&first[0], profile, |ctx, cfg| {
            batch::apply_micro(
                &initial,
                &mut opening,
                ctx,
                &cfg,
                6_000_000.into(),
                0.into(),
            )
            .unwrap();
        });
        opening.calls = Calls::default();
        let before = snapshot(&opening);
        assert_eq!(before["state_root"], second[0]["before"]);
        with_config(&second[0], profile, |ctx, cfg| {
            let gas = "gas_limit_exceeded";
            let auth = "authentication_failed";
            let ceres = &[Protocol::Ceres][..];
            let later = &[Protocol::Arcus, Protocol::Salus][..];
            let first_only = &[(9, gas), (10, gas), (11, auth), (12, auth), (13, auth)][..];
            let attempts = [
                (
                    ceres,
                    1_588_471,
                    Some(9),
                    384,
                    &[(8, gas), (10, auth), (11, gas), (12, auth), (13, auth)][..],
                    "91ef350d30be1c41dfc5eba604a8cc4d9d3ad53ae405c87c5375e3e65d3a1fe5",
                ),
                (
                    ceres,
                    1_588_472,
                    Some(8),
                    0,
                    first_only,
                    second[3]["prefix"].as_str().unwrap(),
                ),
                (
                    later,
                    1_502_851,
                    None,
                    84_085,
                    &[
                        (8, gas),
                        (9, gas),
                        (10, auth),
                        (11, auth),
                        (12, auth),
                        (13, auth),
                    ][..],
                    "93a10d70bd3a2b007373230a87c678b10f9538e53089b879d21c4d6aaeb2a32c",
                ),
                (
                    later,
                    1_502_852,
                    Some(8),
                    0,
                    first_only,
                    "5bba5e4a2599a5b323da0a05e27db82c7f0ae0e670291a1dc865c54ec0bd7c9d",
                ),
            ];
            for (protocols, limit, extra, left, rejected, root) in attempts {
                for &p in protocols {
                    let context = Context::transaction(ctx.height, p);
                    let mut strict = opening.clone();
                    let err = batch::apply_micro(
                        &signed,
                        &mut strict,
                        &context,
                        &cfg,
                        limit.into(),
                        0.into(),
                    )
                    .unwrap_err();
                    assert_eq!(err.index, rejected[0].0);
                    assert!(matches!(err.failure, Failure::GasLimitExceeded));
                    assert_eq!(snapshot(&strict), before);

                    let mut candidate = opening.clone();
                    let opts = Options {
                        gas_limit: Some(limit.into()),
                        tx_events: true,
                        ..Options::default()
                    };
                    let result =
                        batch::apply(&signed, &mut candidate, &context, &cfg, &opts).unwrap();
                    let indices = (0..8).chain(extra).collect::<Vec<_>>();
                    assert_eq!(
                        result.accepted.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
                        indices
                    );
                    assert_eq!(
                        result
                            .rejected
                            .iter()
                            .map(|(i, e)| {
                                let reason = transactions::reasons::rejection(e).unwrap();
                                assert!(!reason.tuple);
                                (*i, reason.tag)
                            })
                            .collect::<Vec<_>>(),
                        rejected
                    );
                    assert_eq!(result.remaining_gas, Some(left.into()));
                    assert_eq!(hex::encode(candidate.roots().hash().0), root);
                    assert_eq!(entries(candidate.names.cache()), second[3]["prefix_expiry"]);
                    assert_eq!(oracle_cache(&candidate), second[3]["prefix_oracle_cache"]);

                    // Rejected calls must not affect events, fees or stored state.
                    let selected = indices
                        .into_iter()
                        .map(|i| signed[i].clone())
                        .collect::<Vec<_>>();
                    let exact = batch::apply_micro(
                        &selected,
                        &mut strict,
                        &context,
                        &cfg,
                        (limit - left).into(),
                        0.into(),
                    )
                    .unwrap();
                    let fee_units = if extra.is_some() { 31u64 } else { 30 };
                    assert_eq!(exact.fees, (fee_units * 1_000_000_000_000_000).into());
                    assert_eq!(exact.transactions.remaining_gas, Some(0.into()));
                    assert_eq!(exact.transactions.events, result.events);
                    assert_eq!(snapshot(&strict), snapshot(&candidate));
                    if p == Protocol::Ceres {
                        let hashes = selected
                            .iter()
                            .map(|s| hex::encode(s.hash().0))
                            .collect::<Vec<_>>();
                        let expected = second
                            .iter()
                            .flat_map(|row| row["events"].as_array().unwrap())
                            .filter(|ev| hashes.iter().any(|hash| ev[0] == *hash))
                            .cloned()
                            .collect::<Vec<_>>();
                        assert_eq!(
                            result.events.iter().map(event).collect::<Vec<_>>(),
                            expected
                        );
                    }
                }
            }
        });
    }
}

fn oracle_cache(state: &Trees) -> J {
    json!(
        state
            .oracles
            .cache_root_hash()
            .map(|root| hex::encode(root.0))
    )
}

// Model oracle pruning alone. Consecutive heights with identical roots
// share a checkpoint. Stale expiry entries can change just the cache.
fn check_pruning(state: &mut Trees, mut height: u64, checkpoints: &[J]) {
    state.calls = Calls::default();
    for step in checkpoints {
        let through = step["through"].as_u64().unwrap();
        assert!(through > height);
        let expected: Vec<_> = step["refunds"]
            .as_array()
            .unwrap()
            .iter()
            .map(|refund| ae_execution::Event::OracleRefund {
                account: AccountPublicKey(key(&refund[0])),
                amount: number(&refund[1]),
            })
            .collect();
        while height < through {
            height += 1;
            let refunds =
                ae_execution::oracles::prune(&mut state.accounts, &mut state.oracles, height)
                    .unwrap();
            assert_eq!(refunds, expected, "height {height}");
            assert_eq!(
                hex::encode(state.roots().hash().0),
                step["state_root"],
                "height {height}"
            );
            assert_eq!(oracle_cache(state), step["cache"], "height {height}");
        }
    }
}

// Two GAs deploy contracts and pay for each other's calls. The callee
// updates its register, spends and logs before returning, reverting or
// exiting. A protected failure can preserve the callee log while undoing
// the callee's writes, transfer and spend.
#[test]
fn sponsored_ga_remote_calls_preserve_transaction_boundaries() {
    let mut fixture: J =
        serde_json::from_str(include_str!("../fixtures/ceres_ga_remote.json")).unwrap();
    assert_eq!(fixture["history"].as_array().unwrap().len(), 9);
    check_history(&fixture, None);

    // Override just the second transaction context with the original
    // Arcus and Salus controls. The same signed calls now have a different
    // store read cost, which changes which frame runs out of gas.
    let history = fixture["history"].as_array_mut().unwrap();
    // At 19,538 gas Ceres catches the child failure. Under the later
    // rules the child finishes but the caller runs out of gas. At 19,539
    // the later call commits. The Ceres pair then crosses 23,323/23,324.
    assert_eq!(history[3]["height"], 941_701);
    for row in &mut history[3..] {
        let alternate = row["later"].take();
        for key in [
            "gas",
            "prefix_events",
            "events",
            "before",
            "prefix",
            "changes",
        ] {
            row[key] = alternate[key].clone();
        }
    }
    for protocol in [Protocol::Arcus, Protocol::Salus] {
        check_history(&fixture, Some((941_701, protocol)));
    }
}

#[test]
fn self_sponsored_remote_call_then_retry_of_a_deferred_authorization() {
    let mut fixture: J =
        serde_json::from_str(include_str!("../fixtures/ceres_ga_remote.json")).unwrap();
    let groups: Vec<J> =
        serde_json::from_str(include_str!("../fixtures/ceres_self_sponsored_remote.json")).unwrap();

    // The same GA pays and calls at counters 11 and 12. Its two receipts
    // share an account key but have distinct authorization IDs.
    let decode = |i: usize, j: usize| {
        SignedTransaction::<Transaction>::decode(&bytes(&groups[i]["signed"][j])).unwrap()
    };
    let first = decode(0, 0);
    let outer = first.transaction().view();
    let payment = outer.inner().unwrap();
    let actor = payment.inner().unwrap().origin().unwrap();
    assert_eq!(payment.kind(), ae_tx::TransactionKind::PayingFor);
    assert_eq!(outer.origin().unwrap(), actor);
    assert_eq!(payment.origin().unwrap(), actor);

    // A different sponsor tries counter 14 early. Only its outer GA fee
    // is charged. At 13 the caller catches a protected child abort, then
    // the identical paying-for envelope succeeds under a fresh outer GA.
    let early = decode(0, 1);
    let retry = decode(1, 1);
    let rejected = early.transaction().view();
    let accepted = retry.transaction().view();
    assert_ne!(rejected.origin().unwrap(), actor);
    assert_eq!(rejected.origin().unwrap(), accepted.origin().unwrap());
    assert_ne!(early.hash(), retry.hash());
    assert_eq!(
        rejected.inner().unwrap().encode(),
        accepted.inner().unwrap().encode()
    );
    assert_eq!(groups[0]["fees"], 5_000_000_000_000_000_u64);
    assert_eq!(groups[1]["fees"], 8_000_000_000_000_000_u64);
    assert_eq!(groups[0]["changes"]["calls"].as_array().unwrap().len(), 4);
    assert_eq!(groups[1]["changes"]["calls"].as_array().unwrap().len(), 6);

    let history = fixture["history"].as_array_mut().unwrap();
    history.truncate(6);
    history.extend(groups);
    check_history(&fixture, None);
}

fn check_history(fixture: &J, activation: Option<(u64, Protocol)>) {
    let history = fixture["history"].as_array().unwrap();
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut state = trees(&fixture["initial"]);
        let mut last_height = None;
        for row in history {
            let height = row["height"].as_u64().unwrap();
            if last_height.replace(height) != Some(height) {
                state.calls = Calls::default();
            }
            let before = snapshot(&state);
            assert_eq!(before["state_root"], row["before"]);
            let expected = apply_changes(&before, &row["changes"]);
            let body: Vec<_> = row["signed"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| {
                    let raw = bytes(v);
                    let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
                    assert_eq!(signed.encode(), raw);
                    signed
                })
                .collect();
            let gas: u64 = row["gas"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_u64().unwrap())
                .sum();
            let last = body.len() - 1;
            with_config(row, profile, |context, config| {
                let activated = activation
                    .filter(|(at, _)| height >= *at)
                    .map(|(_, protocol)| Context::transaction(height, protocol));
                let context = activated.as_ref().unwrap_or(context);
                // A block gas failure must undo even the earlier accepted
                // authorizations. Candidate selection keeps that prefix.
                let err = batch::apply_micro(
                    &body,
                    &mut state,
                    context,
                    &config,
                    (gas - 1).into(),
                    0.into(),
                )
                .unwrap_err();
                assert_eq!(err.index, last);
                assert!(
                    matches!(err.failure, Failure::GasLimitExceeded),
                    "{:?}",
                    err.failure
                );
                assert_eq!(snapshot(&state), before);
                let mut candidate = state.clone();
                let options = Options {
                    gas_limit: Some((gas - 1).into()),
                    tx_events: true,
                    ..Options::default()
                };
                let result =
                    batch::apply(&body, &mut candidate, context, &config, &options).unwrap();
                assert!(
                    matches!(result.rejected.as_slice(),[(i,Rejection::Failure(Failure::GasLimitExceeded))] if *i == last)
                );
                let tail = row["gas"][last].as_u64().unwrap();
                check_receipts(&result, &body, row, last, tail - 1);
                assert_eq!(hex::encode(candidate.roots().hash().0), row["prefix"]);
                // The expiry cache is outside the consensus state hash.
                if let Some(expiry) = row.get("prefix_expiry") {
                    assert_eq!(entries(candidate.names.cache()), *expiry);
                }
                if let Some(cache) = row.get("prefix_oracle_cache") {
                    assert_eq!(oracle_cache(&candidate), *cache);
                }
                let exact =
                    batch::apply_micro(&body, &mut state, context, &config, gas.into(), 0.into())
                        .unwrap();
                assert_eq!(exact.fees, row["fees"].as_u64().unwrap().into());
                assert!(exact.transactions.rejected.is_empty());
                check_receipts(&exact.transactions, &body, row, body.len(), 0);
                assert_eq!(snapshot(&state), expected);
                batch::apply_micro(
                    &body[last..],
                    &mut candidate,
                    context,
                    &config,
                    tail.into(),
                    0.into(),
                )
                .unwrap();
                assert_eq!(snapshot(&candidate), expected);
            });
        }
        if let Some(checkpoints) = fixture.get("pruning") {
            check_pruning(
                &mut state,
                last_height.unwrap(),
                checkpoints.as_array().unwrap(),
            );
        }
    }
}
