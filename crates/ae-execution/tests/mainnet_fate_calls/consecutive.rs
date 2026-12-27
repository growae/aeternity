use super::*;
use ae_execution::transactions::batch;

// Two mainnet calls to the same Lima contract, the second at index 2 after
// two spends. Retain complete microblock transaction lists for the root
// checks. Execution projects just the calls and their touched state.
fn input(row: &mut J, height: u64, index: usize) -> SignedTransaction<Transaction> {
    let header = Header::decode(&bytes(&row["header"]), HeaderMode::ProofOfWork).unwrap();
    assert_eq!(
        header.hash().unwrap().0.as_slice(),
        api::decode_as(ApiType::MicroBlockHash, row["block_hash"].as_str().unwrap()).unwrap()
    );
    let Header::Micro(header) = header else {
        panic!()
    };
    assert_eq!(header.common.height, height);
    assert_eq!(header.common.version, 4);
    let all: Vec<_> = row["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(bytes)
        .collect();
    assert_eq!(all.len(), index + 1);
    assert_eq!(
        ae_trie::transaction_root(all.iter().map(Vec::as_slice))
            .unwrap()
            .0,
        header.transactions_hash
    );
    let signed = SignedTransaction::<Transaction>::decode(&all[index]).unwrap();
    assert_eq!(signed.encode(), all[index]);
    assert_eq!(
        signed.hash().0.as_slice(),
        api::decode_as(ApiType::TxHash, row["hash"].as_str().unwrap()).unwrap()
    );
    row["height"] = json!(height);
    row["protocol"] = json!(header.common.version);
    row["time"] = json!(header.time);
    row["key_hash"] = json!(hex::encode(header.common.previous_key_hash));
    row["difficulty"] = json!("0");
    signed
}

fn projected(contract: &J, row: &J, sender: &J, store: &J, after: bool) -> Trees {
    map_update::projected_state(
        contract,
        &row["call"],
        sender,
        store.as_array().unwrap(),
        after,
    )
}

#[test]
fn lima_consecutive_map_calls_keep_rows_across_logical_id_reuse() {
    let history: J =
        serde_json::from_str(include_str!("../fixtures/lima_consecutive.json")).unwrap();
    // The immutable contract and its account match the earlier 232015 case.
    let contract: J =
        serde_json::from_str(include_str!("../fixtures/lima_map_update.json")).unwrap();
    let mut rows = history["records"].as_array().unwrap().clone();
    let signed = [
        input(&mut rows[0], 237_001, 0),
        input(&mut rows[1], 237_003, 2),
    ];
    let options = batch::Options::strict_block(6_000_000.into());
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut state = projected(
            &contract,
            &rows[0],
            &history["caller_before"],
            &history["store"],
            false,
        );
        let opening = snapshot(&state);
        // Nonce 5778 cannot go first. Keep the same state for the valid retry.
        let error = with_config(&rows[1], profile, |context, config| {
            batch::apply(&signed[1..], &mut state, context, &config, &options).unwrap_err()
        });
        let batch::Failure::Transaction(e) = error.failure else {
            panic!()
        };
        assert_eq!(
            transactions::reasons::transaction(&e).unwrap().tag,
            "tx_nonce_too_high_for_account"
        );
        assert_eq!(snapshot(&state), opening);
        for (i, (row, tx)) in rows.iter().zip(&signed).enumerate() {
            // The call tree is generation-local. Carry the account and FATE
            // storage forward unchanged, as observed at the second parent.
            if i > 0 {
                state.calls = Calls::default();
            }
            let result = with_config(row, profile, |context, config| {
                batch::apply(
                    std::slice::from_ref(tx),
                    &mut state,
                    context,
                    &config,
                    &options,
                )
                .unwrap()
            });
            assert!(result.rejected.is_empty());
            let [(0, receipt)] = result.accepted.as_slice() else {
                panic!()
            };
            assert_eq!(receipt.transaction_hash, Some(tx.hash()));
            check_receipt(receipt, row);
            let call = receipt.call.as_ref().unwrap();
            assert_eq!(call.gas_used, 1_608.into());
            assert_eq!(call.nonce, (5777 + i as u64).into());
            assert_eq!(result.remaining_gas, Some((6_000_000 - 186_368).into()));
            let caller = AccountPublicKey(call.caller.value);
            let prior = if i == 0 {
                &history["caller_before"]
            } else {
                &rows[i - 1]["caller_after"]
            };
            let before = Account::deserialize(caller, &bytes(prior)).unwrap();
            let after = state.accounts.lookup(caller).unwrap().unwrap();
            assert_eq!(
                before.balance().checked_sub(after.balance()).unwrap(),
                number(&row["paid"])
            );
            let expected = projected(&contract, row, &row["caller_after"], &row["store"], true);
            assert_eq!(snapshot(&state), snapshot(&expected));
        }
    }
}

#[path = "../support/historical_event.rs"]
mod historical_event;

fn add_spenders(state: &mut Trees, senders: &J, column: usize) {
    for sender in senders.as_array().unwrap() {
        let account =
            Account::deserialize(AccountPublicKey(key(&sender[0])), &bytes(&sender[column]))
                .unwrap();
        state.accounts.enter(&account).unwrap();
    }
}

// All three signed transactions from one Lima microblock. These state roots
// cover the touched rows only. The revert control changes the stored owner
// while leaving every transaction byte and the contract record intact.
#[test]
fn lima_mixed_batch_gas_boundary_distinguishes_revert_from_block_rejection() {
    use batch::{Failure, Options, Rejection};
    use historical_event::event;
    let history: J =
        serde_json::from_str(include_str!("../fixtures/lima_consecutive.json")).unwrap();
    let contract: J =
        serde_json::from_str(include_str!("../fixtures/lima_map_update.json")).unwrap();
    let data: J = serde_json::from_str(include_str!("../fixtures/lima_mixed_batch.json")).unwrap();
    let prior = &history["records"][0];
    let mut row = history["records"][1].clone();
    let signed = input(&mut row, 237_003, 2);
    let body: Vec<_> = row["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tx| SignedTransaction::<Transaction>::decode(&bytes(tx)).unwrap())
        .collect();
    assert_eq!(body[2].hash(), signed.hash());
    for reverted in [false, true] {
        let expect = &data[if reverted { "reverted" } else { "normal" }];
        let gas = expect["gas"].as_u64().unwrap();
        let mut store = prior["store"].clone();
        if reverted {
            assert_eq!(store[1][0], "0001");
            store[1][1] = expect["stored_owner"].clone();
        }
        let mut start = projected(&contract, &row, &prior["caller_after"], &store, false);
        add_spenders(&mut start, &data["senders"], 1);
        let mut prefix = start.clone();
        add_spenders(&mut prefix, &data["senders"], 2);
        let mut closing_row = row.clone();
        if reverted {
            closing_row["store"] = store;
            closing_row["caller_after"] = expect["caller"].clone();
            closing_row["call"]["encoded"] = expect["call"].clone();
        }
        let mut closing = projected(
            &contract,
            &closing_row,
            &closing_row["caller_after"],
            &closing_row["store"],
            true,
        );
        add_spenders(&mut closing, &data["senders"], 2);
        let states = [&start, &prefix, &closing].map(snapshot);
        for (i, state) in states.iter().enumerate() {
            assert_eq!(state["state_root"], expect["roots"][i]);
        }
        let mut events = data["spend_events"].as_array().unwrap().clone();
        events.extend_from_slice(expect["events"].as_array().unwrap());
        for profile in DATA["profiles"].as_array().unwrap() {
            with_config(&row, profile, |context, config| {
                let mut state = start.clone();
                let error = batch::apply_micro(
                    &body,
                    &mut state,
                    context,
                    &config,
                    (gas - 1).into(),
                    0.into(),
                )
                .unwrap_err();
                assert_eq!(error.index, 2);
                assert!(matches!(error.failure, Failure::GasLimitExceeded));
                assert_eq!(snapshot(&state), states[0]);

                let mut partial = state.clone();
                let options = Options {
                    gas_limit: Some((gas - 1).into()),
                    tx_events: true,
                    ..Options::default()
                };
                let result = batch::apply(&body, &mut partial, context, &config, &options).unwrap();
                assert!(matches!(
                    result.rejected.as_slice(),
                    [(2, Rejection::Failure(Failure::GasLimitExceeded))]
                ));
                assert_eq!(result.remaining_gas, Some((gas - 1 - 38_600).into()));
                assert_eq!(
                    J::Array(result.events.iter().map(event).collect()),
                    data["spend_events"]
                );
                assert_eq!(snapshot(&partial), states[1]);

                // Retry from the same opening state with exactly enough gas.
                let full =
                    batch::apply_micro(&body, &mut state, context, &config, gas.into(), 0.into())
                        .unwrap();
                assert_eq!(full.fees, data["fees"].as_u64().unwrap().into());
                let batch = full.transactions;
                assert!(batch.rejected.is_empty());
                assert_eq!(batch.remaining_gas, Some(0.into()));
                assert_eq!(batch.events.iter().map(event).collect::<Vec<_>>(), events);
                let [(0, first), (1, second), (2, last)] = batch.accepted.as_slice() else {
                    panic!()
                };
                for spend in [first, second] {
                    assert_eq!(spend.gas, 19_300.into());
                    assert!(spend.call.is_none());
                }
                assert_eq!(last.gas, (gas - 38_600).into());
                if reverted {
                    let call = last.call.as_ref().unwrap();
                    assert_eq!(call.return_type, ae_state::calls::ReturnType::Revert);
                    assert_eq!(call.gas_used, 106.into());
                    assert_eq!(hex::encode(call.serialize().unwrap()), expect["call"]);
                } else {
                    check_receipt(last, &row);
                }
                assert_eq!(snapshot(&state), states[2]);
            });
        }
    }
}

// Place the same signed inputs and projected rows under real key contexts
// on either side of Iris and Ceres. These are synthetic replays. Only the
// contract call has no TTL, so a non-strict batch can still run it.
#[test]
fn lima_mixed_batch_expired_spends_leave_the_call_eligible_across_forks() {
    use batch::{Failure, Options, Rejection};
    use historical_event::event;
    let history: J =
        serde_json::from_str(include_str!("../fixtures/lima_consecutive.json")).unwrap();
    let contract: J =
        serde_json::from_str(include_str!("../fixtures/lima_map_update.json")).unwrap();
    let data: J = serde_json::from_str(include_str!("../fixtures/lima_mixed_batch.json")).unwrap();
    let forks: J = serde_json::from_str(include_str!("../fixtures/lima_batch_forks.json")).unwrap();
    let prior = &history["records"][0];
    let mut source = history["records"][1].clone();
    let signed = input(&mut source, 237_003, 2);
    let body: Vec<_> = source["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tx| SignedTransaction::<Transaction>::decode(&bytes(tx)).unwrap())
        .collect();
    let rows = forks.as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["height"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [441_443, 441_444, 441_445, 941_699, 941_700, 941_701]
    );
    let expired = |reason: &Failure| {
        let Failure::Transaction(error) = reason else {
            panic!("expected expiry")
        };
        assert_eq!(
            transactions::reasons::transaction(error).unwrap().tag,
            "ttl_expired"
        );
    };
    for mode in ["normal", "reverted"] {
        let mut store = prior["store"].clone();
        if mode == "reverted" {
            store[1][1] = data[mode]["stored_owner"].clone();
        }
        let mut start = projected(&contract, &source, &prior["caller_after"], &store, false);
        add_spenders(&mut start, &data["senders"], 1);
        for row in rows {
            let expect = &row[mode];
            let gas = expect["gas"].as_u64().unwrap();
            let mut events = data[mode]["events"].as_array().unwrap().clone();
            events.last_mut().unwrap()[4] = expect["delta"].clone();
            for profile in DATA["profiles"].as_array().unwrap() {
                let mut state = start.clone();
                with_config(row, profile, |context, config| {
                    let err = batch::apply_micro(
                        &body,
                        &mut state,
                        context,
                        &config,
                        6_000_000.into(),
                        0.into(),
                    )
                    .unwrap_err();
                    assert_eq!(err.index, 0);
                    expired(&err.failure);
                    assert_eq!(state.roots(), start.roots());
                    for limit in [gas - 1, gas] {
                        let options = Options {
                            gas_limit: Some(limit.into()),
                            tx_events: true,
                            ..Options::default()
                        };
                        let result =
                            batch::apply(&body, &mut state, context, &config, &options).unwrap();
                        let [
                            (0, Rejection::Failure(a)),
                            (1, Rejection::Failure(b)),
                            rest @ ..,
                        ] = result.rejected.as_slice()
                        else {
                            panic!()
                        };
                        expired(a);
                        expired(b);
                        if limit < gas {
                            assert!(matches!(
                                rest,
                                [(2, Rejection::Failure(Failure::GasLimitExceeded))]
                            ));
                            assert!(result.accepted.is_empty() && result.events.is_empty());
                            assert_eq!(result.remaining_gas, Some(limit.into()));
                            assert_eq!(state.roots(), start.roots());
                            continue;
                        }
                        assert!(rest.is_empty());
                        let [(2, receipt)] = result.accepted.as_slice() else {
                            panic!()
                        };
                        let call = receipt.call.as_ref().unwrap();
                        assert_eq!(receipt.transaction_hash, Some(signed.hash()));
                        assert_eq!(receipt.gas, gas.into());
                        assert_eq!(call.gas_used, number(&expect["vm_gas"]));
                        assert_eq!(
                            call.return_type,
                            if mode == "normal" {
                                ae_state::calls::ReturnType::Ok
                            } else {
                                ae_state::calls::ReturnType::Revert
                            }
                        );
                        assert_eq!(result.remaining_gas, Some(0.into()));
                        assert_eq!(result.events.iter().map(event).collect::<Vec<_>>(), events);
                        assert_eq!(hex::encode(state.roots().hash().0), expect["root"]);
                    }
                });
            }
        }
    }
}
