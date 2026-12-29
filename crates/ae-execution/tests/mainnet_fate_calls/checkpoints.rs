use super::*;
use ae_execution::transactions::batch;

#[path = "checkpoints/accounts.rs"]
mod accounts;
#[path = "checkpoints/aevm.rs"]
mod aevm;
#[path = "checkpoints/answered_queries.rs"]
mod answered_queries;
#[path = "checkpoints/canonical.rs"]
mod canonical;
#[path = "checkpoints/channel_history.rs"]
mod channel_history;
#[path = "checkpoints/disputes.rs"]
mod disputes;
#[path = "checkpoints/fate_queries.rs"]
mod fate_queries;
#[path = "checkpoints/lifecycle.rs"]
mod lifecycle;
#[path = "checkpoints/names.rs"]
mod names;
#[path = "checkpoints/oracles.rs"]
mod oracles;
#[path = "checkpoints/witness.rs"]
mod witness;

fn check_accounts(state: &Trees, expected: &J) {
    let rows = expected.as_array().unwrap();
    assert_eq!(
        entries(state.accounts.tree()).as_array().unwrap().len(),
        rows.len()
    );
    check_values(state, rows);
}

fn check_values(state: &Trees, rows: &[J]) {
    for row in rows {
        let account = state
            .accounts
            .lookup(AccountPublicKey(key(&row["account"])))
            .unwrap()
            .unwrap();
        assert_eq!(account.nonce(), &number(&row["nonce"]));
        assert_eq!(account.balance(), &number(&row["balance"]));
        assert_eq!(account.is_payable(), row["payable"].as_bool().unwrap());
    }
}

fn decode_body(
    step: &J,
    header: &ae_codec::headers::MicroHeader,
) -> Vec<SignedTransaction<Transaction>> {
    let raw: Vec<_> = step["signed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| api::decode_as(ApiType::Transaction, v.as_str().unwrap()).unwrap())
        .collect();
    assert_eq!(
        ae_trie::transaction_root(raw.iter().map(Vec::as_slice))
            .unwrap()
            .0,
        header.transactions_hash
    );
    raw.iter()
        .map(|v| {
            let tx = SignedTransaction::<Transaction>::decode(v).unwrap();
            assert_eq!(&tx.encode(), v);
            tx
        })
        .collect()
}

fn apply_step(
    state: &mut Trees,
    context: &Context,
    config: &transactions::Config<'_>,
    signed: &[SignedTransaction<Transaction>],
    step: &J,
    fees: u64,
    projected_root: &J,
) -> u64 {
    let after = execute_step(state, context, config, signed, step, fees, snapshot);
    assert_eq!(state.roots().hash().0, key(projected_root));
    if let Some(accounts) = step.get("accounts") {
        check_accounts(state, accounts);
    }
    after
}

fn execute_step<S: std::fmt::Debug + PartialEq>(
    state: &mut Trees,
    context: &Context,
    config: &transactions::Config<'_>,
    signed: &[SignedTransaction<Transaction>],
    step: &J,
    fees: u64,
    capture: impl Fn(&Trees) -> S,
) -> u64 {
    let gas = step["gas"].as_array().unwrap();
    assert_eq!(gas.len(), signed.len());
    let total = gas.iter().map(|v| v.as_u64().unwrap()).sum::<u64>();
    let before = capture(state);
    let err = batch::apply_micro(
        signed,
        state,
        context,
        config,
        (total - 1).into(),
        fees.into(),
    )
    .unwrap_err();
    assert_eq!(err.index, signed.len() - 1);
    assert!(matches!(err.failure, batch::Failure::GasLimitExceeded));
    assert_eq!(capture(state), before);

    let result =
        batch::apply_micro(signed, state, context, config, total.into(), fees.into()).unwrap();
    let after = fees + step["fees"].as_u64().unwrap();
    assert_eq!(result.fees, after.into());
    let txs = result.transactions;
    assert_eq!(txs.remaining_gas, Some(0.into()));
    assert!(txs.rejected.is_empty());
    assert_eq!(txs.accepted.len(), signed.len());
    let mut calls = step
        .get("calls")
        .map(|v| v.as_array().unwrap().iter().peekable());
    for (j, (index, receipt)) in txs.accepted.iter().enumerate() {
        assert_eq!(*index, j);
        assert_eq!(receipt.gas, number(&gas[j]));
        assert_eq!(receipt.transaction_hash, Some(signed[j].hash()));
        let expected_call = if let Some(calls) = calls.as_mut() {
            calls.next_if(|call| call["index"].as_u64() == Some(j as u64))
        } else {
            step.get("call").filter(|_| {
                step.get("index")
                    .is_none_or(|i| i.as_u64() == Some(j as u64))
            })
        };
        assert_eq!(receipt.call.is_some(), expected_call.is_some());
        if let Some(call) = &receipt.call {
            let expected = expected_call.unwrap();
            if let Some(status) = expected.get("return_type") {
                use ae_state::calls::ReturnType;
                let actual = match call.return_type {
                    ReturnType::Ok => "ok",
                    ReturnType::Error => "error",
                    ReturnType::Revert => "revert",
                };
                assert_eq!(actual, status.as_str().unwrap());
            }
            assert_eq!(call.gas_used, number(&expected["gas_used"]));
            assert_eq!(
                call.return_value,
                api::decode_as(
                    ApiType::ContractBytearray,
                    expected["return_value"].as_str().unwrap()
                )
                .unwrap()
            );
            assert_eq!(call.serialize().unwrap(), bytes(&expected["serialized"]));
        }
    }
    assert!(calls.is_none_or(|mut rest| rest.next().is_none()));
    let events = txs
        .events
        .iter()
        .map(historical_event::event)
        .collect::<Vec<_>>();
    assert_eq!(json!(events), step["events"]);
    after
}

// Headers, signed bodies and account checkpoints come from mainnet. Erlang
// supplies roots for just the touched accounts and a projected MapTest store.
// The historical receipt cannot identify the map count or the preexisting rows.
#[test]
fn lima_signed_generations_match_account_checkpoints_across_projected_stores() {
    let generations: J =
        serde_json::from_str(include_str!("../fixtures/lima_account_checkpoints.json")).unwrap();
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut counts = (0, 0, 0, 0);
        for generation in generations.as_array().unwrap() {
            let mut row = generation["context"].clone();
            let key_hash = key(&row["key_hash"]);
            let mut parent = key_hash;
            let mut state = trees(&generation["initial"]);
            check_accounts(&state, &generation["opening"]);
            counts.2 += 1;
            let mut fees = 0;
            for step in generation["blocks"].as_array().unwrap() {
                let header =
                    Header::decode(&bytes(&step["header"]), HeaderMode::ProofOfWork).unwrap();
                let hash = header.hash().unwrap().0;
                let Header::Micro(micro) = header else {
                    panic!("expected micro header")
                };
                assert_eq!(micro.common.height, row["height"].as_u64().unwrap());
                assert_eq!(micro.common.version, 4);
                assert_eq!(micro.common.previous_key_hash, key_hash);
                assert_eq!(micro.common.previous_hash, parent);
                parent = hash;
                row["time"] = json!(micro.time);
                let signed = decode_body(step, &micro);
                fees = with_config(&row, profile, |context, config| {
                    if let Some(alternatives) = step.get("alternatives") {
                        assert_eq!(signed.len(), 1);
                        assert_eq!(step["call"]["gas_used"], 1608);
                        let mut initial = snapshot(&state);
                        let mut seen = std::collections::HashSet::from([state.roots().hash().0]);
                        for alt in alternatives.as_array().unwrap() {
                            initial["contracts"] = alt["contracts"].clone();
                            initial["state_root"] = alt["state_root"].clone();
                            let mut other = trees(&initial);
                            assert!(seen.insert(other.roots().hash().0));
                            apply_step(
                                &mut other,
                                context,
                                &config,
                                &signed,
                                step,
                                fees,
                                &alt["root"],
                            );
                            counts.3 += 1;
                        }
                    }
                    apply_step(
                        &mut state,
                        context,
                        &config,
                        &signed,
                        step,
                        fees,
                        &step["root"],
                    )
                });
                counts.0 += 1;
                counts.1 += signed.len();
                counts.2 += usize::from(step.get("accounts").is_some());
            }
            assert_eq!(
                parent.as_slice(),
                api::decode_as(
                    ApiType::MicroBlockHash,
                    generation["next_parent"].as_str().unwrap()
                )
                .unwrap()
            );
        }
        assert_eq!(counts, (105, 166, 10, 3));
    }
}
