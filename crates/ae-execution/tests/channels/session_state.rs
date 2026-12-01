use super::*;
use ae_execution::channels::state::{self, Error as StateError, Execution, Initial, State};
use ae_state::transport;
use ae_tx::{
    CanonicalTransaction, TransactionLeaf, TransactionLimits,
    channels::{Operation, Update},
};

static SESSION: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../fixtures/erlang_channel_session_state.json"
    ))
    .unwrap()
});
fn key(n: u8) -> AccountPublicKey {
    let mut key = [0; 32];
    key[31] = n;
    AccountPublicKey(key)
}
fn base() -> State {
    State::new(&Initial {
        initiator: key(1),
        responder: key(2),
        initiator_amount: 100.into(),
        responder_amount: 50.into(),
        push_amount: 7.into(),
    })
    .unwrap()
}
fn decode(s: &str) -> state::Signed {
    SignedTransaction::decode(&hex::decode(s).unwrap()).unwrap()
}
fn restore(v: &J) -> State {
    State::deserialize(
        &hex::decode(v["bytes"].as_str().unwrap()).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
}
fn status<T>(r: Result<T, StateError>) -> String {
    match r {
        Ok(_) => "ok".into(),
        Err(StateError::Rejected(e)) => format!("error:{e}"),
        Err(StateError::Native(
            "not_mutually_signed_assertion" | "invalid_previous_round_assertion",
        )) => "native:false_assertion".into(),
        Err(StateError::Native(e)) => format!("native:{e}"),
        Err(StateError::Execution(e)) => match *e {
            Error::Channel(e) => match *e {
                ChannelError::Native(NativeFailure::OffchainUpdate(reason)) => {
                    format!("native:off_chain_update_error:{reason}")
                }
                e => panic!("unexpected channel error: {e:?}"),
            },
            e => panic!("unexpected execution error: {e:?}"),
        },
        Err(e) => panic!("unexpected state error: {e:?}"),
    }
}
fn snapshot(s: &State) -> J {
    json!({"bytes": hex::encode(s.serialize(Default::default()).unwrap()), "hash":hex::encode(s.hash().0),
        "client": s.serialize_for_client(Default::default()).unwrap(),
        "balances": ([1,2,3].map(|k| s.balance(key(k)).unwrap().map(|n| num_bigint::BigUint::from_bytes_be(n.as_bytes()).to_string()))),
        "latest":status(s.latest_signed()),"half":status(s.latest_half_signed())})
}
fn check(s: &State, expected: &J) {
    assert_eq!(&snapshot(s), expected);
    assert_eq!(snapshot(&restore(expected)), *expected);
}

#[test]
fn original_session_initial_balances_and_complete_state_serialization() {
    assert_eq!(SESSION["initial"].as_array().unwrap().len(), 12);
    for r in SESSION["initial"].as_array().unwrap() {
        let amount = |k: &str| Unsigned::from_decimal(r[k].as_str().unwrap()).unwrap();
        let s = State::new(&Initial {
            initiator: key(1),
            responder: key(r["responder"].as_u64().unwrap() as u8),
            initiator_amount: amount("initiator_amount"),
            responder_amount: amount("responder_amount"),
            push_amount: amount("push"),
        })
        .unwrap();
        check(&s, &r["state"]);
    }
}

#[test]
fn original_session_authentication_counts_pending_stable_and_fallback_states() {
    let network = NetworkProfile::mainnet();
    let config = Config::primitives(&network);
    let context = Context::transaction(50, Protocol::Ceres);
    let initial = base();
    let exec = Execution {
        onchain: initial.trees(),
        context: &context,
        reserve: &7.into(),
        config: &config,
    };
    assert_eq!(SESSION["auth"].as_array().unwrap().len(), 56);
    for r in SESSION["auth"].as_array().unwrap() {
        let signed = decode(r["signed"].as_str().unwrap());
        let mut state = base();
        assert_eq!(status(state.check_initial(&signed)), r["initial"]);
        assert_eq!(
            status(state.check_reestablish(&signed)),
            r["empty_reestablish"]
        );
        assert_eq!(state::mutually_signed(&signed), r["auth_count"] == 2);
        state.set_half_signed(signed.clone());
        check(&state, &r["half"]);
        let mut empty_set = state.clone();
        empty_set
            .set_signed(signed.clone(), &[], false, &exec)
            .unwrap();
        assert_eq!(
            hex::encode(empty_set.serialize(Default::default()).unwrap()),
            r["set_empty_bytes"]
        );
        if r.get("stable").is_some() {
            let mut counted = state.clone();
            let before = snapshot(&counted);
            let result = counted.set_signed(signed.clone(), &[], true, &exec);
            if result.is_err() {
                assert_eq!(snapshot(&counted), before);
            }
            assert_eq!(status(result), r["checked_set"]);
            state.set_signed(signed.clone(), &[], false, &exec).unwrap();
            check(&state, &r["stable"]);
            assert_eq!(status(state.check_reestablish(&signed)), r["reestablish"]);
            assert!(state.is_latest_signed(&signed));
            assert_eq!(state.latest_signed().unwrap().0, 1.into());
            state.set_half_signed(signed);
            assert_eq!(state.fallback().unwrap(), 1.into());
            check(&state, &r["fallback"]);
        }
    }
}

#[test]
fn original_session_updates_candidate_bytes_historical_versions_and_rollback() {
    let network = NetworkProfile::mainnet();
    let config = Config::primitives(&network);
    let base = base();
    assert_eq!(SESSION["updates"].as_array().unwrap().len(), 8);
    for r in SESSION["updates"].as_array().unwrap() {
        let protocol = Protocol::try_from(r["protocol"].as_u64().unwrap() as u32).unwrap();
        let context = Context::transaction(50, protocol);
        let exec = Execution {
            onchain: base.trees(),
            context: &context,
            reserve: &7.into(),
            config: &config,
        };
        let mut state = restore(&r["initial"]);
        for step in r["steps"].as_array().unwrap() {
            let updates = step["updates"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| Update::decode(&hex::decode(v.as_str().unwrap()).unwrap()).unwrap())
                .collect::<Vec<_>>();
            let before = snapshot(&state);
            let (tx, results) = state
                .make_update(&updates, key(9).0, protocol, &exec)
                .unwrap();
            assert_eq!(hex::encode(tx.encode()), step["candidate"]);
            assert_eq!(
                results.len(),
                step["result_count"].as_u64().unwrap() as usize
            );
            assert!(results.iter().all(Option::is_none));
            assert_eq!(snapshot(&state), before);
            let signed = decode(step["signed"].as_str().unwrap());
            state
                .check_update(&signed, &updates, key(9).0, protocol, &exec)
                .unwrap();
            for case in step["checks"].as_array().unwrap() {
                assert_eq!(
                    status(state.check_update(
                        &decode(case["signed"].as_str().unwrap()),
                        &updates,
                        key(9).0,
                        protocol,
                        &exec
                    )),
                    case["result"]
                );
            }
            let Operation::Offchain {
                updates: old_updates,
                state_hash,
                ..
            } = tx.operation().clone()
            else {
                panic!()
            };
            let other = ae_tx::ChannelTransaction::new(
                Operation::Offchain {
                    channel: key(99).0,
                    updates: old_updates,
                    state_hash,
                },
                tx.nonce().clone(),
                0.into(),
                0.into(),
                Default::default(),
            )
            .unwrap();
            let other = SignedTransaction::new(
                Transaction::new(TransactionLeaf::Channel(Box::new(other))),
                vec![],
            );
            assert_eq!(
                status(state.check_update(&other, &updates, key(9).0, protocol, &exec)),
                step["different_channel_check"]
            );
            state.set_half_signed(signed.clone());
            state.set_signed(signed, &updates, true, &exec).unwrap();
            check(&state, &step["state"]);
        }
        let bad = [
            Update::Transfer {
                from: key(1),
                to: key(2),
                amount: 1.into(),
            },
            Update::Withdraw {
                to: key(2),
                amount: 10000.into(),
            },
        ];
        let before = snapshot(&state);
        assert_eq!(
            status(state.make_update(&bad, key(9).0, protocol, &exec)),
            r["failed"]
        );
        let signed = state.latest_signed().unwrap().1.clone();
        assert_eq!(
            status(state.set_signed(signed, &bad, true, &exec)),
            r["failed"]
        );
        assert_eq!(snapshot(&state), before);
        check(&state, &r["after_failed"]);
    }
}

#[test]
fn original_session_all_channel_authentication_kinds_and_duplicate_signatures() {
    let network = NetworkProfile::mainnet();
    let config = Config::primitives(&network);
    let base = base();
    let context = Context::transaction(50, Protocol::Ceres);
    let exec = Execution {
        onchain: base.trees(),
        context: &context,
        reserve: &7.into(),
        config: &config,
    };
    assert_eq!(SESSION["checks"].as_array().unwrap().len(), 364);
    for case in SESSION["checks"].as_array().unwrap() {
        let tx = decode(case["signed"].as_str().unwrap());
        let mut state = base.clone();
        assert_eq!(status(state.check_initial(&tx)), case["initial"]);
        assert_eq!(status(state.check_reestablish(&tx)), case["reestablish"]);
        assert_eq!(
            state::mutually_signed(&tx),
            case["reestablish"] == "error:not_latest_state"
        );
        state.set_signed(tx.clone(), &[], false, &exec).unwrap();
        let bytes = state.serialize(Default::default()).unwrap();
        assert_eq!(hex::encode(&bytes), case["set_empty_bytes"]);
        state.set_half_signed(tx);
        state.fallback_to_stable().unwrap();
        assert_eq!(state.serialize(Default::default()).unwrap(), bytes);
        assert_eq!(
            State::deserialize(&bytes, Default::default(), Default::default())
                .unwrap()
                .serialize(Default::default())
                .unwrap(),
            bytes
        );
    }
}

#[test]
fn original_session_aevm_fate_call_history_survives_rounds_and_prunes_separately() {
    use super::wrapped::{aevm, environment, otp_order, vm};
    let network = NetworkProfile::mainnet();
    let vm = vm();
    let env = environment();
    let order = otp_order::profile(&SESSION["profile"]);
    let overrides = ae_vm_fate::maps::listing::Overrides::default();
    let fate = ae_execution::contracts::fate::Config {
        control: None,
        context: &vm,
        order: &order,
        overrides: &overrides,
        environment: &env,
        history: Default::default(),
        auth_tx: None,
        metering_floor: None,
        diagnostic_profile: ae_vm_fate::diagnostic::Profile::Test,
    };
    let aevm = aevm();
    let config = Config {
        fate: Some(&fate),
        aevm: Some(&aevm),
        ..Config::primitives(&network)
    };
    let base = base();
    assert_eq!(SESSION["vms"].as_array().unwrap().len(), 7);
    for row in SESSION["vms"].as_array().unwrap() {
        let protocol = Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
        let context = Context::transaction(50, protocol);
        let exec = Execution {
            onchain: base.trees(),
            context: &context,
            reserve: &7.into(),
            config: &config,
        };
        let mut state = restore(&row["initial"]);
        for step in row["steps"].as_array().unwrap() {
            let updates = step["updates"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| Update::decode(&hex::decode(v.as_str().unwrap()).unwrap()).unwrap())
                .collect::<Vec<_>>();
            let before = snapshot(&state);
            let (tx, results) = state
                .make_update(&updates, key(9).0, protocol, &exec)
                .unwrap();
            assert_eq!(
                hex::encode(tx.encode()),
                step["candidate"],
                "protocol {protocol:?}, VM {}",
                row["vm"]
            );
            assert_eq!(
                results.len(),
                step["result_count"].as_u64().unwrap() as usize
            );
            assert_eq!(snapshot(&state), before);
            for case in step["checks"].as_array().unwrap() {
                assert_eq!(
                    status(state.check_update(
                        &decode(case["signed"].as_str().unwrap()),
                        &updates,
                        key(9).0,
                        protocol,
                        &exec
                    )),
                    case["result"]
                );
            }
            let signed = decode(step["signed"].as_str().unwrap());
            state
                .check_update(&signed, &updates, key(9).0, protocol, &exec)
                .unwrap();
            state.set_signed(signed, &updates, true, &exec).unwrap();
            check(&state, &step["state"]);
        }
        let contract: [u8; 32] = hex::decode(row["contract"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        for (i, expected) in row["calls"].as_array().unwrap().iter().enumerate() {
            let call = state
                .contract_call(contract, key(1), &((i + 2) as u64).into())
                .unwrap()
                .unwrap();
            assert_eq!(hex::encode(call.serialize().unwrap()), *expected);
        }
        assert!(state.trees().calls.root_hash().is_none());
        assert!(state.calls().root_hash().is_some());
        let hash = state.hash();
        state.prune_calls();
        assert_eq!(state.hash(), hash);
        check(&state, &row["pruned"]);
        assert!(
            state
                .contract_call(contract, key(1), &2.into())
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn interrupted_session_update_keeps_trees_calls_and_pending_signature() {
    let network = NetworkProfile::mainnet();
    let control = ae_types::work::Control::new(|| false);
    let config = Config {
        control: Some(&control),
        ..Config::primitives(&network)
    };
    let context = Context::transaction(50, Protocol::Ceres);
    let base = base();
    let exec = Execution {
        onchain: base.trees(),
        context: &context,
        reserve: &7.into(),
        config: &config,
    };
    let row = &SESSION["updates"][5];
    let mut state = restore(&row["initial"]);
    let signed = decode(row["steps"][0]["signed"].as_str().unwrap());
    state.set_half_signed(signed.clone());
    let before = snapshot(&state);
    control.cancel();
    let updates = [Update::Transfer {
        from: key(1),
        to: key(2),
        amount: 1.into(),
    }];
    for result in [
        state
            .make_update(&updates, key(9).0, Protocol::Ceres, &exec)
            .map(|_| ()),
        state.set_signed(signed, &updates, true, &exec),
    ] {
        assert!(matches!(result,Err(StateError::Execution(e)) if matches!(*e,Error::Interrupted)));
    }
    assert_eq!(snapshot(&state), before);
}

#[test]
fn session_state_resource_limits_and_missing_proofs_do_not_publish_changes() {
    let state = base();
    let before = snapshot(&state);
    let bytes = state.serialize(Default::default()).unwrap();
    let limits = transport::Limits {
        max_input_bytes: bytes.len() - 1,
        ..Default::default()
    };
    assert!(matches!(
        state.serialize(limits),
        Err(StateError::Transport(transport::Error::ResourceLimit))
    ));
    assert!(matches!(
        State::deserialize(
            &bytes,
            transport::Config {
                limits,
                ..Default::default()
            },
            TransactionLimits::default()
        ),
        Err(StateError::Rlp(ae_codec::rlp::DecodeError::ResourceLimit))
    ));
    let proof = state
        .proof(
            &[
                state::ProofKey::Account(key(1)),
                state::ProofKey::Account(key(2)),
            ],
            Default::default(),
        )
        .unwrap();
    assert_eq!(proof.hash(), state.hash());
    assert!(matches!(
        state.proof(
            &[
                state::ProofKey::Account(key(1)),
                state::ProofKey::Account(key(3))
            ],
            Default::default()
        ),
        Err(StateError::Transport(transport::Error::NotPresent))
    ));
    assert_eq!(snapshot(&state), before);
}
