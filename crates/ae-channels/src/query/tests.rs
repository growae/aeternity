use super::*;
use serde_json::{Value, json};
fn key(n: u8) -> [u8; 32] {
    let mut k = [0; 32];
    k[31] = n;
    k
}
fn public(v: &Value) -> AccountPublicKey {
    AccountPublicKey(
        hex::decode(v.as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
}
fn value(result: Result<Reply, Error>) -> Value {
    match result {
        Ok(Reply::Round(n)) => json!(n.to_u64().unwrap()),
        Ok(Reply::Balances(pairs)) => json!(
            pairs
                .into_iter()
                .map(|(k, n)| json!([hex::encode(k.0), n.to_u64().unwrap()]))
                .collect::<Vec<_>>()
        ),
        Ok(Reply::OffchainState(s)) => json!(s),
        Ok(Reply::Contract { contract, store }) => {
            json!({"record":hex::encode(contract.serialize().unwrap()),"store":store.into_iter().map(|(k,v)|vec![hex::encode(k),hex::encode(v)]).collect::<Vec<_>>()})
        }
        Ok(Reply::ContractCall(call)) => json!(hex::encode(call.serialize().unwrap())),
        Ok(Reply::Poi(bytes)) => json!(hex::encode(bytes)),
        Err(Error::NoState) => json!({"error":"no_state"}),
        Err(Error::NotFound) => json!({"error":"not_found"}),
        Err(Error::CallNotFound) => json!({"error":"call_not_found"}),
        e => panic!("unexpected query {e:?}"),
    }
}
#[test]
fn original_queries_pruning_and_log_control_match_seventeen_native_phases() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_queries.json"
    ))
    .unwrap();
    check(fixture, 374);
}
#[test]
fn restored_queries_and_local_controls_match_both_original_handshake_states() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_restored_queries.json"
    ))
    .unwrap();
    check(fixture, 44);
}
fn check(fixture: Value, count: usize) {
    let a = public(&fixture["initiator"]);
    let b = public(&fixture["responder"]);
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), count);
    for row in rows {
        let phase = row["phase"].as_str().unwrap();
        let name = row["request"].as_str().unwrap();
        let mut state = State::deserialize(
            &hex::decode(row["state"].as_str().unwrap()).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let request = match name {
            "round" => Request::Round,
            "balances" => Request::Balances(vec![b, AccountPublicKey(key(99)), a, b]),
            "state" => Request::OffchainState,
            "contract" => Request::Contract(key(21)),
            "missing_contract" => Request::Contract(key(99)),
            "call" | "missing_call" => Request::ContractCall {
                contract: key(21),
                caller: a,
                round: if name == "call" { 2.into() } else { 3.into() },
            },
            "poi" => Request::Poi(vec![ProofKey::Account(a)]),
            "missing_poi" => Request::Poi(vec![ProofKey::Account(AccountPublicKey(key(99)))]),
            "prune" | "keep" => Request::Round,
            _ => panic!("query name"),
        };
        let expected = &row["result"];
        match admission(phase, &request) {
            Admission::NotReady => assert_eq!(
                expected["reply"],
                json!({"error":"not_ready"}),
                "{phase}/{name}"
            ),
            Admission::UnknownRequest => assert_eq!(
                expected["reply"],
                json!({"error":"unknown_request"}),
                "{phase}/{name}"
            ),
            Admission::Postpone => assert_eq!(expected["postpone"], true, "{phase}/{name}"),
            Admission::Ready => {
                let actual = match name {
                    "prune" => {
                        state.prune_calls();
                        json!("ok")
                    }
                    "keep" => {
                        let mut log = crate::client::window::Window::<u8>::new(64).unwrap();
                        log.change_keep(0).unwrap();
                        assert_eq!(expected["keep"], log.keep());
                        json!("ok")
                    }
                    _ => value(read(&state, &request, 1 << 20)),
                };
                assert_eq!(actual, expected["reply"], "{phase}/{name}/{}", row["mode"]);
                assert_eq!(
                    hex::encode(state.serialize(Default::default()).unwrap()),
                    expected["after_state"]
                );
            }
        }
    }
}
#[test]
fn query_budgets_allow_retry_without_mutating_state_or_converting_capacity_to_missing() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_queries.json"
    ))
    .unwrap();
    let row = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["mode"] == "enriched")
        .unwrap();
    let state = State::deserialize(
        &hex::decode(row["state"].as_str().unwrap()).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let before = state.serialize(Default::default()).unwrap();
    for request in [
        Request::OffchainState,
        Request::Contract(key(21)),
        Request::Poi(vec![ProofKey::Account(public(&fixture["initiator"]))]),
    ] {
        assert!(
            matches!(read(&state, &request, 1), Err(Error::Capacity)),
            "{request:?}"
        );
        assert!(read(&state, &request, 1 << 20).is_ok());
    }
    let Reply::Contract { contract, store } =
        read(&state, &Request::Contract(key(21)), 1 << 20).unwrap()
    else {
        panic!()
    };
    let raw_limit = 512
        + contract.serialize().unwrap().len()
        + store.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>();
    assert!(matches!(
        read(&state, &Request::Contract(key(21)), raw_limit),
        Err(Error::Capacity)
    ));
    let Reply::ContractCall(call) = read(
        &state,
        &Request::ContractCall {
            contract: key(21),
            caller: public(&fixture["initiator"]),
            round: 2.into(),
        },
        1 << 20,
    )
    .unwrap() else {
        panic!()
    };
    assert!(!call.log.is_empty());
    let raw_limit = call.serialize().unwrap().len() + 512;
    assert!(matches!(
        read(
            &state,
            &Request::ContractCall {
                contract: key(21),
                caller: public(&fixture["initiator"]),
                round: 2.into()
            },
            raw_limit
        ),
        Err(Error::Capacity)
    ));
    assert_eq!(before, state.serialize(Default::default()).unwrap());
}
