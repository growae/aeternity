use super::*;
use serde_json::json;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_jsonrpc.json"
    ))
    .unwrap()
}
fn json_term(value: &Value) -> Value {
    match value {
        Value::String(s) => json!({"bin":hex::encode(s)}),
        Value::Number(n) => {
            if let Some(n) = params::integer(value, false) {
                json!({"int":n.to_string()})
            } else {
                json!({"float":n})
            }
        }
        Value::Bool(b) => json!({"atom":b.to_string()}),
        Value::Null => json!({"atom":"null"}),
        Value::Array(a) => Value::Array(a.iter().map(json_term).collect()),
        Value::Object(m) => {
            json!({"map":m.iter().map(|(k,v)|(k.clone(),json_term(v))).collect::<Map<_,_>>()})
        }
    }
}
fn argument(arg: &Argument) -> Value {
    match arg {
        Argument::Integer(n) => json!({"int":n.to_string()}),
        Argument::Binary(b) => json!({"bin":hex::encode(b)}),
        Argument::Atom(a) => json!({"atom":a}),
        Argument::Json(v) => json_term(v),
        Argument::List(a) => Value::Array(a.iter().map(argument).collect()),
        Argument::Tuple(a) => json!({"tuple":a.iter().map(argument).collect::<Vec<_>>()}),
        Argument::Options(o) => {
            json!({"map":o.iter().map(|(k,v)|((*k).into(),argument(v))).collect::<Map<_,_>>()})
        }
        Argument::Signed(s) => json!({"signed":hex::encode(s.encode())}),
    }
}
// The reference records dispatch into a controlled actor, not a running node.
// Use the same declared backend results to isolate protocol behavior.
fn backend(method: Method) -> Outcome {
    let message = match method {
        Method::History => Some(Message::new("history", Some("fetch"), Some(json!([])))),
        Method::Balances => Some(Message::new("get", Some("balances"), Some(json!([])))),
        Method::PruneCalls => Some(Message::new("calls_pruned", None, None)),
        Method::ContractCall => return Outcome::Error(Error::atom("call_not_found")),
        Method::Contract | Method::Poi | Method::DryRun => {
            return Outcome::Error(Error::atom("not_found"));
        }
        // The native get_offchain_state clause expects {ok,State}; the stub's
        // error tuple raises a caught match exception and yields no reply.
        _ => None,
    };
    match message {
        Some(mut m) => {
            m.reply = true;
            Outcome::Reply(m)
        }
        None => Outcome::NoReply,
    }
}
#[test]
fn original_jsonrpc_dispatch_arguments_and_complete_frame_replies() {
    let data = fixture();
    let mut methods = std::collections::BTreeSet::new();
    for row in data["frames"].as_array().unwrap() {
        let mut calls = Vec::new();
        let mut outcomes = Vec::new();
        let parsed = unpack(
            row["raw"].as_str().unwrap().as_bytes(),
            jsx::Limits {
                bytes: 1 << 20,
                string_bytes: 1 << 20,
                ..Default::default()
            },
        )
        .unwrap();
        let result = if let Some(requests) = parsed {
            for req in &requests {
                outcomes.push(match decode(req) {
                    Action::Invoke(call)=>{
                        methods.insert(call.method.name());
                        calls.push(json!({"method":call.method.name(),"arguments":call.arguments.iter().map(argument).collect::<Vec<_>>()}));
                        backend(call.method)
                    }
                    Action::Reply(m)=>Outcome::Reply(m),Action::Error(e)=>Outcome::Error(e),Action::NoReply=>Outcome::NoReply,
                });
            }
            finish(&requests, &outcomes, row["channel"].as_str()).unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        assert_eq!(
            Value::Array(calls),
            row["calls"],
            "dispatch: {} / {}",
            row["name"],
            row["raw"]
        );
        assert_eq!(
            result, row["result"],
            "reply: {} / {}",
            row["name"], row["raw"]
        );
    }
    assert_eq!(methods.len(), 24);
}
#[test]
fn original_error_envelopes_keep_native_missing_and_unmapped_cases() {
    for row in fixture()["errors"].as_array().unwrap() {
        let r = &row["reason"];
        let reason = if let Some(atom) = r.as_str() {
            Error::atom(atom)
        } else if let Some(b) = r.get("broken") {
            Error::Broken(
                b.as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().into())
                    .collect(),
            )
        } else {
            Error::field(r["field"].as_str().unwrap(), r["reason"].as_str().unwrap())
        };
        assert_eq!(
            error_response(&reason, row["request"].as_object(), row["channel"].as_str())
                .unwrap_or(Value::Null),
            row["result"],
            "{row}"
        );
    }
}
#[test]
fn frame_limits_are_distinct_from_silent_native_parse_failures() {
    assert!(matches!(
        unpack(
            b"{}",
            jsx::Limits {
                bytes: 1,
                ..Default::default()
            }
        ),
        Err(jsx::Error::Limit("bytes"))
    ));
    assert_eq!(unpack(b"{", Default::default()), Ok(None));
    assert_eq!(unpack(b"{}", Default::default()), Ok(None));
    let bad=b"[{\"jsonrpc\":\"2.0\",\"method\":\"channels.system\",\"params\":{\"action\":\"stop\"}},{}]";
    assert_eq!(unpack(bad, Default::default()), Ok(None));
}

#[test]
fn original_reply_callbacks_and_wire_values_for_all_short_batches() {
    // OTP sc_ws_api:process_from_client/4 with local reply/3 and notify/2
    // entry tracing. Each symbol selects one complete request from inputs.
    let reference: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_reply_steps.json"
    ))
    .unwrap();
    let mut batches = std::collections::BTreeSet::new();
    assert_eq!(reference["inputs"].as_object().unwrap().len(), 6);
    for row in reference["cases"].as_array().unwrap() {
        let names = row["name"].as_array().unwrap();
        assert!(names.len() <= 3 && batches.insert(row["name"].to_string()));
        let batch: Vec<_> = names
            .iter()
            .map(|name| &reference["inputs"][name.as_str().unwrap()])
            .collect();
        let bytes = serde_json::to_vec(&batch).unwrap();
        let requests = unpack(&bytes, Default::default()).unwrap().unwrap();
        let outcomes: Vec<_> = requests
            .iter()
            .map(|request| match decode(request) {
                Action::Reply(message) => Outcome::Reply(message),
                Action::Error(error) => Outcome::Error(error),
                Action::NoReply => Outcome::NoReply,
                Action::Invoke(_) => panic!("unexpected actor dispatch in {row}"),
            })
            .collect();

        let mut observed = Vec::new();
        let result = finish_observed(&requests, &outcomes, None, |step| {
            observed.push(match step {
                ReplyStep::NoReply => json!(["reply", "no_reply"]),
                ReplyStep::List => json!(["reply", "list"]),
                ReplyStep::Item {
                    index,
                    error,
                    has_id,
                } => {
                    assert_eq!(has_id, requests[index].contains_key("id"));
                    let kind = if error { "error" } else { "item" };
                    json!(["reply", kind])
                }
                ReplyStep::Notify { action, tag } => json!(["notify", action, tag]),
            });
        });
        let (dispatch, callbacks) = row["events"].as_array().unwrap().split_at(requests.len());
        assert!(dispatch.iter().all(|step| step == "process_request"));
        assert_eq!(observed, callbacks, "{row}");
        assert_eq!(result.unwrap_or(Value::Null), row["result"], "{row}");
    }
    assert_eq!(batches.len(), 1 + 6 + 36 + 216);
}

#[test]
fn optional_hash_diagnostics_distinguish_wrong_type_and_bad_encoding() {
    use ae_codec::api::{ApiType, encode};

    let account = encode(ApiType::AccountPubkey, &[1; 32]);
    let contract = encode(ApiType::ContractPubkey, &[2; 32]);
    let code = encode(ApiType::ContractBytearray, &[3]);
    let call = json!({"contract_id":contract,"abi_version":3,"amount":1,"call_data":code});
    for (method, field, mut params) in [
        ("channels.message", "from", json!({"to":account,"info":"x"})),
        ("channels.deposit", "block_hash", json!({"amount":1})),
        ("channels.withdraw", "block_hash", json!({"amount":1})),
        (
            "channels.update.new",
            "block_hash",
            json!({"from":account,"to":account,"amount":1}),
        ),
        (
            "channels.update.new_contract",
            "block_hash",
            json!({"vm_version":5,"abi_version":3,"deposit":0,"code":code,"call_data":code}),
        ),
        ("channels.update.call_contract", "block_hash", call.clone()),
        ("channels.dry_run.call_contract", "block_hash", call),
    ] {
        for value in [
            json!(null),
            json!(false),
            json!(0),
            json!(1.5),
            json!([]),
            json!({}),
            json!(""),
            json!("bad"),
        ] {
            let reason = if value.is_string() {
                "broken_encoding"
            } else {
                "invalid"
            };
            params[field] = value;
            let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
            let request = request.as_object().unwrap();
            let Action::Error(error) = decode(request) else {
                panic!("expected a parameter error for {request:?}");
            };
            assert_eq!(error, Error::field(field, reason), "{request:?}");
            assert_eq!(
                error_response(&error, Some(request), None).unwrap()["error"]["code"],
                -32603
            );
        }
    }
}
