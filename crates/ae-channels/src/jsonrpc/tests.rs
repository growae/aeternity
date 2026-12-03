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
