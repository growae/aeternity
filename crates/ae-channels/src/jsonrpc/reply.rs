use super::*;
use serde_json::json;

#[derive(Debug, Clone)]
pub struct Message {
    pub action: String,
    pub tag: Option<String>,
    pub reply: bool,
    pub payload: Option<Value>,
    pub channel_id: Option<Value>,
}
impl Message {
    pub fn new(action: impl Into<String>, tag: Option<&str>, payload: Option<Value>) -> Self {
        Self {
            action: action.into(),
            tag: tag.map(str::to_owned),
            payload,
            reply: false,
            channel_id: None,
        }
    }
    fn method(&self) -> String {
        let mut method = format!("channels.{}", self.action);
        if let Some(tag) = &self.tag
            && tag != "none"
        {
            method.push('.');
            method.push_str(tag);
        }
        if self.reply {
            method.push_str(".reply");
        }
        method
    }
    fn result(&self) -> Value {
        if let Some(payload) = &self.payload {
            let mut payload = payload.clone();
            if let Value::Object(map) = &mut payload
                && !map.contains_key("channel_id")
                && let Some(id) = &self.channel_id
            {
                map.insert("channel_id".into(), id.clone());
            }
            return payload;
        }
        let mut map = Map::from_iter([("action".into(), Value::String(self.action.clone()))]);
        if let Some(tag) = &self.tag {
            map.insert("tag".into(), Value::String(tag.clone()));
        }
        if let Some(id) = &self.channel_id {
            map.insert("channel_id".into(), id.clone());
        }
        Value::Object(map)
    }
}
#[derive(Debug, Clone)]
pub enum Outcome {
    NoReply,
    Reply(Message),
    Error(Error),
}
pub fn notify(message: &Message, channel: Option<&str>) -> Value {
    json!({"jsonrpc":"2.0","version":1,"method":message.method(),"params":{"data":message.result(),"channel_id":channel}})
}
fn response(message: &Message, request: &Map<String, Value>, channel: Option<&str>) -> Value {
    if let Some(id) = request.get("id") {
        json!({"jsonrpc":"2.0","version":1,"id":id,"channel_id":channel,"result":message.result()})
    } else {
        notify(message, channel)
    }
}
// A formatter exception aborts the native frame after callbacks have run.
// In particular broken_encoding(tx_hash) has no native code mapping.
pub fn error_response(
    error: &Error,
    request: Option<&Map<String, Value>>,
    channel: Option<&str>,
) -> Option<Value> {
    let (code, data): (i32, Vec<i32>) = match error {
        Error::Atom(atom) => match atom.as_str() {
            "parse_error" => (-32700, vec![]),
            "invalid_request" => (-32000, vec![]),
            "unhandled" => (-32601, vec![]),
            "not_found" => (3, vec![100]),
            "broken_encoding" | "broken_code" => (3, vec![104]),
            "value_too_low" => (3, vec![105]),
            "conflict" => (3, vec![107]),
            "not_ready" => (3, vec![108]),
            "insufficient_balance" => (3, vec![1001]),
            "negative_amount" => (3, vec![1002]),
            "invalid_pubkeys" => (3, vec![1003]),
            "call_not_found" => (3, vec![1004]),
            "contract_init_failed" => (3, vec![1007]),
            "not_a_number" => (3, vec![1008]),
            "participant_not_found" => (3, vec![1011]),
            "not_offchain_tx" => (2, vec![1012]),
            "already_onchain" => (3, vec![1013]),
            "invalid_fsm_id" => (3, vec![1016]),
            "bad_signature" => (3, vec![1017]),
            "not_allowed_now" => (3, vec![1018]),
            "wrong_abi_version" => (3, vec![1019]),
            "wrong_vm_version" => (3, vec![1020]),
            _ => (-32603, vec![]),
        },
        Error::Field { name, reason } if name == "meta" && reason == "invalid" => (3, vec![1014]),
        Error::Field { name, reason } if reason == "missing" => {
            if name != "existing_fsm_id" {
                return None;
            }
            (3, vec![2000])
        }
        Error::Broken(names) => (
            3,
            names
                .iter()
                .map(|name| match name.as_str() {
                    "account" => Some(1005),
                    "contract" => Some(1006),
                    "bytearray" => Some(1009),
                    "transaction" => Some(1010),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?,
        ),
        _ => (-32603, vec![]),
    };
    let mut object = json!({"code":code,"message":message(code)});
    if let Some(request) = request {
        object["request"] = Value::Object(request.clone());
    }
    if !data.is_empty() || matches!(error, Error::Broken(_)) {
        object["data"] = Value::Array(
            data.into_iter()
                .map(|code| json!({"code":code,"message":detail(code)}))
                .collect(),
        );
    }
    Some(
        json!({"jsonrpc":"2.0","version":1,"channel_id":channel,"id":request.and_then(|r|r.get("id")),"error":object}),
    )
}
pub fn finish(
    requests: &[Map<String, Value>],
    outcomes: &[Outcome],
    channel: Option<&str>,
) -> Option<Value> {
    finish_observed(requests, outcomes, channel, |_| {})
}

// Entries into sc_ws_api_jsonrpc:reply/3 and notify/2. Keep the original
// request position even when no_reply removes an item from a mixed batch.
#[derive(Debug, Clone, Copy)]
pub enum ReplyStep<'a> {
    NoReply,
    List,
    Item {
        index: usize,
        error: bool,
        has_id: bool,
    },
    Notify {
        action: &'a str,
        tag: Option<&'a str>,
    },
}
pub fn finish_observed(
    requests: &[Map<String, Value>],
    outcomes: &[Outcome],
    channel: Option<&str>,
    mut observe: impl FnMut(ReplyStep<'_>),
) -> Option<Value> {
    if requests.len() != outcomes.len() {
        return None;
    }
    let explicit = outcomes.iter().any(|r| !matches!(r, Outcome::NoReply));
    let mut responses = Vec::new();
    if !explicit {
        observe(ReplyStep::NoReply);
    }
    for (index, (request, outcome)) in requests.iter().zip(outcomes).enumerate() {
        let has_id = request.contains_key("id");
        if matches!(outcome, Outcome::NoReply) && (explicit || !has_id) {
            continue;
        }
        if responses.is_empty() {
            observe(ReplyStep::List);
        }
        // A formatter exception aborts this list here, after all requests ran.
        observe(ReplyStep::Item {
            index,
            error: matches!(outcome, Outcome::Error(_)),
            has_id,
        });
        match outcome {
            Outcome::Reply(message) => {
                if !has_id {
                    observe(ReplyStep::Notify {
                        action: &message.action,
                        tag: message.tag.as_deref(),
                    });
                }
                responses.push(response(message, request, channel));
            }
            Outcome::Error(error) => responses.push(error_response(error, Some(request), channel)?),
            Outcome::NoReply => {
                responses.push(response(
                    &Message::new("", None, Some(json!("ok"))),
                    request,
                    channel,
                ));
            }
        }
    }
    match responses.len() {
        0 => None,
        1 => responses.pop(),
        _ => Some(Value::Array(responses)),
    }
}
fn message(code: i32) -> &'static str {
    match code {
        -32700 => "Parse error",
        -32000 => "Invalid request",
        -32601 => "Method not found",
        -32602 => "Invalid params",
        -32603 => "Internal error",
        1 => "Unauthorized",
        2 => "Action not allowed",
        3 => "Rejected",
        _ => "Unknown error",
    }
}
fn detail(code: i32) -> &'static str {
    match code {
        100 => "X doesn't exist",
        101 => "Requires coin",
        102 => "Gas too low",
        103 => "Gas limit exceeded",
        104 => "Rejected",
        105 => "Value too low",
        106 => "Timeout",
        107 => "Conflict",
        108 => "Not ready",
        1001 => "Insufficient balance",
        1002 => "Negative amount",
        1003 => "Invalid pubkeys",
        1004 => "Call not found",
        1005 => "Broken encoding: account pubkey",
        1006 => "Broken encoding: contract pubkey",
        1007 => "Contract init failed",
        1008 => "Not a number",
        1009 => "Broken encoding: contract bytearray",
        1010 => "Broken encoding: transaction",
        1011 => "Participant not found",
        1012 => "Offchain tx expected",
        1013 => "Tx already on-chain",
        1014 => "Invalid meta object",
        1015 => "Invalid error code (expect 1...65535)",
        1016 => "Invalid fsm id",
        1017 => "Bad signature",
        1018 => "Not allowed at current channel state",
        1019 => "ABI version mismatch",
        1020 => "VM version mismatch",
        2000 => "Missing field: existing_fsm_id",
        _ => "Unknown error",
    }
}
