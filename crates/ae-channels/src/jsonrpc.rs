// sc_ws_api and sc_ws_api_jsonrpc, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
// The wire boundary retains native integers, errors and callback arguments.
// Execution and channel/socket lifetime belong to the node's owned service.
use ae_codec::jsx;
use ae_execution::channels::state::Signed;
use num_bigint::BigInt;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

mod params;
mod reply;
mod request;
pub use reply::{Message, Outcome, ReplyStep, error_response, finish, finish_observed, notify};
pub use request::decode;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Atom(String),
    Field { name: String, reason: String },
    Broken(Vec<String>),
}
impl Error {
    pub fn atom(name: impl Into<String>) -> Self {
        Self::Atom(name.into())
    }
    pub fn field(name: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Field {
            name: name.into(),
            reason: reason.into(),
        }
    }
    fn broken(names: &[&str]) -> Self {
        Self::Broken(names.iter().map(|s| (*s).into()).collect())
    }
}

#[derive(Debug, Clone)]
pub enum Argument {
    Integer(BigInt),
    Binary(Vec<u8>),
    Atom(&'static str),
    Json(Value),
    List(Vec<Argument>),
    Tuple(Vec<Argument>),
    Options(BTreeMap<&'static str, Argument>),
    Signed(Box<Signed>),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Stop,
    History,
    Transfer,
    CreateContract,
    CallContract,
    ContractCall,
    DryRun,
    PruneCalls,
    Balances,
    OffchainState,
    Contract,
    Poi,
    Message,
    Deposit,
    Withdraw,
    Signature,
    Leave,
    Shutdown,
    CloseSolo,
    SnapshotSolo,
    Slash,
    Settle,
    ForceProgress,
    AssumeMinimumDepth,
}
impl Method {
    pub fn name(self) -> &'static str {
        match self {
            Self::Stop => "stop",
            Self::History => "get_history",
            Self::Transfer => "upd_transfer",
            Self::CreateContract => "upd_create_contract",
            Self::CallContract => "upd_call_contract",
            Self::ContractCall => "get_contract_call",
            Self::DryRun => "dry_run_contract",
            Self::PruneCalls => "prune_local_calls",
            Self::Balances => "get_balances",
            Self::OffchainState => "get_offchain_state",
            Self::Contract => "get_contract",
            Self::Poi => "get_poi",
            Self::Message => "inband_msg",
            Self::Deposit => "upd_deposit",
            Self::Withdraw => "upd_withdraw",
            Self::Signature => "signing_response",
            Self::Leave => "leave",
            Self::Shutdown => "shutdown",
            Self::CloseSolo => "close_solo",
            Self::SnapshotSolo => "snapshot_solo",
            Self::Slash => "slash",
            Self::Settle => "settle",
            Self::ForceProgress => "force_progress",
            Self::AssumeMinimumDepth => "assume_minimum_depth",
        }
    }
}
#[derive(Debug, Clone)]
pub struct Invocation {
    pub method: Method,
    // Arguments after the native FSM identity, in native callback order.
    pub arguments: Vec<Argument>,
}
#[derive(Debug, Clone)]
pub enum Action {
    Invoke(Invocation),
    Reply(Message),
    Error(Error),
    // Native process_incoming catches ordinary callback exceptions. If the
    // entire batch has no explicit results, requests with IDs still get "ok".
    NoReply,
}

// Invalid JSON or unpacking drops the entire frame before any callback runs.
// Resource exhaustion remains an explicit local error, not a protocol error.
pub fn unpack(
    input: &[u8],
    limits: jsx::Limits,
) -> Result<Option<Vec<Map<String, Value>>>, jsx::Error> {
    let value = match jsx::decode(input, limits) {
        Ok(value) => value,
        Err(jsx::Error::Parse) => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(requests(value))
}

// sc_ws_api_jsonrpc passes channels.message info through iolist_to_binary.
// A byte list can contain one JSON value per byte. Keep the normal frame
// budget for everything except the message data, including other batch items.
pub fn unpack_websocket(
    input: &[u8],
    limits: jsx::Limits,
) -> Result<Option<Vec<Map<String, Value>>>, jsx::Error> {
    let error = match unpack(input, limits) {
        Err(e @ jsx::Error::Limit("values")) => e,
        other => return other,
    };
    // Retry only the value-count failure. Byte, string, number and nesting
    // limits still apply. Include one excess byte so a 65001-byte list gets
    // the same invalid_request response as a 65001-byte binary.
    let extra = crate::codec::MAX_INBAND_MESSAGE + 1;
    let expanded = jsx::Limits {
        values: (limits.values + extra).min(jsx::Limits::MAX_VALUES),
        ..limits
    };
    let Ok((value, count)) = jsx::decode_counted(input, expanded) else {
        return Err(error);
    };
    let Some(items) = requests(value) else {
        return Err(error);
    };
    let data: usize = items
        .iter()
        .filter(|item| item.get("method").and_then(Value::as_str) == Some("channels.message"))
        .filter_map(|item| item.get("params")?.as_object())
        .filter(|params| params.contains_key("to"))
        .filter_map(|params| params.get("info")?.as_array())
        .map(|list| iodata_values(list))
        .sum();
    if count > limits.values + data.min(extra) {
        return Err(error);
    }
    Ok(Some(items))
}

// Containers, empty strings and invalid elements consume the ordinary
// budget. The decoder has already bounded the nesting depth.
fn iodata_values(list: &[Value]) -> usize {
    list.iter()
        .map(|item| match item {
            Value::Array(items) => iodata_values(items),
            Value::Number(n) => usize::from(n.as_u64().is_some_and(|n| n <= 255)),
            Value::String(s) => usize::from(!s.is_empty()),
            _ => 0,
        })
        .sum()
}

fn requests(value: Value) -> Option<Vec<Map<String, Value>>> {
    let values = match value {
        Value::Object(_) => vec![value],
        Value::Array(values) => values,
        _ => return None,
    };
    let mut requests = Vec::with_capacity(values.len());
    for value in values {
        let Value::Object(request) = value else {
            return None;
        };
        if request.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
            || !request.contains_key("method")
        {
            return None;
        }
        requests.push(request);
    }
    Some(requests)
}

#[cfg(test)]
mod tests;
