// aesc_client:init_checks and aesc_fsm:check_opts, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::{
    client,
    noise::Role,
    options::{self, Map, Value},
    timers,
};
use num_bigint::{BigInt, Sign};
use std::{collections::BTreeMap, future::Future};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Rejected(&'static str),
    Invalid { field: &'static str, value: Value },
    // A caller supplied a term outside the startup parser's contract.
    Malformed(&'static str),
    // Local memory budget, separate from native admission errors.
    Capacity,
}
#[derive(Debug)]
pub enum CheckError<E> {
    Native(Error),
    Context(E),
}
impl<E> From<Error> for CheckError<E> {
    fn from(error: Error) -> Self {
        Self::Native(error)
    }
}

pub trait Context {
    type Fault;
    fn account(&mut self, key: [u8; 32]) -> impl Future<Output = Result<bool, Self::Fault>> + Send;
    fn port(&mut self, port: &BigInt) -> impl Future<Output = Result<bool, Self::Fault>> + Send;
}

// None means the native configuration lookup failed. An absent configured
// listener list instead resolves to Some(empty), which rejects responder ports.
#[derive(Debug, Clone)]
pub struct Ports {
    pub ad_hoc: bool,
    pub listeners: Option<Vec<BigInt>>,
}
impl Default for Ports {
    fn default() -> Self {
        Self {
            ad_hoc: true,
            listeners: Some(Vec::new()),
        }
    }
}
impl Ports {
    pub fn allows(&self, port: &BigInt) -> bool {
        self.ad_hoc
            || self
                .listeners
                .as_ref()
                .is_none_or(|ports| ports.contains(port))
    }
}

fn required<'a>(options: &'a Map, name: &'static str) -> Result<&'a Value, Error> {
    options.get(name).ok_or(Error::Malformed(name))
}
fn integer<'a>(options: &'a Map, name: &'static str) -> Result<&'a BigInt, Error> {
    match required(options, name)? {
        Value::Integer(n) => Ok(n),
        _ => Err(Error::Malformed(name)),
    }
}
fn role(options: &Map) -> Result<Role, Error> {
    match required(options, "role")? {
        Value::Atom(s) if s == "initiator" => Ok(Role::Initiator),
        Value::Atom(s) if s == "responder" => Ok(Role::Responder),
        _ => Err(Error::Rejected("unsupported_role")),
    }
}
fn key(value: &Value, name: &'static str) -> Result<[u8; 32], Error> {
    match value {
        Value::Binary(b) => b.as_slice().try_into().map_err(|_| Error::Malformed(name)),
        _ => Err(Error::Malformed(name)),
    }
}
fn bounded(options: &Map) -> Result<(), Error> {
    if options.len() > 128 || options.keys().any(|key| key.len() > 1024) {
        return Err(Error::Capacity);
    }
    for value in options.values() {
        value.validate().map_err(|_| Error::Capacity)?;
    }
    options::term_map(options)
        .validate()
        .map_err(|_| Error::Capacity)
}

// This stage is before new-FSM admission and option normalization. In particular,
// a bad minimum depth must not mask an account or responder-port rejection.
pub async fn check<C: Context>(
    options: &Map,
    port: &Value,
    context: &mut C,
) -> Result<(), CheckError<C::Fault>> {
    bounded(options)?;
    if matches!(options.get("existing_channel_id"), Some(Value::Binary(_)))
        && options
            .get("offchain_tx")
            .is_some_and(|tx| tx != &Value::atom("undefined"))
    {
        role(options)?;
        return Ok(());
    }
    let initiator = required(options, "initiator")?;
    let responder = required(options, "responder")?;
    required(options, "lock_period")?;
    let role = role(options)?;
    let reserve = integer(options, "channel_reserve")?;
    if reserve.sign() == Sign::Minus {
        return Err(Error::Rejected("channel_reserve_too_low").into());
    }
    let push = integer(options, "push_amount")?;
    if push.sign() == Sign::Minus {
        return Err(Error::Rejected("push_amount_too_low").into());
    }
    let initiator_amount = integer(options, "initiator_amount")? - push;
    let responder_amount = integer(options, "responder_amount")? + push;
    match (&initiator_amount >= reserve, &responder_amount >= reserve) {
        (true, true) => (),
        (false, true) => return Err(Error::Rejected("insufficient_initiator_amount").into()),
        (true, false) => return Err(Error::Rejected("insufficient_responder_amount").into()),
        (false, false) => return Err(Error::Rejected("insufficient_amounts").into()),
    }
    if !(role == Role::Responder && initiator == &Value::atom("any"))
        && !context
            .account(key(initiator, "initiator")?)
            .await
            .map_err(CheckError::Context)?
    {
        return Err(Error::Rejected("initiator_not_found").into());
    }
    if !context
        .account(key(responder, "responder")?)
        .await
        .map_err(CheckError::Context)?
    {
        return Err(Error::Rejected("responder_not_found").into());
    }
    if integer(options, "lock_period")?.sign() == Sign::Minus {
        return Err(Error::Rejected("lock_period_too_low").into());
    }
    if role == Role::Responder {
        let Value::Integer(port) = port else {
            return Err(Error::Malformed("port").into());
        };
        if !context.port(port).await.map_err(CheckError::Context)? {
            return Err(Error::Rejected("responder_port_not_allowed").into());
        }
    }
    Ok(())
}

fn boolean(value: &Value) -> Option<bool> {
    match value {
        Value::Atom(s) if s == "true" => Some(true),
        Value::Atom(s) if s == "false" => Some(false),
        _ => None,
    }
}
fn invalid(field: &'static str, value: &Value) -> Error {
    Error::Invalid {
        field,
        value: value.clone(),
    }
}

// Retain the native terms, including negative transaction defaults and large
// log_keep values. Selecting a timer, binding a port, allocating history or
// building a transaction has its own later validation/resource boundary.
pub fn normalize(input: &Map) -> Result<Map, Error> {
    bounded(input)?;
    let role = role(input)?;
    let mut output = input.clone();
    let strategy = input.get("minimum_depth_strategy");
    let depth = input.get("minimum_depth");
    if strategy.is_some() || depth.is_some() || role == Role::Responder {
        let strategy = strategy.cloned().unwrap_or_else(|| Value::atom("txfee"));
        let default = match &strategy {
            Value::Atom(s) if s == "plain" => 3,
            Value::Atom(s) if s == "txfee" => 10,
            _ => return Err(invalid("minimum_depth_strategy", &strategy)),
        };
        let depth = depth.cloned().unwrap_or_else(|| Value::integer(default));
        if !matches!(&depth, Value::Integer(n) if n.sign() != Sign::Minus) {
            return Err(invalid("minimum_depth", &depth));
        }
        output.insert("minimum_depth_strategy".into(), strategy);
        output.insert("minimum_depth".into(), depth);
    }
    let mut timeouts: BTreeMap<_, _> = timers::Policy::default()
        .iter()
        .map(|(name, value)| {
            let timers::Value::Milliseconds(n) = value else {
                unreachable!("native defaults")
            };
            (Value::atom(name), Value::Integer(n.clone()))
        })
        .collect();
    if let Some(value) = input.get("timeouts") {
        let Value::Map(values) = value else {
            return Err(Error::Malformed("timeouts"));
        };
        timeouts.extend(values.clone());
    }
    output.insert("timeouts".into(), Value::Map(timeouts));
    let flags = match input.get("report") {
        None => client::Overrides::Absent,
        Some(Value::Map(values)) => client::Overrides::Map(
            values
                .iter()
                .filter_map(|(k, v)| {
                    let Value::Atom(k) = k else {
                        return None;
                    };
                    Some((k.clone(), boolean(v)))
                })
                .collect(),
        ),
        Some(_) => client::Overrides::Invalid,
    };
    let flags = client::Flags::normalize(flags, input.get("report_info").and_then(boolean));
    output.insert(
        "report".into(),
        Value::Map(
            flags
                .iter()
                .map(|(k, v)| {
                    (
                        Value::atom(k),
                        Value::atom(if v { "true" } else { "false" }),
                    )
                })
                .collect(),
        ),
    );
    if !matches!(input.get("log_keep"), Some(Value::Integer(n)) if n.sign() != Sign::Minus) {
        output.insert("log_keep".into(), Value::integer(10));
    }
    let mut delta = vec![
        Value::atom("bh_delta"),
        Value::integer(10),
        Value::integer(0),
        Value::integer(0),
    ];
    if let Some(Value::Map(values)) = input.get("block_hash_delta")
        && let (
            Some(Value::Integer(older)),
            Some(Value::Integer(newer)),
            Some(Value::Integer(pick)),
        ) = (
            values.get(&Value::atom("not_older_than")),
            values.get(&Value::atom("not_newer_than")),
            values.get(&Value::atom("pick")),
        )
        && older.sign() != Sign::Minus
        && newer.sign() != Sign::Minus
        && *older >= newer + pick
    {
        delta[1] = Value::Integer(older.clone());
        delta[2] = Value::Integer(newer.clone());
        delta[3] = Value::Integer(pick.clone());
    }
    output.insert("block_hash_delta".into(), Value::Tuple(delta));
    if role == Role::Initiator || input.get("keep_running").and_then(boolean).is_none() {
        output.remove("keep_running");
    }
    if input.get("msg_forwarding").and_then(boolean).is_none() {
        output.remove("msg_forwarding");
    }
    bounded(&output)?;
    Ok(output)
}

#[cfg(test)]
mod tests;
