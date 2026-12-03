// sc_ws_handler/sc_ws_utils startup at aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::{
    cache::Token,
    jsonrpc::Error,
    noise::Role,
    options::{self, Map, Value},
};
use ae_codec::api::{self, ApiType};
use num_bigint::BigInt;
use std::{collections::BTreeMap, future::Future};

pub mod init;
mod params;
pub use params::{Limits, Params};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    Rejected(Error),
    InvalidProtocol,
    // Native locate_matching_fsm has no clause for an invalid optional role.
    LookupRole(Error),
    MalformedQuery,
    Capacity,
}
impl From<Error> for Failure {
    fn from(value: Error) -> Self {
        Self::Rejected(value)
    }
}
type Result<T> = std::result::Result<T, Failure>;

#[derive(Debug, Clone)]
pub struct Channel {
    pub initiator: [u8; 32],
    pub responder: [u8; 32],
    pub lock_period: BigInt,
    pub channel_reserve: BigInt,
    pub initiator_amount: BigInt,
    pub responder_amount: BigInt,
}

// The frontend owns the admission lease. It must release it on every failed
// initialization and after successful FSM startup, like jobs_done in Erlang.
// Lookup failures are native channel errors; local timeout/cancellation stays
// outside this parser rather than being translated into not_found.
pub trait Context {
    type Fault;
    fn admit(&mut self) -> impl Future<Output = std::result::Result<bool, Self::Fault>> + Send;
    fn running(
        &mut self,
        channel: [u8; 32],
        role: Role,
    ) -> impl Future<Output = std::result::Result<bool, Self::Fault>> + Send;
    fn channel(
        &mut self,
        channel: [u8; 32],
    ) -> impl Future<Output = std::result::Result<std::result::Result<Channel, Error>, Self::Fault>> + Send;
}

#[derive(Debug)]
pub enum PrepareError<E> {
    Native(Failure),
    Context(E),
}

#[derive(Debug, Clone)]
pub struct Prepared {
    pub handler: options::Handler,
    pub options: Map,
    // Kept out of the printable option map, matching aesc_fsm_id's wrapper.
    pub token: Option<Token>,
}

pub async fn prepare<C: Context>(
    params: &Params,
    context: &mut C,
) -> std::result::Result<Prepared, PrepareError<C::Fault>> {
    let handler = match params.get("protocol") {
        None => Err(Error::field("protocol", "missing").into()),
        Some(Value::Binary(v)) if v == b"json-rpc" => {
            if context.admit().await.map_err(PrepareError::Context)? {
                read_handler(params)
            } else {
                Err(Error::atom("too_many_ws_sockets").into())
            }
        }
        _ => return Err(PrepareError::Native(Failure::InvalidProtocol)),
    };
    // Erlang evaluates both tuple elements before selecting the first error.
    // An exception in the second element supersedes a handler rejection.
    let located = locate(params, context).await?;
    let options = channel_options(params, located);
    let handler = handler.map_err(PrepareError::Native)?;
    let (options, token) = options.map_err(PrepareError::Native)?;
    Ok(Prepared {
        handler,
        options,
        token,
    })
}

fn read_handler(params: &Params) -> Result<options::Handler> {
    let role = params.role(true)?.expect("mandatory role");
    let host = if role == Role::Initiator {
        params.read("host", "host", Kind::String, true)?
    } else {
        None
    };
    let port = params
        .read("port", "port", Kind::Integer, true)?
        .expect("mandatory port");
    Ok(options::Handler { role, host, port })
}

enum Located {
    Fresh,
    Live([u8; 32], Role),
    Chain([u8; 32], Option<Role>, Channel),
    Error(Error),
}

async fn locate<C: Context>(
    params: &Params,
    context: &mut C,
) -> std::result::Result<Located, PrepareError<C::Fault>> {
    let channel = match params.read(
        "existing_channel_id",
        "existing_channel_id",
        Kind::Hash(ApiType::Channel),
        false,
    ) {
        Ok(None) => return Ok(Located::Fresh),
        Ok(Some(Value::Binary(b))) => b.try_into().expect("channel decoder length"),
        Err(error) => return Ok(Located::Error(error)),
        _ => unreachable!("hash result"),
    };
    let role = params
        .role(false)
        .map_err(|e| PrepareError::Native(Failure::LookupRole(e)))?;
    if let Some(role) = role
        && context
            .running(channel, role)
            .await
            .map_err(PrepareError::Context)?
    {
        return Ok(Located::Live(channel, role));
    }
    Ok(
        match context
            .channel(channel)
            .await
            .map_err(PrepareError::Context)?
        {
            Ok(value) => Located::Chain(channel, role, value),
            Err(error) => Located::Error(error),
        },
    )
}

fn channel_options(params: &Params, located: Located) -> Result<(Map, Option<Token>)> {
    let mut map = Map::new();
    params.put(&mut map, "minimum_depth", Kind::Integer, false)?;
    params.put(
        &mut map,
        "minimum_depth_strategy",
        Kind::Enum(&["txfee", "plain"]),
        false,
    )?;
    for name in ["ttl", "fee", "gas_price", "nonce"] {
        params.put(&mut map, name, Kind::Integer, false)?;
    }
    params.put(&mut map, "msg_forwarding", Kind::Boolean, false)?;
    map.insert(
        "noise".into(),
        Value::List(vec![Value::Tuple(vec![
            Value::atom("noise"),
            Value::Binary(crate::noise::PROTOCOL.as_bytes().to_vec()),
        ])]),
    );
    let mut token = None;
    match located {
        Located::Fresh => {
            let role = params.role(true)?.expect("mandatory role");
            map.insert("role".into(), role_value(role));
            params.put(&mut map, "push_amount", Kind::Integer, true)?;
            let initiator = match params.get("initiator_id") {
                Some(Value::Binary(v)) if role == Role::Responder && v == b"any" => {
                    Value::atom("any")
                }
                _ => params
                    .read(
                        "initiator_id",
                        "initiator",
                        Kind::Hash(ApiType::AccountPubkey),
                        true,
                    )
                    .map_err(|error| {
                        if role == Role::Responder && params.get("initiator_id").is_some() {
                            Error::field("initiator", "invalid")
                        } else {
                            error
                        }
                    })?
                    .expect("mandatory initiator"),
            };
            map.insert("initiator".into(), initiator);
            map.insert(
                "responder".into(),
                params
                    .read(
                        "responder_id",
                        "responder",
                        Kind::Hash(ApiType::AccountPubkey),
                        true,
                    )?
                    .expect("mandatory responder"),
            );
            for name in [
                "lock_period",
                "channel_reserve",
                "initiator_amount",
                "responder_amount",
            ] {
                params.put(&mut map, name, Kind::Integer, true)?;
            }
        }
        Located::Live(channel, role) => {
            map.insert(
                "existing_channel_id".into(),
                Value::Binary(channel.to_vec()),
            );
            map.insert("reconnect_to_fsm".into(), Value::atom("true"));
            map.insert("role".into(), role_value(role));
            token = Some(params.token()?);
        }
        Located::Chain(channel, role, data) => {
            map.insert(
                "existing_channel_id".into(),
                Value::Binary(channel.to_vec()),
            );
            if let Some(role) = role {
                map.insert("role".into(), role_value(role));
            }
            token = Some(params.token()?);
            map.insert("push_amount".into(), Value::integer(0));
            map.insert("initiator".into(), Value::Binary(data.initiator.to_vec()));
            map.insert("responder".into(), Value::Binary(data.responder.to_vec()));
            for (name, value) in [
                ("lock_period", data.lock_period),
                ("channel_reserve", data.channel_reserve),
                ("initiator_amount", data.initiator_amount),
                ("responder_amount", data.responder_amount),
            ] {
                map.insert(name.into(), Value::Integer(value));
            }
        }
        Located::Error(error) => return Err(error.into()),
    }
    params.nested(
        &mut map,
        "timeouts",
        "timeout",
        &[
            "accept",
            "funding_create",
            "funding_lock",
            "funding_sign",
            "idle",
            "sign",
            "awaiting_open",
            "initialized",
        ],
        Kind::Integer,
    )?;
    params.nested(
        &mut map,
        "report",
        "report",
        &[
            "conflict",
            "debug",
            "error",
            "info",
            "leave",
            "message",
            "min_depth",
            "on_chain_tx",
            "update",
        ],
        Kind::Boolean,
    )?;
    params.nested(
        &mut map,
        "block_hash_delta",
        "bh_delta",
        &["not_older_than", "not_newer_than", "pick"],
        Kind::Integer,
    )?;
    for name in ["minimum_depth", "ttl"] {
        params.put(&mut map, name, Kind::Integer, false)?;
    }
    let keep = params
        .read("keep_running", "keep_running", Kind::Boolean, false)?
        .unwrap_or_else(|| Value::atom("true"));
    map.insert("keep_running".into(), keep);
    params.put(&mut map, "log_keep", Kind::Integer, false)?;
    params.put(&mut map, "slogan", Kind::String, false)?;
    Ok((map, token))
}

fn role_value(role: Role) -> Value {
    Value::atom(match role {
        Role::Initiator => "initiator",
        Role::Responder => "responder",
    })
}
#[derive(Clone, Copy)]
enum Kind {
    Integer,
    Boolean,
    String,
    Hash(ApiType),
    Enum(&'static [&'static str]),
}

#[cfg(test)]
mod tests;
