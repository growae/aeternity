// aesc_fsm opts_to_cache/connection_opts and sc_ws_handler recovery, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::{cache, client, noise, opening, routing, timers};
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, Sign};
use num_traits::ToPrimitive;
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
};
mod connection;
pub(crate) use connection::TcpOptions;
pub mod value;
pub use value::Value;
pub type Map = BTreeMap<String, Value>;
pub const CACHED_KEYS: [&str; 10] = [
    "role",
    "initiator",
    "responder",
    "connection",
    "minimum_depth",
    "lock_period",
    "timeouts",
    "report",
    "log_keep",
    "keep_running",
];
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Missing(&'static str),
    Malformed,
    Capacity,
    Value(value::Error),
    Client(client::Error),
    Timers(timers::Error),
}
impl From<value::Error> for Error {
    fn from(e: value::Error) -> Self {
        Self::Value(e)
    }
}
impl From<client::Error> for Error {
    fn from(e: client::Error) -> Self {
        Self::Client(e)
    }
}
impl From<timers::Error> for Error {
    fn from(e: timers::Error) -> Self {
        Self::Timers(e)
    }
}
pub fn term_map(map: &Map) -> Value {
    Value::Map(
        map.iter()
            .map(|(k, v)| (Value::atom(k), v.clone()))
            .collect(),
    )
}
pub fn expand_cached(input: &Map) -> Result<Map, Error> {
    if input.len() > cache::Limits::default().option_entries {
        return Err(Error::Capacity);
    }
    for value in input.values() {
        value.validate()?;
    }
    term_map(input).validate()?;
    let connection = map(required(input, "connection")?)?;
    let mut expanded = input.clone();
    expanded.remove("connection");
    expanded.extend(connection);
    Ok(expanded)
}
fn map(value: &Value) -> Result<Map, Error> {
    let Value::Map(values) = value else {
        return Err(Error::Malformed);
    };
    values
        .iter()
        .map(|(key, value)| match key {
            Value::Atom(key) => Ok((key.clone(), value.clone())),
            _ => Err(Error::Malformed),
        })
        .collect()
}
fn number(value: &Value) -> Result<Unsigned, Error> {
    let Value::Integer(n) = value else {
        return Err(Error::Malformed);
    };
    if n.sign() == Sign::Minus {
        return Err(Error::Malformed);
    }
    Unsigned::from_field_bytes(&n.to_bytes_be().1).map_err(|_| Error::Malformed)
}
fn integer(value: &Unsigned) -> Value {
    Value::Integer(BigInt::from_bytes_be(Sign::Plus, value.as_bytes()))
}
fn boolean(value: &Value) -> Option<bool> {
    match value {
        Value::Atom(s) if s == "true" => Some(true),
        Value::Atom(s) if s == "false" => Some(false),
        _ => None,
    }
}
fn required<'a>(map: &'a Map, key: &'static str) -> Result<&'a Value, Error> {
    map.get(key).ok_or(Error::Missing(key))
}
fn key(value: &Value) -> Result<[u8; 32], Error> {
    match value {
        Value::Binary(b) => b.as_slice().try_into().map_err(|_| Error::Malformed),
        _ => Err(Error::Malformed),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Connection {
    pub host: Option<Value>,
    pub port: Option<Value>,
    pub noise: Option<Value>,
}
impl Connection {
    pub fn normalize(top: &Map, options: &Map) -> Result<Self, Error> {
        for value in [
            options.get("host").or_else(|| top.get("host")),
            options.get("port").or_else(|| top.get("port")),
            options.get("noise"),
        ]
        .into_iter()
        .flatten()
        {
            value.validate()?;
        }
        let value = Self {
            host: options.get("host").or_else(|| top.get("host")).cloned(),
            port: options.get("port").or_else(|| top.get("port")).cloned(),
            noise: options.get("noise").cloned(),
        };
        term_map(&value.terms()).validate()?;
        Ok(value)
    }
    pub fn terms(&self) -> Map {
        [
            ("host", &self.host),
            ("port", &self.port),
            ("noise", &self.noise),
        ]
        .into_iter()
        .filter_map(|(k, v)| v.clone().map(|v| (k.into(), v)))
        .collect()
    }
    pub fn for_socket(address: SocketAddr, role: noise::Role, prologue: &[u8]) -> Self {
        let host = match address.ip() {
            IpAddr::V4(ip) => Value::Tuple(ip.octets().into_iter().map(Value::integer).collect()),
            IpAddr::V6(ip) => Value::Tuple(ip.segments().into_iter().map(Value::integer).collect()),
        };
        let mut noise = vec![Value::Tuple(vec![
            Value::atom("noise"),
            Value::Binary(noise::PROTOCOL.as_bytes().to_vec()),
        ])];
        if !prologue.is_empty() {
            noise.push(Value::Tuple(vec![
                Value::atom("prologue"),
                Value::Binary(prologue.into()),
            ]));
        }
        Self {
            host: (role == noise::Role::Initiator).then_some(host),
            port: Some(Value::integer(address.port())),
            noise: Some(Value::List(noise)),
        }
    }
    fn from_term(value: &Value) -> Result<Self, Error> {
        let values = map(value)?;
        if values
            .keys()
            .any(|k| !matches!(k.as_str(), "host" | "port" | "noise"))
        {
            return Err(Error::Malformed);
        }
        Self::normalize(&Map::new(), &values)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cached {
    pub role: noise::Role,
    pub initiator: routing::Initiator,
    pub responder: [u8; 32],
    pub connection: Connection,
    pub minimum_depth: Option<Unsigned>,
    pub lock_period: Unsigned,
    pub timeouts: timers::Policy,
    pub report: client::Policy,
}
impl Cached {
    pub fn from_opening(
        opening: &opening::Accepted,
        timeouts: timers::Policy,
        report: client::Policy,
    ) -> Self {
        let data = opening.negotiation();
        Self {
            role: opening.role(),
            initiator: routing::Initiator::Exact(data.parameters().initiator),
            responder: data.parameters().responder,
            connection: opening.connection_options().clone(),
            minimum_depth: data.depth().map(|d| d.value.clone()),
            lock_period: data.parameters().lock_period.clone(),
            timeouts,
            report,
        }
    }
    pub fn account(&self) -> Result<AccountPublicKey, Error> {
        match (self.role, self.initiator) {
            (noise::Role::Responder, _) => Ok(AccountPublicKey(self.responder)),
            (noise::Role::Initiator, routing::Initiator::Exact(key)) => Ok(AccountPublicKey(key)),
            _ => Err(Error::Malformed),
        }
    }
    pub fn terms(&self) -> Result<Map, Error> {
        if self.lock_period.as_bytes().len() > 4096
            || self
                .minimum_depth
                .as_ref()
                .is_some_and(|v| v.as_bytes().len() > 4096)
        {
            return Err(Error::Capacity);
        }
        for value in [
            &self.connection.host,
            &self.connection.port,
            &self.connection.noise,
        ]
        .into_iter()
        .flatten()
        {
            value.validate()?;
        }
        let policy = client::Policy::normalize(
            self.role,
            self.report.flags.clone(),
            Some(self.report.log_keep),
            self.report.keep_running,
        )?;
        let mut values = Map::from([
            (
                "role".into(),
                Value::atom(match self.role {
                    noise::Role::Initiator => "initiator",
                    noise::Role::Responder => "responder",
                }),
            ),
            (
                "initiator".into(),
                match self.initiator {
                    routing::Initiator::Any => Value::atom("any"),
                    routing::Initiator::Exact(key) => Value::Binary(key.to_vec()),
                },
            ),
            ("responder".into(), Value::Binary(self.responder.to_vec())),
            ("connection".into(), term_map(&self.connection.terms())),
            ("lock_period".into(), integer(&self.lock_period)),
            (
                "timeouts".into(),
                term_map(
                    &self
                        .timeouts
                        .iter()
                        .map(|(k, v)| {
                            (
                                k.into(),
                                match v {
                                    timers::Value::Milliseconds(n) => Value::Integer(n.clone()),
                                    timers::Value::Infinity => Value::atom("infinity"),
                                    timers::Value::Invalid => Value::atom("invalid"),
                                    timers::Value::InvalidTerm(v) => v.clone(),
                                },
                            )
                        })
                        .collect(),
                ),
            ),
            (
                "report".into(),
                term_map(
                    &policy
                        .flags
                        .iter()
                        .map(|(k, v)| (k.into(), Value::atom(if v { "true" } else { "false" })))
                        .collect(),
                ),
            ),
            ("log_keep".into(), Value::integer(policy.log_keep)),
        ]);
        if let Some(n) = &self.minimum_depth {
            values.insert("minimum_depth".into(), integer(n));
        }
        if let Some(b) = policy.keep_running {
            values.insert(
                "keep_running".into(),
                Value::atom(if b { "true" } else { "false" }),
            );
        }
        term_map(&values).validate()?;
        Ok(values)
    }
    // Inputs here are the original normalized FSM options. Extra keys are not cached.
    pub fn from_terms(input: &Map) -> Result<Self, Error> {
        for name in CACHED_KEYS {
            if let Some(value) = input.get(name) {
                value.validate()?;
            }
        }
        let role = match required(input, "role")? {
            Value::Atom(s) if s == "initiator" => noise::Role::Initiator,
            Value::Atom(s) if s == "responder" => noise::Role::Responder,
            _ => return Err(Error::Malformed),
        };
        let initiator = match required(input, "initiator")? {
            Value::Atom(s) if s == "any" => routing::Initiator::Any,
            value => routing::Initiator::Exact(key(value)?),
        };
        let flags = match input.get("report") {
            None => client::Overrides::Absent,
            Some(Value::Map(_)) => client::Overrides::Map(
                map(&input["report"])?
                    .into_iter()
                    .map(|(k, v)| (k, boolean(&v)))
                    .collect(),
            ),
            Some(_) => client::Overrides::Invalid,
        };
        let keep = match input.get("log_keep") {
            Some(Value::Integer(n)) if n.sign() != Sign::Minus => {
                // Native log_keep is a retention hint. Leave the requested
                // integer in the startup terms and bound the operational
                // window before constructing or caching the client policy.
                Some(n.to_usize().unwrap_or(usize::MAX).min(client::MAXIMUM_KEEP))
            }
            _ => None,
        };
        let report = client::Policy::normalize(
            role,
            client::Flags::normalize(flags, input.get("report_info").and_then(boolean)),
            keep,
            input.get("keep_running").and_then(boolean),
        )?;
        let timeouts = match input.get("timeouts") {
            None => timers::Policy::default(),
            Some(value) => timers::Policy::normalize(
                map(value)?
                    .into_iter()
                    .map(|(k, v)| {
                        (
                            k,
                            match v {
                                Value::Integer(n) => timers::Value::Milliseconds(n),
                                Value::Atom(s) if s == "infinity" => timers::Value::Infinity,
                                value => timers::Value::InvalidTerm(value),
                            },
                        )
                    })
                    .collect(),
            )?,
        };
        let cached = Self {
            role,
            initiator,
            responder: key(required(input, "responder")?)?,
            connection: Connection::from_term(required(input, "connection")?)?,
            minimum_depth: input.get("minimum_depth").map(number).transpose()?,
            lock_period: number(required(input, "lock_period")?)?,
            timeouts,
            report,
        };
        cached.terms()?;
        Ok(cached)
    }
    pub fn encode(&self) -> Result<cache::Options, Error> {
        let values = self.terms()?;
        let mut encoded = cache::Options::new();
        for key in [
            "role",
            "initiator",
            "responder",
            "connection",
            "minimum_depth",
            "lock_period",
        ] {
            if let Some(value) = values.get(key) {
                encoded.insert(key.into(), value.encode()?);
            }
        }
        client::Policy::normalize(
            self.role,
            self.report.flags.clone(),
            Some(self.report.log_keep),
            self.report.keep_running,
        )?
        .write_cache(&mut encoded)?;
        self.timeouts.write_cache(&mut encoded);
        if encoded
            .iter()
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>()
            > cache::Limits::default().option_bytes
        {
            return Err(Error::Capacity);
        }
        Ok(encoded)
    }
    pub fn from_cache(encoded: &cache::Options) -> Result<Self, Error> {
        let limits = cache::Limits::default();
        if encoded.len() > limits.option_entries
            || encoded
                .iter()
                .try_fold(0usize, |n, (k, v)| {
                    n.checked_add(k.len()).and_then(|n| n.checked_add(v.len()))
                })
                .is_none_or(|n| n > limits.option_bytes)
        {
            return Err(Error::Capacity);
        }
        let mut values = Map::new();
        for name in [
            "role",
            "initiator",
            "responder",
            "connection",
            "minimum_depth",
            "lock_period",
        ] {
            if let Some(raw) = encoded.get(name) {
                values.insert(name.into(), Value::decode(raw)?);
            }
        }
        let mut value = Self::from_terms(&values)?;
        value.report = client::Policy::from_cache(encoded, value.role)?;
        value.timeouts = timers::Policy::from_cache(encoded)?;
        value.terms()?;
        Ok(value)
    }
    // Native sc_ws_handler expands connection last; strategy was not cached.
    pub fn expanded(&self) -> Result<Map, Error> {
        expand_cached(&self.terms()?)
    }
    pub fn restored_depth(&self) -> Option<opening::Depth> {
        opening::Preference {
            strategy: None,
            value: self.minimum_depth.clone(),
        }
        .normalize(self.role)
    }
    pub fn handler(&self) -> Result<Handler, Error> {
        Ok(Handler {
            role: self.role,
            host: self.connection.host.clone(),
            port: self.connection.port.clone().ok_or(Error::Missing("port"))?,
        })
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handler {
    pub role: noise::Role,
    pub host: Option<Value>,
    pub port: Value,
}
#[cfg(test)]
mod tests;
