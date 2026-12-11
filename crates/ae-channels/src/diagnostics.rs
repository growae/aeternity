// aesc_session_noise:pp_msg/1 at aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::options::Value;
use std::collections::BTreeMap;
use std::{fmt, sync::Arc};

mod peer;
pub use peer::{logical_message, peer_message};
pub mod recording;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Outgoing,
    Incoming,
}
impl Direction {
    pub fn name(self) -> &'static str {
        match self {
            Self::Outgoing => "send",
            Self::Incoming => "receive",
        }
    }
}

/// Optional synchronous diagnostic admission. Implementations must not wait on
/// output I/O. Outgoing events describe accepted local sends, not peer receipts;
/// incoming events describe decoded frames, before their owner consumes them.
pub trait Output: fmt::Debug + Send + Sync {
    /// Bind an independent component observer. Callbacks must not reenter the
    /// source owner or perform I/O, including when its lifecycle lock is held.
    fn for_component(&self, _component: &'static str) -> Option<Arc<dyn Output>> {
        None
    }
    /// Optionally bind a distinct observer to a newly attached connection.
    /// Returning `None` keeps this output, including its existing identity.
    fn for_connection(&self) -> Option<Arc<dyn Output>> {
        None
    }
    fn enabled(&self) -> bool;
    fn record(&self, direction: Direction, message: &crate::codec::Message<'_>);
    fn observe(&self, _component: &'static str, _event: &'static str, _fields: &serde_json::Value) {
    }
}

pub(crate) fn observe(
    output: &Option<Arc<dyn Output>>,
    component: &'static str,
    event: &'static str,
    fields: impl FnOnce() -> serde_json::Value,
) {
    if let Some(output) = output
        && output.enabled()
    {
        output.observe(component, event, &fields());
    }
}

pub(crate) fn record(
    output: &Option<Arc<dyn Output>>,
    direction: Direction,
    message: &crate::codec::Message<'_>,
) {
    if let Some(output) = output
        && output.enabled()
    {
        output.record(direction, message);
    }
}

/// Shorten the native session's hash fields in an owned display value.
/// This is a display transformation, not a wire or cached-option encoding.
pub fn message(mut value: Value) -> Value {
    match &mut value {
        Value::Map(fields) => shorten_fields(fields),
        Value::Tuple(fields) => match fields.as_mut_slice() {
            [Value::Atom(_), Value::Map(fields)]
            | [Value::Atom(_), Value::Atom(_), Value::Map(fields)] => shorten_fields(fields),
            _ => {}
        },
        _ => {}
    }
    value
}

fn shorten_fields(fields: &mut BTreeMap<Value, Value>) {
    for (key, value) in fields {
        match key {
            Value::Atom(name)
                if matches!(
                    name.as_str(),
                    "chain_hash"
                        | "initiator"
                        | "responder"
                        | "temporary_channel_id"
                        | "block_hash"
                        | "channel_id"
                ) =>
            {
                shorten(value);
            }
            Value::Atom(name) if name == "data" => {
                if let Value::Map(data) = value
                    && let Some(tx) = data.get_mut(&Value::atom("tx"))
                {
                    shorten(tx);
                }
            }
            _ => {}
        }
    }
}

fn shorten(value: &mut Value) {
    if let Value::Binary(bytes) = value
        && bytes.len() > 12
    {
        let mut tail = [0; 5];
        tail.copy_from_slice(&bytes[bytes.len() - 5..]);
        bytes.truncate(5);
        bytes.extend_from_slice(&[0; 4]);
        bytes.extend_from_slice(&tail);
    }
}

#[cfg(test)]
mod tests;
