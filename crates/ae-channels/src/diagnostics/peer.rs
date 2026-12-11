use super::{Value, message};
use crate::codec::{Created, Message, Signed};

fn map<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Map(
        fields
            .into_iter()
            .map(|(k, v)| (Value::atom(k), v))
            .collect(),
    )
}
fn binary(bytes: &[u8]) -> Value {
    Value::Binary(bytes.to_vec())
}
fn created(value: &Created<'_>, key: &str) -> Value {
    map([
        (key, binary(value.channel_id)),
        ("block_hash", binary(value.block_hash)),
        (
            "data",
            map([
                ("tx", binary(value.tx)),
                (
                    "updates",
                    Value::List(value.updates.iter().map(|v| binary(v)).collect()),
                ),
            ]),
        ),
    ])
}
fn signed(value: &Signed<'_>, key: &str) -> Value {
    map([
        (key, binary(value.channel_id)),
        ("block_hash", binary(value.block_hash)),
        ("data", map([("tx", binary(value.tx))])),
    ])
}

/// Native logical fields for diagnostic display only. Callers supplying
/// arbitrary local messages must bound them before allocating this owned value.
pub fn peer_message(value: &Message<'_>) -> Value {
    message(logical_message(value))
}

/// Preserve all logical fields for structured recording. The caller must bound
/// the message before allocating this value, just as for `peer_message`.
pub fn logical_message(value: &Message<'_>) -> Value {
    let fields = match value {
        Message::ChannelOpen(v) => map([
            ("chain_hash", binary(v.chain_hash)),
            ("temporary_channel_id", binary(v.temporary_channel_id)),
            ("lock_period", Value::Integer(v.lock_period.clone())),
            ("push_amount", Value::Integer(v.push_amount.clone())),
            (
                "initiator_amount",
                Value::Integer(v.initiator_amount.clone()),
            ),
            (
                "responder_amount",
                Value::Integer(v.responder_amount.clone()),
            ),
            ("channel_reserve", Value::Integer(v.channel_reserve.clone())),
            ("initiator", binary(v.initiator)),
            ("responder", binary(v.responder)),
        ]),
        Message::ChannelAccept(v) => {
            let Value::Map(mut fields) = map([
                ("chain_hash", binary(v.chain_hash)),
                ("temporary_channel_id", binary(v.temporary_channel_id)),
                ("minimum_depth", Value::Integer(v.minimum_depth.clone())),
                (
                    "initiator_amount",
                    Value::Integer(v.initiator_amount.clone()),
                ),
                (
                    "responder_amount",
                    Value::Integer(v.responder_amount.clone()),
                ),
                ("channel_reserve", Value::Integer(v.channel_reserve.clone())),
                ("initiator", binary(v.initiator)),
                ("responder", binary(v.responder)),
            ]) else {
                unreachable!()
            };
            if let Some(strategy) = &v.minimum_depth_strategy {
                fields.insert(
                    Value::atom("minimum_depth_strategy"),
                    Value::atom(strategy.as_str()),
                );
            }
            Value::Map(fields)
        }
        Message::ChannelReestablish(v) | Message::ChannelReestablishAck(v) => map([
            ("chain_hash", binary(v.chain_hash)),
            ("channel_id", binary(v.channel_id)),
            ("data", map([("tx", binary(v.tx))])),
        ]),
        Message::FundingCreated(v) => created(v, "temporary_channel_id"),
        Message::Update(v) | Message::DepositCreated(v) | Message::WithdrawCreated(v) => {
            created(v, "channel_id")
        }
        Message::FundingSigned(v) => signed(v, "temporary_channel_id"),
        Message::DepositSigned(v)
        | Message::WithdrawSigned(v)
        | Message::Shutdown(v)
        | Message::ShutdownAck(v) => signed(v, "channel_id"),
        Message::FundingLocked {
            temporary_channel_id,
            channel_id,
        } => map([
            ("temporary_channel_id", binary(temporary_channel_id)),
            ("channel_id", binary(channel_id)),
        ]),
        Message::UpdateAck(v) => map([
            ("channel_id", binary(v.channel_id)),
            ("data", map([("tx", binary(v.data))])),
        ]),
        Message::DepositLocked(v) | Message::WithdrawLocked(v) => map([
            ("channel_id", binary(v.channel_id)),
            ("data", map([("tx_hash", binary(v.data))])),
        ]),
        Message::UpdateError(v)
        | Message::DepositError(v)
        | Message::WithdrawError(v)
        | Message::ShutdownError(v) => map([
            ("channel_id", binary(v.channel_id)),
            ("round", Value::Integer(v.round.clone())),
            ("error_code", Value::Integer(v.error_code.clone())),
        ]),
        Message::Leave { channel_id } | Message::LeaveAck { channel_id } => {
            map([("channel_id", binary(channel_id))])
        }
        Message::Inband {
            channel_id,
            from,
            to,
            info,
        } => map([
            ("channel_id", binary(channel_id)),
            ("from", binary(from)),
            ("to", binary(to)),
            ("info", binary(info)),
        ]),
        Message::Error(v) => map([
            ("channel_id", binary(v.channel_id)),
            ("data", binary(v.data)),
        ]),
    };
    Value::Tuple(vec![Value::atom(value.name()), fields])
}
