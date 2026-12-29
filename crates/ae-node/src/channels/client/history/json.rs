// sc_ws_api_jsonrpc fold_history/encode_info and sc_ws_api event_to_payload.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;
use ae_codec::api::{self, ApiType};
use serde_json::{Map, Number, Value};
const WORK: usize = 64 << 20;
use std::{collections::BTreeMap, io::Write};

#[derive(Debug)]
pub enum FormatError {
    Capacity,
    Timestamp,
    NativeCase,
    Codec(codec::Error),
    Payload,
}
enum Term {
    Map(BTreeMap<String, Term>),
    Channel(Value),
    Binary(Vec<u8>),
    Atom(String),
    Number(Number),
    List(Vec<Term>),
    Signed(Vec<u8>),
    Invalid,
}
fn map<const N: usize>(entries: [(&str, Term); N]) -> Term {
    Term::Map(entries.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
fn binary(bytes: impl AsRef<[u8]>) -> Term {
    Term::Binary(bytes.as_ref().to_vec())
}
fn atom(name: &str) -> Term {
    Term::Atom(name.into())
}
fn number(value: impl std::fmt::Display) -> Term {
    Term::Number(value.to_string().parse().expect("integer representation"))
}
fn encoded(kind: ApiType, bytes: &[u8]) -> Term {
    binary(api::encode(kind, bytes))
}
impl Term {
    fn json(&self) -> Result<Value, ()> {
        Ok(match self {
            Self::Map(m) => Value::Object(
                m.iter()
                    .map(|(k, v)| Ok((k.clone(), v.json()?)))
                    .collect::<Result<Map<_, _>, ()>>()?,
            ),
            Self::Channel(channel) => channel.clone(),
            Self::Binary(b) => Value::String(ae_codec::jsx::clean_string(b)),
            Self::Atom(s) => Value::String(s.clone()),
            Self::Number(n) => Value::Number(n.clone()),
            Self::List(items) => {
                Value::Array(items.iter().map(Self::json).collect::<Result<_, _>>()?)
            }
            Self::Signed(_) | Self::Invalid => return Err(()),
        })
    }
    fn encode_info(self) -> Self {
        let value = match self {
            Self::Map(m) => Self::Map(
                m.into_iter()
                    .map(|(k, v)| {
                        let v = match (k.as_str(), v) {
                            ("info", v) => v.encode_info(),
                            ("data", v @ Self::Map(_)) => v.encode_info(),
                            ("channel", v @ Self::Map(_)) => v,
                            // Before channel assignment the first conversion fails.
                            // The second pass encodes the fallback as a channel ID.
                            ("channel_id", Self::Atom(id)) if id == "undefined" => {
                                binary("encoding_error")
                            }
                            ("tx", Self::Signed(b)) | ("signed_tx", Self::Signed(b)) => {
                                encoded(ApiType::Transaction, &b)
                            }
                            ("signed_tx", _) | ("tx", Self::Invalid) => binary("encoding_error"),
                            (key, Self::Binary(b)) => encoded(
                                match key {
                                    "tx" => ApiType::Transaction,
                                    "channel_id" | "chan_id" | "temporary_channel_id" => {
                                        ApiType::Channel
                                    }
                                    "block_hash" => ApiType::MicroBlockHash,
                                    "tx_hash" => ApiType::TxHash,
                                    "initiator" | "responder" | "from" | "to" => {
                                        ApiType::AccountPubkey
                                    }
                                    _ => ApiType::Bytearray,
                                },
                                &b,
                            ),
                            (_, v) => v,
                        };
                        (k, v)
                    })
                    .collect(),
            ),
            other => other,
        };
        if value.json().is_ok() {
            value
        } else {
            binary("encode_error")
        }
    }
}
// Each history pass base58-encodes the ID and includes its checksum.
fn id_work(value: &[u8]) -> usize {
    value
        .len()
        .saturating_add(4)
        .saturating_pow(2)
        .saturating_add(
            value
                .len()
                .saturating_mul(2)
                .saturating_add(32)
                .saturating_pow(2),
        )
}
fn peer_work(message: &codec::Message<'_>, work: &mut usize) -> Result<(), FormatError> {
    use codec::Message::*;
    let mut cost = 0usize;
    let mut number = |value: &num_bigint::BigInt| {
        cost = cost.saturating_add((value.bits().div_ceil(8).max(1) as usize).saturating_pow(2));
    };
    match message {
        ChannelOpen(m) => {
            for n in [
                &m.lock_period,
                &m.push_amount,
                &m.initiator_amount,
                &m.responder_amount,
                &m.channel_reserve,
            ] {
                number(n);
            }
        }
        ChannelAccept(m) => {
            for n in [
                &m.minimum_depth,
                &m.initiator_amount,
                &m.responder_amount,
                &m.channel_reserve,
            ] {
                number(n);
            }
        }
        UpdateError(m) | DepositError(m) | WithdrawError(m) | ShutdownError(m) => {
            number(&m.round);
            number(&m.error_code);
        }
        _ => (),
    }
    // Both native encode_info passes encode these fields with base58/checksum.
    let mut id = |value: &[u8]| {
        cost = cost.saturating_add(id_work(value));
    };
    match message {
        ChannelOpen(m) => {
            for value in [m.temporary_channel_id, m.initiator, m.responder] {
                id(value);
            }
        }
        ChannelAccept(m) => {
            for value in [m.temporary_channel_id, m.initiator, m.responder] {
                id(value);
            }
        }
        ChannelReestablish(m) | ChannelReestablishAck(m) => id(m.channel_id),
        FundingCreated(m) | Update(m) | DepositCreated(m) | WithdrawCreated(m) => {
            id(m.channel_id);
            id(m.block_hash);
        }
        FundingSigned(m) | DepositSigned(m) | WithdrawSigned(m) | Shutdown(m) | ShutdownAck(m) => {
            id(m.channel_id);
            id(m.block_hash);
        }
        FundingLocked {
            temporary_channel_id,
            channel_id,
        } => {
            id(temporary_channel_id);
            id(channel_id);
        }
        UpdateAck(m) | Error(m) => id(m.channel_id),
        DepositLocked(m) | WithdrawLocked(m) => {
            id(m.channel_id);
            id(m.data);
        }
        UpdateError(m) | DepositError(m) | WithdrawError(m) | ShutdownError(m) => id(m.channel_id),
        Leave { channel_id } | LeaveAck { channel_id } => id(channel_id),
        Inband {
            channel_id,
            from,
            to,
            ..
        } => {
            id(channel_id);
            id(from);
            id(to);
        }
    }
    *work = work.checked_sub(cost).ok_or(FormatError::Capacity)?;
    Ok(())
}

fn peer(message: codec::Message<'_>, work: &mut usize) -> Result<Term, FormatError> {
    peer_work(&message, work)?;
    use codec::Message::*;
    Ok(match message {
        ChannelOpen(m) => map([
            ("chain_hash", binary(m.chain_hash)),
            ("temporary_channel_id", binary(m.temporary_channel_id)),
            ("lock_period", number(m.lock_period)),
            ("push_amount", number(m.push_amount)),
            ("initiator_amount", number(m.initiator_amount)),
            ("responder_amount", number(m.responder_amount)),
            ("channel_reserve", number(m.channel_reserve)),
            ("initiator", binary(m.initiator)),
            ("responder", binary(m.responder)),
        ]),
        ChannelAccept(m) => {
            let Term::Map(mut fields) = map([
                ("chain_hash", binary(m.chain_hash)),
                ("temporary_channel_id", binary(m.temporary_channel_id)),
                ("minimum_depth", number(m.minimum_depth)),
                ("initiator_amount", number(m.initiator_amount)),
                ("responder_amount", number(m.responder_amount)),
                ("channel_reserve", number(m.channel_reserve)),
                ("initiator", binary(m.initiator)),
                ("responder", binary(m.responder)),
            ]) else {
                unreachable!()
            };
            if let Some(strategy) = m.minimum_depth_strategy {
                fields.insert("minimum_depth_strategy".into(), atom(strategy.as_str()));
            }
            Term::Map(fields)
        }
        ChannelReestablish(m) | ChannelReestablishAck(m) => map([
            ("chain_hash", binary(m.chain_hash)),
            ("channel_id", binary(m.channel_id)),
            ("data", map([("tx", binary(m.tx))])),
        ]),
        FundingCreated(m) => created(m, true),
        Update(m) | DepositCreated(m) | WithdrawCreated(m) => created(m, false),
        FundingSigned(m) => signed(m, true),
        DepositSigned(m) | WithdrawSigned(m) | Shutdown(m) | ShutdownAck(m) => signed(m, false),
        FundingLocked {
            temporary_channel_id,
            channel_id,
        } => map([
            ("temporary_channel_id", binary(temporary_channel_id)),
            ("channel_id", binary(channel_id)),
        ]),
        UpdateAck(m) => map([
            ("channel_id", binary(m.channel_id)),
            ("data", map([("tx", binary(m.data))])),
        ]),
        DepositLocked(m) | WithdrawLocked(m) => map([
            ("channel_id", binary(m.channel_id)),
            ("data", map([("tx_hash", binary(m.data))])),
        ]),
        UpdateError(m) | DepositError(m) | WithdrawError(m) | ShutdownError(m) => map([
            ("channel_id", binary(m.channel_id)),
            ("round", number(m.round)),
            ("error_code", number(m.error_code)),
        ]),
        Leave { channel_id } | LeaveAck { channel_id } => map([("channel_id", binary(channel_id))]),
        Inband {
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
        Error(m) => map([
            ("channel_id", binary(m.channel_id)),
            ("data", binary(m.data)),
        ]),
    })
}

fn created(m: codec::Created<'_>, temporary: bool) -> Term {
    map([
        (
            if temporary {
                "temporary_channel_id"
            } else {
                "channel_id"
            },
            binary(m.channel_id),
        ),
        ("block_hash", binary(m.block_hash)),
        (
            "data",
            map([
                ("tx", binary(m.tx)),
                (
                    "updates",
                    Term::List(m.updates.into_iter().map(binary).collect()),
                ),
            ]),
        ),
    ])
}
fn signed(m: codec::Signed<'_>, temporary: bool) -> Term {
    map([
        (
            if temporary {
                "temporary_channel_id"
            } else {
                "channel_id"
            },
            binary(m.channel_id),
        ),
        ("block_hash", binary(m.block_hash)),
        ("data", map([("tx", binary(m.tx))])),
    ])
}
fn report(message: &Report<Payload>, work: &mut usize) -> Result<Term, FormatError> {
    if matches!(message.tag.as_str(), "error" | "debug") {
        // The original case pattern reuses the already-bound Msg argument;
        // an ordinary error/debug payload raises case_clause here.
        return Err(FormatError::NativeCase);
    }
    Ok(match &message.info {
        Payload::Died(_) if message.tag == "info" => map([("event", binary("died"))]),
        Payload::Info(event) if message.tag == "info" => {
            let Term::Map(mut fields) = map([("event", binary(event))]) else {
                unreachable!()
            };
            if let Some(token) = &message.fsm_id {
                fields.insert("fsm_id".into(), binary(token.for_client()));
            }
            Term::Map(fields)
        }
        Payload::FsmUp(token) if message.tag == "info" => map([
            ("event", binary("fsm_up")),
            ("fsm_id", binary(token.for_client())),
        ]),
        Payload::Signed(raw) if matches!(message.tag.as_str(), "update" | "leave") => {
            map([("state", encoded(ApiType::Transaction, raw))])
        }
        Payload::OnChain {
            transaction,
            transaction_type,
            info,
        } if message.tag == "on_chain_tx" => map([
            ("tx", encoded(ApiType::Transaction, transaction)),
            ("type", atom(transaction_type)),
            ("info", atom(info)),
        ]),
        Payload::Conflict {
            channel,
            round,
            code,
        } if message.tag == "conflict" => {
            let cost = (round.bits().div_ceil(8).max(1) as usize).saturating_pow(2);
            *work = work.checked_sub(cost).ok_or(FormatError::Capacity)?;
            map([
                ("channel_id", encoded(ApiType::Channel, channel)),
                ("round", number(round)),
                ("error_code", number(code)),
                (
                    "error_msg",
                    binary(match code {
                        1 => "validation error",
                        2 => "conflict",
                        3 => "timeout",
                        4 => "abort",
                        5 => "rejected on-chain",
                        128.. => "user-defined",
                        _ => "unknown",
                    }),
                ),
            ])
        }
        // Snapshot reports retain atoms and the raw hash until encode_info.
        Payload::MinimumDepth {
            event,
            transaction_type,
            transaction,
        } if message.tag == "info" && event == "min_depth_achieved" => map([
            ("event", atom(event)),
            ("type", atom(transaction_type)),
            ("tx_hash", binary(transaction.0)),
        ]),
        Payload::MinimumDepth {
            event,
            transaction_type,
            transaction,
        } if message.tag == "info" => {
            let Term::Map(mut fields) = map([
                ("event", binary(event)),
                ("tx_hash", encoded(ApiType::TxHash, &transaction.0)),
                ("tx_type", binary(transaction_type)),
            ]) else {
                unreachable!()
            };
            if let Some(notice) = &message.notice {
                fields.insert("notice".into(), binary(notice));
            }
            Term::Map(fields)
        }
        Payload::Message { from, to, info } if message.tag == "message" => {
            let cost = from
                .len()
                .saturating_add(4)
                .saturating_pow(2)
                .saturating_add(to.len().saturating_add(4).saturating_pow(2));
            *work = work.checked_sub(cost).ok_or(FormatError::Capacity)?;
            map([(
                "message",
                map([
                    (
                        "channel_id",
                        encoded(
                            ApiType::Channel,
                            &message.channel.ok_or(FormatError::Payload)?,
                        ),
                    ),
                    ("from", encoded(ApiType::AccountPubkey, from)),
                    ("to", encoded(ApiType::AccountPubkey, to)),
                    ("info", binary(info)),
                ]),
            )])
        }
        _ => return Err(FormatError::Payload),
    })
}
fn request(message: &Report<Payload>) -> Result<Term, FormatError> {
    let Payload::Sign(request) = &message.info else {
        return Err(FormatError::Payload);
    };
    let Term::Map(mut fields) = map([
        ("type", atom("sign")),
        ("tag", atom(&message.tag)),
        (
            "info",
            map([
                ("signed_tx", Term::Signed(request.signed_bytes().to_vec())),
                (
                    "updates",
                    Term::List(if request.updates().is_empty() {
                        vec![]
                    } else {
                        vec![Term::Invalid]
                    }),
                ),
            ]),
        ),
    ]) else {
        unreachable!()
    };
    if let Some(channel) = message.channel {
        fields.insert("channel_id".into(), binary(channel));
    }
    Ok(Term::Map(fields))
}
fn timestamp((mega, seconds, micros): (u64, u32, u32)) -> Result<String, FormatError> {
    let seconds = mega
        .checked_mul(1_000_000)
        .and_then(|s| s.checked_add(seconds.into()))
        .filter(|s| *s <= 253402300799)
        .ok_or(FormatError::Timestamp)?;
    if micros >= 1_000_000 {
        return Err(FormatError::Timestamp);
    }
    let days = (seconds / 86400) as i64 + 719468;
    let era = days / 146097;
    let day = days - era * 146097;
    let year = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let ordinal = day - (365 * year + year / 4 - year / 100);
    let month = (5 * ordinal + 2) / 153;
    let date = ordinal - (153 * month + 2) / 5 + 1;
    let month = month + if month < 10 { 3 } else { -9 };
    let year = year + era * 400 + i64::from(month <= 2);
    let daytime = seconds % 86400;
    Ok(format!(
        "{year:04}-{month:02}-{date:02}T{:02}:{:02}:{:02}{}Z",
        daytime / 3600,
        daytime % 3600 / 60,
        daytime % 60,
        if micros == 0 {
            String::new()
        } else {
            format!(".{micros:06}")
        }
    ))
}
pub(super) fn entry(logged: &Logged, work: &mut usize) -> Result<Option<Value>, FormatError> {
    let (kind, info) = match (logged.entry.operation.as_str(), logged.entry.value.as_ref()) {
        // fold_history has no clause for received atoms or opaque terms.
        // Only rows selected by the history query reach this point.
        (
            "rcv",
            HistoryValue::ClientReconnect(_)
            | HistoryValue::SnapshotSolo
            | HistoryValue::Event(
                Event::PeerDisconnected | Event::AdjustmentRejected(_) | Event::PoolRejected(_),
            ),
        ) => {
            return Err(FormatError::NativeCase);
        }
        // encode_info_ preserves the nested watcher status map. Its raw
        // channel and version tuples make JSX reject the entire info map.
        ("rcv", HistoryValue::ChannelUnlocked { .. }) => ("receive", Term::Invalid.encode_info()),
        (
            "rcv",
            HistoryValue::ChannelChanged {
                channel_id,
                channel,
                block,
                transaction_hash,
                transaction,
            },
        ) => {
            let cost = id_work(channel_id)
                .saturating_add(id_work(&block.0))
                .saturating_add(id_work(&transaction_hash.0));
            *work = work.checked_sub(cost).ok_or(FormatError::Capacity)?;
            let record = ae_chain::channel::Channel::deserialize(*channel_id, channel)
                .map_err(|_| FormatError::Payload)?;
            let body = crate::http::history_channel(record, work).ok_or(FormatError::Capacity)?;
            // encode_info_ preserves the serialized channel map on the
            // second pass while the outer IDs and transaction encode twice.
            (
                "receive",
                map([
                    ("chan_id", binary(channel_id)),
                    ("channel", Term::Channel(body)),
                    ("tx", Term::Signed(transaction.to_vec())),
                    ("tx_hash", binary(transaction_hash.0)),
                    ("block_hash", binary(block.0)),
                ])
                .encode_info(),
            )
        }
        (
            "rcv",
            HistoryValue::ChannelClosed {
                fields,
                closed_at,
                transaction,
            },
        ) => {
            let mut cost = id_work(&fields.transaction_hash.0)
                .saturating_add(id_work(&fields.block.0))
                .saturating_add(fields.height.as_bytes().len().saturating_pow(2));
            if let Some(at) = closed_at {
                cost = cost.saturating_add(at.height.as_bytes().len().saturating_pow(2));
            }
            *work = work.checked_sub(cost).ok_or(FormatError::Capacity)?;
            let height = |n: &Unsigned| number(num_bigint::BigUint::from_bytes_be(n.as_bytes()));
            let mut info = BTreeMap::from([
                ("tx".into(), Term::Signed(transaction.to_vec())),
                (
                    "tx_type".into(),
                    atom(fields.transaction_type.native_name()),
                ),
                ("tx_hash".into(), binary(fields.transaction_hash.0)),
                ("block_hash".into(), binary(fields.block.0)),
                ("height".into(), height(&fields.height)),
            ]);
            if let Some(at) = closed_at {
                // The watcher merges the previous request's closed_at map.
                // Only data and info maps receive recursive encoding.
                info.insert(
                    "closed_at".into(),
                    map([
                        ("height", height(&at.height)),
                        ("block_hash", binary(at.block.0)),
                    ]),
                );
            }
            ("receive", Term::Map(info).encode_info())
        }
        ("rpt", HistoryValue::Report(message)) => ("report", report(message, work)?),
        ("rcv", HistoryValue::Signature { tag, transaction }) => (
            "receive",
            map([
                ("tx_type", atom(tag.name())),
                ("tx", Term::Signed(transaction.to_vec())),
            ])
            .encode_info(),
        ),
        ("rcv", HistoryValue::SignatureError { tag, .. }) => (
            "receive",
            map([("tx_type", atom(tag.name())), ("tx", Term::Invalid)]).encode_info(),
        ),
        ("req", HistoryValue::Report(message)) => ("request", request(message)?.encode_info()),
        (
            "snd",
            HistoryValue::AbortError {
                channel,
                round,
                code,
            },
        ) => {
            peer_work(
                &codec::Message::UpdateError(codec::Rejected {
                    channel_id: channel,
                    round: round.clone(),
                    error_code: 0.into(),
                }),
                work,
            )?;
            *work = work
                .checked_sub(code.bytes().saturating_mul(8))
                .ok_or(FormatError::Capacity)?;
            let code = match code {
                signing::abort::Code::Integer(n) => number(n),
                signing::abort::Code::Binary(bytes) => binary(bytes),
            };
            (
                "send",
                map([
                    ("channel_id", binary(channel)),
                    ("round", number(round)),
                    ("error_code", code),
                ])
                .encode_info(),
            )
        }
        ("snd", HistoryValue::UnboundMessage { from, to, info }) => {
            // Charge the same conversion work as a bound peer message; the
            // undefined channel atom needs no more work than this fixed ID.
            peer_work(
                &codec::Message::Inband {
                    channel_id: &[0; 32],
                    from,
                    to,
                    info,
                },
                work,
            )?;
            (
                "send",
                map([
                    ("channel_id", atom("undefined")),
                    ("from", binary(from)),
                    ("to", binary(to)),
                    ("info", binary(info)),
                ])
                .encode_info(),
            )
        }
        ("snd" | "rcv", HistoryValue::Peer(message)) => (
            if logged.entry.operation == "snd" {
                "send"
            } else {
                "receive"
            },
            peer(message.message().map_err(FormatError::Codec)?, work)?.encode_info(),
        ),
        _ => return Ok(None),
    };
    Ok(Some(
        serde_json::json!({"type":kind,"tag":logged.entry.tag,"time":timestamp(logged.entry.timestamp)?,"info":info.encode_info().json().map_err(|_|FormatError::Payload)?}),
    ))
}
struct Output {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(std::io::Error::other("history response capacity"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl Snapshot {
    pub(in crate::channels) const MAXIMUM_JSON_BYTES: usize = BYTES;

    pub fn json(&self, maximum_bytes: usize) -> Result<Vec<u8>, FormatError> {
        if maximum_bytes > Self::MAXIMUM_JSON_BYTES {
            return Err(FormatError::Capacity);
        }
        let mut out = Output {
            bytes: Vec::new(),
            limit: maximum_bytes,
        };
        out.write_all(b"[").map_err(|_| FormatError::Capacity)?;
        let mut first = true;
        let mut work = WORK;
        for logged in self.entries() {
            if let Some(value) = entry(logged, &mut work)? {
                if !first {
                    out.write_all(b",").map_err(|_| FormatError::Capacity)?;
                }
                serde_json::to_writer(&mut out, &value).map_err(|_| FormatError::Capacity)?;
                first = false;
            }
        }
        out.write_all(b"]").map_err(|_| FormatError::Capacity)?;
        Ok(out.bytes)
    }
}

#[cfg(test)]
mod tests;
