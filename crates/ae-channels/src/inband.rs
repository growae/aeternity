// aesc_fsm check_inband_msg / handle_call_(inband_msg), aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidPayload;

// aesc_fsm:inband_msg converts JSON-decoded iodata before calling the FSM.
// Strings are UTF-8 binaries; only list elements may be integer bytes.
pub fn json_payload(value: &serde_json::Value) -> Result<Vec<u8>, InvalidPayload> {
    use serde_json::Value;
    if !matches!(value, Value::String(_) | Value::Array(_)) {
        return Err(InvalidPayload);
    }
    let mut output = Vec::new();
    let mut stack = vec![std::slice::from_ref(value).iter()];
    while let Some(items) = stack.last_mut() {
        match items.next() {
            None => {
                stack.pop();
            }
            Some(Value::Array(items)) => stack.push(items.iter()),
            Some(Value::String(text)) => {
                if text.len() > crate::codec::MAX_INBAND_MESSAGE - output.len() {
                    return Err(InvalidPayload);
                }
                output.extend_from_slice(text.as_bytes());
            }
            Some(Value::Number(n)) => {
                let byte = n
                    .as_u64()
                    .and_then(|n| u8::try_from(n).ok())
                    .ok_or(InvalidPayload)?;
                if output.len() == crate::codec::MAX_INBAND_MESSAGE {
                    return Err(InvalidPayload);
                }
                output.push(byte);
            }
            _ => return Err(InvalidPayload),
        }
    }
    Ok(output)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Disconnected,
    Channel,
    Sender,
    Recipient,
    Addresses,
    UnknownRecipient,
}
impl Error {
    pub fn native(self) -> &'static str {
        match self {
            Self::Disconnected => "client_disconnected",
            Self::Channel => "chain_id_mismatch",
            Self::Sender => "invalid_sender",
            Self::Recipient => "invalid_recipient",
            Self::Addresses => "invalid_addresses",
            Self::UnknownRecipient => "unknown_recipient",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Notice {
    Direct,
    Forwarded,
    PleaseForward,
}
impl Notice {
    pub fn name(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Forwarded => "forwarded",
            Self::PleaseForward => "please_forward",
        }
    }
}
#[allow(clippy::too_many_arguments)]
pub fn incoming(
    connected: bool,
    channel: &[u8; 32],
    actual_channel: &[u8],
    me: &[u8; 32],
    other: &[u8; 32],
    from: &[u8],
    to: &[u8],
    forwarding: bool,
) -> Result<Notice, Error> {
    if !connected {
        return Err(Error::Disconnected);
    }
    if actual_channel != channel {
        return Err(Error::Channel);
    }
    match (to == me, from == other, forwarding) {
        (true, true, _) => Ok(Notice::Direct),
        (true, _, true) => Ok(Notice::Forwarded),
        (_, true, true) => Ok(Notice::PleaseForward),
        (true, _, _) => Err(Error::Sender),
        (_, true, _) => Err(Error::Recipient),
        _ => Err(Error::Addresses),
    }
}
pub fn outgoing(
    me: &[u8; 32],
    other: &[u8; 32],
    from: &[u8],
    to: &[u8],
    forwarding: bool,
) -> Result<(), Error> {
    if forwarding || from == me && to == other {
        Ok(())
    } else {
        Err(Error::UnknownRecipient)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_json_iodata_and_payload_limits_match_public_fsm_wrapper() {
        use serde_json::json;
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_messages.json"
        ))
        .unwrap();
        for row in fixture["payloads"].as_array().unwrap() {
            let input = match row["name"].as_str().unwrap() {
                "text" => json!("hello"),
                "unicode" => json!("hé"),
                "empty" => json!([]),
                "nested" => json!(["a", [0, 255, [98]], "z"]),
                "integer" => json!(65),
                "float" => json!(1.0),
                "map" => json!({"a":1}),
                "null" => json!(null),
                "boolean" => json!(true),
                "negative" => json!([-1]),
                "wide" => json!([256]),
                "float_byte" => json!([1.0]),
                "max" => json!("a".repeat(65000)),
                "over" => json!("a".repeat(65001)),
                _ => panic!("unknown case"),
            };
            match json_payload(&input) {
                Ok(bytes) => {
                    assert_eq!(row["result"], "ok", "{row}");
                    assert_eq!(row["output"]["bytes"], bytes.len());
                    assert_eq!(
                        row["output"]["sha256"],
                        hex::encode(ae_crypto::sha256(&bytes).0)
                    );
                }
                Err(_) => assert_eq!(row["result"], json!(["error", "invalid_request"]), "{row}"),
            }
        }
        assert_eq!(fixture["payloads"].as_array().unwrap().len(), 14);
    }
    fn key(n: u64) -> [u8; 32] {
        let mut k = [0; 32];
        k[24..].copy_from_slice(&n.to_be_bytes());
        k
    }
    #[test]
    fn native_message_addressing_forwarding_and_disconnected_precedence_match() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_update_service.json"
        ))
        .unwrap();
        assert_eq!(data["inband"].as_array().unwrap().len(), 32);
        for row in data["inband"].as_array().unwrap() {
            let result = incoming(
                row["connected"].as_bool().unwrap(),
                &key(9),
                &key(row["channel"].as_u64().unwrap()),
                &key(1),
                &key(2),
                &key(row["from"].as_u64().unwrap()),
                &key(row["to"].as_u64().unwrap()),
                row["forwarding"].as_bool().unwrap(),
            );
            assert_eq!(
                result.map_or_else(Error::native, Notice::name),
                row["result"].as_str().unwrap(),
                "{row}"
            );
        }
        assert_eq!(data["outgoing"].as_array().unwrap().len(), 24);
        for row in data["outgoing"].as_array().unwrap() {
            let from = row["from"].as_u64().unwrap();
            let from = if from == 0 { 1 } else { from };
            let result = outgoing(
                &key(1),
                &key(2),
                &key(from),
                &key(row["to"].as_u64().unwrap()),
                row["forwarding"].as_bool().unwrap(),
            );
            assert_eq!(
                result.map_or_else(Error::native, |_| "ok"),
                row["result"].as_str().unwrap(),
                "{row}"
            );
            assert_eq!(result.is_ok(), !row["peer"].as_array().unwrap().is_empty());
        }
    }

    #[test]
    fn inband_notices_and_receipts_follow_both_channel_roles() {
        use crate::{client, codec};
        // Native inband_msg callbacks receive messages before deciding
        // whether to notify the client. Forwarding only needs one known end.
        for (me, peer) in [(key(1), key(2)), (key(2), key(1))] {
            let channel = key(9);
            for (from, to, routed, plain) in [
                (peer, me, Ok(Notice::Direct), Ok(Notice::Direct)),
                (key(3), me, Ok(Notice::Forwarded), Err(Error::Sender)),
                (
                    peer,
                    key(3),
                    Ok(Notice::PleaseForward),
                    Err(Error::Recipient),
                ),
                (key(3), key(4), Err(Error::Addresses), Err(Error::Addresses)),
            ] {
                // aesc_codec encodes three 32-byte fields followed by
                // a two-byte length and the original binary payload.
                let mut frame = vec![96];
                frame.extend(channel);
                frame.extend(from);
                frame.extend(to);
                frame.extend([0, 3, 7, 0, 255]);
                let expected_message = codec::Message::Inband {
                    channel_id: &channel,
                    from: &from,
                    to: &to,
                    info: &[7, 0, 255],
                };
                assert_eq!(expected_message.encode(Default::default()).unwrap(), frame);
                let codec::Message::Inband {
                    channel_id,
                    from,
                    to,
                    info,
                } = codec::decode(&frame, Default::default()).unwrap()
                else {
                    unreachable!()
                };
                assert_eq!(info, &[7, 0, 255]);
                for (forwarding, expected) in [(true, routed), (false, plain)] {
                    let receive = |connected, id: &[u8; 32]| {
                        incoming(connected, id, channel_id, &me, &peer, from, to, forwarding)
                    };
                    assert_eq!(receive(false, &key(8)), Err(Error::Disconnected));
                    assert_eq!(receive(true, &key(8)), Err(Error::Channel));
                    let result = receive(true, &channel);
                    assert_eq!(result, expected);
                    if let Ok(notice) = result {
                        let message = client::Report::decorate(
                            "message".into(),
                            info,
                            Some(notice.name().into()),
                            Some(channel),
                            false,
                            None,
                        );
                        let disabled = client::prepare(false, true, message.clone());
                        assert!(!disabled.send && disabled.report.is_none());
                        let enabled = client::prepare(true, true, message);
                        assert!(enabled.send);
                        let report = enabled.report.unwrap();
                        let expected_notice = match (from == peer, to == me) {
                            (true, true) => "direct",
                            (true, false) => "please_forward",
                            (false, true) => "forwarded",
                            _ => unreachable!(),
                        };
                        assert_eq!(report.notice.as_deref(), Some(expected_notice));
                        assert_eq!(report.info, info);
                        assert_eq!(report.channel, Some(channel));
                    }
                }
            }
        }
    }
}
