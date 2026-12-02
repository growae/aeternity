// aesc_fsm check_inband_msg / handle_call_(inband_msg), aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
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
}
