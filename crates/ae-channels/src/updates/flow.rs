// aesc_fsm awaiting_signature, awaiting_update_ack and common timeout policy.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{noise::Role, signing::Tag};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Open,
    SigningTransfer,
    SigningContract,
    SigningAck,
    SigningSolo(Tag),
    AwaitingAck,
    Closing,
    Closed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Timeout {
    Recover { respond: bool },
    Keep,
    Close,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerUpdate {
    Accept,
    Postpone,
    Conflict,
    Discard,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalUpdate {
    Begin,
    Postpone,
    Conflict,
    UnknownRequest,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerKind {
    Update,
    Deposit,
    Withdraw,
}
impl State {
    pub fn passive(self) -> bool {
        matches!(self, Self::Closing | Self::Closed)
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::AwaitingAck => "awaiting_update_ack",
            Self::Closing => "channel_closing",
            Self::Closed => "channel_closed",
            _ => "awaiting_signature",
        }
    }
    pub fn ongoing(self) -> bool {
        matches!(
            self,
            Self::SigningContract | Self::SigningAck | Self::SigningSolo(_) | Self::AwaitingAck
        )
    }
    pub fn timeout(self, role: Role, keep_running: bool) -> Timeout {
        match self {
            // Native fallback clears error_msg_type before timeout recovery
            // (which supplies no explicit msg_type), suppressing the peer send.
            Self::SigningContract | Self::SigningAck | Self::SigningSolo(_) | Self::AwaitingAck => {
                Timeout::Recover { respond: false }
            }
            _ if role == Role::Responder && keep_running => Timeout::Keep,
            _ => Timeout::Close,
        }
    }
    pub fn peer_update(self) -> PeerUpdate {
        match self {
            Self::Open => PeerUpdate::Accept,
            Self::SigningTransfer | Self::SigningSolo(_) => PeerUpdate::Postpone,
            Self::Closing | Self::Closed => PeerUpdate::Discard,
            _ => PeerUpdate::Conflict,
        }
    }
    pub fn local_update(self) -> LocalUpdate {
        match self {
            Self::Open => LocalUpdate::Begin,
            Self::SigningSolo(_) => LocalUpdate::Postpone,
            Self::SigningContract | Self::SigningAck => LocalUpdate::Conflict,
            _ => LocalUpdate::UnknownRequest,
        }
    }
    pub fn signing_tag(self) -> Option<Tag> {
        match self {
            Self::SigningTransfer | Self::SigningContract => Some(Tag::Update),
            Self::SigningAck => Some(Tag::UpdateAck),
            Self::SigningSolo(tag) => Some(tag),
            _ => None,
        }
    }
}
pub fn signing_error_respond(tag: Tag, code: u16) -> bool {
    tag != Tag::Update || code == 2 || code == 5
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_callback_timeouts_races_and_signing_errors_match() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/erlang_channel_update_service.json"
        ))
        .unwrap();
        let rows = data["flow"].as_array().unwrap();
        assert_eq!(rows.len(), 44);
        for row in rows {
            let state = match row["kind"].as_str().unwrap() {
                "open" => State::Open,
                "transfer" => State::SigningTransfer,
                "contract" => State::SigningContract,
                "incoming" => State::SigningAck,
                "ack" => State::AwaitingAck,
                _ => panic!(),
            };
            let peer = !row["peer"].as_array().unwrap().is_empty();
            match row["event"].as_str().unwrap() {
                "timeout" => {
                    let role = if row["role"] == "initiator" {
                        Role::Initiator
                    } else {
                        Role::Responder
                    };
                    match state.timeout(role, row["keep_running"].as_bool().unwrap()) {
                        Timeout::Recover { respond } => {
                            assert_eq!(row["action"], "next");
                            assert_eq!(row["next"], "open");
                            assert_eq!(respond, peer);
                            assert_eq!(row["reports"][0]["tag"], "conflict");
                        }
                        Timeout::Keep => {
                            assert_eq!(row["action"], "keep");
                            assert!(!peer);
                            assert!(row["reports"].as_array().unwrap().is_empty());
                        }
                        Timeout::Close => {
                            assert_eq!(row["action"], "stop");
                            assert!(!peer);
                            assert_eq!(row["reports"][0]["info"], "timeout");
                        }
                    }
                }
                "peer_update" => match state.peer_update() {
                    PeerUpdate::Postpone => {
                        assert_eq!(row["action"], "keep");
                        assert_eq!(row["postpone"], true);
                        assert!(!peer);
                    }
                    PeerUpdate::Conflict => {
                        assert_eq!(row["next"], "open");
                        assert!(peer);
                        assert_eq!(row["peer"][0]["message"]["error_code"], 2);
                    }
                    _ => panic!(),
                },
                "signed_error" => {
                    assert_eq!(row["next"], "open");
                    assert_eq!(
                        signing_error_respond(
                            state.signing_tag().unwrap(),
                            row["code"].as_u64().unwrap() as u16
                        ),
                        peer
                    );
                }
                "local_update" => {
                    assert_eq!(state.local_update(), LocalUpdate::Conflict);
                    assert_eq!(row["next"], "open");
                    assert!(peer);
                }
                _ => panic!(),
            }
            if row["action"] == "next" {
                assert_eq!(row["ongoing"], false);
                assert_eq!(row["reports"][0]["info"]["round"], 1);
            }
        }
    }
}
