// aesc_fsm awaiting_signature, awaiting_update_ack and common timeout policy.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{noise::Role, signing::Tag};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Open,
    AwaitingLeaveAck,
    SigningTransfer,
    SigningContract,
    SigningAck,
    SigningSolo(Tag),
    SigningAdjustment(crate::adjustment::Kind, bool),
    AdjustmentHalf(crate::adjustment::Kind),
    AdjustmentDepth(crate::adjustment::Kind),
    AdjustmentLocked(crate::adjustment::Kind),
    SigningShutdown,
    SigningShutdownAck,
    MutualClosing,
    MutualClosed,
    AwaitingAck,
    Closing,
    Closed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Timeout {
    Recover { respond: bool },
    Keep,
    Close,
    CloseSilent,
    ReturnClosing { clear: bool },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerUpdate {
    Accept,
    Postpone,
    Conflict,
    Discard,
    ProtocolError,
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
    Shutdown,
}
impl State {
    // Both local transfers and contract operations request an active
    // update signature. Keep the existing variant names for callers that
    // model the passive callback with ongoing_update cleared.
    pub const SIGNING_UPDATE: Self = Self::SigningContract;

    pub fn passive(self) -> bool {
        matches!(self, Self::Closing | Self::Closed)
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::AwaitingLeaveAck => "awaiting_leave_ack",
            Self::AdjustmentHalf(crate::adjustment::Kind::Deposit) => "dep_half_signed",
            Self::AdjustmentHalf(crate::adjustment::Kind::Withdraw) => "wdraw_half_signed",
            Self::AdjustmentDepth(_) => "awaiting_locked",
            Self::AdjustmentLocked(crate::adjustment::Kind::Deposit) => "dep_signed",
            Self::AdjustmentLocked(crate::adjustment::Kind::Withdraw) => "wdraw_signed",
            Self::AwaitingAck => "awaiting_update_ack",
            Self::Closing => "channel_closing",
            Self::Closed => "channel_closed",
            Self::MutualClosing => "mutual_closing",
            Self::MutualClosed => "mutual_closed",
            _ => "awaiting_signature",
        }
    }
    pub fn ongoing(self) -> bool {
        matches!(
            self,
            Self::SigningAdjustment(_, _)
                | Self::AdjustmentHalf(_)
                | Self::AdjustmentDepth(_)
                | Self::AdjustmentLocked(_)
                | Self::SigningContract
                | Self::SigningAck
                | Self::SigningSolo(_)
                | Self::AwaitingAck
                | Self::SigningShutdown
                | Self::MutualClosing
        )
    }
    pub fn timeout(self, role: Role, keep_running: bool) -> Timeout {
        self.timeout_with_closing(role, keep_running, false)
    }
    pub fn timeout_with_closing(self, role: Role, keep_running: bool, closing: bool) -> Timeout {
        match self {
            Self::MutualClosed => Timeout::CloseSilent,
            Self::SigningShutdown | Self::SigningShutdownAck | Self::MutualClosing if closing => {
                Timeout::ReturnClosing {
                    clear: self != Self::MutualClosing,
                }
            }
            // Native fallback clears error_msg_type before timeout recovery
            // (which supplies no explicit msg_type), suppressing the peer send.
            Self::SigningAdjustment(_, _)
            | Self::AdjustmentHalf(_)
            | Self::AdjustmentDepth(_)
            | Self::AdjustmentLocked(_)
            | Self::SigningContract
            | Self::SigningAck
            | Self::SigningSolo(_)
            | Self::AwaitingAck
            | Self::SigningShutdown
            | Self::MutualClosing => Timeout::Recover { respond: false },
            _ if role == Role::Responder && keep_running => Timeout::Keep,
            _ => Timeout::Close,
        }
    }
    pub fn peer_update(self) -> PeerUpdate {
        match self {
            Self::Open => PeerUpdate::Accept,
            Self::SigningTransfer
            | Self::AwaitingLeaveAck
            | Self::SigningSolo(_)
            | Self::SigningShutdownAck
            | Self::MutualClosed => PeerUpdate::Postpone,
            Self::MutualClosing | Self::AdjustmentDepth(_) | Self::AdjustmentLocked(_) => {
                PeerUpdate::ProtocolError
            }
            Self::Closing | Self::Closed => PeerUpdate::Discard,
            _ => PeerUpdate::Conflict,
        }
    }
    pub fn local_update(self) -> LocalUpdate {
        match self {
            Self::Open => LocalUpdate::Begin,
            Self::SigningTransfer
            | Self::AwaitingLeaveAck
            | Self::AwaitingAck
            | Self::AdjustmentDepth(_)
            | Self::SigningSolo(_)
            | Self::SigningShutdownAck
            | Self::MutualClosing => LocalUpdate::Postpone,
            Self::SigningAdjustment(_, _)
            | Self::SigningContract
            | Self::SigningAck
            | Self::SigningShutdown => LocalUpdate::Conflict,
            _ => LocalUpdate::UnknownRequest,
        }
    }
    // aesc_fsm postpones otherwise unhandled calls while a transition
    // is in progress. Updates with their own conflict rules are handled first.
    pub fn postpones_unhandled_call(self) -> bool {
        self.signing_tag().is_some()
            || matches!(
                self,
                Self::AwaitingAck
                    | Self::AwaitingLeaveAck
                    | Self::AdjustmentDepth(_)
                    | Self::MutualClosing
            )
    }
    pub fn signing_tag(self) -> Option<Tag> {
        match self {
            Self::SigningTransfer | Self::SigningContract => Some(Tag::Update),
            Self::SigningAck => Some(Tag::UpdateAck),
            Self::SigningSolo(tag) => Some(tag),
            Self::SigningAdjustment(kind, peer) => {
                Some(if peer { kind.created_tag() } else { kind.tag() })
            }
            Self::SigningShutdown => Some(Tag::Shutdown),
            Self::SigningShutdownAck => Some(Tag::ShutdownAck),
            _ => None,
        }
    }
}
pub fn signing_error_respond(tag: Tag, code: u16) -> bool {
    !matches!(
        tag,
        Tag::Update | Tag::Shutdown | Tag::Deposit | Tag::Withdraw
    ) || code == 2
        || code == 5
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn local_update_signing_recovers_while_a_passive_callback_postpones() {
        let active = State::SIGNING_UPDATE;
        let passive = State::SigningTransfer;
        assert_eq!(active.name(), passive.name());
        assert_eq!(active.signing_tag(), Some(Tag::Update));
        assert_eq!(passive.signing_tag(), active.signing_tag());
        assert!(active.ongoing());
        assert!(!passive.ongoing());
        assert_eq!(active.local_update(), LocalUpdate::Conflict);
        assert_eq!(passive.local_update(), LocalUpdate::Postpone);
        assert_eq!(active.peer_update(), PeerUpdate::Conflict);
        assert_eq!(passive.peer_update(), PeerUpdate::Postpone);
        for role in [Role::Initiator, Role::Responder] {
            for keep in [false, true] {
                assert_eq!(
                    active.timeout(role, keep),
                    Timeout::Recover { respond: false }
                );
                let passive_timeout = if role == Role::Responder && keep {
                    Timeout::Keep
                } else {
                    Timeout::Close
                };
                assert_eq!(passive.timeout(role, keep), passive_timeout);
            }
        }
    }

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
                        _ => panic!("non-mutual flow"),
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
