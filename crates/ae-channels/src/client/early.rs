// aesc_fsm opening/funding handle_common_event_ and handle_call_, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::signing::Tag;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    AwaitingConnect,
    AwaitingReestablish,
    ReestablishInit,
    Initialized,
    AwaitingOpen,
    Accepted,
    AwaitingSignature,
    HalfSigned,
    AwaitingLocked,
    Signed,
    Closed,
}
impl State {
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "awaiting_connect" => Self::AwaitingConnect,
            "awaiting_reestablish" => Self::AwaitingReestablish,
            "reestablish_init" => Self::ReestablishInit,
            "initialized" => Self::Initialized,
            "awaiting_open" => Self::AwaitingOpen,
            "accepted" => Self::Accepted,
            "awaiting_signature" => Self::AwaitingSignature,
            "half_signed" => Self::HalfSigned,
            "awaiting_locked" => Self::AwaitingLocked,
            "signed" => Self::Signed,
            "channel_closed" => Self::Closed,
            _ => return None,
        })
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    History,
    Transition,
    Slash,
    Settle,
    Abort,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    History,
    Postpone,
    Error(&'static str),
}
pub fn call(state: State, request: Call) -> Action {
    if state == State::AwaitingOpen {
        return Action::Error("not_ready");
    }
    match request {
        Call::History => Action::History,
        Call::Slash => Action::Error("channel_not_closing"),
        Call::Settle => Action::Error("channel_not_closed"),
        Call::Abort => Action::Error("not_allowed_now"),
        Call::Transition if matches!(state, State::AwaitingSignature | State::AwaitingLocked) => {
            Action::Postpone
        }
        Call::Transition => Action::Error("unknown_request"),
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signature {
    Accept,
    Postpone,
    Protocol,
}
pub fn signature(state: State, expected: Option<Tag>, actual: Tag) -> Signature {
    match state {
        State::AwaitingSignature if expected == Some(actual) => Signature::Accept,
        State::AwaitingOpen | State::AwaitingLocked => Signature::Protocol,
        _ => Signature::Postpone,
    }
}
#[cfg(test)]
mod tests;
