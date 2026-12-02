// aesc_fsm channel_closed/channel_closing, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::noise::Role;
use ae_types::Hash256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disconnect {
    Keep,
    Reestablish,
    Stop,
}
pub fn disconnected(
    closing: bool,
    role: Role,
    keep_running: bool,
    may_disconnect: bool,
) -> Disconnect {
    if closing {
        Disconnect::Keep
    } else if role == Role::Responder && keep_running && may_disconnect {
        Disconnect::Reestablish
    } else {
        Disconnect::Stop
    }
}
pub fn entry_report(was_closing: bool, closing: bool) -> Option<&'static str> {
    (was_closing != closing).then_some(if closing { "closing" } else { "open" })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    Leave,
    ClosedConfirmed,
    ZombieChannel,
    UnexpectedTransaction,
    ChannelUnavailable,
}
impl Stop {
    pub fn report(self) -> &'static str {
        match self {
            Self::Leave => "leave",
            Self::ClosedConfirmed => "closed_confirmed",
            Self::ZombieChannel => "zombie_channel",
            Self::UnexpectedTransaction => "unexpected_tx_on_chain",
            Self::ChannelUnavailable => "not_found",
        }
    }
}
pub fn ordinary_change(expected: Option<Hash256>, hash: Hash256) -> Option<Stop> {
    expected
        .filter(|expected| *expected != hash)
        .map(|_| Stop::UnexpectedTransaction)
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClosedEvent {
    Keep,
    Stop(Stop),
}
pub fn closed_depth(
    expected: Hash256,
    hash: Option<Hash256>,
    same_channel: bool,
    tag: &str,
) -> ClosedEvent {
    if same_channel && tag == "closed" && hash == Some(expected) {
        ClosedEvent::Stop(Stop::ClosedConfirmed)
    } else {
        ClosedEvent::Keep
    }
}
pub fn closed_change(expected: Hash256, hash: Hash256, same_channel: bool) -> ClosedEvent {
    if same_channel && expected == hash {
        ClosedEvent::Keep
    } else {
        ClosedEvent::Stop(Stop::ZombieChannel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        noise::Role,
        updates::flow::{State, Timeout},
    };
    #[test]
    fn native_closed_confirmations_reinclusion_timeouts_and_disconnects_match() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_lifecycle.json"
        ))
        .unwrap();
        assert_eq!(fixture["closed"].as_array().unwrap().len(), 16);
        for row in fixture["closed"].as_array().unwrap() {
            let expected = Hash256([1; 32]);
            let hash = if row["same"] == true {
                expected
            } else {
                Hash256([2; 32])
            };
            let result = if row["event"] == "depth" {
                closed_depth(
                    expected,
                    Some(hash),
                    row["channel"] == 9,
                    row["tag"].as_str().unwrap(),
                )
            } else {
                closed_change(expected, hash, row["channel"] == 9)
            };
            match result {
                ClosedEvent::Keep => assert_eq!(row["result"]["action"], "keep"),
                ClosedEvent::Stop(reason) => {
                    assert_eq!(row["result"]["action"], "stop");
                    assert_eq!(
                        row["result"]["messages"][0]["report"]["info"],
                        reason.report()
                    );
                }
            }
        }
        for row in fixture["timeouts"].as_array().unwrap() {
            let mode = if row["mode"] == "channel_closed" {
                State::Closed
            } else {
                State::Closing
            };
            let role = if row["role"] == "initiator" {
                Role::Initiator
            } else {
                Role::Responder
            };
            assert_eq!(
                match mode.timeout(role, row["keep"].as_bool().unwrap()) {
                    Timeout::Keep => "keep",
                    Timeout::Close => "stop",
                    _ => panic!(),
                },
                row["result"]["action"]
            );
        }
        for row in fixture["disconnect"].as_array().unwrap() {
            let role = if row["role"] == "initiator" {
                Role::Initiator
            } else {
                Role::Responder
            };
            assert_eq!(
                row["result"]["action"],
                match disconnected(row["status"] == "closing", role, false, true) {
                    Disconnect::Keep => "keep",
                    Disconnect::Stop => "stop",
                    _ => panic!(),
                }
            );
        }
        for row in fixture["stray"].as_array().unwrap() {
            let state = if row["mode"] == "channel_closed" {
                State::Closed
            } else {
                State::Closing
            };
            assert!(state.passive());
            assert_eq!(row["result"]["action"], "keep");
            assert_eq!(row["result"]["postpone"], false);
        }
        for row in fixture["enter"].as_array().unwrap() {
            assert_eq!(row["ongoing_after"], false);
            assert_eq!(
                row["result"]["messages"].as_array().unwrap().len(),
                usize::from(entry_report(row["status"] == "closing", true).is_some())
            );
        }
        let events: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_chain_events.json"
        ))
        .unwrap();
        for row in events["ordinary"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] != "closed")
        {
            let hash = Hash256([1; 32]);
            let expected = match row["outstanding"].as_str().unwrap() {
                "none" => None,
                "same" => Some(hash),
                "other" => Some(Hash256([2; 32])),
                _ => panic!(),
            };
            assert_eq!(
                row["result"]["action"],
                if ordinary_change(expected, hash).is_some() {
                    "stop"
                } else {
                    "keep"
                }
            );
        }
    }
}
