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
        assume_depth::{Action, State as DepthState, Tag, Watch},
        funding::depth,
        mutual,
        noise::Role,
        opening::{Depth, Strategy},
        updates::flow::{State, Timeout},
    };
    use ae_execution::channels::{
        channel_key,
        state::{Signed, State as Ledger},
    };
    use ae_types::Unsigned;
    use serde_json::{Value, json};

    fn key(n: u64) -> [u8; 32] {
        let mut bytes = [0; 32];
        bytes[24..].copy_from_slice(&n.to_be_bytes());
        bytes
    }

    #[test]
    fn native_mutual_close_supersedes_a_deposit_watch_before_reinclusion_and_depth() {
        let events: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_chain_events.json"
        ))
        .unwrap();
        let fixture: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_lifecycle.json"
        ))
        .unwrap();
        let callbacks = fixture["closed"].as_array().unwrap();
        assert_eq!(callbacks.len(), 16);
        let mut seen = std::collections::BTreeSet::new();
        for row in events["ordinary"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "closed")
        {
            let origin = row["origin"].as_u64().unwrap();
            let prior = row["outstanding"].as_str().unwrap();
            assert!(matches!(origin, 1 | 2) && seen.insert((origin, prior)));
            let result = &row["result"];
            let raw = hex::decode(result["state"].as_str().unwrap()).unwrap();
            let ledger = Ledger::deserialize(&raw, Default::default(), Default::default()).unwrap();
            let (round, create) = ledger.latest_signed().unwrap();
            assert_eq!(round, Unsigned::from(1u64));
            let close =
                Signed::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap()).unwrap();
            mutual::expected(&close, channel_key(create).unwrap()).unwrap();
            let hash = close.hash();
            let other = Hash256(key(123));
            let mut depth_state = DepthState::default();
            if prior != "none" {
                depth_state.set_watch(Watch {
                    tag: Tag::Deposit,
                    transaction: match prior {
                        "same" => hash,
                        "other" => other,
                        _ => panic!("unexpected prior watch"),
                    },
                });
            }
            let depth = depth::minimum(
                &Depth {
                    strategy: Strategy::Plain,
                    value: 3.into(),
                },
                close.transaction().view().fee(),
                &1.into(),
            )
            .unwrap();
            let min_depth = result["messages"][0]["watch"]["min_depth"]
                .as_u64()
                .unwrap();
            assert_eq!(depth, Unsigned::from(min_depth));
            depth_state.set_watch(Watch {
                tag: Tag::Closed,
                transaction: hash,
            });
            let watch = depth_state.watch().unwrap();
            // The callback harness routes watcher events through key(9).
            // The close transaction itself uses the ledger's channel ID.
            assert_eq!(
                result["messages"],
                json!([
                    {"channel": hex::encode(key(9)), "watch":{
                        "type": watch.tag.name(), "mode": "tx_hash",
                        "min_depth": 3,
                        "tx_hash": hex::encode(watch.transaction.0)
                    }},
                    {"report":{"tag":"on_chain_tx","info":{
                        "info":"channel_closed", "type":"channel_close_mutual_tx",
                        "tx":hex::encode(close.encode())
                    }}}
                ])
            );
            assert_eq!(result["last_change"], hex::encode(hash.0));
            assert_eq!(result["action"], "next");
            assert_eq!(result["postpone"], false);
            assert_eq!(result["next"], State::Closed.name());
            assert_eq!(result["log_tags"], json!(["on_chain_tx", "channel_closed"]));
            assert_eq!(
                depth_state.assume(State::Closed.name(), other),
                Action::UnknownRequest
            );

            // The independent lifecycle capture starts from this same
            // serialized state and close transaction. Each row is a branch.
            for step in callbacks {
                let same_channel = key(step["channel"].as_u64().unwrap()) == key(9);
                let observed = if step["same"] == true { hash } else { other };
                let next = &step["result"];
                assert_eq!(next["state"], result["state"]);
                let decision = match step["event"].as_str().unwrap() {
                    "change" => {
                        assert_eq!(next["last_change"], hex::encode(observed.0));
                        closed_change(watch.transaction, observed, same_channel)
                    }
                    "depth" => closed_depth(
                        watch.transaction,
                        Some(observed),
                        same_channel,
                        step["tag"].as_str().unwrap(),
                    ),
                    _ => panic!("unexpected callback"),
                };
                match decision {
                    ClosedEvent::Keep => {
                        assert_eq!(next["action"], "keep");
                        assert_eq!(next["next"], State::Closed.name());
                        assert_eq!(next["messages"], json!([]));
                    }
                    ClosedEvent::Stop(reason) => {
                        assert_eq!(next["action"], "stop");
                        assert_eq!(
                            next["messages"],
                            json!([
                                {"report":{"tag":"info","info":reason.report()}}
                            ])
                        );
                        assert_eq!(
                            next["next"],
                            if reason == Stop::ClosedConfirmed {
                                "normal"
                            } else {
                                reason.report()
                            }
                        );
                    }
                }
            }
            assert_eq!(ledger.serialize(Default::default()).unwrap(), raw);
        }
        assert_eq!(seen.len(), 6);
    }

    #[test]
    fn native_assumed_close_confirms_once_through_the_watch_limit() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_assume_depth.json"
        ))
        .unwrap();
        let phase = State::Closed.name();
        let mut counts = vec![];
        for row in cases
            .iter()
            .filter(|r| r["phase"] == phase && r["tag"] == "closed" && r["matching"] == "same")
        {
            let count = row["count"].as_u64().unwrap();
            counts.push(count);
            // Populate past assumptions through the public transition.
            let mut state = DepthState::default();
            for n in 1..=count {
                let old = Watch {
                    tag: Tag::Deposit,
                    transaction: Hash256(key(n + 100)),
                };
                state.set_watch(old);
                assert_eq!(
                    state.assume("awaiting_locked", old.transaction),
                    Action::Inject(old)
                );
                state.clear_watch();
            }
            let watch = Watch {
                tag: Tag::Closed,
                transaction: Hash256(key(42)),
            };
            state.set_watch(watch);
            let messages = &row["messages"];
            match state.assume(phase, watch.transaction) {
                Action::Inject(event) => {
                    assert_eq!(event, watch);
                    let ClosedEvent::Stop(reason) = closed_depth(
                        watch.transaction,
                        Some(event.transaction),
                        true,
                        event.tag.name(),
                    ) else {
                        panic!("matching close must terminate")
                    };
                    assert_eq!(reason, Stop::ClosedConfirmed);
                    assert!(state.was_assumed(watch.transaction));
                    assert_eq!(
                        messages,
                        &json!([
                            {"reply":"ok"},
                            {"report":{"tag":"info","info":reason.report()}},
                            {"step":"synthetic_or_real"},
                            {"terminated":"normal","past":count+1,"phase":phase},
                            {"down":"normal"}
                        ])
                    );
                }
                Action::BadAction => {
                    assert!(!state.was_assumed(watch.transaction));
                    assert_eq!(
                        messages[0]["terminated"][0],
                        "bad_action_from_state_function"
                    );
                    assert_eq!(messages[0]["past"], count);
                    assert!(
                        messages
                            .as_array()
                            .unwrap()
                            .iter()
                            .all(|m| m.get("reply").is_none())
                    );
                }
                other => panic!("unexpected close action: {other:?}"),
            }
            assert_eq!(row["after_call"]["alive"], false);
            assert!(row["late"].is_null());
        }
        assert_eq!(counts, [0, 10_000, 10_001]);
    }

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
