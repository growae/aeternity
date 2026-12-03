// aesc_fsm assume_minimum_depth and late watcher notifications, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use ae_types::Hash256;
use std::collections::BTreeSet;

pub const MAX_ASSUMPTIONS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tag {
    Funding,
    Deposit,
    Withdraw,
    Closed,
}
impl Tag {
    pub fn name(self) -> &'static str {
        match self {
            Self::Funding => "funding",
            Self::Deposit => "deposit",
            Self::Withdraw => "withdraw",
            Self::Closed => "closed",
        }
    }
}
pub fn transaction_type(tag: &str) -> &str {
    match tag {
        "funding" => "channel_create_tx",
        "deposit" => "channel_deposit_tx",
        "withdraw" => "channel_withdraw_tx",
        "closed" => "close",
        other => other,
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watch {
    pub tag: Tag,
    pub transaction: Hash256,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Inject(Watch),
    Postpone,
    NotReady,
    UnknownRequest,
    BadAction,
}
#[derive(Default)]
pub struct State {
    watch: Option<Watch>,
    past: BTreeSet<Hash256>,
}
impl State {
    pub fn watch(&self) -> Option<Watch> {
        self.watch
    }
    pub fn set_watch(&mut self, watch: Watch) {
        self.watch = Some(watch);
    }
    pub fn clear_watch(&mut self) {
        self.watch = None;
    }
    pub fn was_assumed(&self, hash: Hash256) -> bool {
        self.past.contains(&hash)
    }
    pub fn take_assumed(&mut self, hash: Hash256) -> bool {
        self.past.remove(&hash)
    }
    // Callers publish the reply before consuming the injected watcher event.
    // Snapshot watches do not replace the current chain operation.
    pub fn assume(&mut self, phase: &str, hash: Hash256) -> Action {
        if phase == "awaiting_open" {
            return Action::NotReady;
        }
        if let Some(watch) = self.watch.filter(|w| w.transaction == hash) {
            if matches!(phase, "awaiting_locked" | "channel_closed")
                && self.past.len() <= MAX_ASSUMPTIONS
            {
                self.past.insert(hash);
                return Action::Inject(watch);
            }
            // Native returns a malformed reply action. OTP terminates the FSM;
            // it does not send an ordinary not_allowed_now reply to the caller.
            return Action::BadAction;
        }
        if matches!(
            phase,
            "awaiting_signature"
                | "awaiting_locked"
                | "awaiting_update_ack"
                | "awaiting_leave_ack"
                | "mutual_closing"
        ) {
            Action::Postpone
        } else {
            Action::UnknownRequest
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    fn key(n: u64) -> Hash256 {
        let mut b = [0; 32];
        b[24..].copy_from_slice(&n.to_be_bytes());
        Hash256(b)
    }
    #[test]
    fn original_otp_assumption_actions_limits_and_late_confirmations_match() {
        let rows: Vec<Value> = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_assume_depth.json"
        ))
        .unwrap();
        assert_eq!(rows.len(), 288);
        for row in rows {
            let mut state = State::default();
            let count = row["count"].as_u64().unwrap();
            state.past.extend((1..=count).map(|n| key(n + 100)));
            let tag = match row["tag"].as_str().unwrap() {
                "funding" => Tag::Funding,
                "deposit" => Tag::Deposit,
                "withdraw" => Tag::Withdraw,
                "closed" => Tag::Closed,
                _ => panic!(),
            };
            if row["matching"] != "none" {
                state.set_watch(Watch {
                    tag,
                    transaction: key(42),
                });
            }
            let hash = if row["matching"] == "other" {
                key(43)
            } else {
                key(42)
            };
            let action = state.assume(row["phase"].as_str().unwrap(), hash);
            let messages = row["messages"].as_array().unwrap();
            match action {
                Action::Inject(watch) => {
                    assert_eq!(
                        watch,
                        Watch {
                            tag,
                            transaction: hash
                        }
                    );
                    assert_eq!(messages[0], json!({"reply":"ok"}));
                    assert!(state.was_assumed(hash));
                    assert_eq!(state.past.len(), count as usize + 1);
                    if let Some(late) = row["late"].as_object() {
                        assert_eq!(late["state"]["past"], count);
                        assert_eq!(late["messages"][0]["report"]["notice"], "already_assumed");
                        assert_eq!(
                            late["messages"][0]["report"]["info"]["event"],
                            "minimum_depth_achieved"
                        );
                        assert_eq!(
                            late["messages"][0]["report"]["info"]["tx_type"],
                            transaction_type(tag.name())
                        );
                        assert!(state.take_assumed(hash));
                        assert!(!state.take_assumed(hash));
                    }
                }
                Action::Postpone => assert!(messages.is_empty()),
                Action::NotReady => assert_eq!(messages, &[json!({"reply":["error","not_ready"]})]),
                Action::UnknownRequest => {
                    assert_eq!(messages, &[json!({"reply":["error","unknown_request"]})])
                }
                Action::BadAction => {
                    assert_eq!(row["after_call"]["alive"], false);
                    assert_eq!(
                        messages[0]["terminated"][0],
                        "bad_action_from_state_function"
                    );
                    assert_eq!(
                        messages[0]["terminated"][1],
                        json!(["reply", ["error", ["pid", "ref"], "not_allowed_now"]])
                    );
                    assert_eq!(state.past.len(), count as usize);
                    assert!(messages.iter().all(|m| m.get("reply").is_none()));
                }
            }
        }
    }
}
