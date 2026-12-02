// aesc_fsm leave and awaiting_leave_ack, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{
    noise::Role,
    updates::flow::{LocalUpdate, State},
};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Peer {
    Ignore,
    Finish {
        acknowledge: bool,
        keep_open: bool,
        notice: bool,
    },
    WrongChannel,
}
pub fn incoming(
    awaiting: bool,
    acknowledgement: bool,
    same_channel: bool,
    role: Role,
    keep_running: bool,
) -> Peer {
    if !awaiting && acknowledgement {
        return Peer::Ignore;
    }
    if !same_channel {
        return if awaiting {
            Peer::WrongChannel
        } else {
            Peer::Ignore
        };
    }
    let notice = role == Role::Responder && keep_running;
    Peer::Finish {
        acknowledge: !acknowledgement,
        keep_open: !awaiting && notice,
        notice,
    }
}
pub fn command(state: State) -> LocalUpdate {
    if state == State::Open {
        LocalUpdate::Begin
    } else if state.signing_tag().is_some()
        || matches!(
            state,
            State::AwaitingAck
                | State::AdjustmentDepth(_)
                | State::MutualClosing
                | State::AwaitingLeaveAck
        )
    {
        LocalUpdate::Postpone
    } else {
        LocalUpdate::UnknownRequest
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::updates::flow::{PeerUpdate, Timeout};
    #[test]
    fn native_leave_commands_peer_errors_reports_cache_order_and_timeouts_match() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_leave_flow.json"
        ))
        .unwrap();
        let rows = data["flow"].as_array().unwrap();
        assert_eq!(rows.len(), 159);
        for row in rows {
            let awaiting = row["mode"] == "awaiting_leave_ack";
            let state = match row["mode"].as_str().unwrap() {
                "open" => State::Open,
                "awaiting_leave_ack" => State::AwaitingLeaveAck,
                "awaiting_signature" => State::SigningTransfer,
                "awaiting_update_ack" => State::AwaitingAck,
                "awaiting_locked" => State::AdjustmentDepth(crate::adjustment::Kind::Deposit),
                "mutual_closing" => State::MutualClosing,
                "mutual_closed" => State::MutualClosed,
                "dep_half_signed" => State::AdjustmentHalf(crate::adjustment::Kind::Deposit),
                "wdraw_half_signed" => State::AdjustmentHalf(crate::adjustment::Kind::Withdraw),
                "dep_signed" => State::AdjustmentLocked(crate::adjustment::Kind::Deposit),
                "wdraw_signed" => State::AdjustmentLocked(crate::adjustment::Kind::Withdraw),
                "channel_closing" => State::Closing,
                "channel_closed" => State::Closed,
                _ => panic!(),
            };
            let role = if row["role"] == "responder" {
                Role::Responder
            } else {
                Role::Initiator
            };
            let keep = row["keep"].as_bool().unwrap();
            let events = row["events"].as_array().unwrap();
            let report = row["report"].as_bool().unwrap() && row["connected"].as_bool().unwrap();
            if matches!(state, State::Open | State::AwaitingLeaveAck) {
                assert!(!state.ongoing());
            }
            assert_eq!(row["ongoing"], false);
            match row["event"].as_str().unwrap() {
                "peer_leave" | "peer_ack" => match incoming(
                    awaiting,
                    row["event"] == "peer_ack",
                    row["channel"] == 9,
                    role,
                    keep,
                ) {
                    Peer::Ignore => {
                        assert_eq!(row["action"], "keep");
                        assert!(events.is_empty());
                    }
                    Peer::WrongChannel => {
                        assert_eq!(row["action"], "stop");
                        let offset = usize::from(row["connected"] == true);
                        assert_eq!(events.len(), offset + 1);
                        if offset == 1 {
                            assert_eq!(events[0]["report"]["tag"], "error");
                        }
                        assert_eq!(events[offset]["peer"], "generic_error");
                        assert_eq!(
                            events[offset]["message"]["data"]["hex"],
                            hex::encode("channel_id_mismatch")
                        );
                    }
                    Peer::Finish {
                        acknowledge,
                        keep_open,
                        notice,
                    } => {
                        assert_eq!(row["action"], if keep_open { "keep" } else { "stop" });
                        let mut position = 0;
                        if acknowledge {
                            assert_eq!(events[position]["peer"], "leave_ack");
                            position += 1;
                        }
                        if report {
                            assert_eq!(events[position]["report"]["tag"], "leave");
                            assert!(events[position]["report"]["info"]["signed"].is_string());
                            assert_eq!(
                                events[position]["report"]
                                    .get("notice")
                                    .and_then(|n| n.as_str()),
                                notice.then_some("keep_running")
                            );
                            position += 1;
                        }
                        assert_eq!(events[position]["cache"]["state"], row["state"]);
                        assert_eq!(
                            events[position]["cache"]["options"]["last_channel_change"]["hex"],
                            format!("{:064x}", 7)
                        );
                        assert_eq!(events.len(), position + 1);
                    }
                },
                "local_leave" => match command(state) {
                    LocalUpdate::Begin => {
                        assert_eq!(row["next"], "awaiting_leave_ack");
                        assert_eq!(events.len(), 2);
                        assert_eq!(events[0]["peer"], "leave");
                        assert_eq!(events[1]["reply"], "ok");
                    }
                    LocalUpdate::Postpone => {
                        assert_eq!(row["postpone"], true);
                        assert!(events.is_empty());
                    }
                    LocalUpdate::UnknownRequest => {
                        assert_eq!(row["action"], "keep");
                        assert_eq!(row["postpone"], false);
                        assert_eq!(row["replies"][0]["tuple"][1]["atom"], "unknown_request");
                    }
                    other => panic!("{other:?}"),
                },
                "timeout" => match state.timeout(role, keep) {
                    Timeout::Keep => {
                        assert_eq!(row["action"], "keep");
                        assert!(events.is_empty());
                    }
                    Timeout::Close => {
                        assert_eq!(row["action"], "stop");
                        assert_eq!(events[0]["report"]["info"], "timeout");
                    }
                    other => panic!("{other:?}"),
                },
                "update" => {
                    assert_eq!(state.peer_update(), PeerUpdate::Postpone);
                    assert_eq!(row["postpone"], true);
                }
                "local_mutual" | "local_force" => {
                    assert_eq!(command(state), LocalUpdate::Postpone);
                    assert_eq!(row["postpone"], true);
                }
                "local_update" => {
                    assert_eq!(state.local_update(), LocalUpdate::Postpone);
                    assert_eq!(row["postpone"], true);
                }
                _ => panic!(),
            }
        }
    }
}
