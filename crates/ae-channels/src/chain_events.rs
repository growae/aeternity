// aesc_fsm check_closing_event_ / process_incoming_forced_progress, fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: repository LICENSE.
use ae_types::Unsigned;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closing {
    Ignore,
    Solo,
    CanSlash,
}
pub fn closing(
    round: &Unsigned,
    solo_round: &Unsigned,
    is_closing: bool,
    local_round: &Unsigned,
) -> Closing {
    if !is_closing {
        return Closing::Ignore;
    }
    let minimum = if solo_round == &0.into() {
        round.clone()
    } else {
        solo_round
            .checked_sub(&1.into())
            .expect("positive solo round")
    };
    if local_round > &minimum {
        Closing::CanSlash
    } else {
        Closing::Solo
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Force {
    Postpone,
    Consume { closing: bool },
    Dispute { closing: bool },
    Keep,
}
pub fn force(
    mode: &str,
    solo_round: &Unsigned,
    is_closing: bool,
    local_round: &Unsigned,
    latest_forced: bool,
    forced_round: &Unsigned,
) -> Force {
    if !matches!(
        mode,
        "awaiting_leave_ack"
            | "awaiting_signature"
            | "awaiting_update_ack"
            | "channel_closing"
            | "dep_half_signed"
            | "dep_signed"
            | "mutual_closing"
            | "open"
            | "signed"
            | "wdraw_half_signed"
            | "wdraw_signed"
    ) {
        return Force::Postpone;
    }
    let next = local_round.add(&1.into());
    if !latest_forced && solo_round != &next || forced_round <= local_round {
        return Force::Dispute {
            closing: is_closing,
        };
    }
    if forced_round == &next {
        Force::Consume {
            closing: is_closing,
        }
    } else {
        Force::Keep
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_closing_and_force_progress_callback_decisions_match() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_chain_events.json"
        ))
        .unwrap();
        let n = |r: &serde_json::Value, k: &str| Unsigned::from(r[k].as_u64().unwrap());
        assert_eq!(data["closing"].as_array().unwrap().len(), 40);
        for row in data["closing"].as_array().unwrap() {
            let result = closing(
                &n(row, "round"),
                &n(row, "solo_round"),
                row["locked_until"] != 0,
                &1.into(),
            );
            assert_eq!(
                match result {
                    Closing::Ignore => "ignored",
                    Closing::Solo => "solo_closing",
                    Closing::CanSlash => "can_slash",
                },
                row["result"].as_str().unwrap(),
                "{row}"
            );
        }
        assert_eq!(data["force"].as_array().unwrap().len(), 256);
        for row in data["force"].as_array().unwrap() {
            let result = force(
                row["mode"].as_str().unwrap(),
                &n(row, "solo_round"),
                row["locked_until"] != 0,
                &1.into(),
                row["latest_fp"].as_bool().unwrap(),
                &n(row, "fp_round"),
            );
            let actual = &row["result"];
            let messages = actual["messages"].as_array().unwrap();
            match result {
                Force::Postpone => {
                    assert_eq!(actual["postpone"], true);
                    assert!(messages.is_empty());
                }
                Force::Consume { closing } => {
                    assert_eq!(actual["action"], "next");
                    assert_eq!(
                        actual["next"],
                        if closing { "channel_closing" } else { "open" }
                    );
                    assert_eq!(actual["last_reported"], row["fp_round"]);
                    assert_eq!(
                        messages[0]["report"]["info"]["info"],
                        "consumed_forced_progress"
                    );
                }
                Force::Dispute { closing } => {
                    assert_eq!(actual["action"], "keep");
                    assert_eq!(messages.len(), 1);
                    assert_eq!(
                        messages[0]["report"]["info"]["info"],
                        if closing { "can_slash" } else { "can_snapshot" }
                    );
                    assert!(actual["log_tags"].as_array().unwrap().is_empty());
                }
                Force::Keep => {
                    assert_eq!(actual["action"], "keep");
                    assert!(messages.is_empty());
                }
            }
        }
    }
}
