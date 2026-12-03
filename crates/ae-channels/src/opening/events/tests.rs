use super::*;
use serde_json::{Value, json};

#[test]
fn original_opening_callbacks_match_early_casts_disconnects_and_timeouts() {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_opening_events.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 42);
    for row in rows {
        let state = match row["state"].as_str().unwrap() {
            "awaiting_connect" => State::AwaitingConnect,
            "initialized" => State::Initialized,
            "awaiting_open" => State::AwaitingOpen,
            value => panic!("unknown state {value}"),
        };
        let event = match row["event"].as_str().unwrap() {
            "signature_create" | "signature_created" => Event::Signature,
            "peer_other" => Event::OtherPeer,
            "inband" => Event::Inband,
            "peer_disconnect" => Event::PeerDisconnected,
            "client_disconnect" => Event::ClientDisconnected,
            "timeout" => Event::Timeout,
            value => panic!("unknown event {value}"),
        };
        let (outcome, reason) = match action(state, event, row["keep_running"].as_bool().unwrap()) {
            Action::Postpone => ("postpone", Value::Null),
            Action::Keep => ("keep", Value::Null),
            Action::Stop(reason) => (
                "stop",
                json!({"kind":"atom", "value":reason.atom().unwrap_or("normal")}),
            ),
        };
        assert_eq!(row["outcome"], outcome, "{row}");
        assert_eq!(row["reason"], reason, "{row}");
        assert_eq!(row["timer_rearmed"], outcome != "stop", "{row}");
    }
}
