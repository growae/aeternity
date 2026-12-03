use super::*;
#[test]
fn original_early_calls_and_rejection_casts_preserve_reply_postpone_and_fatal_distinctions() {
    let rows: Vec<serde_json::Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_early_client.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 106);
    check(rows);
}
#[test]
fn restored_calls_and_signature_casts_match_original_state_admission() {
    let rows: Vec<serde_json::Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_restored_calls.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 26);
    check(rows);
}
fn check(rows: Vec<serde_json::Value>) {
    for row in rows {
        let state = State::from_name(row["state"].as_str().unwrap()).unwrap();
        let name = row["request"].as_str().unwrap();
        let expected = &row["result"];
        if matches!(name, "create_tx" | "funding_created") {
            let tag = if name == "create_tx" {
                Tag::Create
            } else {
                Tag::FundingCreated
            };
            match signature(
                state,
                Some(if row["expected"] == "funding_created" {
                    Tag::FundingCreated
                } else {
                    Tag::Create
                }),
                tag,
            ) {
                Signature::Postpone => assert_eq!(expected["postpone"], true, "{row}"),
                Signature::Protocol => assert_eq!(expected["stop"], "protocol_error", "{row}"),
                // The accepted rejection reaches native fallback, whose initial
                // offchain state has no stable signed transaction to restore.
                Signature::Accept => {
                    assert_eq!(expected["exception"], "error", "{row}");
                    assert_eq!(expected["reason"], "function_clause", "{row}");
                }
            }
        } else {
            let request = match name {
                "history" => Call::History,
                "slash" => Call::Slash,
                "settle" => Call::Settle,
                "abort" => Call::Abort,
                _ => Call::Transition,
            };
            match call(state, request) {
                Action::Postpone => assert_eq!(expected["postpone"], true, "{row}"),
                Action::History => assert_eq!(expected["replies"][0]["value"], "[]", "{row}"),
                Action::Error(error) => assert_eq!(expected["replies"][0]["error"], error, "{row}"),
            }
        }
    }
}
