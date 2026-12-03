use super::*;
#[tokio::test]
async fn native_late_signed_casts_distinguish_postponement_protocol_close_and_drop_history() {
    let rows: Vec<serde_json::Value> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_signature_postpone.json"
    )))
    .unwrap();
    assert_eq!(rows.len(), 15);
    for row in rows {
        let tag = if row["tag"] == "create_tx" {
            SignTag::Create
        } else {
            SignTag::FundingCreated
        };
        let phase = match row["state"].as_str().unwrap() {
            "accepted" => Some(Phase::AwaitingCreated),
            "half_signed" => Some(Phase::HalfSigned),
            "awaiting_locked" => Some(Phase::AwaitingLocked),
            "signed" => Some(Phase::Signed),
            "awaiting_signature" => Some(Phase::AwaitingSignature(SignTag::Create)),
            _ => None,
        };
        if let Some(phase) = phase {
            let action = funding_action(phase, tag);
            assert_eq!(
                action == Action::Postpone,
                row["postpone"].as_bool().unwrap()
            );
            assert_eq!(action == Action::Protocol, row["stop"] == "protocol_error");
        } else {
            let policy = ae_channels::client::Policy {
                log_keep: 64,
                ..Default::default()
            };
            let (mut session, _) = client::Session::new(policy, None).unwrap();
            let signed =
                Signed::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap()).unwrap();
            let history_tag = if row["state"] == "open" {
                "signed"
            } else {
                "unknown"
            };
            session
                .log_dropped_signature(history_tag, super::tag(tag), &signed)
                .unwrap();
            let history = session
                .history_snapshot(&client::HistoryQuery::new(64, None, None).unwrap())
                .unwrap();
            let entries: Vec<_> = history.entries().iter().map(|entry| {
                let client::HistoryValue::Signature { tag, transaction } = entry.entry.value.as_ref() else { panic!("signature history") };
                serde_json::json!({"operation":entry.entry.operation,"tag":entry.entry.tag,"signature_tag":tag.name(),"signed":hex::encode(transaction)})
            }).collect();
            assert_eq!(serde_json::json!(entries), row["history"]);
        }
    }
}
