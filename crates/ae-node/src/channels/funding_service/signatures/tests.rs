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
#[tokio::test]
async fn inherited_inbox_retains_receipts_through_wait_cancellation_and_same_state_resume() {
    let (sender, receiver) = mpsc::channel(MAILBOX);
    let bytes = Arc::new(Semaphore::new(COMMAND_BYTES));
    let handle = Handle {
        sender,
        bytes: bytes.clone(),
    };
    let signed = super::super::tests::signed();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut ticket = handle
        .submit_signature(SignTag::Create, signed, deadline)
        .unwrap();
    let mut inbox = Some(Inbox::new(receiver, VecDeque::new()));
    let command = receive(&mut inbox, "awaiting_signature").await;
    inbox
        .as_mut()
        .unwrap()
        .postpone("awaiting_signature", command)
        .unwrap();
    assert!(
        timeout_at(
            Instant::now() + Duration::from_millis(5),
            receive(&mut inbox, "awaiting_signature")
        )
        .await
        .is_err()
    );
    assert!(matches!(
        ticket.wait(Instant::now()).await,
        Err(CommandError::Timeout)
    ));
    assert!(bytes.available_permits() < COMMAND_BYTES);
    // Moving an owned inbox to the resumed dispatcher does not make its
    // already-postponed command eligible in the unchanged native state.
    let mut resumed = inbox.take();
    assert!(
        timeout_at(
            Instant::now() + Duration::from_millis(5),
            receive(&mut resumed, "awaiting_signature")
        )
        .await
        .is_err()
    );
    let command = receive(&mut resumed, "open").await;
    let _ = command.reply.send(Ok(()));
    drop(command._bytes);
    ticket.wait(deadline).await.unwrap();
    assert_eq!(bytes.available_permits(), COMMAND_BYTES);
    drop(handle);
    assert!(
        timeout_at(
            Instant::now() + Duration::from_millis(5),
            receive(&mut resumed, "open")
        )
        .await
        .is_err()
    );
}
