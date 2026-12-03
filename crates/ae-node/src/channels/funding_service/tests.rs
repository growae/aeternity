use super::*;
pub(super) fn signed() -> Signed {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-channels/tests/fixtures/erlang_channel_client_signing.json"
    ))
    .unwrap();
    Signed::decode(&hex::decode(fixture["cases"][0]["signed"].as_str().unwrap()).unwrap()).unwrap()
}
#[tokio::test]
async fn command_mailbox_bounds_owned_work_and_releases_credits() {
    let (sender, mut commands) = mpsc::channel(MAILBOX);
    let bytes = Arc::new(Semaphore::new(COMMAND_BYTES));
    let handle = Handle {
        sender,
        bytes: bytes.clone(),
    };
    let tx = signed();
    let weight = signing::transaction_weight(&tx).unwrap() + 512;
    let deadline = Instant::now() + Duration::from_secs(5);
    for _ in 0..MAILBOX {
        drop(
            handle
                .submit_signature(SignTag::Create, tx.clone(), deadline)
                .unwrap(),
        );
    }
    assert_eq!(bytes.available_permits(), COMMAND_BYTES - weight * MAILBOX);
    assert!(matches!(
        handle.submit_signature(SignTag::Create, tx.clone(), deadline),
        Err(CommandError::Capacity)
    ));
    assert_eq!(bytes.available_permits(), COMMAND_BYTES - weight * MAILBOX);
    for _ in 0..MAILBOX {
        let Input::FundingSignature(command) = commands.recv().await.unwrap() else {
            panic!("signature command")
        };
        assert!(command.reply.is_closed());
        drop(command);
    }
    assert_eq!(bytes.available_permits(), COMMAND_BYTES);
    drop(commands);
    assert!(matches!(
        handle.submit_signature(SignTag::Create, tx, deadline),
        Err(CommandError::Closed)
    ));
    assert_eq!(bytes.available_permits(), COMMAND_BYTES);
}
#[tokio::test]
async fn command_bytes_are_reserved_before_queue_admission() {
    let tx = signed();
    let weight = signing::transaction_weight(&tx).unwrap() + 512;
    let (sender, mut commands) = mpsc::channel(MAILBOX);
    let bytes = Arc::new(Semaphore::new(weight - 1));
    let handle = Handle {
        sender,
        bytes: bytes.clone(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    assert!(matches!(
        handle.submit_signature(SignTag::Create, tx.clone(), deadline),
        Err(CommandError::Capacity)
    ));
    assert!(commands.try_recv().is_err());
    bytes.add_permits(1);
    let mut ticket = handle
        .submit_signature(SignTag::Create, tx, deadline)
        .unwrap();
    assert_eq!(bytes.available_permits(), 0);
    let Input::FundingSignature(command) = commands.recv().await.unwrap() else {
        panic!("signature command")
    };
    let _ = command.reply.send(Ok(()));
    drop(command._bytes);
    ticket.wait(deadline).await.unwrap();
    assert_eq!(bytes.available_permits(), weight);
}
