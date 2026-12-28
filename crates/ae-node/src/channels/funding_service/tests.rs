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

fn depth_event(n: u8) -> watcher::Notification {
    watcher::Notification::MinimumDepth {
        channel: [17; 32],
        transaction: Some(ae_types::Hash256([n; 32])),
        tag: "funding".into(),
    }
}

#[test]
fn signed_replays_unmatched_watches_in_arrival_order_across_the_peer_lock() {
    let (mut reports, _receiver) = client::Session::new(Default::default(), None).unwrap();
    let mut inbox = Inbox::default();
    inbox.events.limit(3);
    Driver::unmatched_watch(Phase::Signed, depth_event(1), &mut inbox, &mut reports).unwrap();
    let (sender, mut receiver) = mpsc::channel(1);
    let handle = Handle {
        sender,
        bytes: Arc::new(Semaphore::new(COMMAND_BYTES)),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let _ticket = handle
        .submit_signature(SignTag::Create, signed(), deadline)
        .unwrap();
    inbox
        .events
        .postpone("signed", receiver.try_recv().unwrap())
        .unwrap();
    Driver::unmatched_watch(Phase::Signed, depth_event(2), &mut inbox, &mut reports).unwrap();
    assert!(matches!(
        Driver::unmatched_watch(Phase::Signed, depth_event(3), &mut inbox, &mut reports),
        Err(Error::Capacity)
    ));
    assert!(inbox.events.replay("signed").is_none());
    assert!(
        reports
            .history_snapshot(&client::HistoryQuery::default())
            .unwrap()
            .entries()
            .is_empty()
    );

    for n in [1, 2] {
        let Some(funding::Event::Chain(watcher::Notification::MinimumDepth {
            channel,
            transaction,
            tag,
        })) = inbox.event(Some("open")).unwrap()
        else {
            panic!("expected the postponed depth notification")
        };
        assert_eq!(channel, [17; 32]);
        assert_eq!(transaction, Some(ae_types::Hash256([n; 32])));
        assert_eq!(tag, "funding");
        if n == 1 {
            assert!(matches!(
                inbox.events.replay("open"),
                Some(Input::FundingSignature(_))
            ));
        }
    }
    assert_eq!(inbox.pending(), 0);
}

#[test]
fn unmatched_depth_before_our_lock_closes_but_a_closed_watch_discards_it() {
    for phase in [Phase::AwaitingLocked, Phase::Closed] {
        let (mut reports, _receiver) = client::Session::new(Default::default(), None).unwrap();
        let mut inbox = Inbox::default();
        let result = Driver::unmatched_watch(phase, depth_event(1), &mut inbox, &mut reports);
        assert_eq!(inbox.pending(), 0);
        let log = reports
            .history_snapshot(&client::HistoryQuery::default())
            .unwrap();
        let [row] = log.entries() else {
            panic!("expected one callback")
        };
        if phase == Phase::AwaitingLocked {
            assert!(matches!(
                result,
                Err(Error::Opening(ae_channels::opening::Error::Protocol))
            ));
            assert_eq!(row.entry.operation, "evt");
            assert_eq!(row.entry.tag, "close");
            assert_eq!(
                row.entry.value.as_ref(),
                &client::HistoryValue::Event(client::Event::CloseAtom("protocol_error".into()))
            );
        } else {
            result.unwrap();
            assert_eq!(row.entry.operation, "drop");
            assert_eq!(row.entry.tag, "minimum_depth_achieved");
        }
    }
}
