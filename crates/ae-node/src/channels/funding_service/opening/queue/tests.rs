use super::*;

fn command(bytes: &Arc<Semaphore>, index: u64) -> (Queued, Ticket) {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../ae-channels/tests/fixtures/erlang_channel_client_signing.json"
    ))
    .unwrap();
    let signed =
        Signed::decode(&hex::decode(fixture["cases"][0]["signed"].as_str().unwrap()).unwrap())
            .unwrap();
    let (reply, rx) = oneshot::channel();
    (
        Queued::Command(Command {
            tag: SignTag::Create,
            signed: Box::new(signed),
            deadline: Instant::now() + Duration::from_secs(index),
            reply,
            _bytes: bytes.clone().try_acquire_owned().unwrap(),
        }),
        Ticket(Some(rx)),
    )
}

#[tokio::test]
async fn opening_replay_preserves_order_and_ownership_until_state_changes() {
    let bytes = Arc::new(Semaphore::new(4));
    let mut events = Events::default();
    let mut deadlines = vec![];
    for n in 1..=3 {
        let (queued, ticket) = command(&bytes, n);
        let Queued::Command(ref command) = queued else {
            unreachable!()
        };
        deadlines.push(command.deadline);
        drop(ticket);
        events.push(State::AwaitingConnect, queued).unwrap();
    }
    assert_eq!(bytes.available_permits(), 1);
    assert!(events.replay(State::AwaitingConnect).is_none());
    for expected in &deadlines {
        let queued = events.replay(State::Initialized).unwrap();
        let Queued::Command(ref command) = queued else {
            unreachable!()
        };
        assert_eq!(command.deadline, *expected);
        assert!(command.reply.is_closed());
        events.push(State::Initialized, queued).unwrap();
    }
    assert!(events.replay(State::Initialized).is_none());
    for expected in deadlines {
        let Input::Command(command) = events.pop().unwrap() else {
            unreachable!()
        };
        assert_eq!(command.deadline, expected);
        drop(command);
    }
    assert!(events.pop().is_none());
    assert_eq!(bytes.available_permits(), 4);
}

#[tokio::test]
async fn opening_queue_capacity_and_drop_return_command_credits() {
    let bytes = Arc::new(Semaphore::new(3));
    let mut events = Events::default();
    events.limit(2);
    for _ in 0..2 {
        let (queued, ticket) = command(&bytes, 10);
        drop(ticket);
        events.push(State::Initialized, queued).unwrap();
    }
    let (queued, mut ticket) = command(&bytes, 10);
    assert!(matches!(
        events.push(State::Initialized, queued),
        Err(Error::Capacity)
    ));
    assert_eq!(bytes.available_permits(), 1);
    assert!(matches!(
        ticket.wait(Instant::now() + Duration::from_secs(1)).await,
        Err(CommandError::Closed)
    ));
    drop(events);
    assert_eq!(bytes.available_permits(), 3);
}

#[tokio::test]
async fn funding_handoff_retains_command_receipts_and_credits() {
    let bytes = Arc::new(Semaphore::new(1));
    let mut events = Events::default();
    let (queued, mut ticket) = command(&bytes, 10);
    events.push(State::Initialized, queued).unwrap();
    let (peers, mut signatures) = events.handoff(VecDeque::new());
    assert!(peers.is_empty());
    assert_eq!(bytes.available_permits(), 0);
    let command = signatures.pop_front().unwrap();
    assert_eq!(command.tag, SignTag::Create);
    let _ = command.reply.send(Ok(()));
    drop(command._bytes);
    ticket
        .wait(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(bytes.available_permits(), 1);
}
