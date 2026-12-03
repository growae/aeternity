use super::*;
fn mailbox(bytes: usize) -> (Handle, mpsc::Receiver<Input>) {
    let (sender, commands) = mpsc::channel(MAILBOX);
    let (_, status) = signal::channel(Status {
        peer_connected: true,
        phase: Phase::Open,
        round: 1.into(),
        connected: true,
    });
    (
        Handle {
            sender,
            bytes: Arc::new(Semaphore::new(bytes)),
            status,
            call_bytes: 1 << 20,
        },
        commands,
    )
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[tokio::test]
async fn receipts_hold_credits_until_consumed_and_wait_timeout_keeps_work() {
    let (handle, mut commands) = mailbox(512);
    let mut ticket = handle.handoff(deadline()).unwrap();
    assert!(matches!(
        ticket.wait(Instant::now()).await,
        Err(CommandError::Timeout)
    ));
    assert!(matches!(
        handle.handoff(deadline()),
        Err(CommandError::Capacity)
    ));
    let Input::Command(command) = commands.recv().await.unwrap() else {
        panic!("update command")
    };
    assert!(!command.reply.is_closed());
    Driver::answer(command, Ok(Reply::Done));
    assert_eq!(handle.bytes.available_permits(), 0);
    assert!(matches!(ticket.wait(deadline()).await, Ok(Reply::Done)));
    assert_eq!(handle.bytes.available_permits(), 512);
    assert!(matches!(
        ticket.wait(deadline()).await,
        Err(CommandError::Completed)
    ));
    let ticket = handle.handoff(deadline()).unwrap();
    let Input::Command(command) = commands.recv().await.unwrap() else {
        panic!("update command")
    };
    Driver::answer(command, Ok(Reply::Done));
    assert_eq!(handle.bytes.available_permits(), 0);
    drop(ticket);
    assert_eq!(handle.bytes.available_permits(), 512);
}
#[tokio::test]
async fn dropped_receipts_do_not_cancel_commands_and_mailbox_rejects_without_leaks() {
    let (handle, mut commands) = mailbox(BYTES);
    for _ in 0..MAILBOX {
        drop(handle.handoff(deadline()).unwrap());
    }
    assert_eq!(handle.bytes.available_permits(), BYTES - MAILBOX * 512);
    assert!(matches!(
        handle.handoff(deadline()),
        Err(CommandError::Capacity)
    ));
    assert_eq!(handle.bytes.available_permits(), BYTES - MAILBOX * 512);
    for _ in 0..MAILBOX {
        let Input::Command(command) = commands.recv().await.unwrap() else {
            panic!("update command")
        };
        assert!(command.reply.is_closed());
        Driver::answer(command, Ok(Reply::Done));
    }
    assert_eq!(handle.bytes.available_permits(), BYTES);
    drop(commands);
    assert!(matches!(
        handle.handoff(deadline()),
        Err(CommandError::Closed)
    ));
    assert_eq!(handle.bytes.available_permits(), BYTES);
}
#[tokio::test]
async fn invalid_inputs_and_expired_admission_do_not_enter_mailbox() {
    let (handle, mut commands) = mailbox(BYTES);
    assert!(matches!(
        handle.handoff(Instant::now()),
        Err(CommandError::Timeout)
    ));
    assert!(matches!(
        handle.message(
            None,
            Arc::from([0; 32]),
            vec![0; codec::MAX_INBAND_MESSAGE + 1].into(),
            deadline()
        ),
        Err(CommandError::Capacity)
    ));
    assert!(matches!(
        handle.update(
            vec![Update::Meta {
                data: vec![0; 1 << 20]
            }]
            .into(),
            updates::Block::Hash(ae_types::Hash256::ZERO),
            deadline()
        ),
        Err(CommandError::Capacity)
    ));
    assert!(commands.try_recv().is_err());
    assert_eq!(handle.bytes.available_permits(), BYTES);
}
