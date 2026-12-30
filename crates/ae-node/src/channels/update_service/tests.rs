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
            commands: Commands::new(sender, Arc::new(Semaphore::new(bytes)), 1 << 20),
            status,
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

#[tokio::test]
async fn peer_loss_records_a_single_notice_before_responder_recovery() {
    use ae_channels::{client::Policy, lifecycle::disconnected};
    for info in [true, false] {
        for connected in [true, false] {
            let mut policy = Policy::default();
            policy.flags.set("info", info).unwrap();
            let (mut reports, mut receiver) = client::Session::new(policy, None).unwrap();
            reports.set_channel([9; 32]).unwrap();
            if !connected {
                reports.observe_client_down(true);
            }
            let action = disconnected(false, Role::Responder, true, true);
            assert!(
                prepare_peer_down(&mut reports, action, Duration::from_secs(5))
                    .await
                    .unwrap()
            );
            // At the boundary where transport preparation can fail the
            // report must already be committed, even without a client.
            let history = reports.history(10, None, None);
            assert_eq!(
                history.len(),
                1 + usize::from(info) + usize::from(!connected)
            );
            assert_eq!(
                history[usize::from(info)].entry.value.as_ref(),
                &client::HistoryValue::Event(client::Event::PeerDisconnected)
            );
            if info {
                let report = history[0].entry.value.as_report().unwrap();
                assert_eq!(report.channel, Some([9; 32]));
                assert_eq!(
                    report.info,
                    client::Payload::Info("peer_disconnected".into())
                );
                if connected {
                    assert_eq!(&receiver.recv(deadline()).await.unwrap().message, report);
                }
            }
            drop(reports);
            assert!(matches!(
                receiver.recv(deadline()).await,
                Err(client::Error::Closed)
            ));
        }
    }
}

#[tokio::test]
async fn peer_loss_waits_for_client_room_without_repeating_the_disconnect() {
    use ae_channels::lifecycle::Disconnect;

    let (mut reports, mut receiver) = client::Session::new(Default::default(), None).unwrap();
    reports.set_channel([9; 32]).unwrap();
    // Occupy the report queue without adding unrelated history entries.
    const CLIENT_SLOTS: usize = 32;
    for n in 0..CLIENT_SLOTS {
        assert!(
            reports
                .transient_report("info", client::Payload::Info(n.to_string()), deadline())
                .await
                .unwrap()
        );
    }
    {
        let pending = prepare_peer_down(
            &mut reports,
            Disconnect::Reestablish,
            Duration::from_millis(5),
        );
        tokio::pin!(pending);
        assert!(
            tokio::time::timeout(Duration::from_millis(40), &mut pending)
                .await
                .is_err()
        );
        let first = receiver.recv(deadline()).await.unwrap();
        assert_eq!(first.message.info, client::Payload::Info("0".into()));
        assert!(timeout_at(deadline(), pending).await.unwrap().unwrap());
    }

    let history = reports.history(10, None, None);
    assert_eq!(history.len(), 2);
    assert_eq!(
        history[1].entry.value.as_ref(),
        &client::HistoryValue::Event(client::Event::PeerDisconnected)
    );
    let report = history[0].entry.value.as_report().unwrap();
    assert_eq!(report.channel, Some([9; 32]));
    assert_eq!(
        report.info,
        client::Payload::Info("peer_disconnected".into())
    );
    for n in 1..CLIENT_SLOTS {
        let entry = receiver.recv(deadline()).await.unwrap();
        assert_eq!(entry.message.info, client::Payload::Info(n.to_string()));
    }
    assert_eq!(&receiver.recv(deadline()).await.unwrap().message, report);
    drop(reports);
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}

#[tokio::test]
async fn peer_loss_during_closing_or_terminal_shutdown_does_not_reaccept() {
    use ae_channels::lifecycle::disconnected;
    for closing in [true, false] {
        let (mut reports, mut receiver) = client::Session::new(Default::default(), None).unwrap();
        let action = disconnected(closing, Role::Initiator, false, true);
        let result = prepare_peer_down(&mut reports, action, Duration::from_secs(5)).await;
        if closing {
            assert!(matches!(result, Ok(false)));
        } else {
            assert!(matches!(result, Err(Error::PeerClosed)));
        }
        drop(reports);
        assert!(matches!(
            receiver.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
    }
}

#[test]
fn retained_responder_can_attach_after_the_channel_starts_closing() {
    use ae_channels::lifecycle::{Disconnect, disconnected};
    assert_eq!(
        disconnected(false, Role::Responder, true, true),
        Disconnect::Reestablish
    );
    assert_eq!(
        peer_attachment(State::Open, Role::Responder, false),
        PeerAttachment::Accept
    );
    assert_eq!(
        peer_attachment(State::Open, Role::Responder, true),
        PeerAttachment::Reject
    );
    for connected in [false, true] {
        assert_eq!(
            peer_attachment(State::Closing, Role::Responder, connected),
            PeerAttachment::Accept
        );
        assert_eq!(
            peer_attachment(State::Closing, Role::Initiator, connected),
            PeerAttachment::Reject
        );
        assert_eq!(
            peer_attachment(State::Closed, Role::Responder, connected),
            PeerAttachment::Reject
        );
    }
}

#[test]
fn routed_attachment_follows_unhandled_call_policy_during_updates() {
    use ae_channels::adjustment::Kind::{Deposit, Withdraw};
    for state in [
        State::SIGNING_UPDATE,
        State::AwaitingAck,
        State::AwaitingLeaveAck,
        State::AdjustmentDepth(Deposit),
        State::AdjustmentDepth(Withdraw),
        State::MutualClosing,
    ] {
        assert_eq!(
            peer_attachment(state, Role::Responder, false),
            PeerAttachment::Postpone,
            "{state:?}"
        );
    }
    for state in [
        State::AdjustmentHalf(Deposit),
        State::AdjustmentHalf(Withdraw),
        State::AdjustmentLocked(Deposit),
        State::AdjustmentLocked(Withdraw),
        State::MutualClosed,
    ] {
        assert_eq!(
            peer_attachment(state, Role::Responder, false),
            PeerAttachment::Reject,
            "{state:?}"
        );
    }
}

#[test]
fn unaccepted_update_reply_is_retried_before_reading_another_frame() {
    assert_eq!(update_retry(Phase::AwaitingAck), UpdateRetry::ReceiveAgain);
    assert_eq!(update_retry(Phase::Open), UpdateRetry::Handoff);
    for phase in [
        Phase::AwaitingSignature,
        Phase::Committing,
        Phase::Recovering,
    ] {
        assert_eq!(update_retry(phase), UpdateRetry::ResumeSession, "{phase:?}");
    }
}

#[test]
fn client_cache_timeout_resumes_but_ownership_conflicts_stop() {
    use crate::channels::cache;
    let publication = |error| round::Error::Client(Box::new(client::Error::Cache(error)));
    assert!(retryable(&publication(cache::Error::Timeout)));
    for error in [
        cache::Error::StateChanged,
        cache::Error::Closed,
        cache::Error::Capacity,
    ] {
        assert!(!retryable(&publication(error)));
    }
}

#[test]
fn only_managed_inband_delivery_retries_transient_deadlines() {
    for error in [
        round::Error::Timeout,
        round::Error::Client(Box::new(client::Error::Timeout)),
    ] {
        assert!(InbandDelivery::Managed.retry(&error));
        assert!(!InbandDelivery::Standalone.retry(&error));
    }
    for error in [
        round::Error::Binding,
        round::Error::AlreadyAccepted,
        round::Error::Client(Box::new(client::Error::Closed)),
        round::Error::Client(Box::new(client::Error::Capacity)),
        round::Error::Client(Box::new(client::Error::Cache(
            super::super::cache::Error::Timeout,
        ))),
    ] {
        assert!(!InbandDelivery::Managed.retry(&error));
        assert!(!InbandDelivery::Standalone.retry(&error));
    }
}

#[tokio::test]
async fn restored_client_order_down_has_a_dedicated_slot_and_preserves_byte_credits() {
    use crate::channels::inbox::Control;
    let (_, mut receiver) = client::Attachment::new().unwrap();
    let original = Some(receiver.id());
    let mut control = Control::restored(&mut receiver);
    let commands = Commands::for_control(&control, 1024);
    let mut tickets: Vec<_> = (0..MAILBOX)
        .map(|n| commands.change_log_keep(n, deadline()).unwrap())
        .collect();
    assert!(matches!(
        commands.change_log_keep(44, deadline()),
        Err(CommandError::Capacity)
    ));
    drop(receiver);
    assert_eq!(control.receiver.len(), MAILBOX + 1);
    assert!(control.orders_down(original));
    let mut late = None;
    for (n, ticket) in tickets.iter_mut().enumerate() {
        let input = timeout_at(deadline(), control.receive(original))
            .await
            .unwrap()
            .unwrap();
        let Input::Command(command) = input else {
            panic!("monitor overtook call {n}")
        };
        assert!(matches!(command.kind,Kind::LogKeep(v) if v==n));
        if n == 0 {
            late = Some(commands.change_log_keep(51, deadline()).unwrap());
            assert!(matches!(
                commands.change_log_keep(52, deadline()),
                Err(CommandError::Capacity)
            ));
        }
        let held = commands.bytes.available_permits();
        command.answer(Ok(Reply::Done));
        assert_eq!(commands.bytes.available_permits(), held);
        assert!(matches!(ticket.wait(deadline()).await, Ok(Reply::Done)));
        assert_eq!(commands.bytes.available_permits(), held + 512);
    }
    assert!(matches!(
        timeout_at(deadline(), control.receive(original))
            .await
            .unwrap(),
        Some(Input::Down)
    ));
    assert!(!control.orders_down(original));
    drop(control);
    assert!(matches!(
        late.unwrap().wait(deadline()).await,
        Err(CommandError::Closed)
    ));
    assert_eq!(commands.bytes.available_permits(), BYTES);
}

#[tokio::test]
async fn restored_client_order_stale_down_cannot_remove_the_next_attachment() {
    use crate::channels::inbox::Control;
    let (_, mut old) = client::Attachment::new().unwrap();
    let (_, next) = client::Attachment::new().unwrap();
    let id = Some(next.id());
    let mut control = Control::restored(&mut old);
    let commands = Commands::for_control(&control, 1024);
    assert!(!control.orders_down(id));
    drop(old);
    let mut ticket = commands.prune_local_calls(deadline()).unwrap();
    let Some(Input::Command(command)) = timeout_at(deadline(), control.receive(id)).await.unwrap()
    else {
        panic!("former receiver detached a new endpoint")
    };
    command.answer(Ok(Reply::Done));
    ticket.wait(deadline()).await.unwrap();
    assert_eq!(control.receiver.len(), 0);
    let held: Vec<_> = (0..MAILBOX)
        .map(|_| commands.prune_local_calls(deadline()).unwrap())
        .collect();
    assert!(matches!(
        commands.prune_local_calls(deadline()),
        Err(CommandError::Capacity)
    ));
    drop((control, held));
    assert_eq!(commands.bytes.available_permits(), BYTES);
}
