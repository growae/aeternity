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
        command_slots: Arc::new(Semaphore::new(sender.max_capacity())),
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
        command_slots: Arc::new(Semaphore::new(sender.max_capacity())),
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
        command_slots: Arc::new(Semaphore::new(sender.max_capacity())),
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

#[tokio::test]
async fn accepted_funding_locks_survive_a_full_report_queue_in_order() {
    use client::{Direction, Payload};

    let (mut reports, mut receiver) = client::Session::new(Default::default(), None).unwrap();
    reports.set_channel([9; 32]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    for n in 0..32 {
        assert!(
            reports
                .transient_report("info", Payload::Info(n.to_string()), deadline)
                .await
                .unwrap()
        );
    }
    for (index, direction) in [Direction::Sent, Direction::Received]
        .into_iter()
        .enumerate()
    {
        let pending =
            FundingReport::Locked(direction).deliver(&mut reports, Duration::from_millis(5));
        tokio::pin!(pending);
        assert!(
            tokio::time::timeout(Duration::from_millis(40), &mut pending)
                .await
                .is_err()
        );
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Info(index.to_string())
        );
        timeout_at(deadline, pending).await.unwrap().unwrap();
    }
    for n in 2..32 {
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Info(n.to_string())
        );
    }
    let history = reports.history(10, None, None);
    assert_eq!(history.len(), 2);
    for (row, event) in history
        .iter()
        .rev()
        .zip(["own_funding_locked", "funding_locked"])
    {
        let sent = receiver.recv(deadline).await.unwrap();
        assert_eq!(sent.message.info, Payload::Info(event.into()));
        assert_eq!(&sent.message, row.entry.value.as_report().unwrap());
    }
    drop(reports);
    assert!(matches!(
        receiver.recv(deadline).await,
        Err(client::Error::Closed)
    ));
}

#[tokio::test]
async fn cancelling_a_blocked_funding_delivery_leaves_no_partial_report() {
    let (mut reports, mut receiver) = client::Session::new(Default::default(), None).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    for n in 0..32 {
        reports
            .transient_report("info", client::Payload::Info(n.to_string()), deadline)
            .await
            .unwrap();
    }
    let tx = signed();
    let pending = FundingReport::Watched(&tx, "funding_signed")
        .deliver(&mut reports, Duration::from_millis(5));
    assert!(
        tokio::time::timeout(Duration::from_millis(40), pending)
            .await
            .is_err()
    );
    assert!(reports.history(10, None, None).is_empty());
    for n in 0..32 {
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            client::Payload::Info(n.to_string())
        );
    }
    drop(reports);
    assert!(matches!(
        receiver.recv(deadline).await,
        Err(client::Error::Closed)
    ));
}

#[tokio::test]
async fn funding_peer_loss_retries_only_the_notice_before_fallback_fails() {
    use ae_channels::lifecycle::Disconnect;
    use client::{ExitReason, Payload};

    let mut policy = ae_channels::client::Policy::default();
    policy.flags.set("debug", true).unwrap();
    let (mut reports, mut receiver) = client::Session::new(policy, None).unwrap();
    reports.set_channel([9; 32]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    reports
        .report(
            "info",
            Payload::Info("funding_signed".into()),
            None,
            deadline,
        )
        .await
        .unwrap();
    let prior = receiver.recv(deadline).await.unwrap();
    for n in 0..32 {
        reports
            .transient_report("info", Payload::Info(n.to_string()), deadline)
            .await
            .unwrap();
    }
    {
        let pending = Driver::report_peer_loss(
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
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Info("0".into())
        );
        assert!(matches!(
            timeout_at(deadline, pending).await.unwrap(),
            Err(Error::NativeException("function_clause"))
        ));
    }
    for n in 1..32 {
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Info(n.to_string())
        );
    }
    let reason = ExitReason::Exception("function_clause".into());
    reports.terminate(reason.clone(), deadline).await.unwrap();
    let notice = receiver.recv(deadline).await.unwrap();
    assert_eq!(notice.message.channel, Some([9; 32]));
    assert_eq!(
        notice.message.info,
        Payload::Info("peer_disconnected".into())
    );
    assert_eq!(
        receiver.recv(deadline).await.unwrap().message.info,
        Payload::Died(reason)
    );
    let debug = receiver.recv(deadline).await.unwrap();
    let Payload::Log(entries) = &debug.message.info else {
        panic!("missing debug log")
    };
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].entry.value.as_report().unwrap(), &prior.message);
    assert!(matches!(
        receiver.recv(deadline).await,
        Err(client::Error::Closed)
    ));
}

#[tokio::test]
async fn funding_closed_watch_notices_survive_client_backpressure() {
    use ae_channels::lifecycle::Stop;
    for reason in [Stop::ClosedConfirmed, Stop::ZombieChannel] {
        funding_stop_with_full_mailbox(reason).await;
    }
}

#[tokio::test]
async fn funding_unexpected_change_notifies_before_the_peer_send() {
    funding_stop_with_full_mailbox(ae_channels::lifecycle::Stop::UnexpectedTransaction).await;
}

async fn funding_stop_with_full_mailbox(reason: ae_channels::lifecycle::Stop) {
    use ae_channels::lifecycle::Stop;
    use client::{ExitReason, Payload};
    let mut policy = ae_channels::client::Policy::default();
    policy.flags.set("debug", true).unwrap();
    let (mut reports, mut receiver) = client::Session::new(policy, None).unwrap();
    let mut channel = [0; 32];
    channel[31] = 1;
    reports.set_channel(channel).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    for n in 0..32 {
        reports
            .transient_report("info", Payload::Info(n.to_string()), deadline)
            .await
            .unwrap();
    }
    let timeout = Duration::from_millis(5);
    let mut close = client::PeerClose::new(reason.report());
    {
        let publish = async {
            if reason == Stop::UnexpectedTransaction {
                FundingReport::PeerError(&mut close)
                    .deliver(&mut reports, timeout)
                    .await
            } else {
                Driver::report_closed_watch(&mut reports, reason, timeout).await
            }
        };
        tokio::pin!(publish);
        assert!(
            tokio::time::timeout(Duration::from_millis(40), &mut publish)
                .await
                .is_err()
        );
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Info("0".into())
        );
        timeout_at(deadline, publish).await.unwrap().unwrap();
    }
    for n in 1..32 {
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Info(n.to_string())
        );
    }
    let (exit, tag, expected) = match reason {
        Stop::ClosedConfirmed => (
            ExitReason::Atom("normal".into()),
            "info",
            vec!["info", "close"],
        ),
        Stop::UnexpectedTransaction => {
            // Resuming a published close must advance directly to the peer.
            close.publish(&mut reports, deadline).await.unwrap();
            (
                ExitReason::Error(reason.report().into()),
                "error",
                vec!["error", "close"],
            )
        }
        Stop::ZombieChannel => {
            use ae_chain::channel::{
                Channel,
                report::{Change, ChangeKind, Latest},
            };
            let fixture: serde_json::Value = serde_json::from_str(include_str!(
                "../../../../ae-chain/tests/fixtures/erlang_http_channels.json"
            ))
            .unwrap();
            let raw =
                hex::decode(fixture["dispatcher"][0]["channels"][0][1].as_str().unwrap()).unwrap();
            reports
                .log_zombie_channel(&Change {
                    kind: ChangeKind::Changed,
                    channel_id: channel,
                    channel: Arc::new(Channel::deserialize(channel, &raw).unwrap()),
                    latest: Latest {
                        block: ae_types::Hash256([4; 32]),
                        transaction: Arc::new(signed()),
                    },
                })
                .unwrap();
            (
                ExitReason::Atom(reason.report().into()),
                "info",
                vec!["close", "channel_changed", "info"],
            )
        }
        _ => unreachable!(),
    };
    reports.terminate(exit.clone(), deadline).await.unwrap();
    let notice = receiver.recv(deadline).await.unwrap();
    assert_eq!(notice.message.channel, Some(channel));
    assert_eq!(notice.message.tag, tag);
    assert_eq!(notice.message.info, Payload::Info(reason.report().into()));
    assert_eq!(
        receiver.recv(deadline).await.unwrap().message.info,
        Payload::Died(exit)
    );
    let debug = receiver.recv(deadline).await.unwrap();
    let Payload::Log(entries) = &debug.message.info else {
        panic!("missing final log")
    };
    assert_eq!(
        entries
            .iter()
            .map(|row| row.entry.tag.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    assert!(matches!(
        receiver.recv(deadline).await,
        Err(client::Error::Closed)
    ));
}

#[tokio::test]
async fn successor_client_order_funding_and_update_admissions_share_the_bound() {
    let (reports, client) = client::Session::new(Default::default(), None).unwrap();
    let mut control = inbox::Control::default();
    control.monitor(&reports);
    let handle = Handle {
        sender: control.sender.clone(),
        bytes: control.bytes.clone(),
        command_slots: control.command_slots.clone(),
    };
    let tx = signed();
    let commands = handle.commands(1024);
    let end = Instant::now() + Duration::from_secs(5);
    for i in 0..MAILBOX {
        if i % 2 == 0 {
            drop(
                handle
                    .submit_signature(SignTag::Create, tx.clone(), end)
                    .unwrap(),
            );
        } else {
            drop(commands.prune_local_calls(end).unwrap());
        }
    }
    assert!(matches!(
        handle.submit_signature(SignTag::Create, tx, end),
        Err(CommandError::Capacity)
    ));
    assert!(matches!(
        commands.prune_local_calls(end),
        Err(super::super::update_service::CommandError::Capacity)
    ));
    let id = reports.client_id();
    drop(client);
    assert_eq!(control.receiver.len(), MAILBOX + 1);
    for i in 0..MAILBOX {
        let event = timeout_at(end, control.receive(id)).await.unwrap().unwrap();
        assert!(matches!(
            (i % 2, event),
            (0, Input::FundingSignature(_)) | (1, Input::Command(_))
        ));
        assert_eq!(handle.command_slots.available_permits(), i + 1);
    }
    assert!(matches!(
        timeout_at(end, control.receive(id)).await.unwrap(),
        Some(Input::Down)
    ));
    assert_eq!(handle.bytes.available_permits(), COMMAND_BYTES);
}
#[tokio::test]
async fn successor_client_order_monitor_releases_abandoned_owners_and_handles_early_exit() {
    let (reports, client) = client::Session::new(Default::default(), None).unwrap();
    let mut abandoned = inbox::Control::default();
    abandoned.monitor(&reports);
    let sender = abandoned.sender.clone();
    drop(abandoned);
    assert_eq!(sender.capacity(), sender.max_capacity());
    let mut one = inbox::Control::default();
    let mut two = inbox::Control::default();
    one.monitor(&reports);
    one.monitor(&reports);
    two.monitor(&reports);
    drop(client);
    let mut late = inbox::Control::default();
    late.monitor(&reports);
    for mut control in [one, two, late] {
        let id = reports.client_id();
        assert!(control.orders_down(id));
        assert_eq!(control.receiver.len(), 1);
        let end = Instant::now() + Duration::from_secs(5);
        assert!(matches!(
            timeout_at(end, control.receive(id)).await.unwrap(),
            Some(Input::Down)
        ));
        assert!(!control.orders_down(id));
        assert_eq!(control.receiver.len(), 0);
    }
}
