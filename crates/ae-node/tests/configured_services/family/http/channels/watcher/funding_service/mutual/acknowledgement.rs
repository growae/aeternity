use super::*;

#[tokio::test]
async fn update_error_replays_late_watches_in_arrival_order() {
    super::super::super::run(Case::MutualLate(Late::ReopenAwaitingAck)).await;
}

#[tokio::test]
async fn leave_ack_stops_without_replaying_late_watches() {
    super::super::super::run(Case::MutualLate(Late::ReopenAwaitingLeaveAck)).await;
}

pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut owner, mut client): (service::Running, Receiver),
    peer: &Sender,
    (event, expected): (Event, HistoryValue),
    which: Late,
) {
    let HistoryValue::ChannelUnlocked {
        channel_id: channel,
        ..
    } = expected
    else {
        panic!("expected the settlement watch")
    };
    let leave = matches!(which, Late::ReopenAwaitingLeaveAck);
    let waiting = if leave {
        owner
            .handle
            .leave(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        Phase::AwaitingLeaveAck
    } else {
        owner
            .handle
            .update(
                update_service::transfer(),
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let update = signing(&mut client, Tag::Update).await;
        submit(&owner.handle, Tag::Update, sign(&update, network, false)).await;
        Phase::AwaitingAck
    };
    phase(&owner.handle, waiting).await;

    // Deliver the retained settlement notification and an unmatched depth
    // cast. Each resumption must queue the input before the next handoff.
    let depth = Event::Chain(Notification::MinimumDepth {
        channel,
        transaction: None,
        tag: "closed".into(),
    });
    let mut handoff = chain_events::take(owner).await;
    let prior: Vec<_> = handoff
        .session
        .reports()
        .history(64, None, None)
        .into_iter()
        .cloned()
        .collect();
    for (index, input) in [event, depth].into_iter().enumerate() {
        handoff.reason = service::Reason::Event(input);
        owner = handle
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        if let Ok(mut request) = owner.handle.handoff(deadline()) {
            // A callback returned unhandled can close this ticket immediately.
            // Inspect the owner's exit reason directly in either case.
            let _ = request.wait(deadline()).await;
        }
        handoff = owner
            .finish(deadline())
            .await
            .unwrap()
            .into_handoff()
            .unwrap();
        assert!(
            matches!(handoff.reason, service::Reason::Requested),
            "handed back a watcher event in {waiting:?}"
        );
        assert_eq!(handoff.session.phase(), waiting);
        assert_eq!(handoff.session.pending_inputs(), index + 1);
        let history = handoff.session.reports().history(64, None, None);
        assert!(history.into_iter().eq(prior.iter()));
    }

    owner = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    if leave {
        peer.post(
            &codec::Message::LeaveAck {
                channel_id: &channel,
            },
            deadline(),
        )
        .unwrap();
        let service::Outcome::Stopped(state) = owner.finish(deadline()).await.unwrap() else {
            panic!("matching leave acknowledgement did not terminate the session")
        };
        assert_eq!(state.reason, Stop::Leave);
        assert_eq!(state.round, 1.into());
        assert_eq!(client.recv(deadline()).await.unwrap().message.tag, "leave");
        assert!(matches!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(_)
        ));
        let report = client.recv(deadline()).await.unwrap();
        let Payload::Log(log) = &report.message.info else {
            panic!("missing leave history")
        };
        let tags: Vec<_> = log
            .iter()
            .take(3)
            .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
            .collect();
        assert_eq!(
            tags,
            [("evt", "close"), ("rpt", "leave"), ("rcv", "leave_ack")]
        );
        assert!(log[3..].iter().eq(prior.iter()));
        return;
    }

    peer.post(
        &codec::Message::UpdateError(codec::Rejected {
            channel_id: &channel,
            round: 1.into(),
            error_code: 2.into(),
        }),
        deadline(),
    )
    .unwrap();
    let message = client.recv(deadline()).await.unwrap().message;
    assert_eq!(
        message.info,
        Payload::Conflict {
            channel,
            round: 1.into(),
            code: 2
        }
    );
    open(&owner.handle, 1).await;
    let log = read_close_history(&owner.handle, HistoryQuery::new(68, None, None).unwrap()).await;
    let rows = log.entries();
    let tags: Vec<_> = rows
        .iter()
        .take(4)
        .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
        .collect();
    assert_eq!(
        tags,
        [
            ("drop", "minimum_depth_achieved"),
            ("drop", "channel_unlocked"),
            ("rpt", "conflict"),
            ("rcv", "update_error"),
        ]
    );
    assert_eq!(
        rows[0].entry.value.as_ref(),
        &HistoryValue::DroppedDepth {
            channel_id: channel,
            transaction: None,
            tag: "closed".into(),
        }
    );
    assert_eq!(rows[1].entry.value.as_ref(), &expected);
    assert!(rows[4..].iter().eq(prior.iter()));
    chain_events::take(owner).await.session.shutdown().await;
}
