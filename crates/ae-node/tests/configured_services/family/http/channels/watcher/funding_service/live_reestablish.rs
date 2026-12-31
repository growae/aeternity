use super::*;
use ae_channels::{
    adjustment::Kind as Change,
    codec::{Message, Reestablish},
    noise::session,
    opening::reconnect::Binding,
};
use ae_node::channels::{
    client::{self, HistoryQuery, HistoryValue},
    funding::Event,
    funding_service::Established,
    update_service as service,
    update_session::{Phase, Session},
};

#[path = "live_reestablish/ack.rs"]
mod ack;

#[derive(Clone, Copy)]
pub(super) enum Scenario {
    Ack(ack::Pressure),
    Repeat,
    Routed {
        change: Change,
        destination: Destination,
    },
    Interrupted(Interrupted),
    Settlement {
        reconnect: bool,
    },
    WrongChain,
    UnknownChannel,
    Invalid,
    Unsigned,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Destination {
    ClosingResponder,
    Expired,
    HalfSigned,
    Refused,
    ClosingInitiator,
}

#[tokio::test]
async fn routed_replay_deposit_signature_keeps_the_half_signed_exchange() {
    super::run(Case::LiveReestablish(Scenario::Routed {
        change: Change::Deposit,
        destination: Destination::HalfSigned,
    }))
    .await;
}

#[tokio::test]
async fn routed_replay_withdraw_signature_keeps_the_half_signed_exchange() {
    super::run(Case::LiveReestablish(Scenario::Routed {
        change: Change::Withdraw,
        destination: Destination::HalfSigned,
    }))
    .await;
}

#[tokio::test]
async fn routed_replay_refused_signature_keeps_the_connected_open_channel() {
    super::run(Case::LiveReestablish(Scenario::Routed {
        change: Change::Deposit,
        destination: Destination::Refused,
    }))
    .await;
}

#[tokio::test]
async fn routed_replay_closing_initiator_keeps_its_existing_peer() {
    super::run(Case::LiveReestablish(Scenario::Routed {
        change: Change::Withdraw,
        destination: Destination::ClosingInitiator,
    }))
    .await;
}

#[tokio::test]
async fn routed_reconnect_waits_for_deposit_signing_to_leave_the_transition() {
    super::run(Case::LiveReestablish(Scenario::Routed {
        change: Change::Deposit,
        destination: Destination::ClosingResponder,
    }))
    .await;
}

#[tokio::test]
async fn routed_reconnect_waits_for_withdraw_signing_to_leave_the_transition() {
    super::run(Case::LiveReestablish(Scenario::Routed {
        change: Change::Withdraw,
        destination: Destination::ClosingResponder,
    }))
    .await;
}

#[tokio::test]
async fn routed_reconnect_expiring_during_signing_keeps_the_current_peer() {
    super::run(Case::LiveReestablish(Scenario::Routed {
        change: Change::Deposit,
        destination: Destination::Expired,
    }))
    .await;
}

#[derive(Clone, Copy)]
pub(super) enum Interrupted {
    Transfer,
    HalfSigned,
    Shutdown,
}

#[tokio::test]
async fn closing_ack_retires_interrupted_transfer_signing() {
    super::run(Case::LiveReestablish(Scenario::Interrupted(
        Interrupted::Transfer,
    )))
    .await;
}

#[tokio::test]
async fn closing_ack_retires_interrupted_ack_wait_but_preserves_the_live_proposal() {
    super::run(Case::LiveReestablish(Scenario::Interrupted(
        Interrupted::HalfSigned,
    )))
    .await;
}

#[tokio::test]
async fn closing_ack_retires_interrupted_mutual_shutdown_signing() {
    super::run(Case::LiveReestablish(Scenario::Interrupted(
        Interrupted::Shutdown,
    )))
    .await;
}

async fn interrupt(
    op: Interrupted,
    owner: &service::Handle,
    peer: &mut Session,
    client: &mut Receiver,
    network: &ae_protocol::NetworkProfile,
) -> Option<ae_execution::channels::state::Signed> {
    use ae_node::channels::updates::Block;
    let block = Block::Hash(ae_types::Hash256::ZERO);
    let (ticket, tag) = match op {
        Interrupted::Shutdown => (
            owner.mutual_close(Default::default(), block, deadline()),
            Tag::Shutdown,
        ),
        _ => (
            owner.update(
                vec![ae_tx::channels::Update::Transfer {
                    from: responder().public_key(),
                    to: payer().public_key(),
                    amount: 1.into(),
                }]
                .into(),
                block,
                deadline(),
            ),
            Tag::Update,
        ),
    };
    ticket.unwrap().wait(deadline()).await.unwrap();
    let request = signing(client, tag).await;
    if !matches!(op, Interrupted::HalfSigned) {
        chain_events::phase(owner, Phase::AwaitingSignature).await;
        return None;
    }
    let transaction = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    let signed = SignedTransaction::new(transaction, vec![responder().sign(&bytes)]);
    owner
        .submit_signature(tag, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let frame = receive(peer).await;
    assert!(
        matches!(frame.message().unwrap(),Message::Update(m) if m.tx==signed.encode().as_slice())
    );
    chain_events::phase(owner, Phase::AwaitingAck).await;
    Some(signed)
}

#[tokio::test]
async fn closing_responder_reestablishes_twice_on_current_transport() {
    super::run(Case::LiveReestablish(Scenario::Repeat)).await;
}

#[tokio::test]
async fn closing_reestablish_ack_clears_the_pending_settlement_before_unlock() {
    super::run(Case::LiveReestablish(Scenario::Settlement {
        reconnect: true,
    }))
    .await;
}

#[tokio::test]
async fn closing_without_reestablish_keeps_the_pending_settlement_until_unlock() {
    super::run(Case::LiveReestablish(Scenario::Settlement {
        reconnect: false,
    }))
    .await;
}

#[tokio::test]
async fn closing_responder_checks_chain_before_lookup_or_decode() {
    super::run(Case::LiveReestablish(Scenario::WrongChain)).await;
}

#[tokio::test]
async fn closing_responder_checks_channel_before_decode() {
    super::run(Case::LiveReestablish(Scenario::UnknownChannel)).await;
}

#[tokio::test]
async fn closing_responder_reports_invalid_reestablish_on_current_transport() {
    super::run(Case::LiveReestablish(Scenario::Invalid)).await;
}

#[tokio::test]
async fn closing_responder_reports_missing_peer_signatures_on_current_transport() {
    super::run(Case::LiveReestablish(Scenario::Unsigned)).await;
}

async fn routed(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut client: Receiver,
    change: Change,
    destination: Destination,
) {
    use ae_channels::opening::reconnect::{self as transport, Listener};
    let binding = Binding {
        chain: *b.channel.negotiation().chain_hash(),
        channel: b.channel.id(),
    };
    let old = b.channel.sender().unwrap();
    let initial = b.channel.cache().fetch(deadline()).await.unwrap().state;
    let raw = initial.latest_signed().unwrap().1.encode();
    let mut owner = handle.start_channel_updates(b, Default::default()).unwrap();
    let admission = Admission::new(2, 2);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(2).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let listener = Listener::listen(
        "127.0.0.1:0".parse().unwrap(),
        binding,
        &admission,
        &manager.handle(),
        &router,
    )
    .unwrap();
    let mut peer = transport::connect(
        listener.local_addr(),
        binding,
        &admission,
        budget,
        Default::default(),
        deadline(),
    )
    .await
    .unwrap();
    let body = Reestablish {
        chain_hash: &binding.chain,
        channel_id: &binding.channel,
        tx: &raw,
    };
    peer.sender()
        .try_send(&Message::ChannelReestablish(body.clone()), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (transport, first) = listener.wait(deadline()).await.unwrap();

    let request = adjustment_flow::prepare(&owner.handle, &mut client, change, None).await;
    let expire = destination == Destination::Expired;
    let until = if expire {
        Instant::now() + Duration::from_millis(500)
    } else {
        deadline()
    };
    let mut receipt = owner
        .handle
        .attach_responder(transport, first, until)
        .unwrap();
    // The next command fences attachment delivery. The pending transport
    // must survive handing off the owner without replacing the current peer.
    owner
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let mut paused = owner
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(paused.reason, service::Reason::Requested));
    assert_eq!(paused.session.phase(), Phase::AwaitingSignature);
    assert_eq!(paused.session.pending_inputs(), 1);
    assert_eq!(
        paused.session.reports().signing_request().unwrap().tag,
        change.tag()
    );
    assert!(old.is_running());
    if expire {
        tokio::time::sleep_until(until).await;
    }
    let owner = handle
        .resume_channel_updates(paused, Default::default())
        .unwrap();
    let mut a = a.updates(handle, Default::default()).unwrap();
    let phase = match destination {
        Destination::HalfSigned => {
            let transaction = request.signed().transaction().clone();
            let mut bytes = network.signing_prefix(false);
            bytes.extend(transaction.encode());
            let signed = SignedTransaction::new(transaction, vec![responder().sign(&bytes)]);
            owner
                .handle
                .submit_signature(change.tag(), signed.clone(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let frame = receive(&mut a).await;
            let created = match (change, frame.message().unwrap()) {
                (Change::Deposit, Message::DepositCreated(m))
                | (Change::Withdraw, Message::WithdrawCreated(m)) => m,
                _ => panic!("missing adjustment on the original transport"),
            };
            assert_eq!(created.tx, signed.encode().as_slice());
            Phase::AdjustmentHalf
        }
        Destination::Refused => {
            owner
                .handle
                .reject_signature(change.tag(), 42, deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            assert!(matches!(
                client.recv(deadline()).await.unwrap().message.info,
                Payload::Conflict { code: 42, .. }
            ));
            Phase::Open
        }
        _ => {
            retirement_overlap::close_responder(
                handle,
                network,
                binding,
                initial.clone(),
                &owner.handle,
                &mut client,
            )
            .await;
            Phase::Closing
        }
    };

    if expire {
        assert!(matches!(
            receipt.wait(deadline()).await,
            Err(service::CommandError::Timeout)
        ));
        assert!(old.is_running());
    } else if destination != Destination::ClosingResponder {
        assert!(matches!(
            receipt.wait(deadline()).await,
            Err(service::CommandError::UnknownRequest)
        ));
        assert!(old.is_running());
    } else {
        assert!(matches!(
            receipt.wait(deadline()).await.unwrap(),
            service::Reply::Done
        ));
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("channel_reestablished".into())
        );
        assert_eq!(
            peer.receive(deadline()).await.unwrap().message().unwrap(),
            Message::ChannelReestablishAck(body)
        );
        assert!(!old.is_running());
    }
    let mut paused = chain_events::take(owner).await;
    let session = &mut paused.session;
    assert_eq!(session.phase(), phase);
    assert!(session.peer_connected());
    assert_eq!(
        session.reports().signing_request().map(|r| r.tag),
        (expire || destination == Destination::ClosingInitiator).then(|| change.tag())
    );
    assert_eq!(session.state().hash(), initial.hash());
    assert_eq!(
        session
            .cache()
            .fetch(deadline())
            .await
            .unwrap()
            .state
            .latest_signed()
            .unwrap(),
        initial.latest_signed().unwrap()
    );
    tokio::join!(a.shutdown(), paused.session.shutdown(), peer.shutdown());
    manager.shutdown().await;
    within(async {
        while admission.admitted().unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn receive(peer: &mut Session) -> session::Received {
    loop {
        match peer.next_event(deadline()).await.unwrap() {
            Event::Peer(message) => return message,
            Event::Chain(_) => (),
            _ => panic!("unexpected event during reestablishment"),
        }
    }
}

async fn check_history(handle: &service::Handle, body: Reestablish<'_>) {
    let query = HistoryQuery::new(
        10,
        None,
        Some(vec![
            "channel_reestablish".into(),
            "channel_reest_ack".into(),
        ]),
    )
    .unwrap();
    let service::Reply::History(history) = handle
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("reestablishment history")
    };
    assert_eq!(history.entries().len(), 4);
    for (index, logged) in history.entries().iter().enumerate() {
        let (op, expected) = if index % 2 == 0 {
            ("snd", Message::ChannelReestablishAck(body.clone()))
        } else {
            ("rcv", Message::ChannelReestablish(body.clone()))
        };
        assert_eq!(logged.entry.operation, op);
        assert_eq!(logged.entry.tag, expected.name());
        let HistoryValue::Peer(peer) = logged.entry.value.as_ref() else {
            panic!("peer frame")
        };
        assert_eq!(peer.message().unwrap(), expected);
        assert_eq!(
            peer.encoded().unwrap(),
            expected.encode(Default::default()).unwrap()
        );
    }
}

pub(super) async fn run(
    scenario: Scenario,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    (initiator, mut client): (Receiver, Receiver),
) {
    if let Scenario::Routed {
        change,
        destination,
    } = scenario
    {
        let (remote, local, client) = if destination == Destination::ClosingInitiator {
            (b, a, initiator)
        } else {
            (a, b, client)
        };
        return Box::pin(routed(
            handle,
            network,
            remote,
            local,
            client,
            change,
            destination,
        ))
        .await;
    }
    let binding = Binding {
        chain: *b.channel.negotiation().chain_hash(),
        channel: b.channel.id(),
    };
    let from_a = a.channel.sender().unwrap();
    let from_b = b.channel.sender().unwrap();
    let initial = b.channel.cache().fetch(deadline()).await.unwrap().state;
    let signed = initial.latest_signed().unwrap().1;
    let raw = signed.encode();
    let unsigned = SignedTransaction::new(signed.transaction().clone(), vec![]).encode();
    let mut a = a.updates(handle, Default::default()).unwrap();
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    let half = if let Scenario::Interrupted(op) = scenario {
        interrupt(op, &b.handle, &mut a, &mut client, network).await
    } else {
        None
    };
    retirement_overlap::close_responder(
        handle,
        network,
        binding,
        initial.clone(),
        &b.handle,
        &mut client,
    )
    .await;
    if let Scenario::Ack(pressure) = scenario {
        Box::pin(ack::check(pressure, handle, b, &mut client, binding, &raw)).await;
        a.shutdown().await;
        return;
    }
    if let Scenario::Interrupted(op) = scenario {
        // The watcher moved the FSM to closing. The original operation
        // remains until the responder posts its reestablish acknowledgement.
        let mut paused = chain_events::take(b).await;
        let session = &mut paused.session;
        assert_eq!(session.phase(), Phase::Closing);
        assert_eq!(session.half_signed(), half.as_ref());
        assert_eq!(
            session.client_state().latest_half_signed().ok(),
            half.as_ref()
        );
        let waiting = match op {
            Interrupted::Transfer => Some(Tag::Update),
            Interrupted::Shutdown => Some(Tag::Shutdown),
            Interrupted::HalfSigned => None,
        };
        assert_eq!(session.reports().signing_request().map(|r| r.tag), waiting);
        b = handle
            .resume_channel_updates(paused, Default::default())
            .unwrap();
    }
    let mut chain = binding.chain;
    let mut channel = binding.channel;
    let mut tx = raw.as_slice();
    let error = match scenario {
        Scenario::Routed { .. } | Scenario::Ack(_) => unreachable!(),
        Scenario::Repeat | Scenario::Interrupted(_) | Scenario::Settlement { .. } => None,
        Scenario::WrongChain => {
            chain[0] ^= 1;
            channel[0] ^= 1;
            tx = b"invalid";
            Some("chain_hash_mismatch")
        }
        Scenario::UnknownChannel => {
            channel[0] ^= 1;
            tx = b"invalid";
            Some("not_found")
        }
        Scenario::Invalid => {
            tx = b"invalid";
            Some("invalid_reestablish")
        }
        Scenario::Unsigned => {
            tx = &unsigned;
            Some("not_mutually_signed")
        }
    };
    let body = Reestablish {
        chain_hash: &chain,
        channel_id: &channel,
        tx,
    };
    let request = Message::ChannelReestablish(body.clone());
    if let Some(reason) = error {
        from_a
            .try_send(&request, deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();
        let report = client.recv(deadline()).await.unwrap();
        assert_eq!(report.message.tag, "error");
        assert_eq!(report.message.info, Payload::Info(reason.into()));
        let frame = receive(&mut a).await;
        assert_eq!(frame.generation(), from_a.generation());
        assert!(matches!(frame.message().unwrap(),Message::Error(m)
            if m.channel_id==binding.channel && m.data==reason.as_bytes()));
        drop(frame);
        assert!(matches!(
            b.finish(deadline()).await,
            Err(service::Error::ProtocolError)
        ));
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(client::ExitReason::Error(reason.into()))
        );
    } else {
        b.handle
            .change_log_keep(64, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let pending = if let Scenario::Settlement { reconnect } = scenario {
            let signed = chain_events::owned_unilateral(
                &b.handle,
                &mut client,
                network,
                ae_channels::unilateral::Kind::Settle,
                true,
                1,
            )
            .await;
            chain_events::phase(&b.handle, Phase::Closing).await;
            assert!(!chain_events::pooled(handle, signed.hash()).await);
            Some((reconnect, signed))
        } else {
            None
        };
        let reconnect = !matches!(scenario, Scenario::Settlement { reconnect: false });
        for _ in 0..if reconnect { 2 } else { 0 } {
            from_a
                .try_send(&request, deadline())
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(
                client.recv(deadline()).await.unwrap().message.info,
                Payload::Info("channel_reestablished".into())
            );
            let frame = receive(&mut a).await;
            assert_eq!(frame.generation(), from_a.generation());
            assert_eq!(
                frame.message().unwrap(),
                Message::ChannelReestablishAck(body.clone())
            );
        }
        if pending.is_some() {
            // Capture the actual unlock from the installed watcher and put
            // it first in the resumed dispatcher. The following peer message
            // cannot be observed before any resulting pool ticket completes.
            let mut handoff = chain_events::take(b).await;
            for _ in 0..3 {
                mine(handle, Kind::Key).await;
            }
            let event = handoff.session.next_event(deadline()).await.unwrap();
            assert!(matches!(&event,
                Event::Chain(ae_node::channels::watcher::Notification::Unlocked(unlocked))
                    if unlocked.channel_id == binding.channel
            ));
            handoff.reason = service::Reason::Event(event);
            b = handle
                .resume_channel_updates(handoff, Default::default())
                .unwrap();
        }
        // An ordered barrier must still travel over this same connection.
        from_a
            .try_send(
                &Message::Inband {
                    channel_id: &binding.channel,
                    from: payer().public_key().as_ref(),
                    to: responder().public_key().as_ref(),
                    info: b"after acknowledgement",
                },
                deadline(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        let report = client.recv(deadline()).await.unwrap();
        assert!(
            matches!(&report.message.info,Payload::Message{info,..} if info.as_ref()==b"after acknowledgement")
        );
        if reconnect {
            check_history(&b.handle, body).await;
        }
        if matches!(scenario, Scenario::Interrupted(_)) {
            let mut paused = chain_events::take(b).await;
            let session = &mut paused.session;
            assert_eq!(session.phase(), Phase::Closing);
            assert!(session.request().is_none());
            assert!(session.reports().signing_request().is_none());
            assert!(session.half_signed().is_none());
            let live = session.state();
            assert_eq!(live.latest_half_signed().ok(), half.as_ref());
            assert_eq!(
                live.latest_signed().unwrap(),
                initial.latest_signed().unwrap()
            );
            assert_eq!(live.hash(), initial.hash());
            let cached = session.cache().fetch(deadline()).await.unwrap().state;
            assert_eq!(
                cached.serialize(Default::default()).unwrap(),
                initial.serialize(Default::default()).unwrap()
            );
            b = handle
                .resume_channel_updates(paused, Default::default())
                .unwrap();
        }
        if let Some((acknowledged, signed)) = pending {
            assert_eq!(
                chain_events::pooled(handle, signed.hash()).await,
                !acknowledged
            );
            if acknowledged {
                // A fresh signature remains usable now that the lock expired.
                let fresh = chain_events::owned_unilateral(
                    &b.handle,
                    &mut client,
                    network,
                    ae_channels::unilateral::Kind::Settle,
                    true,
                    1,
                )
                .await;
                chain_events::phase(&b.handle, Phase::Closing).await;
                assert!(chain_events::pooled(handle, fresh.hash()).await);
            }
        }
        let status = b.handle.status();
        assert_eq!(status.phase, Phase::Closing);
        assert!(status.peer_connected && status.connected);
        assert_eq!(status.round, 1u64.into());
        assert!(from_a.is_running() && from_b.is_running());
        assert_eq!(handle.channels().unwrap().retiring, 0);
        b.stop();
        assert!(matches!(
            b.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(client::ExitReason::Local("stopped".into()))
        );
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    a.shutdown().await;
}
