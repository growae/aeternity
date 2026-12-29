use super::*;
use ae_channels::{
    codec::{self, Message},
    noise::session::Sender,
};
use ae_node::channels::{
    client::{HistoryQuery, HistoryValue},
    update_session::Phase,
};
use ae_node::channels::{funding_service as funding, update_service as service, updates::Block};
#[derive(Clone, Copy)]
pub(super) enum Busy {
    Drain,
    Stop,
    Stagger,
    StopBeforeDied,
    ShutdownBeforeDebug,
}
#[derive(Clone, Copy)]
pub(super) enum Case {
    Mixed,
    Busy,
    RejectionCapacity,
    Timer,
    BusyTimeout { action: Busy },
    RetainedInvalid,
    RetainedCapacity,
    LatePeer,
    DiscardCapacity,
    Ack(ack::Pressure),
}
#[tokio::test]
async fn late_peer_casts_keep_original_owners_and_replay_once_after_update() {
    super::run(super::Case::Inbox(Case::LatePeer)).await;
}
#[tokio::test]
async fn full_history_keeps_discard_and_inband_delivery_across_requested_handoff() {
    super::run(super::Case::Inbox(Case::DiscardCapacity)).await;
}
#[tokio::test]
async fn handoff_retains_original_handles_status_and_cross_api_command_order() {
    super::run(super::Case::Inbox(Case::Mixed)).await;
}
#[tokio::test]
async fn signing_handoff_retains_postponed_commands_and_replays_after_state_change() {
    super::run(super::Case::Inbox(Case::Busy)).await;
}
#[tokio::test]
async fn update_signature_rejection_at_full_history_recovers_before_retry() {
    super::run(super::Case::Inbox(Case::RejectionCapacity)).await;
}
#[tokio::test]
async fn same_state_handoff_does_not_extend_absolute_idle_deadline() {
    super::run(super::Case::Inbox(Case::Timer)).await;
}
#[tokio::test]
async fn busy_open_timeout_delivers_once_after_the_client_drains() {
    super::run(super::Case::Inbox(Case::BusyTimeout {
        action: Busy::Drain,
    }))
    .await;
}
#[tokio::test]
async fn busy_open_timeout_still_honors_stop_with_a_full_client_queue() {
    super::run(super::Case::Inbox(Case::BusyTimeout { action: Busy::Stop })).await;
}
#[tokio::test]
async fn busy_open_timeout_preserves_died_and_debug_across_separate_stalls() {
    super::run(super::Case::Inbox(Case::BusyTimeout {
        action: Busy::Stagger,
    }))
    .await;
}
#[tokio::test]
async fn busy_open_timeout_stop_retires_the_owner_blocked_on_died() {
    super::run(super::Case::Inbox(Case::BusyTimeout {
        action: Busy::StopBeforeDied,
    }))
    .await;
}
#[tokio::test]
async fn busy_open_timeout_runtime_shutdown_retires_the_owner_blocked_on_debug() {
    super::run(super::Case::Inbox(Case::BusyTimeout {
        action: Busy::ShutdownBeforeDebug,
    }))
    .await;
}
#[tokio::test]
async fn rejected_resume_returns_exact_event_owner_and_keeps_original_receipts() {
    super::run(super::Case::Inbox(Case::RetainedInvalid)).await;
}
#[tokio::test]
async fn full_handoff_inbox_rejects_resume_without_losing_event_or_postponed_signatures() {
    super::run(super::Case::Inbox(Case::RetainedCapacity)).await;
}
#[path = "inbox/ack.rs"]
mod ack;
#[path = "inbox/resume.rs"]
mod resume;

pub(super) async fn open_timeout(
    receiver: &mut Receiver,
    channel: [u8; 32],
    prior: &[ae_node::channels::client::Logged],
    replayed: Option<&[u8]>,
) {
    use ae_node::channels::client::{self, Event, ExitReason};
    let timeout = receiver.recv(deadline()).await.unwrap().message;
    let died = receiver.recv(deadline()).await.unwrap().message;
    let debug = receiver.recv(deadline()).await.unwrap().message;
    for m in [&timeout, &died, &debug] {
        assert_eq!(m.channel, Some(channel));
    }
    assert_eq!(timeout.tag, "info");
    assert_eq!(timeout.info, Payload::Info("timeout".into()));
    assert_eq!(died.tag, "info");
    assert_eq!(died.info, Payload::Died(ExitReason::Atom("normal".into())));
    assert_eq!(debug.tag, "debug");
    let Payload::Log(entries) = &debug.info else {
        panic!("expected terminal history")
    };
    let (tail, earlier) = entries.split_at(2);
    assert_eq!(tail[0].entry.operation, "rpt");
    assert_eq!(tail[0].entry.tag, "info");
    assert_eq!(tail[0].entry.value.as_report(), Some(&timeout));
    assert_eq!(tail[1].entry.operation, "evt");
    assert_eq!(tail[1].entry.tag, "close");
    assert_eq!(
        tail[1].entry.value.as_ref(),
        &HistoryValue::Event(Event::CloseTimeout("open".into()))
    );
    let earlier = if let Some(expected) = replayed {
        let (dropped, earlier) = earlier.split_first().unwrap();
        assert_eq!(dropped.entry.operation, "drop");
        assert_eq!(dropped.entry.tag, "signed");
        assert!(matches!(dropped.entry.value.as_ref(),
            HistoryValue::Signature { tag: Tag::Create, transaction } if transaction.as_ref() == expected));
        earlier
    } else {
        earlier
    };
    assert_eq!(earlier, prior);
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}

fn query() -> ae_node::channels::client::HistoryQuery {
    ae_node::channels::client::HistoryQuery::new(
        64,
        Some(vec!["drop".into()]),
        Some(vec!["signed".into()]),
    )
    .unwrap()
}
async fn dropped(owner: &service::Handle) -> ae_node::channels::client::HistorySnapshot {
    let service::Reply::History(history) = owner
        .history(query(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("drop history")
    };
    assert_eq!(history.json(4096).unwrap(), b"[]");
    history
}
pub(super) async fn transfer(
    network: &ae_protocol::NetworkProfile,
    a: &service::Handle,
    b: &service::Handle,
    ac: &mut Receiver,
    bc: &mut Receiver,
    request: Arc<ae_channels::signing::Request>,
) {
    a.submit_signature(Tag::Update, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(bc, Tag::UpdateAck).await;
    b.submit_signature(Tag::UpdateAck, sign(&request, network, true), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    update_service::update(ac, 2).await;
    update_service::update(bc, 2).await;
    update_service::open(a, 2).await;
    update_service::open(b, 2).await;
}
async fn reject_at_capacity(
    node: &ae_node::runtime::Handle,
    a: service::Running,
    ac: &mut Receiver,
    create: ae_execution::channels::state::Signed,
) -> service::Running {
    let channel = ae_execution::channels::channel_key(&create).unwrap();
    a.handle
        .update(
            update_service::transfer(),
            Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    signing(ac, Tag::Update).await;
    let mut paused = chain_events::take(a).await;
    assert_eq!(paused.session.phase(), Phase::AwaitingSignature);
    let prior = leave::terminal_history(paused.session.reports(), ac, 0).await;
    let mut a = node
        .resume_channel_updates(paused, Default::default())
        .unwrap();

    // The original create belongs to this channel and records round one.
    let reply = a
        .handle
        .submit_signature(Tag::Update, create, deadline())
        .unwrap()
        .wait(deadline())
        .await;
    assert!(matches!(reply, Err(service::CommandError::Round(_))));
    let error = tokio::select! {
        report = ac.recv(deadline()) => report.unwrap().message,
        outcome = a.finish(deadline()) => {
            let stopped = outcome.unwrap().into_handoff().unwrap();
            if let service::Reason::Operational {error, ..} = stopped.reason {
                panic!("owner stopped before reporting wrong_round: {error:?}");
            }
            panic!("update owner stopped");
        }
    };
    assert_eq!(error.tag, "error");
    assert_eq!(error.info, Payload::Info("wrong_round".into()));
    let conflict = ac.recv(deadline()).await.unwrap().message;
    assert_eq!(conflict.tag, "conflict");
    assert_eq!(
        conflict.info,
        Payload::Conflict {
            channel,
            round: 1.into(),
            code: 1
        }
    );
    update_service::open(&a.handle, 1).await;

    let mut recovered = chain_events::take(a).await;
    assert!(recovered.session.request().is_none());
    let rows = recovered.session.reports().history(64, None, None);
    assert_eq!(rows[0].entry.operation, "snd");
    assert_eq!(rows[0].entry.tag, "update_error");
    assert_eq!(rows[1].entry.value.as_report(), Some(&conflict));
    assert_eq!(rows[2].entry.value.as_report(), Some(&error));
    assert!(rows[3..].iter().copied().eq(prior.iter()));
    node.resume_channel_updates(recovered, Default::default())
        .unwrap()
}

async fn busy_timeout(
    node: &ae_node::runtime::Handle,
    mut established: funding::Established,
    mut client: Receiver,
    action: Busy,
) {
    let channel = established.channel.id();
    let sender = established.channel.sender().unwrap().clone();
    let role = ae_channels::noise::Role::Initiator;
    assert!(node.channel_by_role(channel, role).unwrap().is_some());
    // Queue real reports on the established client before starting the
    // dispatcher. The zero open timer fires with no free mailbox slots.
    for n in 0..32 {
        assert!(
            established
                .reports
                .report("info", Payload::Info(n.to_string()), None, deadline())
                .await
                .unwrap()
        );
    }
    let prior = established
        .reports
        .history_snapshot(&HistoryQuery::new(128, None, None).unwrap())
        .unwrap();
    let config = service::Config {
        operation_timeout: Duration::from_millis(40),
        ..Default::default()
    };
    let mut owner = node.start_channel_updates(established, config).unwrap();
    // Keep the client stalled across several local delivery deadlines.
    assert!(matches!(
        owner
            .finish(Instant::now() + Duration::from_millis(300))
            .await,
        Err(service::Error::Timeout)
    ));
    // No queue slot has been released, including for the first notice.
    assert!(!sender.is_running());
    assert!(node.channel_by_role(channel, role).unwrap().is_none());
    assert!(matches!(
        owner.handle.handoff(deadline()),
        Err(service::CommandError::Closed)
    ));
    let cached = node
        .channel_cache_status(channel, deadline())
        .await
        .unwrap();
    assert_eq!(cached.state.in_ram.len(), 1);
    assert_eq!(cached.state.on_disk.len(), 1);
    if matches!(action, Busy::Stop) {
        owner.stop();
        assert!(matches!(
            owner.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
        return;
    }
    // One free slot admits timeout, the next admits died. Freeze the queue
    // at each boundary so both terminal sends must outlive a local deadline.
    let mut interrupted = false;
    for n in 0..32 {
        let report = client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.channel, Some(channel));
        assert_eq!(report.info, Payload::Info(n.to_string()));
        if n > 1 || matches!(action, Busy::Drain) {
            continue;
        }
        assert!(matches!(
            owner
                .finish(Instant::now() + Duration::from_millis(200))
                .await,
            Err(service::Error::Timeout)
        ));
        match (n, action) {
            (0, Busy::StopBeforeDied) => owner.stop(),
            (1, Busy::ShutdownBeforeDebug) => node.request_shutdown(),
            _ => continue,
        }
        interrupted = true;
        break;
    }
    if !interrupted {
        open_timeout(&mut client, channel, prior.entries(), None).await;
    }
    assert!(
        matches!(owner.finish(deadline()).await, Err(service::Error::EventTimeout(state)) if state == "open")
    );
}

pub(super) async fn run(
    case: Case,
    node: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b, mut ac, mut bc): (
        funding::Established,
        funding::Established,
        Receiver,
        Receiver,
    ),
    funding_handle: funding::Handle,
    signed: ae_execution::channels::state::Signed,
) {
    if let Case::BusyTimeout { action } = case {
        boxed_case(|| busy_timeout(node, a, ac, action)).await;
        b.shutdown().await;
        return;
    }
    if matches!(case, Case::LatePeer | Case::DiscardCapacity) {
        continuity(
            node,
            network,
            (a, b, ac, bc),
            matches!(case, Case::DiscardCapacity),
        )
        .await;
        return;
    }
    let mut a = node.start_channel_updates(a, Default::default()).unwrap();
    let original = a.handle.clone();
    if matches!(case, Case::Timer) {
        let service::Reply::History(prior) = original
            .history(HistoryQuery::new(128, None, None).unwrap(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("expected pre-handoff history")
        };
        tokio::time::sleep(Duration::from_millis(500)).await;
        original
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let mut a = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        assert!(
            matches!(a.finish(Instant::now()+Duration::from_millis(250)).await,Err(service::Error::EventTimeout(state)) if state=="open")
        );
        open_timeout(&mut ac, b.channel.id(), prior.entries(), None).await;
        b.shutdown().await;
        return;
    }
    let b = node.start_channel_updates(b, Default::default()).unwrap();
    if let Case::Ack(pressure) = case {
        boxed_case(|| ack::check(pressure, node, network, (a, b, ac, bc))).await;
        return;
    }
    if matches!(case, Case::RetainedCapacity) {
        resume::capacity(node, network, (a, b, ac, bc)).await;
        return;
    }
    if matches!(case, Case::Mixed | Case::RetainedInvalid) {
        // Both calls are admitted before yielding; the second must remain in
        // the original receiver when the first transfers its owner.
        let mut handoff = original.handoff(deadline()).unwrap();
        let mut before = original.history(query(), deadline()).unwrap();
        handoff.wait(deadline()).await.unwrap();
        let handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
        assert!(matches!(
            before
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        let mut late = funding_handle
            .submit_signature(SignTag::Create, signed, deadline())
            .unwrap();
        let mut after = original.history(query(), deadline()).unwrap();
        let handoff = if matches!(case, Case::RetainedInvalid) {
            resume::invalid(node, handoff)
        } else {
            handoff
        };
        let a = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        let service::Reply::History(snapshot) = before.wait(deadline()).await.unwrap() else {
            panic!("history before signature")
        };
        assert_eq!(snapshot.entries().len(), 0);
        late.wait(deadline()).await.unwrap();
        let service::Reply::History(snapshot) = after.wait(deadline()).await.unwrap() else {
            panic!("history after signature")
        };
        assert_eq!(snapshot.entries().len(), 1);
        original
            .update(
                update_service::transfer(),
                Block::Hash(ae_types::Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(&mut ac, Tag::Update).await;
        transfer(network, &original, &b.handle, &mut ac, &mut bc, request).await;
        assert_eq!(original.status(), a.handle.status());
        update_service::finish(a, b, 2).await;
    } else {
        if matches!(case, Case::RejectionCapacity) {
            a = reject_at_capacity(node, a, &mut ac, signed.clone()).await;
        }
        original
            .update(
                update_service::transfer(),
                Block::Hash(ae_types::Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(&mut ac, Tag::Update).await;
        let sent = signed.encode();
        let mut funding = funding_handle
            .submit_signature(SignTag::Create, signed, deadline())
            .unwrap();
        let mut rejection = original
            .reject_signature(Tag::Create, 42, deadline())
            .unwrap();
        assert!(matches!(
            funding
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(CommandError::Timeout)
        ));
        assert!(matches!(
            rejection
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        original
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
        assert_eq!(handoff.session.pending_inputs(), 2);
        let a = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        assert!(matches!(
            funding
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(CommandError::Timeout)
        ));
        assert!(matches!(
            rejection
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        assert!(dropped(&original).await.entries().is_empty());
        transfer(network, &original, &b.handle, &mut ac, &mut bc, request).await;
        funding.wait(deadline()).await.unwrap();
        assert!(matches!(
            rejection.wait(deadline()).await,
            Ok(service::Reply::Done)
        ));
        // The two earlier casts replay in mailbox order after entering open.
        // History returns the newest first, preserving the original payloads.
        let log = dropped(&original).await;
        assert_eq!(log.entries().len(), 2);
        assert_eq!(
            log.entries()[0].entry.value.as_ref(),
            &HistoryValue::SignatureError {
                tag: Tag::Create,
                code: 42,
            }
        );
        assert_eq!(
            log.entries()[1].entry.value.as_ref(),
            &HistoryValue::Signature {
                tag: Tag::Create,
                transaction: sent.into(),
            }
        );
        update_service::finish(a, b, 2).await;
    }
    assert!(matches!(
        original.history(query(), deadline()),
        Err(service::CommandError::Closed)
    ));
}

fn sent(owner: &funding::Established, tag: &str) -> Vec<u8> {
    let rows = owner
        .reports
        .history(1, Some(&["snd".into()]), Some(&[tag.into()]));
    let HistoryValue::Peer(peer) = rows[0].entry.value.as_ref() else {
        panic!("funding peer message")
    };
    peer.encoded().unwrap()
}

async fn send(sender: &Sender, message: &Message<'_>) {
    sender
        .try_send(message, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
}

async fn barrier(sender: &Sender, receiver: &mut Receiver, channel: &[u8; 32], to_initiator: bool) {
    let (from, to) = if to_initiator {
        (responder().public_key(), payer().public_key())
    } else {
        (payer().public_key(), responder().public_key())
    };
    send(
        sender,
        &Message::Inband {
            channel_id: channel,
            from: from.as_ref(),
            to: to.as_ref(),
            info: b"still open",
        },
    )
    .await;
    let report = receiver.recv(deadline()).await.unwrap();
    assert!(
        matches!(&report.message.info, Payload::Message { info, .. } if info.as_ref() == b"still open")
    );
}

async fn peer_history(owner: &service::Handle, expected: &[Message<'_>]) {
    let query = HistoryQuery::new(
        64,
        Some(vec!["drop".into()]),
        Some(expected.iter().map(|m| m.name().into()).collect()),
    )
    .unwrap();
    let service::Reply::History(history) = owner
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("peer discard history")
    };
    assert_eq!(history.entries().len(), expected.len());
    for (entry, message) in history.entries().iter().zip(expected.iter().rev()) {
        assert_eq!(entry.entry.operation, "drop");
        assert_eq!(entry.entry.tag, message.name());
        let HistoryValue::Peer(peer) = entry.entry.value.as_ref() else {
            panic!("typed peer history")
        };
        assert_eq!(&peer.message().unwrap(), message);
        assert_eq!(
            peer.encoded().unwrap(),
            message.encode(Default::default()).unwrap()
        );
    }
    assert_eq!(history.json(4096).unwrap(), b"[]");
}

async fn continuity(
    node: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, b, mut ac, mut bc): (
        funding::Established,
        funding::Established,
        Receiver,
        Receiver,
    ),
    pressure: bool,
) {
    let channel = a.channel.id();
    let from_a = a.channel.sender().unwrap();
    let from_b = b.channel.sender().unwrap();
    let negotiation = a.channel.negotiation();
    let mut offer = opening::Negotiation::new(
        Setup {
            chain_hash: *negotiation.chain_hash(),
            terms: negotiation.terms().unwrap().clone(),
            minimum_depth: Default::default(),
        },
        ae_channels::noise::Role::Initiator,
    )
    .unwrap();
    let open = offer.open(negotiation.temporary_id().unwrap()).unwrap();
    let accept = b
        .channel
        .negotiation()
        .accept()
        .unwrap()
        .encode(Default::default())
        .unwrap();
    let created = sent(&a, "funding_created");
    let locked = sent(&a, "funding_locked");
    let signed = sent(&b, "funding_signed");
    if pressure {
        // The dropped error consumes the space freed by the two small
        // markers. The following in-band message needs a larger eviction.
        leave::terminal_history(&mut a.reports, &mut ac, 0).await;
    }
    let mut a = node.start_channel_updates(a, Default::default()).unwrap();
    let original = a.handle.clone();
    let b = node.start_channel_updates(b, Default::default()).unwrap();
    let mut to_initiator = vec![Message::Error(codec::Data {
        channel_id: &channel,
        data: b"channel_id_mismatch",
    })];
    send(&from_b, &to_initiator[0]).await;
    if !pressure {
        // Replay the same handshake fields and the actual funding frames.
        let requests = [
            open,
            codec::decode(&created, Default::default()).unwrap(),
            codec::decode(&locked, Default::default()).unwrap(),
        ];
        for request in &requests {
            send(&from_a, request).await;
        }
        barrier(&from_a, &mut bc, &channel, false).await;
        peer_history(&b.handle, &requests).await;
        for raw in [&accept, &signed] {
            let msg = codec::decode(raw, Default::default()).unwrap();
            send(&from_b, &msg).await;
            to_initiator.push(msg);
        }
    }
    barrier(&from_b, &mut ac, &channel, true).await;
    peer_history(&original, &to_initiator).await;
    assert_eq!(original.status().phase, Phase::Open);
    assert_eq!(original.status().round, 1.into());
    if pressure {
        // Neither the discard nor the accepted message should cause an
        // operational handoff. Request one after observing both on the
        // original handle and verify that neither is replayed on resume.
        original
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let mut handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
        assert!(matches!(handoff.reason, service::Reason::Requested));
        assert_eq!(handoff.session.pending_inputs(), 0);
        {
            let reports = handoff.session.reports();
            let rows = reports.history(64, None, None);
            assert_eq!(rows.len(), 18);
            assert_eq!(rows[0].entry.operation, "rpt");
            assert_eq!(rows[0].entry.tag, "message");
            assert_eq!(rows[1].entry.operation, "rcv");
            assert_eq!(rows[1].entry.tag, "inband_msg");
            assert_eq!(rows[2].entry.operation, "drop");
            assert!(rows[3..].iter().all(|row| row.entry.tag == "info"));
        }
        a = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        peer_history(&original, &to_initiator).await;
    }
    original
        .update(
            update_service::transfer(),
            Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut ac, Tag::Update).await;
    if !pressure {
        // The signing and acknowledgement callbacks postpone unhandled casts.
        // Only the transition back to open may record this second error.
        let pending = Message::Error(codec::Data {
            channel_id: &[22; 32],
            data: b"unexpected_tx_on_chain",
        });
        send(&from_b, &pending).await;
        barrier(&from_b, &mut ac, &channel, true).await;
        assert_eq!(original.status().phase, Phase::AwaitingSignature);
        peer_history(&original, &to_initiator).await;
        to_initiator.push(pending);
    }
    transfer(network, &original, &b.handle, &mut ac, &mut bc, request).await;
    peer_history(&original, &to_initiator).await;
    assert_eq!(original.status(), a.handle.status());
    update_service::finish(a, b, 2).await;
}
