use super::*;
use ae_channels::{
    codec::{Data, Message, Rejected},
    noise::{Role, session::Sender},
};
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryQuery, HistorySnapshot, HistoryValue},
    funding_service::{Established, Running},
    update_service::Reply,
};

#[tokio::test]
async fn initial_lock_wait_drops_adjustment_errors_without_leaking_into_open() {
    super::run(Case::InitialFundingErrors).await;
}

fn early() -> Message<'static> {
    Message::DepositError(Rejected {
        channel_id: &[9; 32],
        round: 1.into(),
        error_code: 5.into(),
    })
}

pub(super) async fn send(sender: &Sender, message: &Message<'_>) {
    sender
        .try_send(message, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
}

pub(super) async fn before_create(sender: &Sender) {
    // The same sender subsequently delivers funding_created, so this frame
    // must have reached the responder before it asks for the second signature.
    send(sender, &early()).await;
}

async fn drops(node: &node::Handle) -> HistorySnapshot {
    let owner = node
        .channel_by_role([9; 32], Role::Responder)
        .unwrap()
        .unwrap();
    let query = HistoryQuery::new(
        64,
        Some(vec!["drop".into()]),
        Some(vec!["deposit_error".into(), "withdraw_error".into()]),
    )
    .unwrap();
    let Reply::History(history) = owner
        .commands
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("responder drop history")
    };
    history
}

pub(super) async fn while_signing(node: &node::Handle) {
    assert!(drops(node).await.entries().is_empty());
}

pub(super) async fn awaiting_locked(
    node: &node::Handle,
    sender: &Sender,
    signed: &ae_execution::channels::state::Signed,
) {
    // The replay queue runs before the next command in the new phase.
    assert_eq!(drops(node).await.entries().len(), 1);
    let channel = ae_execution::channels::channel_key(signed).unwrap();
    let expected = [
        early(),
        Message::WithdrawError(Rejected {
            channel_id: &channel,
            round: 2.into(),
            error_code: 5.into(),
        }),
        Message::DepositError(Rejected {
            channel_id: &channel,
            round: 3.into(),
            error_code: 2.into(),
        }),
        Message::WithdrawError(Rejected {
            channel_id: &[77; 32],
            round: 4.into(),
            error_code: 128.into(),
        }),
    ];
    for frame in &expected[1..] {
        send(sender, frame).await;
    }

    // Wait for the responder's actual history before permitting confirmation.
    let history = within(async {
        loop {
            let snapshot = drops(node).await;
            if snapshot.entries().len() >= expected.len() {
                break snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(history.entries().len(), expected.len());
    for (entry, frame) in history.entries().iter().zip(expected.iter().rev()) {
        assert_eq!(entry.entry.operation, "drop");
        assert_eq!(entry.entry.tag, frame.name());
        let HistoryValue::Peer(peer) = entry.entry.value.as_ref() else {
            panic!("typed peer frame")
        };
        assert_eq!(&peer.message().unwrap(), frame);
        assert_eq!(
            peer.encoded().unwrap(),
            frame.encode(Default::default()).unwrap()
        );
    }
}

pub(super) fn after_open(initiator: &Established, responder: &Established) {
    let tags = ["deposit_error".into(), "withdraw_error".into()];
    let operations = ["drop".into()];
    for (owner, count) in [(initiator, 0), (responder, 4)] {
        assert_eq!(
            owner
                .reports
                .history(64, Some(&operations), Some(&tags))
                .len(),
            count
        );
    }
}

#[tokio::test]
async fn signed_funding_consumes_matching_conflicts_before_open_handoff() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedFundingErrors(role)).await;
    }
}

// True means the frame must be postponed to the next owner.
pub(super) fn signed_errors(channel: &[u8; 32]) -> [(Message<'_>, bool); 7] {
    let error = |code: u16| Rejected {
        channel_id: channel,
        round: 999.into(),
        error_code: code.into(),
    };
    assert_ne!(channel, &[9; 32]);
    [
        (Message::UpdateError(error(2)), false),
        (Message::WithdrawError(error(5)), true),
        (Message::DepositError(error(2)), false),
        (
            Message::DepositError(Rejected {
                channel_id: &[9; 32],
                ..error(2)
            }),
            true,
        ),
        (Message::WithdrawError(error(2)), false),
        (Message::UpdateError(error(42)), true),
        (Message::ShutdownError(error(2)), true),
    ]
}

pub(super) async fn signed_wait(
    node: &node::Handle,
    role: Role,
    sender: &Sender,
    signed: &ae_execution::channels::state::Signed,
) {
    let channel = ae_execution::channels::channel_key(signed).unwrap();
    let owner = node.channel_by_role(channel, role).unwrap().unwrap();
    let reply = owner
        .commands
        .assume_minimum_depth(signed.hash(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Done));
    // This command runs after the injected depth callback. The other
    // participant still needs the next key before it can send its lock.
    let query = HistoryQuery::new(
        1,
        Some(vec!["snd".into()]),
        Some(vec!["funding_locked".into()]),
    )
    .unwrap();
    let Reply::History(history) = owner
        .commands
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("signed funding history")
    };
    assert_eq!(history.entries().len(), 1);
    // The peer's actual lock will follow these frames on the same stream.
    for frame in signed_extra(&channel) {
        send(sender, &frame).await;
    }
    for (frame, _) in signed_errors(&channel) {
        send(sender, &frame).await;
    }
}

pub(super) fn signed_handoff(owner: &mut Established) {
    let channel = owner.channel.id();
    let frames = signed_errors(&channel);
    let tags: Vec<_> = frames.iter().map(|(m, _)| m.name().to_owned()).collect();
    assert!(owner.reports.history(64, None, Some(&tags)).is_empty());
    assert_eq!(owner.pending_inputs(), 4);
    for (expected, _) in frames.into_iter().filter(|(_, postponed)| *postponed) {
        let frame = owner.take_postponed_peer().unwrap().unwrap();
        assert_eq!(frame.message().unwrap(), expected);
    }
    assert_eq!(owner.pending_inputs(), 0);
}

// These are specific to the funding lock waits. The reconnect test shares
// signed_errors and signed_handoff without this extra set of frames.
fn signed_extra(channel: &[u8; 32]) -> [Message<'_>; 5] {
    let [deposit, withdraw] = adjustment_locks(channel);
    [
        Trigger::OtherChannel.frame(channel),
        Trigger::Generic.frame(channel),
        Trigger::Leave.frame(channel),
        deposit,
        withdraw,
    ]
}

fn adjustment_locks(channel: &[u8; 32]) -> [Message<'_>; 2] {
    [
        Message::DepositLocked(Data {
            channel_id: channel,
            data: &[6; 32],
        }),
        Message::WithdrawLocked(Data {
            channel_id: channel,
            data: &[7; 32],
        }),
    ]
}

pub(super) fn signed_funding_handoff(owner: &mut Established) {
    let channel = owner.channel.id();
    for expected in signed_extra(&channel) {
        let frame = owner.take_postponed_peer().unwrap().unwrap();
        assert_eq!(frame.message().unwrap(), expected);
    }
    signed_handoff(owner);
}

#[derive(Clone, Copy)]
enum Trigger {
    Update,
    OtherChannel,
    Shutdown,
    Generic,
    Leave,
}

impl Trigger {
    fn frame(self, channel: &[u8; 32]) -> Message<'_> {
        let error = |code: u16| Rejected {
            channel_id: channel,
            round: 999.into(),
            error_code: code.into(),
        };
        match self {
            Self::Update => Message::UpdateError(error(42)),
            Self::OtherChannel => Message::UpdateError(Rejected {
                channel_id: &[9; 32],
                ..error(2)
            }),
            Self::Shutdown => Message::ShutdownError(error(2)),
            Self::Generic => Message::Error(Data {
                channel_id: channel,
                data: b"error",
            }),
            Self::Leave => Message::Leave {
                channel_id: channel,
            },
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Protocol {
    role: Role,
    trigger: Trigger,
    pub(super) debug: bool,
}

#[tokio::test]
async fn initiator_before_depth_handles_direct_messages_and_protocol_closure() {
    before_depth(Role::Initiator).await;
}

#[tokio::test]
async fn responder_before_depth_handles_direct_messages_and_protocol_closure() {
    before_depth(Role::Responder).await;
}

async fn before_depth(role: Role) {
    for debug in [true, false] {
        for trigger in [
            Trigger::Update,
            Trigger::OtherChannel,
            Trigger::Shutdown,
            Trigger::Generic,
            Trigger::Leave,
        ] {
            super::run(Case::InitialProtocol(Protocol {
                role,
                trigger,
                debug,
            }))
            .await;
        }
    }
}

async fn history(commands: &ae_node::channels::update_service::Commands) -> HistorySnapshot {
    let Reply::History(history) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing funding history")
    };
    history
}

async fn before_depth_messages(
    node: &node::Handle,
    role: Role,
    channel: [u8; 32],
    sender: &Sender,
    client: &mut Receiver,
) -> HistorySnapshot {
    let (from, to, opposite) = match role {
        Role::Initiator => (
            responder().public_key().0,
            payer().public_key().0,
            Role::Responder,
        ),
        Role::Responder => (
            payer().public_key().0,
            responder().public_key().0,
            Role::Initiator,
        ),
    };
    let commands = node
        .channel_by_role([9; 32], role)
        .unwrap()
        .unwrap()
        .commands;
    let peer = node
        .channel_by_role([9; 32], opposite)
        .unwrap()
        .unwrap()
        .commands;
    let before = history(&commands).await;
    for lock in adjustment_locks(&channel) {
        send(sender, &lock).await;
    }
    send(
        sender,
        &Message::FundingLocked {
            temporary_channel_id: &[9; 32],
            channel_id: &channel,
        },
    )
    .await;
    send(
        sender,
        &Message::UpdateError(Rejected {
            channel_id: &channel,
            round: 999.into(),
            error_code: 2.into(),
        }),
    )
    .await;
    send(
        sender,
        &Message::Inband {
            channel_id: &[9; 32],
            from: &from,
            to: &to,
            info: b"temporary",
        },
    )
    .await;
    // The command uses the same ordered session as the preceding casts.
    // It must select the final channel ID before either side confirms.
    let reply = peer
        .message(
            None,
            Arc::from(to.as_slice()),
            Arc::from(&b"before depth"[..]),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Done));
    let direct = client.recv(deadline()).await.unwrap().message;
    assert_eq!(direct.channel, Some(channel));
    assert_eq!(direct.tag, "message");
    assert_eq!(direct.notice.as_deref(), Some("direct"));
    assert_eq!(
        direct.info,
        Payload::Message {
            from: Arc::from(from.as_slice()),
            to: Arc::from(to.as_slice()),
            info: Arc::from(&b"before depth"[..]),
        }
    );
    let after = history(&commands).await;
    let [report, received, earlier @ ..] = after.entries() else {
        panic!("missing direct message history")
    };
    assert_eq!(
        (report.entry.operation.as_str(), report.entry.tag.as_str()),
        ("rpt", "message")
    );
    assert_eq!(report.entry.value.as_report(), Some(&direct));
    assert_eq!(
        (
            received.entry.operation.as_str(),
            received.entry.tag.as_str()
        ),
        ("rcv", "inband_msg")
    );
    let HistoryValue::Peer(frame) = received.entry.value.as_ref() else {
        panic!("missing direct message frame")
    };
    assert_eq!(
        frame.message().unwrap(),
        Message::Inband {
            channel_id: &channel,
            from: &from,
            to: &to,
            info: b"before depth",
        }
    );
    assert_eq!(earlier, before.entries());
    after
}

pub(super) async fn protocol(
    case: Protocol,
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, mut ac, mut b, mut bc): (Running, Receiver, Running, Receiver),
    request: Arc<ae_channels::signing::Request>,
    (from_a, from_b): (Sender, Sender),
) {
    a.handle
        .submit_signature(SignTag::Create, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut bc, Tag::FundingCreated).await;
    let signed = sign(&request, network, true);
    let channel = ae_execution::channels::channel_key(&signed).unwrap();
    assert_ne!(channel, [9; 32]);
    b.handle
        .submit_signature(SignTag::FundingCreated, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(
        transaction_report(&mut ac, "funding_signed").await,
        signed.encode()
    );
    assert_eq!(
        transaction_report(&mut bc, "funding_created").await,
        signed.encode()
    );
    let (owner, client, peer, other_client, sender) = match case.role {
        Role::Initiator => (&mut a, &mut ac, &mut b, &mut bc, &from_b),
        Role::Responder => (&mut b, &mut bc, &mut a, &mut ac, &from_a),
    };
    let before = before_depth_messages(node, case.role, channel, sender, client).await;
    sender
        .post(&case.trigger.frame(&channel), deadline())
        .unwrap();
    let died = client.recv(deadline()).await.unwrap().message;
    assert_eq!(died.channel, Some(channel));
    assert_eq!(died.tag, "info");
    assert_eq!(
        died.info,
        Payload::Died(ExitReason::Atom("protocol_error".into()))
    );
    if case.debug {
        let report = client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.channel, Some(channel));
        assert_eq!(report.tag, "debug");
        let Payload::Log(log) = &report.info else {
            panic!("missing terminal history")
        };
        let (last, earlier) = log.split_first().unwrap();
        assert_eq!(
            (last.entry.operation.as_str(), last.entry.tag.as_str()),
            ("evt", "close")
        );
        assert_eq!(
            last.entry.value.as_ref(),
            &HistoryValue::Event(Event::CloseAtom("protocol_error".into()))
        );
        assert_eq!(earlier, before.entries());
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(Error::Opening(ae_channels::opening::Error::Protocol))
    ));
    // A peer error reply would itself cause a protocol close on this side.
    assert!(matches!(
        peer.finish(deadline()).await,
        Err(Error::Funding(error)) if matches!(error.as_ref(), ae_node::channels::funding::Error::Closed)
    ));
    assert_eq!(
        other_client.recv(deadline()).await.unwrap().message.info,
        Payload::Died(ExitReason::Atom("disconnect".into()))
    );
    assert!(!sender.is_running());
    for role in [Role::Initiator, Role::Responder] {
        assert!(node.channel_by_role(channel, role).unwrap().is_none());
        assert!(node.channel_by_role([9; 32], role).unwrap().is_none());
    }
}
