use super::*;
use ae_channels::{
    codec::{Message, Rejected},
    noise::{Role, session::Sender},
};
use ae_node::channels::{
    client::{self, ExitReason, HistoryQuery, HistorySnapshot, HistoryValue, Logged},
    funding_service::Running,
    registry::Found,
    update_service::{self as service, Reply},
    update_session,
};

const TEMP: [u8; 32] = [9; 32];
const CONTACT: [u8; 32] = [41; 32];

#[derive(Clone, Copy)]
pub(super) enum Stall {
    Signing,
    Watcher,
}

#[derive(Clone, Copy)]
pub(super) struct Options {
    pub(super) report: bool,
    pub(super) forwarding: bool,
    pub(super) slow_client: Option<Stall>,
    pub(super) stop: Option<(Role, bool)>,
}

pub(super) const OPERATION_TIMEOUT: Duration = Duration::from_millis(250);

#[tokio::test]
async fn funding_message_waits_for_client_space_and_hands_off_once() {
    super::run(Case::SigningMessages(Options {
        report: true,
        forwarding: false,
        slow_client: Some(Stall::Signing),
        stop: None,
    }))
    .await;
}

#[tokio::test]
async fn funding_watcher_retains_creation_through_slow_delivery_and_open() {
    super::run(Case::SigningMessages(Options {
        report: true,
        forwarding: false,
        slow_client: Some(Stall::Watcher),
        stop: None,
    }))
    .await;
}

#[tokio::test]
async fn signing_messages_follow_the_channel_id_through_handoff() {
    scenarios(true).await;
}

#[tokio::test]
async fn disabled_message_reports_retain_direct_receives_during_signing() {
    scenarios(false).await;
}

async fn scenarios(report: bool) {
    for forwarding in [false, true] {
        super::run(Case::SigningMessages(Options {
            report,
            forwarding,
            slow_client: None,
            stop: None,
        }))
        .await;
    }
}

#[tokio::test]
async fn terminal_reports_acquire_the_id_at_the_first_signature() {
    for role in [Role::Initiator, Role::Responder] {
        for bound in [false, true] {
            super::run(Case::SigningMessages(Options {
                report: true,
                forwarding: false,
                slow_client: None,
                stop: Some((role, bound)),
            }))
            .await;
        }
    }
}

async fn registered(node: &node::Handle, role: Role) -> Found {
    within(async {
        loop {
            if let Some(owner) = node.channel_by_role(TEMP, role).unwrap() {
                break owner;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

async fn messages(owner: &Found) -> HistorySnapshot {
    let tags = vec!["inband_msg".into(), "message".into()];
    let Reply::History(history) = owner
        .commands
        .history(
            HistoryQuery::new(128, None, Some(tags)).unwrap(),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing signing history")
    };
    history
}

fn frame(row: &Logged, operation: &str, expected: &Message<'_>) {
    assert_eq!(row.entry.operation, operation);
    assert_eq!(row.entry.tag, expected.name());
    let HistoryValue::Peer(peer) = row.entry.value.as_ref() else {
        panic!("missing peer message")
    };
    assert_eq!(&peer.message().unwrap(), expected);
}

async fn temporary(owner: &Found, other: &Found) {
    let reply = owner
        .commands
        .message(
            None,
            Arc::from(other.account),
            Arc::from(&b"before create"[..]),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Done));
    let history = messages(owner).await;
    assert_eq!(history.entries().len(), 1);
    frame(
        &history.entries()[0],
        "snd",
        &Message::Inband {
            channel_id: &TEMP,
            from: &owner.account,
            to: &other.account,
            info: b"before create",
        },
    );
}

async fn deliver(
    owner: &Found,
    other: &Found,
    client: &mut Receiver,
    channel: &[u8; 32],
    report: bool,
    notice: &str,
    info: &[u8],
) {
    let from = if notice == "forwarded" {
        CONTACT
    } else {
        owner.account
    };
    let to = if notice == "please_forward" {
        CONTACT
    } else {
        other.account
    };
    let explicit = from != owner.account || owner.role == Role::Responder;
    let expected = Message::Inband {
        channel_id: channel,
        from: &from,
        to: &to,
        info,
    };
    let before = messages(other).await;
    let reply = owner
        .commands
        .message(
            explicit.then(|| Arc::from(from)),
            Arc::from(to),
            Arc::from(info),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Done));
    frame(&messages(owner).await.entries()[0], "snd", &expected);
    let delivered = if report {
        let message = client.recv(deadline()).await.unwrap().message;
        assert_eq!(message.channel, Some(*channel));
        assert_eq!(message.tag, "message");
        assert_eq!(message.notice.as_deref(), Some(notice));
        assert_eq!(
            message.info,
            Payload::Message {
                from: Arc::from(from),
                to: Arc::from(to),
                info: Arc::from(info),
            }
        );
        Some(message)
    } else {
        None
    };
    // With reporting disabled only the receive history can acknowledge the frame.
    let after = within(async {
        loop {
            let snapshot = messages(other).await;
            if snapshot.entries().len() > before.entries().len() {
                break snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let mut rows = after.entries();
    if let Some(message) = delivered {
        let (last, earlier) = rows.split_first().unwrap();
        assert_eq!(last.entry.operation, "rpt");
        assert_eq!(last.entry.value.as_report(), Some(&message));
        rows = earlier;
    }
    let (received, earlier) = rows.split_first().unwrap();
    frame(received, "rcv", &expected);
    assert_eq!(earlier, before.entries());
}

async fn slow_client(
    sender: &Sender,
    left: &Found,
    right: &Found,
    client: &mut Receiver,
    channel: &[u8; 32],
    before: HistorySnapshot,
    watch: Option<(&node::Handle, &mut Receiver)>,
) -> HistorySnapshot {
    const QUEUE: u8 = 32;
    // Each accepted peer message records the receive and the client report.
    // Wait for a full queue before triggering the peer or watcher event.
    for n in 0..=QUEUE {
        if n == QUEUE {
            within(async {
                let full = before.entries().len() + 2 * usize::from(QUEUE);
                while messages(right).await.entries().len() < full {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            if watch.is_some() {
                break;
            }
        }
        initial_funding::send(
            sender,
            &Message::Inband {
                channel_id: channel,
                from: &left.account,
                to: &right.account,
                info: &[n],
            },
        )
        .await;
    }
    let creation = if let Some((node, peer)) = watch {
        mine(node, Kind::Micro).await;
        Some(transaction_report(peer, "channel_changed").await)
    } else {
        None
    };
    // Let at least two publication attempts expire before draining the queue.
    tokio::time::sleep(OPERATION_TIMEOUT * 3).await;
    let mut delivered = Vec::new();
    let count = if creation.is_some() { QUEUE } else { QUEUE + 1 };
    for n in 0..count {
        let report = client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.tag, "message");
        assert_eq!(report.channel, Some(*channel));
        assert_eq!(report.notice.as_deref(), Some("direct"));
        assert_eq!(
            report.info,
            Payload::Message {
                from: Arc::from(left.account),
                to: Arc::from(right.account),
                info: Arc::from([n]),
            }
        );
        delivered.push(report);
    }
    if let Some(expected) = creation {
        let report = client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.channel, Some(*channel));
        assert!(matches!(&report.info,Payload::OnChain {info,transaction,..}
            if info=="channel_changed" && transaction.as_ref()==expected.as_slice()));
    }
    let after = messages(right).await;
    let mut rows = after.entries();
    for (n, report) in delivered.iter().enumerate().rev() {
        assert_eq!(rows[0].entry.value.as_report(), Some(report));
        frame(
            &rows[1],
            "rcv",
            &Message::Inband {
                channel_id: channel,
                from: &left.account,
                to: &right.account,
                info: &[n as u8],
            },
        );
        rows = &rows[2..];
    }
    assert_eq!(rows, before.entries());
    after
}

fn conflict(id: &[u8; 32]) -> Rejected<'_> {
    Rejected {
        channel_id: id,
        round: 999.into(),
        error_code: 2.into(),
    }
}

async fn signing_exchange(
    options: Options,
    owner: &Found,
    other: &Found,
    client: &mut Receiver,
    sender: &Sender,
    channel: &[u8; 32],
) {
    // Each cast precedes the direct message on this same session.
    for message in [
        Message::UpdateError(conflict(channel)),
        Message::DepositError(conflict(channel)),
        Message::WithdrawError(conflict(channel)),
        Message::Inband {
            channel_id: &TEMP,
            from: &owner.account,
            to: &other.account,
            info: b"late temporary",
        },
    ] {
        initial_funding::send(sender, &message).await;
    }
    deliver(
        owner,
        other,
        client,
        channel,
        options.report,
        "direct",
        b"during signing",
    )
    .await;
    if options.forwarding {
        deliver(
            owner,
            other,
            client,
            channel,
            options.report,
            "forwarded",
            b"forwarded",
        )
        .await;
        deliver(
            owner,
            other,
            client,
            channel,
            options.report,
            "please_forward",
            b"please forward",
        )
        .await;
    } else {
        for (from, to) in [(Some(Arc::from(CONTACT)), other.account), (None, CONTACT)] {
            let reply = owner
                .commands
                .message(
                    from,
                    Arc::from(to),
                    Arc::from(&b"other contact"[..]),
                    deadline(),
                )
                .unwrap()
                .wait(deadline())
                .await;
            assert!(matches!(reply, Err(service::CommandError::Round(e))
                if matches!(e.as_ref(), update_session::Error::Inband(ae_channels::inband::Error::UnknownRecipient))));
        }
    }
}

async fn terminal(
    owner: &mut Running,
    client: &mut Receiver,
    peer: &mut Running,
    channel: Option<[u8; 32]>,
) {
    owner.stop();
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(Error::Stopped)
    ));
    let died = client.recv(deadline()).await.unwrap().message;
    assert_eq!(died.channel, channel);
    assert_eq!(died.tag, "info");
    assert_eq!(
        died.info,
        Payload::Died(ExitReason::Local("stopped".into()))
    );
    let debug = client.recv(deadline()).await.unwrap().message;
    assert_eq!(debug.channel, channel);
    assert_eq!(debug.tag, "debug");
    let Payload::Log(log) = &debug.info else {
        panic!("missing terminal log")
    };
    assert!(
        log.iter()
            .any(|row| row.entry.operation == "snd" && row.entry.tag == "inband_msg")
    );
    assert_eq!(
        log.iter()
            .filter(|row| row.entry.operation == "rcv" && row.entry.tag == "inband_msg")
            .count(),
        usize::from(channel.is_some())
    );
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(matches!(
        peer.finish(deadline()).await,
        Err(Error::PeerClosed)
    ));
}

async fn opened(receiver: &mut Receiver, raw: &[u8]) {
    loop {
        let report = receiver.recv(deadline()).await.unwrap().message;
        match &report.info {
            Payload::Info(_) | Payload::OnChain { .. } => (),
            Payload::Signed(signed) => {
                assert_eq!(signed.as_ref(), raw);
                break;
            }
            other => panic!("unexpected delivery through funding {other:?}"),
        }
    }
}

pub(super) async fn run(
    options: Options,
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, mut ac, mut b, mut bc): (Running, Receiver, Running, Receiver),
    request: Arc<ae_channels::signing::Request>,
    (from_a, from_b): (Sender, Sender),
) {
    let left = registered(node, Role::Initiator).await;
    let right = registered(node, Role::Responder).await;
    let up = bc.recv(deadline()).await.unwrap().message;
    assert!(matches!(&up.info, Payload::FsmUp(_)));
    assert_eq!(up.channel, None);
    temporary(&left, &right).await;
    temporary(&right, &left).await;
    if let Some((role, false)) = options.stop {
        match role {
            Role::Initiator => terminal(&mut a, &mut ac, &mut b, None).await,
            Role::Responder => terminal(&mut b, &mut bc, &mut a, None).await,
        }
        return;
    }
    let one = sign(&request, network, false);
    let channel = ae_execution::channels::channel_key(&one).unwrap();
    assert_ne!(channel, TEMP);
    // These precede funding_created on the same stream. An unbound responder
    // ignores even the future final ID for messages. The temporary conflict
    // stays postponed until the depth wait, where it must be dropped once.
    for message in [
        Message::Inband {
            channel_id: &channel,
            from: &left.account,
            to: &right.account,
            info: b"too early",
        },
        Message::DepositError(conflict(&TEMP)),
        Message::WithdrawError(conflict(&channel)),
    ] {
        initial_funding::send(&from_a, &message).await;
    }
    a.handle
        .submit_signature(SignTag::Create, one, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut bc, Tag::FundingCreated).await;
    for owner in [&left, &right] {
        assert_eq!(messages(owner).await.entries().len(), 1);
    }
    signing_exchange(options, &left, &right, &mut bc, &from_a, &channel).await;
    signing_exchange(options, &right, &left, &mut ac, &from_b, &channel).await;
    if let Some((role, true)) = options.stop {
        match role {
            Role::Initiator => terminal(&mut a, &mut ac, &mut b, Some(channel)).await,
            Role::Responder => terminal(&mut b, &mut bc, &mut a, Some(channel)).await,
        }
        return;
    }
    let before_a = messages(&left).await;
    let before_b = messages(&right).await;
    let count = if options.forwarding { 3 } else { 1 };
    // Each owner sent once before signing and subsequently sent and received
    // each enabled message kind. Ignore late temporary IDs without logging.
    let total = 1 + count * (2 + usize::from(options.report));
    assert_eq!(before_a.entries().len(), total);
    assert_eq!(before_b.entries().len(), total);
    let before_b = if matches!(options.slow_client, Some(Stall::Signing)) {
        slow_client(&from_a, &left, &right, &mut bc, &channel, before_b, None).await
    } else {
        before_b
    };
    let signed = sign(&request, network, true);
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
    let before_b = if matches!(options.slow_client, Some(Stall::Watcher)) {
        slow_client(
            &from_a,
            &left,
            &right,
            &mut bc,
            &channel,
            before_b,
            Some((node, &mut ac)),
        )
        .await
    } else {
        mine(node, Kind::Micro).await;
        before_b
    };
    mine(node, Kind::Key).await;
    let (a, b) = tokio::join!(a.finish(deadline()), b.finish(deadline()));
    let (a, b) = (a.unwrap(), b.unwrap());
    if matches!(options.slow_client, Some(Stall::Watcher)) {
        let history = b.reports.history(128, None, None);
        assert_eq!(
            history
                .iter()
                .filter(|row| row.entry.tag == "channel_changed")
                .count(),
            1
        );
        assert_eq!(history.iter().filter(|row| matches!(
            row.entry.value.as_report().map(|m| &m.info), Some(Payload::OnChain { info, .. }) if info == "channel_changed"
        )).count(), 1);
    }
    for (side, expected) in [(&a, 0), (&b, 1)] {
        assert_eq!(side.channel.id(), channel);
        assert_eq!(side.pending_inputs(), 0);
        let tags = [
            "deposit_error".into(),
            "withdraw_error".into(),
            "update_error".into(),
        ];
        let errors = side.reports.history(64, None, Some(&tags));
        assert_eq!(errors.len(), expected);
        if let Some(row) = errors.first() {
            frame(row, "drop", &Message::DepositError(conflict(&TEMP)));
        }
    }
    opened(&mut ac, &signed.encode()).await;
    opened(&mut bc, &signed.encode()).await;
    let a = node.start_channel_updates(a, Default::default()).unwrap();
    let b = node.start_channel_updates(b, Default::default()).unwrap();
    update_service::open(&a.handle, 1).await;
    update_service::open(&b.handle, 1).await;
    // The original registered commands follow the owners into the open channel.
    assert_eq!(messages(&left).await.entries(), before_a.entries());
    assert_eq!(messages(&right).await.entries(), before_b.entries());
    deliver(
        &left,
        &right,
        &mut bc,
        &channel,
        options.report,
        "direct",
        b"open",
    )
    .await;
    deliver(
        &right,
        &left,
        &mut ac,
        &channel,
        options.report,
        "direct",
        b"open",
    )
    .await;
    update_service::finish(a, b, 1).await;
}
