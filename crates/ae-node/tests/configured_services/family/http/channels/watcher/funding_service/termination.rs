use super::*;
use ae_node::channels::{
    client::{ExitReason, HistoryValue},
    funding_service::Established,
    update_service as service,
};
#[derive(Clone, Copy)]
pub(super) enum Case {
    Stop,
    Deadline,
    Runtime,
    Handoff,
    UpdateError,
    #[cfg(feature = "test-support")]
    BlockedUpdateError,
}
#[tokio::test]
async fn termination_keeps_transport_live_until_client_reports_are_accepted() {
    super::run(super::Case::Termination(Case::Stop)).await;
}
#[tokio::test]
async fn termination_deadline_retires_transport_with_an_unread_client_queue() {
    super::run(super::Case::Termination(Case::Deadline)).await;
}
#[tokio::test]
async fn runtime_retirement_still_delivers_terminal_channel_reports() {
    super::run(super::Case::Termination(Case::Runtime)).await;
}
#[tokio::test]
async fn lifecycle_handoff_preserves_session_without_terminal_reports() {
    super::run(super::Case::Termination(Case::Handoff)).await;
}

pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    mut a: Established,
    b: Established,
    (mut ac, _bc): (Receiver, Receiver),
    #[cfg(feature = "test-support")] budget: &Budget,
) {
    if matches!(case, Case::UpdateError) {
        return Box::pin(update_error(
            handle,
            network,
            a,
            b,
            ac,
            #[cfg(feature = "test-support")]
            None,
        ))
        .await;
    }
    #[cfg(feature = "test-support")]
    if matches!(case, Case::BlockedUpdateError) {
        return Box::pin(update_error(handle, network, a, b, ac, Some(budget))).await;
    }
    let sender = a.channel.sender().unwrap().clone();
    if matches!(case, Case::Stop | Case::Deadline) {
        for n in 0..32 {
            a.reports
                .report("info", Payload::Info(format!("fill{n}")), None, deadline())
                .await
                .unwrap();
        }
    }
    let mut service = handle
        .start_channel_updates(
            a,
            service::Config {
                operation_timeout: Duration::from_millis(400),
                ..Default::default()
            },
        )
        .unwrap();
    if matches!(case, Case::Handoff) {
        service
            .handle
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let handoff = service
            .finish(deadline())
            .await
            .unwrap()
            .into_handoff()
            .unwrap();
        assert!(sender.is_running());
        assert!(matches!(
            ac.recv(Instant::now() + Duration::from_millis(20)).await,
            Err(ae_node::channels::client::Error::Timeout)
        ));
        handoff.session.shutdown().await;
        b.shutdown().await;
        return;
    }
    if matches!(case, Case::Runtime) {
        handle.request_shutdown();
    } else {
        service.stop();
    }
    if matches!(case, Case::Stop | Case::Deadline) {
        assert!(matches!(
            service
                .finish(Instant::now() + Duration::from_millis(40))
                .await,
            Err(service::Error::Timeout)
        ));
        assert!(
            sender.is_running(),
            "transport dropped while terminal reports were blocked"
        );
    }
    if matches!(case, Case::Deadline) {
        assert!(matches!(
            service.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
    }
    if matches!(case, Case::Stop | Case::Deadline) {
        for n in 0..32 {
            assert_eq!(
                ac.recv(deadline()).await.unwrap().message.info,
                Payload::Info(format!("fill{n}"))
            );
        }
    }
    if !matches!(case, Case::Deadline) {
        let died = ac.recv(deadline()).await.unwrap();
        assert_eq!(
            died.message.info,
            Payload::Died(ExitReason::Local(
                if matches!(case, Case::Runtime) {
                    "runtime_unavailable"
                } else {
                    "stopped"
                }
                .into()
            ))
        );
        let log = ac.recv(deadline()).await.unwrap();
        let Payload::Log(entries) = &log.message.info else {
            panic!("terminal log")
        };
        assert!(!entries.is_empty());
        assert!(entries.iter().all(|entry| !matches!(entry.entry.value.as_ref(), HistoryValue::Report(report) if matches!(report.info,Payload::Died(_) | Payload::Log(_)))));
        match service.finish(deadline()).await {
            Err(service::Error::Node(_)) if matches!(case, Case::Runtime) => (),
            Err(service::Error::Stopped) if matches!(case, Case::Stop) => (),
            _ => panic!("terminal outcome"),
        }
    }
    assert!(!sender.is_running());
    assert!(matches!(
        ac.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
    b.shutdown().await;
}

#[tokio::test]
async fn awaiting_update_ack_recovers_or_closes_on_the_rejected_channel() {
    super::run(super::Case::Termination(Case::UpdateError)).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn awaiting_update_ack_delivers_debug_while_peer_error_is_blocked() {
    super::run(super::Case::Termination(Case::BlockedUpdateError)).await;
}

async fn update_error(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    #[cfg(feature = "test-support")] gate: Option<&Budget>,
) {
    use ae_channels::codec::{self, Message};
    use ae_node::channels::{client, funding::Event, update_session::Session, updates::Block};

    async fn notice(
        notices: &mut std::collections::VecDeque<client::Received>,
        ac: &mut Receiver,
    ) -> client::Received {
        match notices.pop_front() {
            Some(report) => report,
            None => ac.recv(deadline()).await.unwrap(),
        }
    }

    async fn peer(session: &mut Session) -> ae_channels::noise::session::Received {
        loop {
            if let Event::Peer(frame) = session.next_event(deadline()).await.unwrap() {
                return frame;
            }
        }
    }

    let channel = a.channel.id();
    let sender = b.channel.sender().unwrap();
    let mut b = b.updates(handle, Default::default()).unwrap();
    let mut owner = handle.start_channel_updates(a, Default::default()).unwrap();
    #[cfg(feature = "test-support")]
    let mut held = None;
    let mut other = channel;
    other[0] ^= 1;
    for id in [channel, other] {
        owner
            .handle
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
        owner
            .handle
            .submit_signature(Tag::Update, sign(&request, network, false), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        assert!(matches!(
            peer(&mut b).await.message().unwrap(),
            Message::Update(_)
        ));
        #[cfg(feature = "test-support")]
        if id == other
            && let Some(budget) = gate
        {
            within(async {
                while budget.available().1 != 8 << 20 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            held = Some(budget.hold_all_but_one_outgoing_credit());
        }
        sender
            .post(
                &Message::UpdateError(codec::Rejected {
                    channel_id: &id,
                    round: 1.into(),
                    error_code: 2.into(),
                }),
                deadline(),
            )
            .unwrap();
        if id == channel {
            let conflict = ac.recv(deadline()).await.unwrap();
            assert_eq!(conflict.message.channel, Some(channel));
            assert_eq!(conflict.message.tag, "conflict");
            assert_eq!(
                conflict.message.info,
                Payload::Conflict {
                    channel,
                    round: 1.into(),
                    code: 2
                }
            );
            update_service::open(&owner.handle, 1).await;
        }
    }

    let mut notices = std::collections::VecDeque::with_capacity(3);
    #[cfg(feature = "test-support")]
    let timely = if let Some(budget) = gate {
        // aesc_fsm:awaiting_update_ack casts the generic error before
        // terminate/3. Only the synchronous session close waits for it.
        let until = Instant::now() + Duration::from_secs(3);
        let observed = tokio::time::timeout_at(until, async {
            while budget.available().1 != 0 {
                tokio::task::yield_now().await;
            }
            for _ in 0..3 {
                let Ok(report) = ac.recv(until).await else {
                    return false;
                };
                notices.push_back(report);
            }
            budget.available().1 == 0
        })
        .await
        .unwrap_or(false);
        // Release credit on the failing baseline too. Drain the owner and
        // both mailboxes before surfacing a delayed terminal notification.
        drop(held);
        observed
    } else {
        true
    };

    // The second rejection ends this owner. It must not be returned in a handoff.
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(service::Error::ProtocolError)
    ));
    #[cfg(feature = "test-support")]
    let early = notices.len();
    let report = notice(&mut notices, &mut ac).await;
    assert_eq!(report.message.channel, Some(channel));
    assert_eq!(report.message.tag, "error");
    assert_eq!(
        report.message.info,
        Payload::Info("chain_id_mismatch".into())
    );
    assert!(
        matches!(peer(&mut b).await.message().unwrap(), Message::Error(m)
        if m.channel_id == channel && m.data == b"chain_id_mismatch")
    );
    let died = notice(&mut notices, &mut ac).await;
    assert_eq!(died.message.channel, Some(channel));
    assert_eq!(died.message.tag, "info");
    assert_eq!(
        died.message.info,
        Payload::Died(ExitReason::Error("chain_id_mismatch".into()))
    );
    let log = notice(&mut notices, &mut ac).await;
    assert_eq!(log.message.channel, Some(channel));
    assert_eq!(log.message.tag, "debug");
    let Payload::Log(entries) = &log.message.info else {
        panic!("terminal debug history")
    };
    let rows: Vec<_> = entries
        .iter()
        .map(|l| (l.entry.operation.as_str(), l.entry.tag.as_str()))
        .collect();
    assert_eq!(&rows[..2], &[("rpt", "error"), ("evt", "close")]);
    assert!(matches!(entries[1].entry.value.as_ref(),
        HistoryValue::Event(client::Event::CloseError(reason)) if reason == "chain_id_mismatch"));
    assert_eq!(
        rows.iter()
            .filter(|&&r| r == ("rcv", "update_error"))
            .count(),
        1
    );
    assert!(!rows.contains(&("snd", "error")));
    assert!(matches!(
        ac.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    #[cfg(feature = "test-support")]
    if gate.is_some() {
        let until = deadline();
        loop {
            match b.next_event(until).await {
                Ok(Event::Chain(_)) => continue,
                Err(ae_node::channels::update_session::Error::Funding(error))
                    if matches!(*error, ae_node::channels::funding::Error::Closed) =>
                {
                    break;
                }
                _ => panic!("expected peer close after the sole generic error"),
            }
        }
    }
    b.shutdown().await;
    #[cfg(feature = "test-support")]
    if let Some(budget) = gate {
        within(async {
            while budget.available() != (8 << 20, 8 << 20) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            timely,
            "expected error, died and debug before peer credit release, received {early} of 3"
        );
    }
}
