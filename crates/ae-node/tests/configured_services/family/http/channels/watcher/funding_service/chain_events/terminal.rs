use super::*;
use ae_channels::noise::Role;
use ae_node::channels::{
    client::{self, ExitReason, HistoryValue},
    funding::Event,
};

#[tokio::test]
async fn stopped_solo_reports_before_peer_credit() {
    missing_cases(false).await;
}
#[tokio::test]
async fn cancelled_solo_send_cannot_recover_a_terminal_channel() {
    missing_cases(true).await;
}
async fn missing_cases(cancel: bool) {
    for report_error in [true, false] {
        boxed_case(|| {
            super::super::run_inner(
                Case::MissingAtSignature {
                    report_error,
                    cancel,
                },
                Some(Role::Initiator),
            )
        })
        .await;
    }
}

pub(super) async fn missing(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    owners: (service::Running, service::Running),
    client: &mut Receiver,
    (channel, close): ([u8; 32], Arc<Signed>),
    (report, cancel): (bool, bool),
    budget: &Budget,
) {
    let (a, b) = owners;
    let request = command_request(&a.handle, client, Solo::CloseSolo).await;
    let signed = sign(&request, network, false);
    let control = a.handle.clone();
    let mut handoff = take(a).await;
    let mut peer = take(b).await.session;
    // A real mutual close removes the channel while the driver is
    // suspended. Queue the reply first or drive it directly after inclusion.
    let reply = (!cancel).then(|| {
        control
            .submit_signature(Tag::CloseSolo, signed.clone(), deadline())
            .unwrap()
    });
    admit(handle, close).await;
    mine(handle, Kind::Micro).await;
    within(async {
        while budget.available().1 != 8 << 20 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let hold = budget.hold_all_but_one_outgoing_credit();
    if cancel {
        // Drop the direct callback while the session is waiting for credit.
        // The terminal decision and report survive this cancellation.
        tokio::select! {
            result = handoff.session.submit_signature(Tag::CloseSolo, signed.clone(), deadline()) =>
                panic!("expected a pending peer write, got {result:?}"),
            _ = within(async {
                while budget.available().1 != 0 {
                    tokio::task::yield_now().await;
                }
            }) => {}
        }
        assert!(matches!(
            handoff.session.recover(2, false, deadline()).await,
            Err(ae_node::channels::update_session::Error::AlreadyAccepted)
        ));
        assert_eq!(handoff.session.phase(), Phase::Submitting);
    }
    let mut owner = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    let mut early = Vec::new();
    let until = Instant::now() + Duration::from_secs(3);
    let timely = tokio::time::timeout_at(until, async {
        while budget.available().1 != 0 {
            tokio::task::yield_now().await;
        }
        for _ in 0..2 + usize::from(report) {
            let Ok(item) = client.recv(until).await else {
                return false;
            };
            early.push(item.message);
        }
        budget.available().1 == 0
    })
    .await
    .unwrap_or(false);
    drop(hold);
    if let Some(mut reply) = reply {
        assert!(matches!(
            reply.wait(deadline()).await,
            Ok(service::Reply::Done)
        ));
    }
    let service::Outcome::Stopped(stop) = owner.finish(deadline()).await.unwrap() else {
        panic!("missing channel must stop")
    };
    assert_eq!(
        (stop.reason, stop.channel),
        (Stop::ChannelUnavailable, channel)
    );
    assert_eq!(owner.handle.status().phase, Phase::Stopped);
    assert!(!pooled(handle, signed.hash()).await);
    let mut frames = 0;
    let until = deadline();
    loop {
        match peer.next_event(until).await {
            Ok(Event::Chain(_)) => (),
            Ok(Event::Peer(frame)) => {
                assert!(
                    matches!(frame.message().unwrap(),ae_channels::codec::Message::Error(data)
                    if data.channel_id==channel && data.data==b"not_found")
                );
                frames += 1;
            }
            Err(ae_node::channels::update_session::Error::Funding(error))
                if matches!(*error, ae_node::channels::funding::Error::Closed) =>
            {
                break;
            }
            _ => panic!("expected only the terminal error before EOF"),
        }
    }
    peer.shutdown().await;
    assert!(
        timely,
        "solo terminal delivery stalled or dropped the cast, {} early reports, {frames} frames",
        early.len()
    );
    assert_eq!(frames, 1);
    assert!(early.iter().all(|r| r.channel == Some(channel)));
    let offset = usize::from(report);
    if report {
        assert_eq!(early[0].tag, "error");
        assert_eq!(early[0].info, Payload::Info("not_found".into()));
    }
    assert_eq!(early[offset].tag, "info");
    assert_eq!(
        early[offset].info,
        Payload::Died(ExitReason::Error("not_found".into()))
    );
    assert_eq!(early[offset + 1].tag, "debug");
    let Payload::Log(rows) = &early[offset + 1].info else {
        panic!("terminal history")
    };
    if report {
        assert_eq!(rows[0].entry.value.as_report(), Some(&early[0]));
    }
    assert_eq!(
        rows[offset].entry.value.as_ref(),
        &HistoryValue::Event(client::Event::CloseError("not_found".into()))
    );
    assert!(matches!(rows[offset+1].entry.value.as_ref(),
        HistoryValue::Signature {tag:Tag::CloseSolo,transaction} if transaction.as_ref()==signed.encode().as_slice()));
    assert!(
        !rows
            .iter()
            .any(|r| r.entry.operation == "snd" && r.entry.tag == "error")
    );
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(
        handle
            .channel_by_role(channel, Role::Initiator)
            .unwrap()
            .is_none()
    );
    within(async {
        while budget.available() != (8 << 20, 8 << 20) {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
