use super::*;
use ae_channels::opening::reconnect::{self as transport, Listener};
use ae_node::channels::update_session;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum Pressure {
    Impossible,
    Delivered,
    Departed,
    #[cfg(feature = "test-support")]
    Release,
    #[cfg(feature = "test-support")]
    Disconnect,
    #[cfg(feature = "test-support")]
    Stop,
}

#[tokio::test]
async fn live_ack_closing_disconnect_keeps_the_logical_peer_after_delivery() {
    exercise(Pressure::Delivered).await;
}
#[tokio::test]
async fn live_ack_to_a_dead_session_still_precedes_the_disconnect() {
    exercise(Pressure::Departed).await;
}
#[tokio::test]
async fn live_ack_impossible_budget_returns_the_session_without_retrying_forever() {
    exercise(Pressure::Impossible).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn live_ack_waits_for_shared_credit_then_delivers_once() {
    exercise(Pressure::Release).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn live_ack_logs_departed_peer_before_the_disconnect() {
    exercise(Pressure::Disconnect).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn live_ack_stop_releases_the_unpublished_reservation() {
    exercise(Pressure::Stop).await;
}

async fn exercise(pressure: Pressure) {
    super::super::run(Case::LiveReestablish(Scenario::Ack(pressure))).await;
}

pub(super) async fn check(
    pressure: Pressure,
    handle: &node::Handle,
    mut owner: service::Running,
    client: &mut Receiver,
    binding: Binding,
    raw: &[u8],
) {
    let admission = Admission::new(2, 2);
    let router = Router::new(Default::default()).unwrap();
    let outgoing = if pressure == Pressure::Impossible {
        1
    } else {
        8 << 20
    };
    let budget = Budget::new(8 << 20, outgoing).unwrap();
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
    let peer = transport::connect(
        listener.local_addr(),
        binding,
        &admission,
        Budget::new(8 << 20, 8 << 20).unwrap(),
        Default::default(),
        deadline(),
    )
    .await
    .unwrap();
    let body = Reestablish {
        chain_hash: &binding.chain,
        channel_id: &binding.channel,
        tx: raw,
    };
    peer.sender()
        .try_send(&Message::ChannelReestablish(body.clone()), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (local, first) = listener.wait(deadline()).await.unwrap();
    let sender = local.sender();
    #[cfg(feature = "test-support")]
    let held = matches!(
        pressure,
        Pressure::Release | Pressure::Stop | Pressure::Disconnect
    )
    .then(|| budget.hold_all_but_one_outgoing_credit());
    let mut peer = Some(peer);
    if pressure == Pressure::Departed {
        peer.take().unwrap().shutdown().await;
        within(async {
            while sender.is_running() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    assert!(matches!(
        owner
            .handle
            .attach_responder(local, first, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap(),
        service::Reply::Done
    ));
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("channel_reestablished".into())
    );

    match pressure {
        Pressure::Departed => (),
        Pressure::Delivered => {
            let mut peer = peer.unwrap();
            let ack = peer.receive(deadline()).await.unwrap();
            assert_eq!(
                ack.message().unwrap(),
                Message::ChannelReestablishAck(body.clone())
            );
            drop(ack);
            peer.shutdown().await;
        }
        Pressure::Impossible => {
            let result = owner.finish(Instant::now() + Duration::from_secs(2)).await;
            assert!(
                !matches!(result, Err(service::Error::Timeout)),
                "unfulfillable ACK retried forever"
            );
            let mut paused = result.unwrap().into_handoff().unwrap();
            assert!(matches!(
                paused.reason,
                service::Reason::Operational {
                    error: update_session::Error::Capacity,
                    event: None
                }
            ));
            assert_eq!(paused.session.phase(), Phase::Reconnecting);
            history(&mut paused.session, &body, false);
            let peer = peer.unwrap();
            // Reuse the same request. The session has gone away, so its
            // logical ACK can complete and the queued disconnect follows.
            peer.shutdown().await;
            within(async {
                while sender.is_running() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            owner = handle
                .resume_channel_updates(paused, Default::default())
                .unwrap();
        }
        #[cfg(feature = "test-support")]
        _ => {
            let peer = peer.unwrap();
            // A queued semaphore waiter reserves the last byte. A busy
            // try_send loop leaves it available and can starve the ACK.
            tokio::time::timeout(Duration::from_secs(2), async {
                while budget.available().1 != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("ACK did not queue for credit");
            if pressure == Pressure::Stop {
                owner.stop();
                assert!(matches!(
                    owner.finish(deadline()).await,
                    Err(service::Error::Stopped)
                ));
                assert_eq!(
                    client.recv(deadline()).await.unwrap().message.info,
                    Payload::Died(client::ExitReason::Local("stopped".into()))
                );
                assert_eq!(budget.available().1, 1);
                drop(held);
                peer.shutdown().await;
                manager.shutdown().await;
                assert_eq!(budget.available(), (8 << 20, outgoing));
                return;
            }
            if pressure == Pressure::Release {
                drop(held);
                let mut peer = peer;
                let ack = peer.receive(deadline()).await.unwrap();
                assert_eq!(
                    ack.message().unwrap(),
                    Message::ChannelReestablishAck(body.clone())
                );
                drop(ack);
                chain_events::phase(&owner.handle, Phase::Closing).await;
                assert!(owner.handle.status().peer_connected);
                peer.shutdown().await;
            } else {
                peer.shutdown().await;
                super::super::retained::closing_disconnect(&owner.handle).await;
                assert_eq!(budget.available().1, 1);
                drop(held);
            }
        }
    }
    super::super::retained::closing_disconnect(&owner.handle).await;
    // Closing keeps the logical session even when further reads are disabled.
    assert!(
        owner.handle.status().peer_connected,
        "closing cleared the logical peer"
    );
    let mut paused = chain_events::take(owner).await;
    assert!(paused.session.peer_connected());
    assert_eq!(paused.session.phase(), Phase::Closing);
    history(&mut paused.session, &body, true);
    assert_eq!(
        paused.session.state().latest_signed().unwrap().1.encode(),
        raw
    );
    assert_eq!(
        paused
            .session
            .cache()
            .fetch(deadline())
            .await
            .unwrap()
            .state
            .latest_signed()
            .unwrap()
            .1
            .encode(),
        raw
    );
    // The receiver stays closed. Handing the owner back to the dispatcher
    // must not manufacture a second disconnect.
    let running = handle
        .resume_channel_updates(paused, Default::default())
        .unwrap();
    assert!(matches!(
        running
            .handle
            .message(
                None,
                Arc::from(payer().public_key().as_ref()),
                Arc::from([12u8]),
                deadline()
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap(),
        service::Reply::Done
    ));
    let paused = chain_events::take(running).await;
    let mut session = paused.session;
    assert!(session.peer_connected());
    let tags = session.reports().history(64, None, None);
    assert_eq!(tags[0].entry.operation, "snd");
    assert_eq!(
        tags.iter().filter(|r| r.entry.tag == "disconnect").count(),
        1
    );
    session.shutdown().await;
    manager.shutdown().await;
    within(async {
        while admission.admitted().unwrap() != 0 || budget.available() != (8 << 20, outgoing) {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

fn history(session: &mut Session, body: &Reestablish<'_>, completed: bool) {
    let rows = session.reports().history(64, None, None);
    let tags: Vec<_> = rows
        .iter()
        .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
        .collect();
    let mut expected = vec![("rpt", "info"), ("rcv", "channel_reestablish")];
    if completed {
        expected.splice(..0, [("rcv", "disconnect"), ("snd", "channel_reest_ack")]);
    }
    assert!(tags.starts_with(&expected), "{tags:?}");
    assert_eq!(
        tags.iter()
            .filter(|(_, tag)| *tag == "channel_reest_ack")
            .count(),
        usize::from(completed)
    );
    assert_eq!(
        tags.iter()
            .filter(|(_, tag)| *tag == "channel_reestablish")
            .count(),
        1
    );
    let report = rows[expected.len() - 2].entry.value.as_report().unwrap();
    assert_eq!(report.info, Payload::Info("channel_reestablished".into()));
    if completed {
        let HistoryValue::Peer(ack) = rows[1].entry.value.as_ref() else {
            panic!("ACK history")
        };
        assert_eq!(
            ack.message().unwrap(),
            Message::ChannelReestablishAck(body.clone())
        );
    }
}
