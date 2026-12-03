use super::*;
use ae_channels::codec;
use ae_node::channels::{
    funding::Event,
    funding_service::Established,
    update_service as service,
    update_session::{Phase, Session, Stop},
    updates::Block,
};
#[derive(Clone, Copy)]
pub(super) enum Case {
    Pair(bool),
    Simultaneous,
    WrongAck(bool),
    PostponeCommands,
    SoloClose,
    KeepResponder,
    Timeout,
    AfterUpdate,
}
async fn peer(s: &mut Session) -> ae_channels::noise::session::Received {
    loop {
        if let Event::Peer(frame) = s.next_event(deadline()).await.unwrap() {
            return frame;
        }
    }
}
async fn report(c: &mut Receiver, expected: &[u8], notice: bool) {
    let m = c.recv(deadline()).await.unwrap();
    assert_eq!(m.message.tag, "leave");
    assert!(matches!(&m.message.info, Payload::Signed(raw) if raw.as_ref() == expected));
    assert_eq!(
        m.message.notice.as_deref(),
        notice.then_some("keep_running")
    );
}
async fn stopped(s: &mut service::Running, round: u64) -> Hash256 {
    let service::Outcome::Stopped(state) = s.finish(deadline()).await.unwrap() else {
        panic!("normal leave")
    };
    assert_eq!(state.reason, Stop::Leave);
    assert_eq!(state.round, round.into());
    state.state_hash
}
pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    mut b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    let channel = a.funding.exchange().channel().unwrap();
    let initial = a
        .funding
        .exchange()
        .opening()
        .negotiation()
        .ledger_snapshot();
    let signed = initial.latest_signed().unwrap().1.encode();
    let from_a = a.funding.exchange().opening().sender().clone();
    let from_b = b.funding.exchange().opening().sender().clone();
    if matches!(case, Case::Pair(_) | Case::AfterUpdate) {
        let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
        let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
        let (raw, round) = if matches!(case, Case::AfterUpdate) {
            a.handle
                .update(
                    update_service::transfer(),
                    Block::Hash(Hash256::ZERO),
                    deadline(),
                )
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let r = signing(&mut ac, Tag::Update).await;
            let mut leave = a.handle.leave(deadline()).unwrap();
            assert!(matches!(
                leave.wait(Instant::now() + Duration::from_millis(10)).await,
                Err(service::CommandError::Timeout)
            ));
            a.handle
                .submit_signature(Tag::Update, sign(&r, network, false), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let r = signing(&mut bc, Tag::UpdateAck).await;
            let signed = sign(&r, network, true);
            b.handle
                .submit_signature(Tag::UpdateAck, signed.clone(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            assert_eq!(update_service::update(&mut ac, 2).await, signed.encode());
            assert_eq!(update_service::update(&mut bc, 2).await, signed.encode());
            leave.wait(deadline()).await.unwrap();
            (signed.encode(), 2)
        } else {
            let initiator = matches!(case, Case::Pair(true));
            let h = if initiator { &a.handle } else { &b.handle };
            h.leave(deadline()).unwrap().wait(deadline()).await.unwrap();
            (signed, 1)
        };
        report(&mut ac, &raw, false).await;
        report(&mut bc, &raw, matches!(case, Case::Pair(false))).await;
        assert_eq!(stopped(&mut a, round).await, stopped(&mut b, round).await);
        for client in [&mut ac, &mut bc] {
            assert_eq!(
                client.recv(deadline()).await.unwrap().message.info,
                Payload::Died(ae_node::channels::client::ExitReason::Atom("normal".into()))
            );
            assert!(matches!(
                client.recv(deadline()).await,
                Err(ae_node::channels::client::Error::Closed)
            ));
        }
        return;
    }
    if matches!(case, Case::KeepResponder) {
        // A chain notice may update this option without changing the signed ledger.
        b.reports.last_change(Some([77; 32]));
        let mut a = a.updates(handle, Default::default()).unwrap();
        let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
        from_a
            .post(
                &codec::Message::Leave {
                    channel_id: &[255; 32],
                },
                deadline(),
            )
            .unwrap();
        assert!(
            bc.recv(Instant::now() + Duration::from_millis(10))
                .await
                .is_err()
        );
        from_a
            .post(
                &codec::Message::Leave {
                    channel_id: &channel,
                },
                deadline(),
            )
            .unwrap();
        assert!(
            matches!(peer(&mut a).await.message().unwrap(), codec::Message::LeaveAck { channel_id } if channel_id == channel)
        );
        report(&mut bc, &signed, true).await;
        b.handle
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let recovered = b.finish(deadline()).await.unwrap().into_handoff().unwrap();
        assert_eq!(recovered.session.phase(), Phase::Open);
        assert_eq!(recovered.session.state().hash(), initial.hash());
        let cache = recovered.session.cache().fetch(deadline()).await.unwrap();
        assert_eq!(
            cache.options["last_channel_change"],
            [vec![1], vec![77; 32]].concat()
        );
        assert_eq!(cache.state.latest_signed().unwrap().1.encode(), signed);
        tokio::join!(a.shutdown(), recovered.session.shutdown());
        return;
    }
    let mut b = b.updates(handle, Default::default()).unwrap();
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let receipt = a.handle.leave(deadline()).unwrap();
    drop(receipt); // Dropping the result observer does not cancel the accepted command.
    assert!(
        matches!(peer(&mut b).await.message().unwrap(), codec::Message::Leave { channel_id } if channel_id == channel)
    );
    match case {
        Case::Simultaneous => {
            assert!(matches!(
                a.finish(Instant::now()).await,
                Err(service::Error::Timeout)
            ));
            from_b
                .post(
                    &codec::Message::Leave {
                        channel_id: &channel,
                    },
                    deadline(),
                )
                .unwrap();
            report(&mut ac, &signed, false).await;
            assert!(
                matches!(peer(&mut b).await.message().unwrap(), codec::Message::LeaveAck { channel_id } if channel_id == channel)
            );
            assert_eq!(stopped(&mut a, 1).await, initial.hash());
        }
        Case::WrongAck(ack) => {
            from_b
                .post(
                    &if ack {
                        codec::Message::LeaveAck {
                            channel_id: &[255; 32],
                        }
                    } else {
                        codec::Message::Leave {
                            channel_id: &[255; 32],
                        }
                    },
                    deadline(),
                )
                .unwrap();
            let m = ac.recv(deadline()).await.unwrap();
            assert_eq!(m.message.tag, "error");
            assert_eq!(m.message.info, Payload::Info("channel_id_mismatch".into()));
            assert!(
                matches!(peer(&mut b).await.message().unwrap(), codec::Message::Error(m) if m.channel_id == channel && m.data == b"channel_id_mismatch")
            );
            assert!(matches!(
                a.finish(deadline()).await,
                Err(service::Error::ProtocolError)
            ));
        }
        Case::PostponeCommands => {
            let mut mutual = a
                .handle
                .mutual_close(Default::default(), Block::Hash(Hash256::ZERO), deadline())
                .unwrap();
            // Even an invalid force-progress operation is postponed before validation.
            let mut force = a
                .handle
                .force_progress(
                    update_service::transfer()[0].clone(),
                    Default::default(),
                    Block::Hash(Hash256::ZERO),
                    deadline(),
                )
                .unwrap();
            for ticket in [&mut mutual, &mut force] {
                assert!(matches!(
                    ticket
                        .wait(Instant::now() + Duration::from_millis(10))
                        .await,
                    Err(service::CommandError::Timeout)
                ));
            }
            from_b
                .post(
                    &codec::Message::LeaveAck {
                        channel_id: &channel,
                    },
                    deadline(),
                )
                .unwrap();
            report(&mut ac, &signed, false).await;
            stopped(&mut a, 1).await;
            for ticket in [&mut mutual, &mut force] {
                assert!(matches!(
                    ticket.wait(deadline()).await,
                    Err(service::CommandError::Closed)
                ));
            }
        }
        Case::SoloClose => {
            a.handle
                .unilateral(
                    ae_channels::unilateral::Kind::CloseSolo,
                    Default::default(),
                    Block::Hash(Hash256::ZERO),
                    deadline(),
                )
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let request = signing(&mut ac, Tag::CloseSolo).await;
            let signed = sign(&request, network, false);
            let hash = signed.hash();
            a.handle
                .submit_signature(Tag::CloseSolo, signed, deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            update_service::open(&a.handle, 1).await;
            // Pool submission precedes the chain event that generates a client report.
            let pool = handle
                .pow()
                .unwrap()
                .workers()
                .unwrap()
                .bindings()
                .admission
                .current()
                .unwrap()
                .client
                .clone();
            assert!(
                pool.peek(20, None, None)
                    .unwrap()
                    .await
                    .unwrap()
                    .iter()
                    .any(|tx| tx.hash() == hash)
            );
            a.handle
                .handoff(deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let recovered = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
            assert_eq!(recovered.session.phase(), Phase::Open);
            assert_eq!(recovered.session.state().hash(), initial.hash());
            recovered.session.shutdown().await;
        }
        Case::Timeout => {
            let m = ac.recv(deadline()).await.unwrap();
            assert_eq!(m.message.info, Payload::Info("timeout".into()));
            assert!(
                matches!(a.finish(deadline()).await, Err(service::Error::EventTimeout(ref s)) if s == "awaiting_leave_ack")
            );
            assert!(b.next_event(deadline()).await.is_err());
        }
        _ => unreachable!(),
    }
    b.shutdown().await;
}
