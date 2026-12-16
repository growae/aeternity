use super::*;
use ae_channels::{
    codec,
    noise::session,
    opening::reconnect::{self as transport, Binding, Listener},
};
use ae_node::channels::{
    funding::Event,
    funding_service::Established,
    unilateral::{Input, Kind as Unilateral, Options},
    update_session::{Error as UpdateError, Phase},
    updates::Block,
};

#[tokio::test]
async fn signed_closing_reconnect_completes_before_old_output_finishes() {
    super::run(Case::RetirementOverlap(true)).await;
}

#[tokio::test]
async fn signed_open_reconnect_and_next_update_complete_before_old_output_finishes() {
    super::run(Case::RetirementOverlap(false)).await;
}

pub(super) async fn close_responder(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    binding: Binding,
    initial: Arc<ae_execution::channels::state::State>,
    responder_handle: &ae_node::channels::update_service::Handle,
    client: &mut Receiver,
) {
    let request = handle
        .prepare_channel_unilateral(
            binding.chain,
            Input {
                kind: Unilateral::CloseSolo,
                channel: binding.channel,
                account: payer().public_key(),
                participants: [payer().public_key(), responder().public_key()],
                state: initial,
                options: Options {
                    pricing: ae_channels::funding::Options {
                        fee: Some(100_000_000_000_000u64.into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                block: Block::Hash(Hash256::ZERO),
            },
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    let close = Arc::new(sign(&request, network, false));
    admit(handle, close.clone()).await;
    mine(handle, Kind::Micro).await;
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::OnChain {
            transaction: close.encode().into(),
            transaction_type: "channel_close_solo_tx".into(),
            info: "solo_closing".into(),
        }
    );
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("closing".into())
    );
    within(async {
        while responder_handle.status().phase != Phase::Closing {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

pub(super) async fn run(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut client: Receiver,
    old_budget: Budget,
    closing: bool,
) {
    let binding = Binding {
        chain: *b.channel.negotiation().chain_hash(),
        channel: b.channel.id(),
    };
    let old = b.channel.sender().unwrap();
    let initial = b.channel.cache().fetch(deadline()).await.unwrap().state;
    let raw = initial.latest_signed().unwrap().1.encode();
    // Holding the real peer session pauses its application intake. Its bounded
    // one-message receive queue eventually stops TCP reads without closing it.
    let mut a = a.updates(handle, Default::default()).unwrap();
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    if closing {
        close_responder(handle, network, binding, initial, &b.handle, &mut client).await;
    }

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
        budget.clone(),
        Default::default(),
        deadline(),
    )
    .await
    .unwrap();
    peer.sender()
        .try_send(
            &codec::Message::ChannelReestablish(codec::Reestablish {
                chain_hash: &binding.chain,
                channel_id: &binding.channel,
                tx: &raw,
            }),
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (transport, first) = listener.wait(deadline()).await.unwrap();
    let mut tickets = Vec::new();
    for index in 0..64 {
        let mut info = vec![42; codec::MAX_INBAND_MESSAGE];
        info[0] = index;
        tickets.push(
            old.try_send(
                &codec::Message::Inband {
                    channel_id: &binding.channel,
                    from: responder().public_key().as_ref(),
                    to: payer().public_key().as_ref(),
                    info: &info,
                },
                deadline(),
            )
            .unwrap(),
        );
    }
    if !closing {
        // The busy-send and terminate windows close the old logical session.
        // The real keep_running responder reports its disconnect and installs
        // its listener while the node retains that generation's final output.
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("peer_disconnected".into())
        );
        within(async {
            while b.handle.status().peer_connected {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(handle.channels().unwrap().retiring, 1);
        assert!(old_budget.available().1 < 8 << 20);
    }
    b.handle
        .attach_responder(transport, first, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("channel_reestablished".into())
    );
    let ack = peer.receive(deadline()).await.unwrap();
    assert!(
        matches!(ack.message().unwrap(), codec::Message::ChannelReestablishAck(m)
        if m.chain_hash == binding.chain && m.channel_id == binding.channel && m.tx == raw)
    );
    drop(ack);
    let phase = if closing { Phase::Closing } else { Phase::Open };
    if !closing {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("open".into())
        );
        assert_eq!(update_service::update(&mut client, 1).await, raw);
    }
    within(async {
        loop {
            let status = b.handle.status();
            // Reconnect reports precede its final cache work and the actor's
            // next status publication. Open is also the disconnected phase,
            // so phase alone can still describe the previous generation.
            if status.phase == phase
                && status.peer_connected
                && status.connected
                && status.round == 1u64.into()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let status = b.handle.status();
    assert!(status.peer_connected && status.connected);
    assert_eq!(status.round, 1u64.into());
    assert!(!old.is_running());
    // These are observations of the actual owner and retained bytes after the
    // signed acknowledgement, not an assumption about TCP buffer sizes.
    assert_eq!(handle.channels().unwrap().retiring, 1);
    assert!(old_budget.available().1 < 8 << 20);
    if !closing {
        let changes = update_service::transfer();
        let prepared = a
            .prepare(changes.clone(), Block::Hash(Hash256::ZERO), deadline())
            .await
            .unwrap();
        let half = sign(&prepared.request, network, false).encode();
        let encoded: Vec<_> = changes
            .iter()
            .map(ae_tx::channels::Update::encode)
            .collect();
        peer.sender()
            .try_send(
                &codec::Message::Update(codec::Created {
                    channel_id: &binding.channel,
                    block_hash: prepared.request.block_hash(),
                    tx: &half,
                    updates: encoded.iter().map(Vec::as_slice).collect(),
                }),
                deadline(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        let request = signing(&mut client, Tag::UpdateAck).await;
        let signed = sign(&request, network, true);
        b.handle
            .submit_signature(Tag::UpdateAck, signed.clone(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let frame = peer.receive(deadline()).await.unwrap();
        assert!(
            matches!(frame.message().unwrap(), codec::Message::UpdateAck(m)
            if m.channel_id == binding.channel && m.data == signed.encode())
        );
        drop(frame);
        assert_eq!(
            update_service::update(&mut client, 2).await,
            signed.encode()
        );
        update_service::open(&b.handle, 2).await;
        assert_eq!(handle.channels().unwrap().retiring, 1);
        assert!(old_budget.available().1 < 8 << 20);
    }
    let mut received = 0;
    loop {
        match a.next_event(deadline()).await {
            Ok(Event::Peer(frame)) => {
                let codec::Message::Inband {
                    channel_id,
                    from,
                    to,
                    info,
                } = frame.message().unwrap()
                else {
                    panic!("expected old-generation inband output")
                };
                assert_eq!(channel_id, binding.channel);
                assert_eq!(from, responder().public_key().as_ref());
                assert_eq!(to, payer().public_key().as_ref());
                assert_eq!(info.len(), codec::MAX_INBAND_MESSAGE);
                assert_eq!(info[0], received);
                assert!(info[1..].iter().all(|byte| *byte == 42));
                received += 1;
            }
            Ok(Event::Chain(_)) => (),
            Err(UpdateError::Funding(error))
                if matches!(*error, ae_node::channels::funding::Error::Closed) =>
            {
                break;
            }
            Ok(_) => panic!("unexpected old peer event"),
            Err(error) => panic!("unexpected old peer failure: {error:?}"),
        }
    }
    assert!(received > 0);
    for (index, ticket) in tickets.into_iter().enumerate() {
        match tokio::time::timeout_at(deadline(), ticket.wait())
            .await
            .unwrap()
        {
            Ok(()) => assert!(index < usize::from(received)),
            Err(session::Error::Closed | session::Error::CallTimeout) => (),
            other => panic!("unexpected output receipt: {other:?}"),
        }
    }
    within(async {
        while handle.channels().unwrap().retiring != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(old_budget.available(), (8 << 20, 8 << 20));
    a.shutdown().await;
    b.stop();
    assert!(matches!(
        b.finish(deadline()).await,
        Err(ae_node::channels::update_service::Error::Stopped)
    ));
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Died(ae_node::channels::client::ExitReason::Local(
            "stopped".into()
        ))
    );
    assert!(matches!(
        client.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
    peer.shutdown().await;
    manager.shutdown().await;
    within(async {
        while admission.admitted().unwrap() != 0 || handle.channels().unwrap().retiring != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(budget.available(), (8 << 20, 8 << 20));
}
