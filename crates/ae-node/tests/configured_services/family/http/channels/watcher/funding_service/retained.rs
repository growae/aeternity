use super::*;
use ae_channels::{
    codec,
    opening::reconnect::{self as transport, Binding, Listener},
};
use ae_node::channels::{
    cache::Token, funding_service::Established, reconnect as restart, update_service as service,
    update_session::Phase, updates::Block,
};

#[derive(Clone, Copy)]
pub(super) enum Case {
    Pair,
    History,
    TerminalHistory,
    Slow,
    LostBeforeAck,
    Closing,
    Watch,
    Invalid,
    InvalidSlow,
}
async fn disconnected(handle: &service::Handle) {
    within(async {
        while handle.status().peer_connected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
// Closing keeps the logical peer flag. Synchronize on the recorded
// disconnect before checking casts or attaching a replacement.
pub(super) async fn closing_disconnect(handle: &service::Handle) {
    use ae_node::channels::client::HistoryQuery;
    within(async {
        loop {
            let query = HistoryQuery::new(64, None, Some(vec!["disconnect".into()])).unwrap();
            let service::Reply::History(history) = handle
                .history(query, deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap()
            else {
                panic!("disconnect history")
            };
            if !history.entries().is_empty() {
                assert_eq!(history.entries().len(), 1);
                assert_eq!(handle.status().phase, Phase::Closing);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn info(client: &mut Receiver, name: &str) {
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info(name.into())
    );
}
async fn take(mut running: service::Running) -> ae_node::channels::update_session::Session {
    running
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    running
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap()
        .session
}
async fn deposit(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    n: u64,
    client: &mut Receiver,
) -> ae_types::Hash256 {
    let tx = chain_events::onchain(
        network,
        n,
        Operation::Deposit {
            channel,
            from: payer().public_key(),
            amount: 1.into(),
            state_hash: [n as u8; 32],
            round: n.into(),
        },
        true,
    );
    mine(handle, Kind::Key).await;
    admit(handle, tx.clone()).await;
    mine(handle, Kind::Micro).await;
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::OnChain {
            transaction: tx.encode().into(),
            transaction_type: "channel_deposit_tx".into(),
            info: "channel_changed".into()
        }
    );
    tx.hash()
}
pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    mut b: Established,
    mut bc: Receiver,
) {
    let binding = Binding {
        chain: *a.channel.negotiation().chain_hash(),
        channel: a.channel.id(),
    };
    let aid = a.channel.cache().id();
    let bid = b.channel.cache().id();
    let initial = b.channel.cache().fetch(deadline()).await.unwrap().state;
    let raw = initial.latest_signed().unwrap().1.encode();
    let at = Token::from_bytes([44; 32]);
    let bt = Token::from_bytes([43; 32]);
    a.channel
        .cache()
        .change_token(at.clone(), deadline())
        .await
        .unwrap();
    b.channel
        .cache()
        .change_token(bt.clone(), deadline())
        .await
        .unwrap();
    if matches!(case, Case::LostBeforeAck) {
        b.reports.change_log_keep(64).unwrap();
    }
    if matches!(case, Case::Slow | Case::InvalidSlow) {
        for _ in 0..31 {
            b.reports
                .report("info", Payload::Info("hold".into()), None, deadline())
                .await
                .unwrap();
        }
    }
    let prior = if matches!(case, Case::History | Case::TerminalHistory) {
        leave::fill_history(&mut b.reports, &mut bc).await;
        b.reports.change_log_keep(64).unwrap();
        b.reports
            .history(64, None, None)
            .into_iter()
            .cloned()
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    if matches!(case, Case::Closing) {
        use ae_node::channels::unilateral::{Input, Kind, Options};
        let request = handle
            .prepare_channel_unilateral(
                binding.chain,
                Input {
                    kind: Kind::CloseSolo,
                    channel: binding.channel,
                    account: payer().public_key(),
                    participants: [payer().public_key(), responder().public_key()],
                    state: initial.clone(),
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
        mine(handle, super::Kind::Micro).await;
        assert_eq!(
            bc.recv(deadline()).await.unwrap().message.info,
            Payload::OnChain {
                transaction: close.encode().into(),
                transaction_type: "channel_close_solo_tx".into(),
                info: "solo_closing".into()
            }
        );
        info(&mut bc, "closing").await;
        within(async {
            while b.handle.status().phase != Phase::Closing {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    a.shutdown().await;
    if matches!(case, Case::TerminalHistory) {
        use ae_node::channels::client::{Error, Event, ExitReason, HistoryValue};
        assert!(matches!(
            b.finish(deadline()).await,
            Err(service::Error::PeerClosed)
        ));
        let died = bc.recv(deadline()).await.unwrap().message;
        assert_eq!(died.tag, "info");
        assert_eq!(
            died.info,
            Payload::Died(ExitReason::Atom("disconnect".into()))
        );
        let debug = bc.recv(deadline()).await.unwrap().message;
        assert_eq!(debug.tag, "debug");
        let Payload::Log(log) = &debug.info else {
            panic!("missing terminal disconnect history")
        };
        assert_eq!(
            *log[0].entry.value,
            HistoryValue::Event(Event::CloseAtom("disconnect".into()))
        );
        assert_eq!(
            *log[1].entry.value,
            HistoryValue::Event(Event::PeerDisconnected)
        );
        // The short marker and oldest large report leave the window.
        // Every other row survives unchanged, with no died entry.
        assert_eq!(&log[2..], &prior[..prior.len() - 2]);
        assert!(matches!(bc.recv(deadline()).await, Err(Error::Closed)));
        return;
    }
    if matches!(case, Case::History) {
        info(&mut bc, "peer_disconnected").await;
    }
    if matches!(case, Case::Closing) {
        closing_disconnect(&b.handle).await;
        assert!(b.handle.status().peer_connected);
    } else {
        disconnected(&b.handle).await;
    }
    {
        use ae_node::channels::client::{Event, HistoryFormatError, HistoryQuery, HistoryValue};
        let query = HistoryQuery::new(2, None, None).unwrap();
        let service::Reply::History(recent) = b
            .handle
            .history(query, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("retained responder history")
        };
        let index = usize::from(!matches!(case, Case::Closing));
        if index == 1 {
            let report = &recent.entries()[0].entry;
            assert_eq!(
                (report.operation.as_str(), report.tag.as_str()),
                ("rpt", "info")
            );
            let HistoryValue::Report(message) = report.value.as_ref() else {
                panic!("missing peer report")
            };
            assert_eq!(message.info, Payload::Info("peer_disconnected".into()));
        }
        let loss = &recent.entries()[index].entry;
        assert_eq!(
            (loss.operation.as_str(), loss.tag.as_str()),
            ("rcv", "disconnect")
        );
        assert_eq!(
            loss.value.as_ref(),
            &HistoryValue::Event(Event::PeerDisconnected)
        );
        assert!(matches!(
            recent.json(4096),
            Err(HistoryFormatError::NativeCase)
        ));
    }
    if !matches!(
        case,
        Case::Closing | Case::Slow | Case::InvalidSlow | Case::History
    ) {
        info(&mut bc, "peer_disconnected").await;
    }
    let marker = if matches!(case, Case::Watch) {
        Some(deposit(handle, network, binding.channel, 2, &mut bc).await)
    } else {
        None
    };
    let admission = Admission::new(8, 8);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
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
    if matches!(case, Case::Pair | Case::Slow | Case::History) {
        let (recovered, mut ac) = reconnect::recovered(handle, aid, at).await;
        let new = Token::from_bytes([45; 32]);
        let mut ar = handle
            .start_channel_reconnect(
                recovered,
                restart::Peer::Connect {
                    address: listener.local_addr(),
                    admission: admission.clone(),
                    budget: budget.clone(),
                    config: Default::default(),
                },
                new.clone(),
                Default::default(),
                deadline(),
            )
            .unwrap();
        reconnect::up(&mut ac, &new).await;
        let (transport, first) = listener.wait(deadline()).await.unwrap();
        let mut receipt = b
            .handle
            .attach_responder(transport, first, deadline())
            .unwrap();
        receipt.wait(deadline()).await.unwrap();
        if matches!(case, Case::Slow) {
            assert!(matches!(
                ac.recv(Instant::now() + Duration::from_millis(10)).await,
                Err(ae_node::channels::client::Error::Timeout)
            ));
            assert!(matches!(
                ar.finish(Instant::now() + Duration::from_millis(10)).await,
                Err(restart::Error::Timeout)
            ));
            for _ in 0..31 {
                info(&mut bc, "hold").await;
            }
            info(&mut bc, "peer_disconnected").await;
        }
        reconnect::reports(&mut ac, &raw).await;
        reconnect::reports(&mut bc, &raw).await;
        let mut a = reconnect::connected(&mut ar).await;
        update_service::open(&b.handle, 1).await;
        assert!(b.handle.status().peer_connected && b.handle.status().connected);
        let mut b = take(b).await;
        reconnect::history::check(&mut a, "restart_initiator", binding, &raw);
        reconnect::history::check(&mut b, "retained_open", binding, &raw);
        assert!(b.cache().authenticate(bt, deadline()).await.unwrap());
        assert!(Arc::ptr_eq(&b.state(), &initial));
        let (a, b) = updates::run(
            handle,
            network,
            a.into_established().ok().unwrap(),
            b.into_established().ok().unwrap(),
            &mut ac,
            &mut bc,
        )
        .await;
        tokio::join!(a.shutdown(), b.shutdown());
    } else {
        let address = listener.local_addr();
        let mut peer = transport::connect(
            address,
            binding,
            &admission,
            budget.clone(),
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
        let request = if matches!(case, Case::Invalid | Case::InvalidSlow) {
            b"not a transaction".as_slice()
        } else {
            raw.as_slice()
        };
        let message = codec::Message::ChannelReestablish(codec::Reestablish {
            chain_hash: &binding.chain,
            channel_id: &binding.channel,
            tx: request,
        });
        peer.sender()
            .try_send(&message, deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();
        let (transport, first) = listener.wait(deadline()).await.unwrap();
        // Retiring the initiator starts an independent asynchronous cache close
        // watch. Fence that registration before measuring the retained watch.
        within(async {
            loop {
                let status = handle
                    .channel_cache_status(binding.channel, deadline())
                    .await
                    .unwrap();
                assert!(status.close_watch_pending);
                if status.close_watch_registered {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        let watched = handle.channel_watch_count();
        if matches!(case, Case::LostBeforeAck) {
            // Deliver the accepted request after its sender has gone away.
            peer.shutdown().await;
            within(async {
                while transport.sender().is_running() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert!(matches!(
                b.handle
                    .attach_responder(transport, first, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap(),
                service::Reply::Done
            ));
            reconnect::reports(&mut bc, &raw).await;
            info(&mut bc, "peer_disconnected").await;
            disconnected(&b.handle).await;
            // The retained owner must listen again on the same address and
            // handle a subsequent request without another direct attachment.
            peer = transport::connect(
                address,
                binding,
                &admission,
                budget.clone(),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
            peer.sender()
                .try_send(&message, deadline())
                .unwrap()
                .wait()
                .await
                .unwrap();
        } else {
            drop(
                b.handle
                    .attach_responder(transport, first, deadline())
                    .unwrap(),
            );
        }
        if matches!(case, Case::InvalidSlow) {
            assert!(matches!(
                peer.receive(Instant::now() + Duration::from_millis(10))
                    .await,
                Err(opening::Error::Timeout)
            ));
            assert!(matches!(
                b.finish(Instant::now() + Duration::from_millis(10)).await,
                Err(service::Error::Timeout)
            ));
            for _ in 0..31 {
                info(&mut bc, "hold").await;
            }
            info(&mut bc, "peer_disconnected").await;
        }
        if matches!(case, Case::Invalid | Case::InvalidSlow) {
            let msg = bc.recv(deadline()).await.unwrap();
            assert_eq!(msg.message.tag, "error");
            assert_eq!(
                msg.message.info,
                Payload::Info("invalid_reestablish".into())
            );
            let frame = peer.receive(deadline()).await.unwrap();
            assert!(
                matches!(frame.message().unwrap(),codec::Message::Error(m) if m.channel_id==binding.channel && m.data==b"invalid_reestablish")
            );
            assert!(matches!(
                b.finish(deadline()).await,
                Err(service::Error::ProtocolError)
            ));
            assert!(matches!(
                peer.receive(deadline()).await,
                Err(opening::Error::Closed)
            ));
            assert_eq!(
                bc.recv(deadline()).await.unwrap().message.info,
                Payload::Died(ae_node::channels::client::ExitReason::Error(
                    "invalid_reestablish".into()
                ))
            );
            assert!(matches!(
                bc.recv(deadline()).await,
                Err(ae_node::channels::client::Error::Closed)
            ));
            let (restored, _) = handle
                .restore_channel_session(bid, bt, deadline())
                .await
                .unwrap();
            assert_eq!(restored.state.latest_signed().unwrap().1.encode(), raw);
        } else {
            info(&mut bc, "channel_reestablished").await;
            let frame = peer.receive(deadline()).await.unwrap();
            assert!(
                matches!(frame.message().unwrap(),codec::Message::ChannelReestablishAck(m) if m.tx==raw)
            );
            if matches!(case, Case::Watch | Case::LostBeforeAck) {
                info(&mut bc, "open").await;
                assert_eq!(update_service::update(&mut bc, 1).await, raw);
            }
            if matches!(case, Case::Watch) {
                deposit(handle, network, binding.channel, 3, &mut bc).await;
            }
            assert_eq!(handle.channel_watch_count(), watched);
            assert!(matches!(
                bc.recv(Instant::now() + Duration::from_millis(10)).await,
                Err(ae_node::channels::client::Error::Timeout)
            ));
            let mut b = take(b).await;
            if matches!(case, Case::LostBeforeAck) {
                assert!(b.peer_connected());
                let acknowledgments = b.reports().history(
                    64,
                    Some(&["snd".into()]),
                    Some(&["channel_reest_ack".into()]),
                );
                assert_eq!(acknowledgments.len(), 2);
            }
            if matches!(case, Case::Closing) {
                reconnect::history::check(&mut b, "retained_closing", binding, &raw);
            }
            assert_eq!(
                b.phase(),
                if matches!(case, Case::Closing) {
                    Phase::Closing
                } else {
                    Phase::Open
                }
            );
            assert!(b.cache().authenticate(bt, deadline()).await.unwrap());
            assert!(Arc::ptr_eq(&b.state(), &initial));
            if let Some(marker) = marker {
                assert_eq!(
                    b.cache().fetch(deadline()).await.unwrap().options["last_channel_change"],
                    [vec![1], marker.0.to_vec()].concat()
                );
            }
            b.shutdown().await;
        }
        peer.shutdown().await;
    }
    manager.shutdown().await;
    within(async {
        while admission.admitted().unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
