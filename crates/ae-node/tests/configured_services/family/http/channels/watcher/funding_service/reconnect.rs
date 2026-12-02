use super::*;
use ae_channels::{
    codec,
    opening::reconnect::{Binding, Listener},
};
use ae_node::channels::{
    cache::Token,
    funding_service::Established,
    reconnect::{self as owner, Peer},
    recovery as replay,
};
#[path = "reconnect/history.rs"]
pub(super) mod history;

#[derive(Clone, Copy)]
pub(super) enum Case {
    Pair,
    Stopped,
    Gap,
    BadAck,
    Rollback,
}

pub(super) async fn recovered(
    handle: &node::Handle,
    id: ae_node::channels::cache::Id,
    token: Token,
) -> (Box<replay::Recovered>, Receiver) {
    let (restored, receiver) = handle
        .restore_channel_session(id, token, deadline())
        .await
        .unwrap();
    let mut running = handle
        .start_channel_recovery(restored, Default::default(), deadline())
        .unwrap();
    match running.finish(deadline()).await.unwrap() {
        replay::Outcome::Recovered(recovered) => (recovered, receiver),
        replay::Outcome::Interrupted { error, .. } => panic!("recovery: {error:?}"),
    }
}
pub(super) async fn connected(
    running: &mut owner::Running,
) -> Box<ae_node::channels::update_session::Session> {
    match running.finish(deadline()).await.unwrap() {
        owner::Outcome::Reconnected(session) => session,
        owner::Outcome::Interrupted { error, .. } | owner::Outcome::Failed(error) => {
            panic!("reconnect: {error:?}")
        }
    }
}
pub(super) async fn up(receiver: &mut Receiver, token: &Token) {
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::FsmUp(token.clone())
    );
}
pub(super) async fn reports(receiver: &mut Receiver, raw: &[u8]) {
    for info in ["channel_reestablished", "open"] {
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::Info(info.into())
        );
    }
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Signed(raw.into())
    );
}

pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
) {
    let binding = Binding {
        chain: *a.funding.exchange().opening().negotiation().chain_hash(),
        channel: a.funding.exchange().channel().unwrap(),
    };
    let ids = [
        a.funding.cache().unwrap().id(),
        b.funding.cache().unwrap().id(),
    ];
    let old = Token::from_bytes([31; 32]);
    for established in [&a, &b] {
        established
            .funding
            .cache()
            .unwrap()
            .change_token(old.clone(), deadline())
            .await
            .unwrap();
    }
    tokio::join!(a.shutdown(), b.shutdown());
    let (a, mut ac) = recovered(handle, ids[0], old.clone()).await;
    let (b, mut bc) = recovered(handle, ids[1], old.clone()).await;
    let raw = a.restored.state.latest_signed().unwrap().1.encode();
    let before = a.restored.state.serialize(Default::default()).unwrap();
    let mut gap = vec![];
    if matches!(case, Case::Gap) {
        for n in 2..=3 {
            let tx = chain_events::onchain(
                network,
                n,
                Operation::Deposit {
                    channel: binding.channel,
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
            gap.push(tx);
        }
    }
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
    let peer = Peer::Connect {
        address: listener.local_addr(),
        admission: admission.clone(),
        budget: budget.clone(),
        config: Default::default(),
    };
    let at = Token::from_bytes([32; 32]);
    let bt = Token::from_bytes([33; 32]);
    let config = owner::Config {
        page_blocks: 1,
        page_results: 1,
        ..Default::default()
    };
    if matches!(case, Case::Rollback) {
        let created = database
            .view()
            .unwrap()
            .location(a.restored.state.latest_signed().unwrap().1.hash())
            .unwrap()
            .unwrap();
        database
            .rollback(
                ae_chain::repository::rollback::Target::Micro(created),
                Default::default(),
            )
            .unwrap();
        let mut running = handle
            .start_channel_reconnect(a, peer, at, config, deadline())
            .unwrap();
        let owner::Outcome::Interrupted { session, error } =
            running.finish(deadline()).await.unwrap()
        else {
            panic!("invalidated recovery accepted");
        };
        assert!(matches!(error, owner::Error::Recovery(_)), "{error:?}");
        let restored = match session.into_restored(deadline()).await {
            Ok(restored) => restored,
            Err((_, error)) => panic!("restore ownership: {error:?}"),
        };
        assert!(restored.owner.authenticate(old, deadline()).await.unwrap());
        assert!(matches!(
            ac.recv(Instant::now() + Duration::from_millis(10)).await,
            Err(ae_node::channels::client::Error::Timeout)
        ));
        let mut recovery = handle
            .start_channel_recovery(restored, Default::default(), deadline())
            .unwrap();
        assert!(matches!(
            recovery.finish(deadline()).await.unwrap(),
            replay::Outcome::Recovered(_)
        ));
        drop(b);
        drop(listener);
    } else if matches!(case, Case::BadAck) {
        let mut running = handle
            .start_channel_reconnect(a, peer, at.clone(), config, deadline())
            .unwrap();
        up(&mut ac, &at).await;
        let (transport, frame) = listener.wait(deadline()).await.unwrap();
        assert!(
            matches!(frame.message().unwrap(), codec::Message::ChannelReestablish(m) if m.tx == raw)
        );
        transport
            .sender()
            .try_send(
                &codec::Message::ChannelReestablishAck(codec::Reestablish {
                    chain_hash: &[0xee; 32],
                    channel_id: &binding.channel,
                    tx: &raw,
                }),
                deadline(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        let owner::Outcome::Interrupted { session, error } =
            running.finish(deadline()).await.unwrap()
        else {
            panic!("invalid ACK accepted");
        };
        assert!(matches!(error, owner::Error::Validation(_)), "{error:?}");
        let mut failed = session.resume(deadline());
        let owner::Outcome::Interrupted { session, error } =
            failed.finish(deadline()).await.unwrap()
        else {
            panic!("terminal attempt");
        };
        assert!(matches!(error, owner::Error::Terminal));
        let restored = match session.into_restored(deadline()).await {
            Ok(restored) => restored,
            Err((_, error)) => panic!("restore ownership: {error:?}"),
        };
        assert_eq!(
            restored.state.serialize(Default::default()).unwrap(),
            before
        );
        assert!(restored.owner.authenticate(at, deadline()).await.unwrap());
        assert!(!restored.owner.authenticate(old, deadline()).await.unwrap());
        assert!(matches!(
            ac.recv(Instant::now() + Duration::from_millis(10)).await,
            Err(ae_node::channels::client::Error::Timeout)
        ));
        // A new recovery uses the same owner and receiver after the failed peer.
        let mut recovery = handle
            .start_channel_recovery(restored, Default::default(), deadline())
            .unwrap();
        assert!(matches!(
            recovery.finish(deadline()).await.unwrap(),
            replay::Outcome::Recovered(_)
        ));
        drop(b);
        transport.shutdown().await;
    } else {
        let mut br = handle
            .start_channel_reconnect(
                b,
                Peer::Accept(listener),
                bt.clone(),
                config.clone(),
                deadline(),
            )
            .unwrap();
        up(&mut bc, &bt).await;
        if matches!(case, Case::Stopped) {
            assert!(matches!(
                br.finish(Instant::now() + Duration::from_millis(10)).await,
                Err(owner::Error::Timeout)
            ));
            br.stop();
            let owner::Outcome::Interrupted { session, error } =
                br.finish(deadline()).await.unwrap()
            else {
                panic!("retained listener");
            };
            assert!(matches!(error, owner::Error::Stopped));
            br = session.resume(deadline());
        }
        let mut ar = handle
            .start_channel_reconnect(a, peer, at.clone(), config, deadline())
            .unwrap();
        up(&mut ac, &at).await;
        reports(&mut ac, &raw).await;
        reports(&mut bc, &raw).await;
        for receiver in [&mut ac, &mut bc] {
            for tx in &gap {
                let message = receiver.recv(deadline()).await.unwrap();
                assert_eq!(
                    message.message.info,
                    Payload::OnChain {
                        transaction: tx.encode().into(),
                        transaction_type: "channel_deposit_tx".into(),
                        info: "channel_changed".into()
                    }
                );
            }
        }
        let (mut a, mut b) = tokio::join!(connected(&mut ar), connected(&mut br));
        if !matches!(case, Case::Gap) {
            history::check(&mut a, "restart_initiator", binding, &raw);
            history::check(&mut b, "restart_responder", binding, &raw);
        }
        for (session, token) in [(&a, at), (&b, bt)] {
            assert_eq!(
                session.phase(),
                ae_node::channels::update_session::Phase::Open
            );
            assert!(
                session
                    .cache()
                    .authenticate(token, deadline())
                    .await
                    .unwrap()
            );
            assert!(
                !session
                    .cache()
                    .authenticate(old.clone(), deadline())
                    .await
                    .unwrap()
            );
            assert_eq!(
                session
                    .cache()
                    .fetch(deadline())
                    .await
                    .unwrap()
                    .state
                    .serialize(Default::default())
                    .unwrap(),
                before
            );
        }
        if matches!(case, Case::Gap) {
            tokio::join!(a.shutdown(), b.shutdown());
        } else {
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
        }
    }
    manager.shutdown().await;
    within(async {
        while admission.admitted().unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
