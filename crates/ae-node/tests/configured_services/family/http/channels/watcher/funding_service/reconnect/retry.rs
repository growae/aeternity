use super::*;

#[tokio::test]
async fn restored_channel_retries_late_peer_then_preserves_history_cache_and_signed_updates() {
    super::super::run(super::super::Case::Reconnect(Case::DelayedPeer)).await;
}
pub(super) async fn run(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    binding: Binding,
    (a, b, mut ac, mut bc): (
        Box<replay::Recovered>,
        Box<replay::Recovered>,
        Receiver,
        Receiver,
    ),
    old: Token,
) {
    let raw = a.restored.state.latest_signed().unwrap().1.encode();
    let before = a.restored.state.serialize(Default::default()).unwrap();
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
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reserved.local_addr().unwrap();
    drop(reserved);
    let at = Token::from_bytes([32; 32]);
    let bt = Token::from_bytes([33; 32]);
    let mut ar = handle
        .start_channel_reconnect(
            a,
            Peer::Connect {
                address,
                admission: admission.clone(),
                budget: budget.clone(),
                config: opening::Config {
                    connect_retry: opening::ConnectRetry {
                        attempts: 20,
                        tcp_timeout: Duration::from_millis(50),
                        delay: Duration::from_millis(50),
                    },
                    ..Default::default()
                },
            },
            at.clone(),
            Default::default(),
            deadline(),
        )
        .unwrap();
    up(&mut ac, &at).await;
    assert!(matches!(
        ar.finish(Instant::now() + Duration::from_millis(20)).await,
        Err(owner::Error::Timeout)
    ));
    assert_eq!(admission.admitted().unwrap(), 1);
    let listener =
        Listener::listen(address, binding, &admission, &manager.handle(), &router).unwrap();
    let mut br = handle
        .start_channel_reconnect(
            b,
            Peer::Accept(listener),
            bt.clone(),
            Default::default(),
            deadline(),
        )
        .unwrap();
    up(&mut bc, &bt).await;
    reports(&mut ac, &raw).await;
    reports(&mut bc, &raw).await;
    let (mut a, mut b) = tokio::join!(connected(&mut ar), connected(&mut br));
    history::check(&mut a, "restart_initiator", binding, &raw);
    history::check(&mut b, "restart_responder", binding, &raw);
    for (session, token) in [(&a, at), (&b, bt)] {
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
    manager.shutdown().await;
    within(async {
        while admission.admitted().unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(budget.available(), (8 << 20, 8 << 20));
}
