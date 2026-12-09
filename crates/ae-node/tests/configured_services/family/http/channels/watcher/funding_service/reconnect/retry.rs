use super::*;

#[tokio::test]
async fn restored_channel_retries_late_peer_then_preserves_history_cache_and_signed_updates() {
    super::super::run(super::super::Case::Reconnect(Case::DelayedPeer)).await;
}
#[tokio::test]
async fn restored_channel_consumes_saved_prologue_and_keeps_cache_history_and_signed_updates() {
    super::super::run(super::super::Case::Reconnect(Case::CachedPrologue)).await;
}
#[tokio::test]
async fn restored_channel_consumes_cached_receive_timeout_before_retrying_a_ready_peer() {
    super::super::run(super::super::Case::Reconnect(Case::CachedTimeout)).await;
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
    case: Case,
) {
    let prologue = matches!(case, Case::CachedPrologue);
    let receive_timeout = matches!(case, Case::CachedTimeout);
    let configured = prologue || receive_timeout;
    let raw = a.restored.state.latest_signed().unwrap().1.encode();
    let before = a.restored.state.serialize(Default::default()).unwrap();
    let admission = Admission::new(8, 8);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let saved = a.restored.options.connection.clone();
    if prologue {
        use ae_channels::options::Value;
        assert!(
            matches!(&saved.noise, Some(Value::List(properties)) if properties.contains(&Value::Tuple(vec![Value::atom("prologue"), Value::Binary(SAVED_PROLOGUE.to_vec())])))
        );
    }
    if receive_timeout {
        use ae_channels::options::Value;
        let Some(Value::List(properties)) = &saved.noise else {
            panic!()
        };
        assert!(properties.contains(&Value::Tuple(vec![
            Value::atom("timeout"),
            Value::integer(40)
        ])));
    }
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        ae_channels::listener::Config {
            prologue: if prologue {
                SAVED_PROLOGUE.to_vec()
            } else {
                Vec::new()
            },
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reserved.local_addr().unwrap();
    let mut reserved = Some(reserved);
    if !receive_timeout {
        drop(reserved.take());
    }
    let at = Token::from_bytes([32; 32]);
    let bt = Token::from_bytes([33; 32]);
    let config = opening::Config {
        prologue: if prologue {
            b"different local default".to_vec()
        } else {
            Vec::new()
        },
        connect_retry: opening::ConnectRetry {
            attempts: 20,
            tcp_timeout: Duration::from_millis(50),
            delay: Duration::from_millis(50),
        },
        ..Default::default()
    };
    let peer = if configured {
        Peer::ConnectConfigured(Box::new(owner::Connect {
            transport: opening::reconnect::Connecting::new(binding, &admission, config).unwrap(),
            host: "127.0.0.1".into(),
            port: address.port().into(),
            options: saved.clone(),
            budget: budget.clone(),
        }))
    } else {
        Peer::Connect {
            address,
            admission: admission.clone(),
            budget: budget.clone(),
            config,
        }
    };
    let mut ar = handle
        .start_channel_reconnect(a, peer, at.clone(), Default::default(), deadline())
        .unwrap();
    up(&mut ac, &at).await;
    if receive_timeout {
        use tokio::io::AsyncReadExt;
        let (mut stalled, _) =
            tokio::time::timeout_at(deadline(), reserved.as_ref().unwrap().accept())
                .await
                .unwrap()
                .unwrap();
        let mut initial = [0; 34];
        tokio::time::timeout_at(deadline(), stalled.read_exact(&mut initial))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&initial[..2], &[0, 32]);
        // The peer stays open. The saved 40ms receive timeout, rather than EOF
        // or the owner's outer deadline, must close this first attempt.
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(300), stalled.read(&mut [0; 1]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        drop(reserved.take());
    }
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
    if configured {
        let fetched = a.cache().fetch(deadline()).await.unwrap();
        assert_eq!(
            ae_channels::options::Cached::from_cache(&fetched.options)
                .unwrap()
                .connection,
            saved
        );
    }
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
