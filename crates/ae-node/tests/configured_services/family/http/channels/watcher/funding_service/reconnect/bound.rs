use super::*;

#[tokio::test]
async fn restored_channel_waits_for_cached_source_port_then_reconnects_and_updates() {
    super::super::run(super::super::Case::Reconnect(Case::CachedBinding)).await;
}

#[tokio::test]
async fn restored_channel_consumes_cached_undefined_address_then_reconnects_and_updates() {
    super::super::run(super::super::Case::Reconnect(Case::CachedDefaultBinding)).await;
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
    blocker: tokio::net::TcpListener,
    default_address: bool,
) {
    use ae_channels::options::Value;
    let raw = a.restored.state.latest_signed().unwrap().1.encode();
    let before = a.restored.state.serialize(Default::default()).unwrap();
    let saved = a.restored.options.connection.clone();
    let Some(Value::List(properties)) = &saved.noise else {
        panic!()
    };
    let mut expected = vec![
        Value::atom("inet"),
        Value::atom("inet6"),
        Value::atom("local"),
        Value::Tuple(vec![Value::atom("tcp_module"), Value::atom("undefined")]),
        Value::Tuple(vec![Value::atom("ifaddr"), Value::atom("undefined")]),
        Value::Tuple(vec![Value::atom("ip"), Value::atom("loopback")]),
        Value::Tuple(vec![Value::atom("port"), Value::integer(-1)]),
        Value::Tuple(vec![
            Value::atom("port"),
            Value::integer(blocker.local_addr().unwrap().port()),
        ]),
        Value::Tuple(vec![
            Value::atom("ifaddr"),
            Value::Map(std::collections::BTreeMap::from([
                (Value::atom("family"), Value::atom("inet6")),
                (Value::atom("port"), Value::integer(0)),
                (Value::atom("scope_id"), Value::atom("unused")),
            ])),
        ]),
        Value::Tuple(vec![Value::atom("port"), Value::integer(-1)]),
        Value::Tuple(vec![Value::atom("ip"), Value::atom("loopback")]),
        Value::Tuple(vec![Value::atom("ifaddr"), Value::atom("loopback")]),
    ];
    if default_address {
        expected.push(Value::Tuple(vec![
            Value::atom("ip"),
            Value::atom("undefined"),
        ]));
    }
    assert!(properties.contains(&Value::Tuple(vec![
        Value::atom("tcp"),
        Value::List(expected)
    ])));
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
    let address = listener.local_addr();
    let at = Token::from_bytes([32; 32]);
    let bt = Token::from_bytes([33; 32]);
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
    // A wildcard source bind can coexist with a specific loopback listener
    // on this host. Test default-address restoration after releasing the
    // reservation; the explicit loopback case retains its busy-port check.
    let blocker = if default_address {
        drop(blocker);
        None
    } else {
        Some(blocker)
    };
    let config = opening::Config {
        connect_retry: opening::ConnectRetry {
            attempts: 20,
            tcp_timeout: Duration::from_millis(50),
            delay: Duration::from_millis(50),
        },
        ..Default::default()
    };
    let peer = Peer::ConnectConfigured(Box::new(owner::Connect {
        transport: opening::reconnect::Connecting::new(binding, &admission, config).unwrap(),
        host: "127.0.0.1".into(),
        port: address.port().into(),
        options: saved.clone(),
        budget: budget.clone(),
    }));
    let mut ar = handle
        .start_channel_reconnect(a, peer, at.clone(), Default::default(), deadline())
        .unwrap();
    up(&mut ac, &at).await;
    if let Some(blocker) = blocker {
        // The explicit loopback source port prevents both operations from
        // completing even though the real responder is ready.
        for running in [&mut ar, &mut br] {
            assert!(matches!(
                running
                    .finish(Instant::now() + Duration::from_millis(100))
                    .await,
                Err(owner::Error::Timeout)
            ));
        }
        assert_eq!(admission.admitted().unwrap(), 2);
        drop(blocker);
    }
    reports(&mut ac, &raw).await;
    reports(&mut bc, &raw).await;
    let (mut a, mut b) = tokio::join!(connected(&mut ar), connected(&mut br));
    history::check(&mut a, "restart_initiator", binding, &raw);
    history::check(&mut b, "restart_responder", binding, &raw);
    {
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
