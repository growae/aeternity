use super::*;
use std::cell::Cell;

fn policy() -> ConnectRetry {
    ConnectRetry {
        attempts: 20,
        tcp_timeout: Duration::from_millis(50),
        delay: Duration::from_millis(50),
    }
}
fn config() -> Config {
    Config {
        connect_retry: policy(),
        ..Default::default()
    }
}
async fn unused_address() -> SocketAddr {
    let socket = TcpListener::bind(address()).await.unwrap();
    socket.local_addr().unwrap()
}

#[tokio::test(start_paused = true)]
async fn native_connector_attempt_count_and_final_backoff_match_test_profile() {
    let p = ConnectRetry::default();
    assert_eq!(p.attempts, 40);
    assert_eq!(p.tcp_timeout, Duration::from_secs(3));
    assert_eq!(p.delay, Duration::from_secs(3));
    let start = Instant::now();
    let calls = Cell::new(0);
    let outcome = connecting::retry(policy(), start + Duration::from_secs(5), || {
        calls.set(calls.get() + 1);
        assert_eq!(
            Instant::now() - start,
            Duration::from_millis(50 * (calls.get() - 1))
        );
        std::future::ready(Err::<(), _>(Error::Io(
            std::io::ErrorKind::ConnectionRefused.into(),
        )))
    })
    .await;
    assert!(matches!(outcome, Err(Error::ConnectTimeout)));
    assert_eq!(calls.get(), 20);
    assert_eq!(Instant::now() - start, Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn caller_deadline_cancels_backoff_and_inflight_connect_attempt() {
    let start = Instant::now();
    let calls = Cell::new(0);
    let outcome = connecting::retry(policy(), start + Duration::from_millis(125), || {
        calls.set(calls.get() + 1);
        std::future::ready(Err::<(), _>(Error::Closed))
    })
    .await;
    assert!(matches!(outcome, Err(Error::Timeout)));
    assert_eq!(calls.get(), 3);
    assert_eq!(Instant::now() - start, Duration::from_millis(125));
    let start = Instant::now();
    let dropped = Cell::new(false);
    struct Guard<'a>(&'a Cell<bool>);
    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let outcome = connecting::retry(policy(), start + Duration::from_millis(25), || async {
        let _guard = Guard(&dropped);
        std::future::pending::<Result<(), Error>>().await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Timeout)));
    assert!(dropped.get());
    assert_eq!(Instant::now() - start, Duration::from_millis(25));
    assert!(matches!(
        connecting::retry(
            policy(),
            Instant::now(),
            || -> std::future::Ready<Result<(), Error>> {
                panic!("expired owner must not dial");
            }
        )
        .await,
        Err(Error::Timeout)
    ));
}

#[tokio::test]
async fn fresh_channel_opens_after_peer_listener_starts_during_retry() {
    let (a, r, m, b) = resources();
    let addr = unused_address().await;
    let mut client = Box::pin(connect(
        addr,
        key(9),
        setup(),
        &a,
        b.clone(),
        config(),
        deadline(),
    ));
    assert!(
        timeout(Duration::from_millis(20), &mut client)
            .await
            .is_err()
    );
    assert_eq!(a.admitted().unwrap(), 1);
    let server = Responder::listen(
        addr,
        routing::Initiator::Exact(key(1)),
        setup(),
        &a,
        &m.handle(),
        &r,
        Config::default(),
    )
    .unwrap();
    let (client, server) = tokio::join!(client, server.wait(no_lookup, deadline()));
    let (client, mut server) = (client.unwrap(), server.unwrap());
    assert_eq!(client.negotiation().terms(), server.negotiation().terms());
    assert_eq!(client.negotiation().temporary_id(), Some(key(9)));
    client
        .sender()
        .try_send(
            &Message::Leave {
                channel_id: &key(9),
            },
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let frame = server.receive().await.unwrap();
    assert!(
        matches!(frame.message().unwrap(), Message::Leave { channel_id } if channel_id == key(9))
    );
    drop(frame);
    client.shutdown().await;
    server.shutdown().await;
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn returning_channel_retries_before_sending_the_retained_reestablish_request() {
    let (a, r, m, b) = resources();
    let addr = unused_address().await;
    let (binding, state, raw) = reconnect::restored();
    let options = crate::options::Connection::for_socket(addr, noise::Role::Initiator, &[]);
    let prepared = super::super::reconnect::Connecting::new(binding, &a, config()).unwrap();
    let mut client = Box::pin(prepared.connect_to(addr, options.clone(), b.clone(), deadline()));
    assert!(
        timeout(Duration::from_millis(20), &mut client)
            .await
            .is_err()
    );
    assert_eq!(a.admitted().unwrap(), 1);
    let server =
        super::super::reconnect::Listener::listen(addr, binding, &a, &m.handle(), &r).unwrap();
    let client = client.await.unwrap();
    client
        .sender()
        .try_send(
            &Message::ChannelReestablish(codec::Reestablish {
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
    let (server, first) = server.wait(deadline()).await.unwrap();
    assert!(
        matches!(first.message().unwrap(), Message::ChannelReestablish(msg) if msg.tx == raw && msg.channel_id == binding.channel)
    );
    drop(first);
    let client = client
        .into_accepted(
            Parameters::from(&setup().terms),
            None,
            state,
            VecDeque::new(),
        )
        .unwrap();
    assert_eq!(client.connection_options(), &options);
    client.shutdown().await;
    server.shutdown().await;
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn both_channel_connectors_release_admission_when_cancelled_during_backoff() {
    let a = admission::Admission::new(1, 1);
    let b = Budget::new(MEMORY, MEMORY).unwrap();
    let addr = unused_address().await;
    let mut fresh = Box::pin(connect_pending(
        addr,
        setup(),
        &a,
        b.clone(),
        config(),
        deadline(),
    ));
    assert!(
        timeout(Duration::from_millis(20), &mut fresh)
            .await
            .is_err()
    );
    assert_eq!(a.admitted().unwrap(), 1);
    drop(fresh);
    assert_eq!(a.admitted().unwrap(), 0);
    let (binding, _, _) = reconnect::restored();
    let mut returning = Box::pin(super::super::reconnect::connect(
        addr,
        binding,
        &a,
        b.clone(),
        config(),
        deadline(),
    ));
    assert!(
        timeout(Duration::from_millis(20), &mut returning)
            .await
            .is_err()
    );
    assert_eq!(a.admitted().unwrap(), 1);
    drop(returning);
    assert_eq!(a.admitted().unwrap(), 0);
    assert_eq!(b.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn both_channel_connectors_return_exhaustion_and_release_admission() {
    let a = admission::Admission::new(1, 1);
    let b = Budget::new(MEMORY, MEMORY).unwrap();
    let addr = unused_address().await;
    let mut config = config();
    config.connect_retry.attempts = 2;
    let start = Instant::now();
    assert!(matches!(
        connect_pending(addr, setup(), &a, b.clone(), config.clone(), deadline()).await,
        Err(Error::ConnectTimeout)
    ));
    assert!(start.elapsed() >= Duration::from_millis(100));
    assert_eq!(a.admitted().unwrap(), 0);
    let (binding, _, _) = reconnect::restored();
    let start = Instant::now();
    assert!(matches!(
        super::super::reconnect::connect(addr, binding, &a, b.clone(), config, deadline()).await,
        Err(Error::ConnectTimeout)
    ));
    assert!(start.elapsed() >= Duration::from_millis(100));
    assert_eq!(a.admitted().unwrap(), 0);
    assert_eq!(b.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn channel_connect_retries_after_peer_restart_during_handshake() {
    let a = admission::Admission::new(1, 1);
    let b = Budget::new(MEMORY, MEMORY).unwrap();
    let listener = TcpListener::bind(address()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut client = Box::pin(connect_pending(
        addr,
        setup(),
        &a,
        b.clone(),
        config(),
        deadline(),
    ));
    let first = tokio::select! {
        accepted = listener.accept() => accepted.unwrap().0,
        _ = &mut client => panic!("waiting for first peer"),
    };
    drop(first);
    let start = Instant::now();
    let (client, mut server) = tokio::join!(client, peer(listener));
    let mut client = client.unwrap();
    assert!(start.elapsed() >= Duration::from_millis(50));
    client
        .sender()
        .try_send(&client.open(key(9)).unwrap(), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let message = server.receive(deadline()).await.unwrap();
    assert!(
        matches!(message.message().unwrap(), Message::ChannelOpen(open) if open.temporary_channel_id == key(9))
    );
    drop(message);
    client.shutdown().await;
    server.close();
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}
