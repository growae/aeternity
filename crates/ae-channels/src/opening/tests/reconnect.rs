use super::*;
use crate::funding::exchange::{Exchange, Failure, Phase};
use crate::opening::reconnect::{self, Binding, Listener, Transport};

pub(super) fn restored() -> (Binding, Arc<State>, Vec<u8>) {
    let data: J = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_reestablish.json"
    ))
    .unwrap();
    let state = Arc::new(
        State::deserialize(
            &hex::decode(data["state"].as_str().unwrap()).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap(),
    );
    let signed = state.latest_signed().unwrap().1;
    let binding = Binding {
        chain: key(7),
        channel: ae_execution::channels::channel_key(signed).unwrap(),
    };
    let raw = signed.encode();
    (binding, state, raw)
}
fn request<'a>(binding: &'a Binding, raw: &'a [u8]) -> Message<'a> {
    Message::ChannelReestablish(codec::Reestablish {
        chain_hash: &binding.chain,
        channel_id: &binding.channel,
        tx: raw,
    })
}

#[tokio::test]
async fn prepared_reestablish_owns_returning_admission_and_keeps_cached_connection_terms() {
    let (_, r, m, b) = resources();
    let a = admission::Admission::new(0, 2);
    let (binding, state, raw) = restored();
    let listener = Listener::listen(address(), binding, &a, &m.handle(), &r).unwrap();
    let addr = listener.local_addr();
    let mut options = crate::options::Connection::for_socket(addr, noise::Role::Initiator, &[]);
    options.host = Some(crate::options::Value::List(
        "localhost"
            .bytes()
            .map(crate::options::Value::integer)
            .collect(),
    ));
    let responder_options =
        crate::options::Connection::for_socket(addr, noise::Role::Responder, &[]);
    let listener = listener
        .with_connection_options(responder_options.clone())
        .unwrap();
    let prepared = reconnect::Connecting::new(binding, &a, Config::default()).unwrap();
    assert_eq!(a.admitted().unwrap(), 2);
    assert!(matches!(
        a.admit_new(),
        Err(admission::Error::ChannelCountLimitExceeded)
    ));
    drop(prepared);
    assert_eq!(a.admitted().unwrap(), 1);
    let prepared = reconnect::Connecting::new(binding, &a, Config::default()).unwrap();
    let client = prepared
        .connect_to(
            ("localhost", addr.port()),
            options.clone(),
            b.clone(),
            deadline(),
        )
        .await
        .unwrap();
    client
        .sender()
        .try_send(&request(&binding, &raw), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (server, first) = listener.wait(deadline()).await.unwrap();
    drop(first);
    let parameters = Parameters::from(&setup().terms);
    let client = client
        .into_accepted(parameters.clone(), None, state.clone(), VecDeque::new())
        .unwrap();
    let server = server
        .into_accepted(parameters, None, state, VecDeque::new())
        .unwrap();
    assert_eq!(client.connection_options(), &options);
    assert_eq!(server.connection_options(), &responder_options);
    client.shutdown().await;
    server.shutdown().await;
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}
async fn pair(
    a: &admission::Admission,
    r: &routing::Router,
    m: &Manager,
    b: &Budget,
    binding: Binding,
    raw: &[u8],
) -> (Transport, Transport) {
    let listener = Listener::listen(address(), binding, a, &m.handle(), r).unwrap();
    let client = reconnect::connect(
        listener.local_addr(),
        binding,
        a,
        b.clone(),
        Config::default(),
        deadline(),
    )
    .await
    .unwrap();
    client
        .sender()
        .try_send(&request(&binding, raw), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (server, first) = listener.wait(deadline()).await.unwrap();
    assert!(matches!(first.message().unwrap(), Message::ChannelReestablish(m) if m.tx == raw));
    (client, server)
}

#[tokio::test]
async fn restored_noise_transport_hands_off_without_opening_or_funding() {
    let (a, r, m, b) = resources();
    let (binding, state, raw) = restored();
    let listener = Listener::listen(address(), binding, &a, &m.handle(), &r).unwrap();
    let mut client = reconnect::connect(
        listener.local_addr(),
        binding,
        &a,
        b.clone(),
        Config::default(),
        deadline(),
    )
    .await
    .unwrap();
    let waiting = tokio::spawn(listener.wait(deadline()));
    // Connecting alone must not emit a frame or invent an acknowledgement.
    assert!(matches!(
        client
            .receive(Instant::now() + Duration::from_millis(5))
            .await,
        Err(Error::Timeout)
    ));
    assert!(!waiting.is_finished());
    client
        .sender()
        .try_send(&request(&binding, &raw), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (server, first) = waiting.await.unwrap().unwrap();
    assert!(
        matches!(first.message().unwrap(), Message::ChannelReestablish(msg) if msg.tx == raw && msg.channel_id == binding.channel)
    );
    drop(first);
    server
        .sender()
        .try_send(
            &Message::ChannelReestablishAck(codec::Reestablish {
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
    let ack = client.receive(deadline()).await.unwrap();
    assert!(matches!(ack.message().unwrap(), Message::ChannelReestablishAck(msg) if msg.tx == raw));
    drop(ack);
    server
        .sender()
        .try_send(
            &Message::Leave {
                channel_id: &binding.channel,
            },
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let postponed = client.receive(deadline()).await.unwrap();
    assert_eq!(client.binding(), binding);
    assert_eq!(client.role(), noise::Role::Initiator);
    assert_eq!(server.role(), noise::Role::Responder);
    let parameters = Parameters::from(&setup().terms);
    let mut client = client
        .into_accepted(
            parameters.clone(),
            None,
            state.clone(),
            VecDeque::from([postponed]),
        )
        .unwrap();
    let server = server
        .into_accepted(
            parameters.clone(),
            Some(Depth::default_for(Strategy::Plain)),
            state.clone(),
            VecDeque::new(),
        )
        .unwrap();
    assert_eq!(client.handshake_hash(), server.handshake_hash());
    assert!(client.negotiation().terms().is_none());
    assert!(client.negotiation().temporary_id().is_none());
    assert_eq!(client.negotiation().parameters(), &parameters);
    assert!(Arc::ptr_eq(&client.negotiation().ledger_snapshot(), &state));
    assert!(matches!(
        client.negotiation_mut().open(key(9)),
        Err(Error::Protocol)
    ));
    assert!(matches!(
        client.negotiation().accept(),
        Err(Error::Protocol)
    ));
    let mut client = Exchange::reestablished(client).unwrap();
    let server = Exchange::reestablished(server).unwrap();
    for exchange in [&client, &server] {
        assert_eq!(exchange.phase(), Phase::Open);
        assert_eq!(exchange.channel(), Some(binding.channel));
        assert!(exchange.pending().is_none());
        assert!(exchange.sign_request().is_none());
    }
    assert!(
        matches!(client.receive().await.unwrap().message().unwrap(), Message::Leave { channel_id } if channel_id == binding.channel)
    );
    m.shutdown().await;
    // Retiring the listening root does not invalidate an established session.
    server
        .opening()
        .sender()
        .try_send(
            &Message::LeaveAck {
                channel_id: &binding.channel,
            },
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(matches!(
        client.receive().await.unwrap().message().unwrap(),
        Message::LeaveAck { .. }
    ));
    client.shutdown().await;
    server.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn reestablish_routes_are_bound_to_chain_channel_and_live_owner() {
    let (a, r, m, b) = resources();
    let (binding, _, raw) = restored();
    let listener = Listener::listen(address(), binding, &a, &m.handle(), &r).unwrap();
    let addr = listener.local_addr();
    let waiting = tokio::spawn(listener.wait(deadline()));
    for wrong in [
        Binding {
            chain: key(88),
            ..binding
        },
        Binding {
            channel: key(89),
            ..binding
        },
    ] {
        let client = reconnect::connect(addr, wrong, &a, b.clone(), Config::default(), deadline())
            .await
            .unwrap();
        client
            .sender()
            .try_send(&request(&wrong, &raw), deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();
        client.shutdown().await;
        assert!(!waiting.is_finished());
    }
    let client = reconnect::connect(addr, binding, &a, b.clone(), Config::default(), deadline())
        .await
        .unwrap();
    client
        .sender()
        .try_send(&request(&binding, &raw), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (server, first) = waiting.await.unwrap().unwrap();
    drop(first);
    client.shutdown().await;
    server.shutdown().await;
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn restored_handoff_rejects_wrong_ledger_and_new_funding() {
    let (a, r, m, b) = resources();
    let (binding, state, raw) = restored();
    for kind in 0..3 {
        let (client, server) = pair(
            &a,
            &r,
            &m,
            &b,
            Binding {
                channel: if kind == 0 { key(99) } else { binding.channel },
                ..binding
            },
            &raw,
        )
        .await;
        let mut parameters = Parameters::from(&setup().terms);
        if kind == 1 {
            parameters.lock_period = Unsigned::from_field_bytes(&vec![1; 4097]).unwrap();
        }
        let result = client.into_accepted(parameters, None, state.clone(), VecDeque::new());
        match kind {
            0 => assert!(matches!(result, Err(Error::Protocol))),
            1 => assert!(matches!(result, Err(Error::Capacity))),
            _ => {
                let restored = result.unwrap();
                let context = crate::funding::Context {
                    current_height: 1.into(),
                    current_protocol: ae_protocol::Protocol::Ceres,
                    pinned_height: 1.into(),
                    pinned_protocol: ae_protocol::Protocol::Ceres,
                    block_hash: key(1),
                    minimum_miner_gas_price: 1.into(),
                };
                assert!(matches!(
                    crate::funding::create(
                        restored.negotiation(),
                        &Default::default(),
                        &context,
                        |_| panic!("restored channels must not request a new nonce"),
                        Default::default()
                    ),
                    Err(crate::funding::Error::WrongPhase)
                ));
                assert!(matches!(
                    Exchange::responder(restored),
                    Err(Failure::WrongPhase)
                ));
            }
        }
        server.shutdown().await;
    }
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn cancelling_reestablish_wait_releases_registration_listener_and_admission() {
    let (a, r, m, b) = resources();
    let (binding, _, _) = restored();
    let listener = Listener::listen(address(), binding, &a, &m.handle(), &r).unwrap();
    let task = tokio::spawn(listener.wait(deadline()));
    assert_eq!(a.admitted().unwrap(), 1);
    task.abort();
    assert!(matches!(task.await, Err(error) if error.is_cancelled()));
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| m.snapshot().unwrap().bindings.is_empty()).await;
    let listener = Listener::listen(address(), binding, &a, &m.handle(), &r).unwrap();
    assert!(matches!(
        listener.wait(Instant::now()).await,
        Err(Error::Timeout)
    ));
    assert_eq!(a.admitted().unwrap(), 0);
    let listener = Listener::listen(address(), binding, &a, &m.handle(), &r).unwrap();
    let waiting = tokio::spawn(listener.wait(deadline()));
    m.close();
    assert!(matches!(waiting.await.unwrap(), Err(Error::Closed)));
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn cancelled_reconnect_handshake_releases_socket_and_admission() {
    use tokio::io::AsyncReadExt;
    let a = admission::Admission::new(1, 1);
    let b = Budget::new(MEMORY, MEMORY).unwrap();
    let listener = TcpListener::bind(address()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let admission = a.clone();
    let budget = b.clone();
    let (binding, _, _) = restored();
    let task = tokio::spawn(async move {
        reconnect::connect(
            addr,
            binding,
            &admission,
            budget,
            Config::default(),
            deadline(),
        )
        .await
    });
    let (mut socket, _) = listener.accept().await.unwrap();
    assert_eq!(a.admitted().unwrap(), 1);
    assert!(matches!(
        reconnect::connect(addr, binding, &a, b.clone(), Config::default(), deadline()).await,
        Err(Error::Admission(_))
    ));
    task.abort();
    assert!(matches!(task.await, Err(error) if error.is_cancelled()));
    let mut bytes = vec![];
    timeout(Duration::from_secs(5), socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.admitted().unwrap(), 0);
    assert_eq!(b.available(), (MEMORY, MEMORY));
}

async fn fresh_transport_pair(
    admission: &admission::Admission,
    router: &routing::Router,
    manager: &Manager,
    budget: &Budget,
    binding: Binding,
) -> (Transport, Transport, SocketAddr) {
    let responder = listen(
        admission,
        router,
        manager,
        setup(),
        routing::Initiator::Exact(key(1)),
    );
    let address = responder.local_addr();
    let (initiator, responder) = tokio::join!(
        connect(
            address,
            key(9),
            setup(),
            admission,
            budget.clone(),
            Config::default(),
            deadline()
        ),
        responder.wait(no_lookup, deadline()),
    );
    // This is the actual fresh-opening transport transfer used by completed
    // funding. This core test does not claim to execute/authenticate funding.
    (
        initiator.unwrap().into_open(binding.channel).transport,
        responder.unwrap().into_open(binding.channel).transport,
        address,
    )
}
#[tokio::test]
async fn retained_fresh_responder_routes_two_returning_peers_with_original_admission_and_listener()
{
    let (_, router, manager, budget) = resources();
    let admission = admission::Admission::new(2, 2);
    let (binding, state, raw) = restored();
    let (mut initiator, mut responder, address) =
        fresh_transport_pair(&admission, &router, &manager, &budget, binding).await;
    let options = crate::options::Connection::for_socket(address, noise::Role::Responder, &[]);
    for _ in 0..2 {
        let generation = responder.sender().generation().clone();
        initiator.shutdown().await;
        assert!(matches!(
            responder.receive(deadline()).await,
            Err(Error::Closed)
        ));
        assert_eq!(admission.admitted().unwrap(), 1);
        assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
        let mut retained = Some(responder);
        let (listener, old) = Listener::from_disconnected(&mut retained).unwrap();
        assert!(retained.is_none());
        assert_eq!(listener.binding(), binding);
        assert_eq!(listener.local_addr(), address);
        assert_eq!(admission.admitted().unwrap(), 1);
        assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
        old.shutdown().await;
        initiator = reconnect::connect(
            address,
            binding,
            &admission,
            budget.clone(),
            Config::default(),
            deadline(),
        )
        .await
        .unwrap();
        initiator
            .sender()
            .try_send(&request(&binding, &raw), deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();
        let (next, first) = listener.wait(deadline()).await.unwrap();
        assert!(
            matches!(first.message().unwrap(), Message::ChannelReestablish(message) if message.channel_id == binding.channel && message.tx == raw)
        );
        assert_ne!(next.sender().generation(), &generation);
        drop(first);
        next.sender()
            .try_send(
                &Message::ChannelReestablishAck(codec::Reestablish {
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
        let ack = initiator.receive(deadline()).await.unwrap();
        assert!(
            matches!(ack.message().unwrap(), Message::ChannelReestablishAck(message) if message.tx == raw)
        );
        drop(ack);
        assert_eq!(admission.admitted().unwrap(), 2);
        assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
        responder = next;
    }
    let responder = responder
        .into_accepted(
            Parameters::from(&setup().terms),
            None,
            state,
            VecDeque::new(),
        )
        .unwrap();
    assert_eq!(responder.connection_options(), &options);
    initiator.shutdown().await;
    responder.shutdown().await;
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
    eventually(|| budget.available() == (MEMORY, MEMORY)).await;
    drop(TcpListener::bind(address).await.unwrap());
}

#[tokio::test]
async fn retained_route_preflight_preserves_transport_on_busy_phase_or_full_registry() {
    let admission = admission::Admission::new(2, 2);
    let router = routing::Router::new(routing::Config {
        registrations: 1,
        ..Default::default()
    })
    .unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let (binding, _, _) = restored();
    let (initiator, responder, address) =
        fresh_transport_pair(&admission, &router, &manager, &budget, binding).await;
    let generation = responder.sender().generation().clone();
    let mut retained = Some(responder);
    assert!(matches!(
        Listener::from_disconnected(&mut retained),
        Err(Error::Protocol)
    ));
    assert_eq!(
        retained.as_ref().unwrap().sender().generation(),
        &generation
    );
    assert_eq!(admission.admitted().unwrap(), 2);
    initiator.shutdown().await;
    assert!(matches!(
        retained.as_mut().unwrap().receive(deadline()).await,
        Err(Error::Closed)
    ));
    let occupied = router
        .register(routing::Key::Open {
            responder: key(88),
            initiator: routing::Initiator::Any,
            port: address.port(),
        })
        .unwrap();
    assert!(matches!(
        Listener::from_disconnected(&mut retained),
        Err(Error::Routing(routing::Error::Capacity))
    ));
    assert_eq!(retained.as_ref().unwrap().binding(), binding);
    assert_eq!(
        retained.as_ref().unwrap().sender().generation(),
        &generation
    );
    assert_eq!(admission.admitted().unwrap(), 1);
    assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
    drop(occupied);
    let (listener, old) = Listener::from_disconnected(&mut retained).unwrap();
    assert!(retained.is_none());
    old.shutdown().await;
    drop(listener);
    assert_eq!(admission.admitted().unwrap(), 0);
    assert_eq!(manager.snapshot().unwrap().owned_leases, 0);
    manager.shutdown().await;
    eventually(|| budget.available() == (MEMORY, MEMORY)).await;
    drop(TcpListener::bind(address).await.unwrap());
}

pub(super) fn short_route_resources() -> (admission::Admission, routing::Router, Manager, Budget) {
    let admission = admission::Admission::new(2, 2);
    let router = routing::Router::new(routing::Config {
        attach_timeout: Duration::from_millis(100),
        ..Default::default()
    })
    .unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    (admission, router, manager, budget)
}

async fn returning_peer(
    addr: SocketAddr,
    binding: Binding,
    raw: &[u8],
    admission: &admission::Admission,
    budget: &Budget,
) -> Transport {
    let client = reconnect::connect(
        addr,
        binding,
        admission,
        budget.clone(),
        Config::default(),
        deadline(),
    )
    .await
    .unwrap();
    client
        .sender()
        .try_send(&request(&binding, raw), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    client
}

#[tokio::test]
async fn retired_reestablish_owner_retries_the_same_peer_on_the_new_listener() {
    let (admission, router, manager, budget) = resources();
    let (binding, _, raw) = restored();
    let mut old =
        Listener::listen(address(), binding, &admission, &manager.handle(), &router).unwrap();
    let addr = old.local_addr();
    let mut client = returning_peer(addr, binding, &raw, &admission, &budget).await;
    let stale = timeout_at(deadline(), old.receive_attachment())
        .await
        .unwrap()
        .unwrap();
    let current = Listener::listen(addr, binding, &admission, &manager.handle(), &router).unwrap();
    drop(old);
    // A postponed request belongs to the retired registration even when the
    // new registration has the same chain, channel and port.
    let reconnect::AttachmentOutcome::Rejected(current) =
        current.attach_request(stale, deadline()).unwrap()
    else {
        panic!("stale owner transferred the peer")
    };
    assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
    assert_eq!(admission.admitted().unwrap(), 2);
    let (server, first) = current.wait(deadline()).await.unwrap();
    assert!(matches!(first.message().unwrap(), Message::ChannelReestablish(m) if m.tx == raw));
    drop(first);
    server
        .sender()
        .try_send(
            &Message::ChannelReestablishAck(codec::Reestablish {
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
    let ack = client.receive(deadline()).await.unwrap();
    assert!(matches!(ack.message().unwrap(), Message::ChannelReestablishAck(m) if m.tx == raw));
    drop(ack);
    client.shutdown().await;
    server.shutdown().await;
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
    eventually(|| budget.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn expired_reestablish_request_preserves_retained_responder_for_the_next_peer() {
    let (admission, router, manager, budget) = short_route_resources();
    let (binding, _, raw) = restored();
    let (initiator, mut responder, addr) =
        fresh_transport_pair(&admission, &router, &manager, &budget, binding).await;
    initiator.shutdown().await;
    assert!(matches!(
        responder.receive(deadline()).await,
        Err(Error::Closed)
    ));
    let (mut listener, old) = Listener::from_disconnected(&mut Some(responder)).unwrap();
    old.shutdown().await;
    let mut late = returning_peer(addr, binding, &raw, &admission, &budget).await;
    let stale = timeout_at(deadline(), listener.receive_attachment())
        .await
        .unwrap()
        .unwrap();
    // Wait for the route to retire the socket rather than guessing at the timeout.
    assert!(matches!(late.receive(deadline()).await, Err(Error::Closed)));
    late.shutdown().await;
    let reconnect::AttachmentOutcome::Rejected(listener) =
        listener.attach_request(stale, deadline()).unwrap()
    else {
        panic!("expired peer attached")
    };
    assert_eq!(listener.local_addr(), addr);
    assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
    assert_eq!(admission.admitted().unwrap(), 1);
    let client = returning_peer(addr, binding, &raw, &admission, &budget).await;
    let (server, first) = listener.wait(deadline()).await.unwrap();
    assert!(matches!(first.message().unwrap(), Message::ChannelReestablish(m) if m.tx == raw));
    drop(first);
    client.shutdown().await;
    server.shutdown().await;
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
    eventually(|| budget.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn reestablish_ignores_expired_queue_entry_but_reports_router_shutdown() {
    let (admission, router, manager, budget) = short_route_resources();
    let (binding, _, raw) = restored();
    let listener =
        Listener::listen(address(), binding, &admission, &manager.handle(), &router).unwrap();
    let addr = listener.local_addr();
    let mut late = returning_peer(addr, binding, &raw, &admission, &budget).await;
    assert!(matches!(late.receive(deadline()).await, Err(Error::Closed)));
    late.shutdown().await;
    let client = returning_peer(addr, binding, &raw, &admission, &budget).await;
    let (server, first) = listener.wait(deadline()).await.unwrap();
    assert!(matches!(first.message().unwrap(), Message::ChannelReestablish(m) if m.tx == raw));
    drop(first);
    client.shutdown().await;
    server.shutdown().await;
    let mut listener =
        Listener::listen(address(), binding, &admission, &manager.handle(), &router).unwrap();
    let client = returning_peer(listener.local_addr(), binding, &raw, &admission, &budget).await;
    let pending = timeout_at(deadline(), listener.receive_attachment())
        .await
        .unwrap()
        .unwrap();
    router.close();
    assert!(matches!(
        listener.attach_request(pending, deadline()),
        Err(Error::Routing(routing::Error::Closed))
    ));
    client.shutdown().await;
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
    eventually(|| budget.available() == (MEMORY, MEMORY)).await;
}
