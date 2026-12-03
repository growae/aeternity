use super::*;
use crate::{
    codec::{Data, Message, Open},
    noise::{Handshake, Transport},
    routing::{Attached, Initiator, Key, Registration},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};

const MEMORY: usize = 8 * 1024 * 1024;
mod recovery;

#[tokio::test]
async fn unactivated_initial_sockets_close_without_advancing_the_executor() {
    let (router, budget, intake) = resources(4);
    let manager = manager::Manager::new(
        router,
        budget,
        intake,
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let bound = manager.prepare_initial(&[(address(), 2)]).unwrap()[0];
    let handle = manager.handle();
    assert!(matches!(
        handle.acquire(bound),
        Err(manager::Error::Retiring)
    ));
    drop(manager);
    assert!(handle.snapshot().unwrap().closed);
    assert!(handle.snapshot().unwrap().bindings.is_empty());
    drop(std::net::TcpListener::bind(bound).unwrap());
}

#[tokio::test]
async fn configured_zero_port_reuses_the_same_pinned_socket() {
    let (router, budget, intake) = resources(4);
    let manager = manager::Manager::new(
        router,
        budget,
        intake,
        Default::default(),
        manager::Config {
            ad_hoc_listen_ports: false,
            ..Default::default()
        },
    )
    .unwrap();
    let actual = manager.pin_initial(&[(address(), 2)]).unwrap()[0];
    let first = manager.handle().acquire(address()).unwrap();
    let second = manager.handle().acquire(address()).unwrap();
    assert_eq!(first.local_addr(), actual);
    assert_eq!(second.local_addr(), actual);
    assert_eq!(manager.snapshot().unwrap().bindings.len(), 1);
    drop((first, second));
    manager.shutdown().await;
    drop(TcpListener::bind(actual).await.unwrap());
}

#[tokio::test]
async fn initial_pins_bind_transactionally_and_preserve_acceptor_configuration() {
    let (router, budget, intake) = resources(4);
    let manager = manager::Manager::new(
        router,
        budget,
        intake,
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let reservation = TcpListener::bind(address()).await.unwrap();
    let free = reservation.local_addr().unwrap();
    drop(reservation);
    let occupied = TcpListener::bind(address()).await.unwrap();
    let used = occupied.local_addr().unwrap();
    assert!(manager.pin_initial(&[(free, 2), (used, 3)]).is_err());
    assert!(manager.snapshot().unwrap().bindings.is_empty());
    drop(TcpListener::bind(free).await.unwrap());
    assert!(matches!(
        manager.pin_initial(&[(free, 2), (free, 3)]),
        Err(manager::Error::Configuration)
    ));
    drop(TcpListener::bind(free).await.unwrap());
    drop(occupied);
    assert_eq!(
        manager.pin_initial(&[(free, 0), (used, 3)]).unwrap(),
        vec![free, used]
    );
    let bindings = manager.snapshot().unwrap().bindings;
    assert_eq!(
        bindings
            .iter()
            .find(|b| b.address == free)
            .unwrap()
            .acceptors,
        0
    );
    assert_eq!(
        bindings
            .iter()
            .find(|b| b.address == used)
            .unwrap()
            .acceptors,
        3
    );
    let socket = TcpStream::connect(free).await.unwrap();
    assert!(
        timeout(
            Duration::from_millis(30),
            Connection::handshake(socket, Role::Initiator, b"", Limits::default(), deadline())
        )
        .await
        .is_err()
    );
    manager.shutdown().await;
    drop(TcpListener::bind(free).await.unwrap());
    drop(TcpListener::bind(used).await.unwrap());
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn address() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}
fn resources(n: usize) -> (Router, Budget, Intake) {
    (
        Router::new(crate::routing::Config::default()).unwrap(),
        Budget::new(MEMORY, MEMORY).unwrap(),
        Intake::new(n).unwrap(),
    )
}
fn register(router: &Router, port: u16) -> Registration {
    router
        .register(Key::Open {
            responder: [2; 32],
            initiator: Initiator::Exact([1; 32]),
            port,
        })
        .unwrap()
}
fn open() -> Message<'static> {
    Message::ChannelOpen(Open {
        chain_hash: &[5; 32],
        temporary_channel_id: &[9; 32],
        lock_period: 4.into(),
        push_amount: 0.into(),
        initiator_amount: 10.into(),
        responder_amount: 20.into(),
        channel_reserve: 1.into(),
        initiator: &[1; 32],
        responder: &[2; 32],
    })
}
async fn until(mut f: impl FnMut() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !f() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
async fn client(addr: SocketAddr) -> Connection {
    let socket = timeout(Duration::from_secs(5), TcpStream::connect(addr))
        .await
        .unwrap()
        .unwrap();
    Connection::handshake(socket, Role::Initiator, b"", Limits::default(), deadline())
        .await
        .unwrap()
}
async fn attach(registration: &mut Registration) -> Attached {
    let request = timeout(Duration::from_secs(5), registration.receive())
        .await
        .unwrap()
        .unwrap();
    timeout(
        Duration::from_secs(5),
        registration.accept(request).unwrap().wait(),
    )
    .await
    .unwrap()
    .unwrap()
}
async fn exchange(peer: &mut Connection, attached: &mut Attached) {
    let message = Message::Error(Data {
        channel_id: &[9; 32],
        data: b"still connected",
    });
    peer.send(&message, deadline()).await.unwrap();
    let frame = timeout(Duration::from_secs(5), attached.session.receive())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.message().unwrap(), message);
    attached
        .session
        .sender()
        .try_send(&message, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        peer.receive(deadline()).await.unwrap().message().unwrap(),
        message
    );
}
async fn raw_client(addr: SocketAddr) -> (TcpStream, Transport) {
    timeout(Duration::from_secs(5), async {
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let mut handshake = Handshake::new(Role::Initiator, b"").unwrap();
        let first = handshake.write(&[]).unwrap();
        socket
            .write_all(&(first.len() as u16).to_be_bytes())
            .await
            .unwrap();
        socket.write_all(&first).await.unwrap();
        let mut prefix = [0; 2];
        socket.read_exact(&mut prefix).await.unwrap();
        let mut bytes = vec![0; u16::from_be_bytes(prefix) as usize];
        socket.read_exact(&mut bytes).await.unwrap();
        handshake.read(&bytes).unwrap();
        (socket, handshake.finish().unwrap())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn rejected_prepared_binding_closes_its_socket_before_any_worker_can_be_polled() {
    let (router, budget, intake) = resources(1);
    let prepared = Listener::prepare(
        address(),
        router.clone(),
        budget.clone(),
        intake.clone(),
        Config::default(),
    )
    .unwrap();
    let addr = prepared.local_addr();
    drop(prepared);
    // No yield: an aborted spawned worker would still own the old socket here.
    let listener = Listener::bind(
        addr,
        router,
        budget.clone(),
        intake.clone(),
        Config::default(),
    )
    .unwrap();
    assert_eq!(intake.available(), 1);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert_eq!(listener.shutdown().await, Error::Requested);
}

#[tokio::test]
async fn handed_off_channel_survives_listener_shutdown_and_same_port_replacement() {
    let (router, budget, intake) = resources(2);
    let listener = Listener::bind(
        address(),
        router.clone(),
        budget.clone(),
        intake.clone(),
        Config::default(),
    )
    .unwrap();
    let addr = listener.local_addr();
    let mut registration = register(&router, addr.port());
    let mut peer = client(addr).await;
    peer.send(&open(), deadline()).await.unwrap();
    let mut attached = attach(&mut registration).await;
    assert_eq!(attached.first.message().unwrap(), open());
    until(|| listener.stats().handed_off == 1).await;
    assert_eq!(intake.available(), 2);
    assert_eq!(listener.shutdown().await, Error::Requested);
    exchange(&mut peer, &mut attached).await;
    let replacement = Listener::bind(
        addr,
        router.clone(),
        budget.clone(),
        intake.clone(),
        Config::default(),
    )
    .unwrap();
    let mut registration = register(&router, addr.port());
    let mut other = client(addr).await;
    other.send(&open(), deadline()).await.unwrap();
    let mut second = attach(&mut registration).await;
    exchange(&mut other, &mut second).await;
    exchange(&mut peer, &mut attached).await;
    assert_eq!(replacement.shutdown().await, Error::Requested);
    drop((attached, peer, second, other));
    until(|| budget.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn stalled_handshake_does_not_block_other_handshakes_and_handoffs_replenish_capacity() {
    let (router, budget, intake) = resources(2);
    let listener = Listener::bind(
        address(),
        router.clone(),
        budget.clone(),
        intake.clone(),
        Config {
            pending_connections: 2,
            ..Config::default()
        },
    )
    .unwrap();
    let addr = listener.local_addr();
    let raw = TcpStream::connect(addr).await.unwrap();
    until(|| listener.stats().pending == 1).await;
    for _ in 0..3 {
        let mut registration = register(&router, addr.port());
        let mut peer = client(addr).await;
        peer.send(&open(), deadline()).await.unwrap();
        let mut attached = attach(&mut registration).await;
        exchange(&mut peer, &mut attached).await;
        until(|| listener.stats().pending == 1).await;
        assert_eq!(intake.available(), 1);
        drop((attached, peer));
    }
    let completion = listener.completion();
    drop(listener);
    assert_eq!(completion.wait().await, Error::Aborted);
    assert_eq!(intake.available(), 2);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    drop(raw);
}

#[tokio::test]
async fn local_capacity_rejects_before_handshake_and_shared_capacity_applies_across_listeners() {
    for shared_capacity in [1, 2] {
        let (router, budget, intake) = resources(shared_capacity);
        let config = Config {
            pending_connections: 1,
            ..Config::default()
        };
        let a = Listener::bind(
            address(),
            router.clone(),
            budget.clone(),
            intake.clone(),
            config.clone(),
        )
        .unwrap();
        let b = Listener::bind(
            address(),
            router.clone(),
            budget.clone(),
            intake.clone(),
            config,
        )
        .unwrap();
        let raw = TcpStream::connect(a.local_addr()).await.unwrap();
        until(|| a.stats().pending == 1).await;
        let target = if shared_capacity == 1 { &b } else { &a };
        let socket = TcpStream::connect(target.local_addr()).await.unwrap();
        assert!(
            Connection::handshake(socket, Role::Initiator, b"", Limits::default(), deadline())
                .await
                .is_err()
        );
        until(|| target.stats().rejected == 1).await;
        assert_eq!(intake.available(), shared_capacity - 1);
        assert_eq!(a.shutdown().await, Error::Requested);
        drop(raw);
        assert_eq!(intake.available(), shared_capacity);
        let mut reg = register(&router, b.local_addr().port());
        let mut peer = client(b.local_addr()).await;
        peer.send(&open(), deadline()).await.unwrap();
        let attached = attach(&mut reg).await;
        drop((attached, peer));
        assert_eq!(b.shutdown().await, Error::Requested);
        until(|| budget.available() == (MEMORY, MEMORY)).await;
    }
}

#[tokio::test]
async fn handshake_timeout_and_malformed_record_retire_slots_and_intake_keeps_accepting() {
    let (router, budget, intake) = resources(1);
    let listener = Listener::bind(
        address(),
        router.clone(),
        budget.clone(),
        intake.clone(),
        Config {
            handshake_timeout: Duration::from_millis(100),
            ..Config::default()
        },
    )
    .unwrap();
    let mut stalled = TcpStream::connect(listener.local_addr()).await.unwrap();
    until(|| listener.stats().pending == 1).await;
    until(|| listener.stats().rejected == 1).await;
    assert_eq!(intake.available(), 1);
    assert_eq!(
        timeout(Duration::from_secs(5), stalled.read(&mut [0; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let mut malformed = TcpStream::connect(listener.local_addr()).await.unwrap();
    malformed.write_all(&[0, 1, 0]).await.unwrap();
    until(|| listener.stats().rejected == 2).await;
    assert_eq!(intake.available(), 1);
    let mut reg = register(&router, listener.local_addr().port());
    let mut peer = client(listener.local_addr()).await;
    peer.send(&open(), deadline()).await.unwrap();
    let attached = attach(&mut reg).await;
    assert!(listener.is_running());
    drop((attached, peer, stalled, malformed));
    assert_eq!(listener.shutdown().await, Error::Requested);
    until(|| budget.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn first_message_timeout_bounds_idle_and_partial_encrypted_frames_and_returns_memory() {
    let (router, budget, intake) = resources(1);
    let listener = Listener::bind(
        address(),
        router,
        budget.clone(),
        intake.clone(),
        Config {
            first_message_timeout: Duration::from_millis(100),
            ..Config::default()
        },
    )
    .unwrap();
    let mut idle = client(listener.local_addr()).await;
    until(|| listener.stats().rejected == 1).await;
    assert!(idle.receive(deadline()).await.is_err());
    assert_eq!(intake.available(), 1);
    let (mut raw, mut crypto) = raw_client(listener.local_addr()).await;
    let ciphertext = crypto
        .seal(&open().encode(Limits::default()).unwrap())
        .unwrap();
    raw.write_all(&(ciphertext.len() as u16).to_be_bytes())
        .await
        .unwrap();
    raw.write_all(&ciphertext[..5]).await.unwrap();
    until(|| budget.available().0 < MEMORY).await;
    until(|| listener.stats().rejected == 2).await;
    assert_eq!(intake.available(), 1);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert_eq!(listener.shutdown().await, Error::Requested);
    drop((idle, raw));
}

#[tokio::test]
async fn routing_deadline_and_non_open_first_message_cannot_hold_intake_forever() {
    let (router, budget, intake) = resources(1);
    let listener = Listener::bind(
        address(),
        router,
        budget.clone(),
        intake.clone(),
        Config {
            route_timeout: Duration::from_millis(30),
            ..Config::default()
        },
    )
    .unwrap();
    let mut peer = client(listener.local_addr()).await;
    peer.send(&open(), deadline()).await.unwrap();
    until(|| listener.stats().rejected == 1).await;
    assert_eq!(intake.available(), 1);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(peer.receive(deadline()).await.is_err());
    let mut peer = client(listener.local_addr()).await;
    peer.send(
        &Message::Error(Data {
            channel_id: &[9; 32],
            data: b"invalid first message",
        }),
        deadline(),
    )
    .await
    .unwrap();
    until(|| listener.stats().rejected == 2).await;
    assert_eq!(listener.shutdown().await, Error::Requested);
    assert_eq!(intake.available(), 1);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn abort_during_actor_attachment_reports_completion_only_after_session_resources_retire() {
    let (router, budget, intake) = resources(1);
    let listener = Listener::bind(
        address(),
        router.clone(),
        budget.clone(),
        intake.clone(),
        Config::default(),
    )
    .unwrap();
    let mut reg = register(&router, listener.local_addr().port());
    let mut peer = client(listener.local_addr()).await;
    peer.send(&open(), deadline()).await.unwrap();
    let request = timeout(Duration::from_secs(5), reg.receive())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(intake.available(), 0);
    assert!(budget.available().0 < MEMORY);
    let completion = listener.completion();
    drop(listener);
    assert_eq!(intake.available(), 0);
    assert_eq!(
        timeout(Duration::from_secs(5), completion.wait())
            .await
            .unwrap(),
        Error::Aborted
    );
    assert_eq!(intake.available(), 1);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(matches!(
        reg.accept(request),
        Err(crate::routing::Error::Closed)
    ));
    assert!(peer.receive(deadline()).await.is_err());
}

#[tokio::test]
async fn owner_drop_before_poll_and_cancelled_shutdown_close_listener_without_detached_accept_work()
{
    for cancel_shutdown in [false, true] {
        let (router, budget, intake) = resources(1);
        let listener = Listener::bind(
            address(),
            router.clone(),
            budget.clone(),
            intake.clone(),
            Config::default(),
        )
        .unwrap();
        let addr = listener.local_addr();
        let completion = listener.completion();
        if cancel_shutdown {
            let mut stopping = Box::pin(listener.shutdown());
            poll_fn(|cx| {
                assert!(stopping.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(stopping);
        } else {
            drop(listener);
        }
        assert_eq!(completion.wait().await, Error::Aborted);
        assert_eq!(intake.available(), 1);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
        let replacement = Listener::bind(addr, router, budget, intake, Config::default()).unwrap();
        assert_eq!(replacement.shutdown().await, Error::Requested);
    }
}

#[tokio::test]
async fn invalid_configuration_and_bind_conflicts_leave_the_live_listener_intact() {
    let (router, budget, intake) = resources(1);
    for config in [
        Config {
            pending_connections: 0,
            ..Config::default()
        },
        Config {
            backlog: 0,
            ..Config::default()
        },
        Config {
            handshake_timeout: Duration::ZERO,
            ..Config::default()
        },
        Config {
            prologue: vec![0; MAX_PROLOGUE + 1],
            ..Config::default()
        },
        Config {
            session: SessionConfig {
                incoming_messages: 0,
                ..SessionConfig::default()
            },
            ..Config::default()
        },
    ] {
        assert!(matches!(
            Listener::bind(
                address(),
                router.clone(),
                budget.clone(),
                intake.clone(),
                config
            ),
            Err(Error::Configuration)
        ));
    }
    let listener = Listener::bind(
        address(),
        router.clone(),
        budget.clone(),
        intake.clone(),
        Config::default(),
    )
    .unwrap();
    assert!(matches!(
        Listener::bind(
            listener.local_addr(),
            router,
            budget,
            intake,
            Config::default()
        ),
        Err(Error::Io(std::io::ErrorKind::AddrInUse))
    ));
    assert!(listener.is_running());
    assert_eq!(listener.stats(), Stats::default());
    assert_eq!(listener.shutdown().await, Error::Requested);
}
