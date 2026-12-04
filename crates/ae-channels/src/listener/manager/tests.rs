use super::*;
use crate::{
    codec::{Data, Limits, Message, Open},
    noise::{Role, connection::Connection},
    routing::{Initiator, Key},
};
use std::{
    future::{Future, poll_fn},
    task::Poll,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Instant, timeout},
};

mod poison;
mod recovery;

const MEMORY: usize = 8 * 1024 * 1024;
fn address() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn setup(config: Config) -> (Manager, Router, Budget, Intake) {
    let router = Router::new(crate::routing::Config::default()).unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let intake = Intake::new(4).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        intake.clone(),
        ListenerConfig::default(),
        config,
    )
    .unwrap();
    (manager, router, budget, intake)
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
async fn client(address: SocketAddr) -> Connection {
    let socket = timeout(Duration::from_secs(5), TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap();
    Connection::handshake(socket, Role::Initiator, b"", Limits::default(), deadline())
        .await
        .unwrap()
}
fn register(router: &Router, port: u16) -> crate::routing::Registration {
    router
        .register(Key::Open {
            responder: [2; 32],
            initiator: Initiator::Exact([1; 32]),
            port,
        })
        .unwrap()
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

#[tokio::test]
async fn original_responder_port_policy_matches_real_pinned_and_dynamic_bindings() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_responder_ports.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 18);
    for case in cases {
        let (manager, _, _, _) = setup(Config::default());
        let handle = manager.handle();
        // Native port numbers are labels here; ephemeral ports avoid disturbing
        // existing local services while preserving the membership relation.
        let leases: Vec<_> = (0..3).map(|_| handle.acquire(address()).unwrap()).collect();
        for port in case["configured"].as_array().unwrap() {
            manager
                .pin(leases[(port.as_u64().unwrap() - 1000) as usize].local_addr())
                .unwrap();
        }
        manager
            .set_ad_hoc_listen_ports(case["ad_hoc"].as_bool().unwrap())
            .unwrap();
        let selected = leases[(case["port"].as_u64().unwrap() - 1000) as usize].local_addr();
        let result = handle.acquire(selected);
        match case["result"].as_str().unwrap() {
            "ok" => assert!(result.unwrap().is_live()),
            "responder_port_not_allowed" => {
                assert!(matches!(result, Err(Error::ResponderPortNotAllowed)))
            }
            _ => panic!("unexpected native policy result"),
        }
        assert!(leases.iter().all(Lease::is_live));
        manager.shutdown().await;
        assert!(leases.iter().all(|l| !l.is_live()));
        assert!(handle.snapshot().unwrap().bindings.is_empty());
    }
}

#[tokio::test]
async fn every_dynamic_owner_is_counted_and_the_last_release_retires_the_shared_socket() {
    let (manager, _, budget, intake) = setup(Config::default());
    let handle = manager.handle();
    let a = handle.acquire(address()).unwrap();
    let addr = a.local_addr();
    let b = handle.acquire(addr).unwrap();
    assert!(Arc::ptr_eq(&a.generation, &b.generation));
    assert_eq!(manager.snapshot().unwrap().bindings[0].owners, 2);
    drop(a);
    assert!(b.is_live());
    assert_eq!(manager.snapshot().unwrap().bindings[0].owners, 1);
    let completion = b.completion();
    drop(b);
    completion.wait().await;
    let snapshot = handle.snapshot().unwrap();
    assert!(snapshot.bindings.is_empty());
    assert_eq!(snapshot.owned_leases, 0);
    assert_eq!(intake.available(), 4);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    let replacement = handle.acquire(addr).unwrap();
    assert!(replacement.is_live());
    manager.shutdown().await;
    assert!(!replacement.is_live());
}

#[tokio::test]
async fn preconfigured_pins_survive_owner_release_and_unpin_preserves_remaining_owners() {
    let (manager, _, _, _) = setup(Config::default());
    let handle = manager.handle();
    let addr = manager.pin(address()).unwrap();
    assert_eq!(manager.pin(addr).unwrap(), addr);
    let a = handle.acquire(addr).unwrap();
    let b = handle.acquire(addr).unwrap();
    drop(a);
    manager.unpin(addr).unwrap();
    assert!(b.is_live());
    let c = handle.acquire(addr).unwrap();
    drop(b);
    assert!(c.is_live());
    manager.pin(addr).unwrap();
    drop(c);
    tokio::task::yield_now().await;
    let snapshot = manager.snapshot().unwrap();
    assert_eq!(snapshot.bindings.len(), 1);
    assert_eq!(snapshot.bindings[0].owners, 0);
    assert!(snapshot.bindings[0].preconfigured);
    let owner = handle.acquire(addr).unwrap();
    let completion = owner.completion();
    drop(owner);
    manager.unpin(addr).unwrap();
    completion.wait().await;
    assert!(handle.snapshot().unwrap().bindings.is_empty());
    assert_eq!(manager.unpin(addr), Err(Error::NotFound));
    manager.shutdown().await;
}

#[tokio::test]
async fn listener_and_owner_capacity_include_retirement_and_failed_acquisition_returns_its_permit()
{
    let (manager, _, _, _) = setup(Config {
        listeners: 1,
        owners: 1,
        ..Config::default()
    });
    let handle = manager.handle();
    let owner = handle.acquire(address()).unwrap();
    let addr = owner.local_addr();
    assert!(matches!(handle.acquire(addr), Err(Error::OwnerCapacity)));
    assert!(matches!(
        manager.pin(address()),
        Err(Error::ListenerCapacity)
    ));
    let completion = owner.completion();
    drop(owner);
    assert!(matches!(handle.acquire(addr), Err(Error::Retiring)));
    assert!(matches!(
        handle.acquire(address()),
        Err(Error::ListenerCapacity)
    ));
    assert_eq!(handle.snapshot().unwrap().owned_leases, 0);
    completion.wait().await;
    let foreign = TcpListener::bind(address()).await.unwrap();
    let occupied = foreign.local_addr().unwrap();
    assert!(matches!(
        handle.acquire(occupied),
        Err(Error::Listener(super::super::Error::Io(
            std::io::ErrorKind::AddrInUse
        )))
    ));
    assert_eq!(handle.snapshot().unwrap().owned_leases, 0);
    assert!(handle.snapshot().unwrap().bindings.is_empty());
    drop(foreign);
    let live = handle.acquire(addr).unwrap();
    assert!(live.is_live());
    manager.shutdown().await;
}

#[tokio::test]
async fn stale_owner_from_a_failed_binding_cannot_retire_its_replacement() {
    let (manager, _, _, _) = setup(Config::default());
    let handle = manager.handle();
    let addr = manager.pin(address()).unwrap();
    let old = handle.acquire(addr).unwrap();
    {
        let state = manager.shared.registry.lock().unwrap();
        state.entries[&addr]
            .listener
            .as_ref()
            .unwrap()
            .task
            .as_ref()
            .unwrap()
            .abort();
    }
    assert_eq!(old.closed().await, super::super::Error::Aborted);
    let snapshot = manager.snapshot().unwrap();
    assert_eq!(snapshot.bindings[0].status, Status::Unavailable);
    manager.set_ad_hoc_listen_ports(false).unwrap();
    let new = handle.acquire(addr).unwrap();
    assert!(!old.is_live());
    assert!(new.is_live());
    assert!(!Arc::ptr_eq(&old.generation, &new.generation));
    assert_eq!(handle.snapshot().unwrap().owned_leases, 2);
    drop(old);
    assert!(new.is_live());
    assert_eq!(handle.snapshot().unwrap().bindings[0].owners, 1);
    assert_eq!(handle.snapshot().unwrap().owned_leases, 1);
    manager.shutdown().await;
}

#[tokio::test]
async fn failed_accept_worker_preserves_live_owners_and_binding_generation() {
    for panic in [false, true] {
        let (manager, router, budget, intake) = setup(Config::default());
        let addr = manager.prepare_initial(&[(address(), 2)]).unwrap()[0];
        let (fail, failure) = tokio::sync::oneshot::channel::<()>();
        {
            let mut state = manager.shared.registry.lock().unwrap();
            state
                .entries
                .get_mut(&addr)
                .unwrap()
                .pending
                .as_mut()
                .unwrap()
                .worker
                .accepting
                .inject(0, async move {
                    failure.await.unwrap();
                    assert!(!panic, "isolated accept worker");
                    Err(std::io::Error::from(std::io::ErrorKind::ConnectionAborted))
                });
        }
        manager.activate().unwrap();
        let handle = manager.handle();
        let first = handle.acquire(addr).unwrap();
        fail.send(()).unwrap();
        until(|| {
            let state = manager.shared.registry.lock().unwrap();
            let stats = state.entries[&addr].listener.as_ref().unwrap().stats();
            if panic {
                stats.panics == 1
            } else {
                stats.accept_errors == 1
            }
        })
        .await;
        assert!(first.is_live());
        assert!(
            timeout(Duration::from_millis(20), first.closed())
                .await
                .is_err()
        );
        let second = handle.acquire(addr).unwrap();
        assert!(Arc::ptr_eq(&first.generation, &second.generation));
        let snapshot = handle.snapshot().unwrap();
        assert_eq!(snapshot.bindings.len(), 1);
        assert_eq!(snapshot.bindings[0].status, Status::Listening);
        assert_eq!(snapshot.bindings[0].acceptors, 2);
        assert_eq!(snapshot.bindings[0].owners, 2);
        drop(first);
        assert!(second.is_live());
        let mut reg = register(&router, addr.port());
        let mut peer = client(addr).await;
        peer.send(&open(), deadline()).await.unwrap();
        let request = timeout(Duration::from_secs(5), reg.receive())
            .await
            .unwrap()
            .unwrap();
        let attached = reg.accept(request).unwrap().wait().await.unwrap();
        assert_eq!(attached.first.message().unwrap(), open());
        drop((attached, peer, reg));
        manager.shutdown().await;
        assert!(!second.is_live());
        drop(second);
        assert_eq!(handle.snapshot().unwrap().owned_leases, 0);
        assert_eq!(intake.available(), 4);
        until(|| budget.available() == (MEMORY, MEMORY)).await;
        drop(TcpListener::bind(addr).await.unwrap());
    }
}

#[tokio::test]
async fn last_owner_release_cancels_pending_attachment_before_port_capacity_is_reused() {
    let (manager, router, budget, intake) = setup(Config {
        listeners: 1,
        ..Config::default()
    });
    let handle = manager.handle();
    let lease = handle.acquire(address()).unwrap();
    let addr = lease.local_addr();
    let mut registration = register(&router, addr.port());
    let mut peer = client(addr).await;
    peer.send(&open(), deadline()).await.unwrap();
    let request = timeout(Duration::from_secs(5), registration.receive())
        .await
        .unwrap()
        .unwrap();
    assert!(budget.available().0 < MEMORY);
    assert_eq!(intake.available(), 3);
    let completion = lease.completion();
    drop(lease);
    assert!(matches!(handle.acquire(addr), Err(Error::Retiring)));
    completion.wait().await;
    assert_eq!(intake.available(), 4);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(matches!(
        registration.accept(request),
        Err(crate::routing::Error::Closed)
    ));
    assert!(peer.receive(deadline()).await.is_err());
    let replacement = handle.acquire(addr).unwrap();
    assert!(replacement.is_live());
    manager.shutdown().await;
}

#[tokio::test]
async fn root_drop_and_cancelled_shutdown_fence_old_handles_and_stop_all_bound_listeners() {
    for cancel in [false, true] {
        let (manager, _, budget, intake) = setup(Config::default());
        let handle = manager.handle();
        let a = handle.acquire(address()).unwrap();
        let b = handle.acquire(address()).unwrap();
        if cancel {
            let mut shutdown = Box::pin(manager.shutdown());
            poll_fn(|cx| {
                assert!(shutdown.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(shutdown);
        } else {
            drop(manager);
        }
        assert!(!a.is_live());
        assert!(!b.is_live());
        assert!(matches!(handle.acquire(address()), Err(Error::Closed)));
        a.closed().await;
        b.closed().await;
        let snapshot = handle.snapshot().unwrap();
        assert!(snapshot.closed);
        assert!(snapshot.bindings.is_empty());
        assert_eq!(snapshot.owned_leases, 2);
        drop((a, b));
        assert_eq!(handle.snapshot().unwrap().owned_leases, 0);
        assert_eq!(intake.available(), 4);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
    }
}

#[tokio::test]
async fn handed_off_transport_survives_port_lease_release_and_manager_shutdown() {
    let (manager, router, budget, intake) = setup(Config::default());
    let handle = manager.handle();
    let lease = handle.acquire(address()).unwrap();
    let addr = lease.local_addr();
    let mut registration = register(&router, addr.port());
    let mut peer = client(addr).await;
    peer.send(&open(), deadline()).await.unwrap();
    let request = timeout(Duration::from_secs(5), registration.receive())
        .await
        .unwrap()
        .unwrap();
    let mut attached = registration.accept(request).unwrap().wait().await.unwrap();
    assert_eq!(attached.first.message().unwrap(), open());
    let completion = lease.completion();
    drop(lease);
    completion.wait().await;
    manager.shutdown().await;
    assert_eq!(intake.available(), 4);
    let message = Message::Error(Data {
        channel_id: &[9; 32],
        data: b"still owned by channel actor",
    });
    peer.send(&message, deadline()).await.unwrap();
    assert_eq!(
        attached.session.receive().await.unwrap().message().unwrap(),
        message
    );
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
    drop((attached, peer));
    until(|| budget.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn concurrent_actor_handles_share_one_binding_and_enforce_the_owner_limit() {
    let (manager, _, _, _) = setup(Config {
        owners: 4,
        ..Config::default()
    });
    let addr = manager.pin(address()).unwrap();
    let ready = Arc::new(std::sync::Barrier::new(9));
    let release = Arc::new(std::sync::Barrier::new(9));
    let runtime = tokio::runtime::Handle::current();
    let workers: Vec<_> = (0..8)
        .map(|_| {
            let handle = manager.handle();
            let ready = ready.clone();
            let release = release.clone();
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                let _context = runtime.enter();
                let result = handle.acquire(addr);
                ready.wait();
                release.wait();
                result
            })
        })
        .collect();
    ready.wait();
    let snapshot = manager.snapshot().unwrap();
    assert_eq!(snapshot.owned_leases, 4);
    assert_eq!(snapshot.bindings.len(), 1);
    assert_eq!(snapshot.bindings[0].owners, 4);
    release.wait();
    let results: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 4);
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Err(Error::OwnerCapacity)))
            .count(),
        4
    );
    drop(results);
    assert_eq!(manager.snapshot().unwrap().owned_leases, 0);
    assert_eq!(manager.snapshot().unwrap().bindings[0].owners, 0);
    manager.shutdown().await;
}
