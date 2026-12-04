use super::*;
use ae_channels::{
    codec::{Limits, Message, Open},
    noise::{Role, connection::Connection},
    routing::{Initiator, Key},
};
use std::{net::SocketAddr, time::Duration};

#[track_caller]
fn until(mut check: impl FnMut() -> bool) -> impl std::future::Future<Output = ()> {
    let caller = std::panic::Location::caller();
    async move {
        // Remains bounded even while Tokio time is paused for retry assertions.
        let end = std::time::Instant::now() + Duration::from_secs(15);
        while !check() {
            assert!(
                std::time::Instant::now() < end,
                "condition at {caller} did not complete"
            );
            tokio::task::yield_now().await;
        }
    }
}
async fn settle() {
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
}
struct Paused;
impl Paused {
    fn new() -> Self {
        tokio::time::pause();
        Self
    }
}
impl Drop for Paused {
    fn drop(&mut self) {
        tokio::time::resume();
    }
}
async fn configured(acceptors: i64) -> (Node, Handle, SocketAddr) {
    let node = Node::with_listeners(acceptors).await;
    let application = node.handle.information.channel_services.clone();
    until(|| application.0.task_control.0.lock().unwrap().polls > 0).await;
    let bindings = application.status().unwrap().listeners.bindings;
    assert_eq!(bindings.len(), 1);
    assert!(bindings[0].preconfigured);
    assert_eq!(bindings[0].acceptors, acceptors.max(0) as usize);
    (node, application, bindings[0].address)
}
fn abort(application: &Handle, address: SocketAddr) {
    manager::test_support::listener_task(&application.0.manager, address)
        .unwrap()
        .abort();
}
fn unavailable(node: &Node, application: &Handle) {
    assert!(matches!(
        node.handle.status().failure,
        Some(runtime::Error::Channels(Error::Listeners(
            manager::Error::Unavailable
        )))
    ));
    assert!(!node.handle.status().ready);
    assert!(node.handle.channel_work_ready());
    assert!(application.failure().is_none());
}
async fn route_open(application: &Handle, address: SocketAddr) {
    let mut registration = application
        .0
        .settings
        .router
        .register(Key::Open {
            responder: [2; 32],
            initiator: Initiator::Exact([1; 32]),
            port: address.port(),
        })
        .unwrap();
    let socket = timeout_at(
        deadline(),
        TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], address.port()))),
    )
    .await
    .unwrap()
    .unwrap();
    let mut peer =
        Connection::handshake(socket, Role::Initiator, b"", Limits::default(), deadline())
            .await
            .unwrap();
    let message = Message::ChannelOpen(Open {
        chain_hash: &[5; 32],
        temporary_channel_id: &[9; 32],
        lock_period: 4.into(),
        push_amount: 0.into(),
        initiator_amount: 10.into(),
        responder_amount: 20.into(),
        channel_reserve: 1.into(),
        initiator: &[1; 32],
        responder: &[2; 32],
    });
    peer.send(&message, deadline()).await.unwrap();
    let request = timeout_at(deadline(), registration.receive())
        .await
        .unwrap()
        .unwrap();
    let attached = registration.accept(request).unwrap().wait().await.unwrap();
    assert_eq!(attached.first.message().unwrap(), message);
    drop((attached, registration, peer));
}

#[tokio::test]
async fn configured_task_loss_recovers_noise_service_and_preserves_healthy_owners() {
    let (node, application, address) = configured(1).await;
    let mut watch = node.handle.watch_channels(deadline()).await.unwrap();
    watch.register([93; 32], deadline()).await.unwrap();
    let manager = &application.0.manager;
    let old = manager.handle().acquire(address).unwrap();
    let sibling = manager
        .handle()
        .acquire("127.0.0.1:0".parse().unwrap())
        .unwrap();
    application.0.task_control.pause();
    let mut updates = application.subscribe();
    abort(&application, address);
    assert_eq!(
        timeout_at(deadline(), old.closed()).await.unwrap(),
        listener::Error::Aborted
    );
    assert!(updates.listeners.has_changed().unwrap());
    updates.changed().await.unwrap();
    unavailable(&node, &application);
    assert!(sibling.is_live());
    watch.barrier(deadline()).await.unwrap();
    assert!(matches!(
        manager.handle().acquire(address),
        Err(manager::Error::Retiring)
    ));
    application.0.task_control.resume();
    until(|| node.handle.status().ready).await;
    assert_eq!(application.0.restarts.retained_faults(), 1);
    assert!(!old.is_live());
    let new = manager.handle().acquire(address).unwrap();
    drop(old);
    assert!(new.is_live() && sibling.is_live());
    route_open(&application, address).await;
    watch.barrier(deadline()).await.unwrap();
    drop((new, sibling, watch));
    node.stop().await;
    assert!(application.joined());
}

#[tokio::test]
async fn occupied_port_respects_retry_delay_and_preserves_zero_acceptors() {
    let (node, application, address) = configured(0).await;
    let old = application.0.manager.handle().acquire(address).unwrap();
    application.0.task_control.pause();
    abort(&application, address);
    old.closed().await;
    let occupied = std::net::TcpListener::bind(address).unwrap();
    let clock = Paused::new();
    application.0.task_control.resume();
    until(|| application.0.restarts.retained_faults() == 1).await;
    unavailable(&node, &application);
    tokio::time::advance(Duration::from_millis(99)).await;
    settle().await;
    assert_eq!(application.0.restarts.retained_faults(), 1);
    // Tokio rounds timer deadlines up to a millisecond. At 101 ms the
    // scheduled 100 ms backoff must have woken without another status event.
    tokio::time::advance(Duration::from_millis(2)).await;
    until(|| application.0.restarts.retained_faults() == 2).await;
    let binding = application.status().unwrap().listeners.bindings[0];
    assert!(binding.preconfigured);
    assert_eq!(
        (binding.address, binding.acceptors, binding.status),
        (address, 0, manager::Status::Unavailable)
    );
    drop(occupied);
    tokio::time::advance(Duration::from_millis(99)).await;
    settle().await;
    assert_eq!(application.0.restarts.retained_faults(), 2);
    tokio::time::advance(Duration::from_millis(2)).await;
    until(|| node.handle.status().ready).await;
    assert_eq!(application.0.restarts.retained_faults(), 3);
    drop(clock);
    let live = application.0.manager.handle().acquire(address).unwrap();
    drop(old);
    assert!(live.is_live());
    assert_eq!(
        application.status().unwrap().listeners.bindings[0].acceptors,
        0
    );
    drop(
        TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], address.port())))
            .await
            .unwrap(),
    );
    drop(live);
    node.stop().await;
}

#[tokio::test]
async fn continuously_occupied_port_exhausts_failed_retries_and_stops_the_parent() {
    let (mut node, application, address) = configured(0).await;
    let old = application.0.manager.handle().acquire(address).unwrap();
    application.0.task_control.pause();
    abort(&application, address);
    old.closed().await;
    let occupied = std::net::TcpListener::bind(address).unwrap();
    let clock = Paused::new();
    application.0.task_control.resume();
    until(|| application.0.restarts.retained_faults() == 1).await;
    for expected in 2..=5 {
        tokio::time::advance(Duration::from_millis(99)).await;
        settle().await;
        assert_eq!(application.0.restarts.retained_faults(), expected - 1);
        tokio::time::advance(Duration::from_millis(2)).await;
        until(|| application.0.restarts.retained_faults() == expected).await;
        unavailable(&node, &application);
    }
    tokio::time::advance(Duration::from_millis(101)).await;
    until(|| application.failure() == Some(Error::RestartIntensity)).await;
    drop((clock, old));
    let exit = timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(matches!(
        exit.status().failure,
        Some(runtime::Error::Channels(Error::RestartIntensity))
    ));
    assert_eq!(occupied.local_addr().unwrap(), address);
    assert!(application.joined());
}

#[tokio::test]
async fn real_listener_faults_exhaust_the_native_shared_budget_and_stop_the_parent() {
    let (mut node, application, address) = configured(0).await;
    let native: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_listener_recovery.json"
    )))
    .unwrap();
    let clock = Paused::new();
    for count in 1..native["exhausted_on"].as_u64().unwrap() as usize {
        let old = application.0.manager.handle().acquire(address).unwrap();
        abort(&application, address);
        until(|| application.0.restarts.retained_faults() == count && node.handle.status().ready)
            .await;
        assert!(!old.is_live());
        drop(old);
    }
    let last = application.0.manager.handle().acquire(address).unwrap();
    abort(&application, address);
    until(|| application.failure() == Some(Error::RestartIntensity)).await;
    assert!(!node.handle.channel_work_ready());
    assert!(!node.handle.status().ready);
    drop(clock);
    last.closed().await;
    drop(last);
    let exit = timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(matches!(
        exit.status().failure,
        Some(runtime::Error::Channels(Error::RestartIntensity))
    ));
    assert!(application.joined());
}

#[tokio::test]
async fn shutdown_during_an_occupied_port_retry_does_not_restart_or_report_a_fault() {
    let (mut node, application, address) = configured(-1).await;
    let old = application.0.manager.handle().acquire(address).unwrap();
    application.0.task_control.pause();
    abort(&application, address);
    old.closed().await;
    let occupied = std::net::TcpListener::bind(address).unwrap();
    let clock = Paused::new();
    application.0.task_control.resume();
    until(|| application.0.restarts.retained_faults() == 1).await;
    node.handle.request_shutdown();
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    assert_eq!(application.0.restarts.retained_faults(), 1);
    assert!(application.failure().is_none());
    drop((clock, old, occupied));
    let exit = timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(exit.status().failure.is_none());
    assert!(application.joined());
}

#[tokio::test]
async fn dynamic_task_loss_does_not_replay_temporary_sessions_or_spend_restart_budget() {
    let node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    let old = application
        .0
        .manager
        .handle()
        .acquire("127.0.0.1:0".parse().unwrap())
        .unwrap();
    let address = old.local_addr();
    abort(&application, address);
    old.closed().await;
    until(|| application.status().unwrap().listeners.bindings.is_empty()).await;
    assert_eq!(application.0.restarts.retained_faults(), 0);
    assert!(node.handle.status().ready);
    let new = application.0.manager.handle().acquire(address).unwrap();
    drop(old);
    assert!(new.is_live());
    route_open(&application, address).await;
    drop(new);
    node.stop().await;
}

async fn poisoned_owner(admission: bool) {
    let (mut node, application, address) = configured(1).await;
    let owner = application.0.settings.admission.admit_returning().unwrap();
    let lease = application.0.manager.handle().acquire(address).unwrap();
    let job = application.0.jobs.handle().ask().await.unwrap();
    let mut updates = application.subscribe();
    let failed = application.clone();
    let task = tokio::spawn(async move {
        if admission {
            ae_channels::admission::test_support::panic_while_locked(&failed.0.settings.admission);
        } else {
            manager::test_support::panic_while_locked(&failed.0.manager);
        }
    });
    assert!(task.await.unwrap_err().is_panic());
    assert!(updates.admission.has_changed().unwrap() || updates.listeners.has_changed().unwrap());
    updates.changed().await.unwrap();
    let expected = if admission {
        Error::Admission(ae_channels::admission::Error::Closed)
    } else {
        Error::Listeners(manager::Error::Closed)
    };
    until(|| application.failure() == Some(expected.clone())).await;
    assert!(!node.handle.status().ready && !node.handle.channel_work_ready());
    timeout_at(deadline(), lease.closed()).await.unwrap();
    assert!(!application.joined());
    drop((lease, owner));
    let wait = tokio::spawn(node.running.take().unwrap().wait());
    until(|| !node.handle.runtime_running()).await;
    assert!(!wait.is_finished());
    assert!(application.status().is_err());
    drop(job);
    let exit = timeout_at(deadline(), wait)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(
        matches!(exit.status().failure,Some(runtime::Error::Channels(ref error)) if error==&expected)
    );
    assert!(application.joined());
    assert!(application.status().is_err());
    drop(std::net::TcpListener::bind(address).unwrap());
}
#[tokio::test]
async fn actual_admission_poison_propagates_through_node_shutdown_and_join() {
    poisoned_owner(true).await;
}
#[tokio::test]
async fn actual_listener_registry_poison_propagates_through_node_shutdown_and_join() {
    poisoned_owner(false).await;
}
