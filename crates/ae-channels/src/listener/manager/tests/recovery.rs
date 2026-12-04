use super::*;

fn abort(manager: &Manager, address: SocketAddr) {
    manager.shared.registry.lock().unwrap().entries[&address]
        .listener
        .as_ref()
        .unwrap()
        .task
        .as_ref()
        .unwrap()
        .abort();
}

#[tokio::test]
async fn supervised_recovery_uses_native_restart_limit_without_replaying_old_owners() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_listener_recovery.json"
    ))
    .unwrap();
    let (manager, router, budget, intake) = setup(Config::default());
    manager.supervise().unwrap();
    let addr = manager.pin(address()).unwrap();
    let other = manager.pin(address()).unwrap();
    let handle = manager.handle();
    let sibling = handle.acquire(other).unwrap();
    let mut attempts = 0;
    for row in native["restarts"].as_array().unwrap() {
        let old = handle.acquire(addr).unwrap();
        let mut changes = manager.subscribe();
        abort(&manager, addr);
        timeout(Duration::from_secs(5), changes.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old.closed().await, super::super::super::Error::Aborted);
        assert!(matches!(handle.acquire(addr), Err(Error::Retiring)));
        assert_eq!(
            manager
                .recover(|| {
                    attempts += 1;
                    attempts < native["exhausted_on"].as_u64().unwrap()
                })
                .unwrap(),
            1
        );
        assert_eq!(attempts, row["failure"].as_u64().unwrap());
        assert!(sibling.is_live());
        let new = handle.acquire(addr).unwrap();
        assert!(new.is_live());
        assert!(!old.is_live());
        assert!(!Arc::ptr_eq(&old.generation, &new.generation));
        drop(old);
        assert!(new.is_live());
        assert_eq!(handle.snapshot().unwrap().owned_leases, 2);
        let mut registration = register(&router, addr.port());
        let mut peer = client(addr).await;
        peer.send(&open(), deadline()).await.unwrap();
        let request = timeout(Duration::from_secs(5), registration.receive())
            .await
            .unwrap()
            .unwrap();
        let attached = registration.accept(request).unwrap().wait().await.unwrap();
        assert_eq!(attached.first.message().unwrap(), open());
        drop((peer, attached, registration, new));
        until(|| intake.available() == 4 && budget.available() == (MEMORY, MEMORY)).await;
    }
    let last = handle.acquire(addr).unwrap();
    abort(&manager, addr);
    last.closed().await;
    assert_eq!(
        manager.recover(|| {
            attempts += 1;
            attempts < native["exhausted_on"].as_u64().unwrap()
        }),
        Err(Error::RecoveryDenied)
    );
    assert_eq!(attempts, 6);
    assert!(matches!(handle.acquire(addr), Err(Error::Retiring)));
    manager.shutdown().await;
    assert!(!sibling.is_live());
    drop((last, sibling));
    assert_eq!(handle.snapshot().unwrap().owned_leases, 0);
}

#[tokio::test]
async fn failed_rebind_consumes_policy_and_preserves_the_reserved_configuration() {
    let (manager, _, _, _) = setup(Config::default());
    manager.supervise().unwrap();
    let addr = manager.pin_initial(&[(address(), 0)]).unwrap()[0];
    let handle = manager.handle();
    let old = handle.acquire(addr).unwrap();
    abort(&manager, addr);
    old.closed().await;
    let occupied = TcpListener::bind(addr).await.unwrap();
    let mut attempts = 0;
    for _ in 0..2 {
        assert_eq!(
            manager.recover(|| {
                attempts += 1;
                true
            }),
            Err(Error::Listener(super::super::super::Error::Io(
                std::io::ErrorKind::AddrInUse
            )))
        );
        let state = manager.snapshot().unwrap();
        assert_eq!(state.bindings[0].address, addr);
        assert_eq!(state.bindings[0].acceptors, 0);
        assert!(state.bindings[0].preconfigured);
        assert_eq!(state.bindings[0].status, Status::Unavailable);
        assert!(matches!(handle.acquire(addr), Err(Error::Retiring)));
    }
    drop(occupied);
    assert_eq!(
        manager
            .recover(|| {
                attempts += 1;
                true
            })
            .unwrap(),
        1
    );
    assert_eq!(attempts, 3);
    let live = handle.acquire(addr).unwrap();
    drop(old);
    assert!(live.is_live());
    let mut changes = manager.subscribe();
    assert_eq!(
        manager
            .recover(|| panic!("healthy listener must not consume a restart"))
            .unwrap(),
        0
    );
    assert!(!changes.has_changed().unwrap());
    manager.unpin(addr).unwrap();
    drop(live);
    timeout(Duration::from_secs(5), changes.changed())
        .await
        .unwrap()
        .unwrap();
    until(|| manager.snapshot().unwrap().bindings.is_empty()).await;
    assert_eq!(
        manager
            .recover(|| panic!("unpin must not be undone"))
            .unwrap(),
        0
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn dynamic_listener_failure_is_temporary_and_shutdown_cannot_be_recovered() {
    let (manager, _, _, _) = setup(Config::default());
    manager.supervise().unwrap();
    let handle = manager.handle();
    let lease = handle.acquire(address()).unwrap();
    abort(&manager, lease.local_addr());
    lease.closed().await;
    assert_eq!(
        manager
            .recover(|| panic!("dynamic owner must not be replayed"))
            .unwrap(),
        0
    );
    assert!(manager.snapshot().unwrap().bindings.is_empty());
    drop(lease);
    manager.close();
    assert_eq!(
        manager.recover(|| panic!("closed owner must not restart")),
        Err(Error::Closed)
    );
    manager.shutdown().await;
}
