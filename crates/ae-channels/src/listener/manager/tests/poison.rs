use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[tokio::test]
async fn registry_panic_wakes_observers_and_preserves_socket_and_lease_cleanup() {
    let (manager, _, _, _) = setup(Config::default());
    let address = manager.pin(address()).unwrap();
    let handle = manager.handle();
    let lease = handle.acquire(address).unwrap();
    let mut observer = manager.subscribe();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _guard = manager.shared.lock().unwrap();
            panic!("listener registry operation interrupted");
        }))
        .is_err()
    );
    assert!(observer.has_changed().unwrap());
    observer.changed().await.unwrap();
    assert!(manager.shared.registry.is_poisoned());
    assert_eq!(manager.snapshot().unwrap_err(), Error::Closed);
    assert_eq!(
        manager.recover(|| panic!("poison cannot enter recovery")),
        Err(Error::Closed)
    );
    assert!(matches!(handle.acquire(address), Err(Error::Closed)));
    assert!(!lease.is_live());
    assert!(!observer.has_changed().unwrap());
    assert!(!manager.joined());
    timeout(Duration::from_secs(5), manager.finish())
        .await
        .unwrap();
    lease.closed().await;
    assert!(!manager.joined());
    drop(lease);
    assert!(manager.joined());
    assert_eq!(manager.snapshot().unwrap_err(), Error::Closed);
    assert!(manager.shared.registry.is_poisoned());
    // Actual resources are gone even though operational inspection still
    // rejects the failed registry.
    let rebound = TcpListener::bind(address).await.unwrap();
    drop(rebound);
}

#[tokio::test]
async fn temporary_lease_unwind_retires_its_binding_without_poisoning_the_registry() {
    let (manager, _, _, _) = setup(Config::default());
    let handle = manager.handle();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _lease = handle.acquire(address()).unwrap();
            panic!("temporary channel owner failed");
        }))
        .is_err()
    );
    assert!(!manager.shared.registry.is_poisoned());
    let next = handle.acquire(address()).unwrap();
    assert!(next.is_live());
    assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
    drop(next);
    manager.finish().await;
    assert!(manager.joined());
}
