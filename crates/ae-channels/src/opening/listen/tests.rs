use super::*;
use crate::{
    admission::Admission, listener::Intake, noise::session::Budget, opening::reconnect,
    routing::Router,
};
use serde_json::Value;
use std::{
    future::{Future, poll_fn},
    io::ErrorKind,
    task::Poll,
};
use tokio::net::TcpListener;

fn native() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_listener_start.json"
    ))
    .unwrap()
}
fn io() -> manager::Error {
    manager::Error::Listener(crate::listener::Error::Io(ErrorKind::AddrInUse))
}
fn manager() -> (manager::Manager, Router) {
    let router = Router::new(Default::default()).unwrap();
    let manager = manager::Manager::new(
        router.clone(),
        Budget::new(1 << 20, 1 << 20).unwrap(),
        Intake::new(4).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    (manager, router)
}

#[tokio::test(start_paused = true)]
async fn original_fresh_retry_counts_and_cached_later_success_are_preserved() {
    for row in native()["controlled"].as_array().unwrap() {
        // The reference adapter stops the fifth call to demonstrate the native
        // missing base case; that controlled exception is not a protocol result.
        if row["result"] == "retry_ceiling" {
            continue;
        }
        let mut calls = 0;
        let before = row["before_success"].as_u64().unwrap();
        let acquire = || {
            calls += 1;
            if calls > before { Ok(()) } else { Err(io()) }
        };
        let success = if row["case_name"] == "fresh" {
            fresh(acquire).is_ok()
        } else {
            cached(acquire, Instant::now() + Duration::from_secs(1))
                .await
                .is_ok()
        };
        assert_eq!(calls, row["calls"].as_u64().unwrap());
        assert_eq!(success, row["result"] == "ok");
    }
    for error in [
        manager::Error::Closed,
        manager::Error::OwnerCapacity,
        manager::Error::ResponderPortNotAllowed,
    ] {
        let mut calls = 0;
        assert_eq!(
            fresh::<()>(|| {
                calls += 1;
                Err(error)
            }),
            Err(error)
        );
        assert_eq!(calls, 1);
        assert!(
            matches!(cached::<()>(|| { calls += 1; Err(error) }, Instant::now()+Duration::from_secs(1)).await, Err(Error::Listener(e)) if e == error)
        );
        assert_eq!(calls, 2);
    }
}

#[tokio::test]
async fn original_released_port_retries_bind_once_without_leaking_leases() {
    for row in native()["live"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["result"] == "ok")
    {
        let (manager, _) = manager();
        let handle = manager.handle();
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = probe.local_addr().unwrap();
        let mut probe = Some(probe);
        let mut failures = 0;
        let lease = fresh(|| {
            let result = handle.acquire(address);
            if result.is_err() {
                failures += 1;
                if failures == row["failed_attempts"].as_u64().unwrap() {
                    drop(probe.take());
                }
            }
            result
        })
        .unwrap();
        assert_eq!(failures, row["failed_attempts"].as_u64().unwrap());
        assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
        assert_eq!(manager.snapshot().unwrap().bindings.len(), 1);
        assert!(lease.is_live());
        drop(lease);
        manager.shutdown().await;
        drop(TcpListener::bind(address).await.unwrap());
    }
}

#[tokio::test(start_paused = true)]
async fn cached_listener_deadline_and_cancellation_release_admission_and_allow_port_reuse() {
    let (manager, router) = manager();
    let handle = manager.handle();
    let admission = Admission::new(1, 1);
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = probe.local_addr().unwrap();
    let binding = reconnect::Binding {
        chain: [1; 32],
        channel: [2; 32],
    };
    let mut attempt = Box::pin(reconnect::Listener::listen_admitted_until(
        address,
        binding,
        admission.admit_returning().unwrap(),
        &handle,
        &router,
        Instant::now() + Duration::from_secs(5),
    ));
    poll_fn(|cx| {
        assert!(attempt.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(admission.admitted().unwrap(), 1);
    assert!(manager.snapshot().unwrap().bindings.is_empty());
    drop(attempt);
    assert_eq!(admission.admitted().unwrap(), 0);
    let start = Instant::now();
    assert!(matches!(
        reconnect::Listener::listen_admitted_until(
            address,
            binding,
            admission.admit_returning().unwrap(),
            &handle,
            &router,
            start + Duration::from_millis(45)
        )
        .await,
        Err(Error::Timeout)
    ));
    assert_eq!(Instant::now() - start, Duration::from_millis(45));
    assert_eq!(admission.admitted().unwrap(), 0);
    assert_eq!(manager.snapshot().unwrap().owned_leases, 0);
    drop(probe);
    let listener = reconnect::Listener::listen_admitted_until(
        address,
        binding,
        admission.admit_returning().unwrap(),
        &handle,
        &router,
        Instant::now() + Duration::from_secs(1),
    )
    .await
    .unwrap();
    assert_eq!(listener.local_addr(), address);
    assert_eq!(admission.admitted().unwrap(), 1);
    drop(listener);
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
    drop(TcpListener::bind(address).await.unwrap());
}
