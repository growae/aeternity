use super::*;
use crate::configuration::{
    Configuration,
    resolution::{Context, Directories},
};
use serde_json::{Value, json};
use std::task::Poll;

macro_rules! poll {
    ($future:expr) => {
        std::future::poll_fn(|cx| Poll::Ready(std::future::Future::poll($future, cx))).await
    };
}

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_websocket_jobs.json"
    ))
    .unwrap()
}
#[test]
fn native_queue_configuration_and_rate_counter_timeout_vectors() {
    let data = fixture();
    let context = Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    assert_eq!(data["policy"].as_array().unwrap().len(), 69);
    for row in data["policy"].as_array().unwrap() {
        let config = Configuration::from_value(json!({
            "regulators":{"sc_ws_handlers":row["user"]}
        }))
        .unwrap();
        let policy = Policy::resolve(&config.resolve(&context).unwrap()).unwrap();
        let actual = [
            policy.counter,
            policy.rate,
            policy.max_size,
            policy.max_time_ms,
        ];
        for (actual, expected) in actual.iter().zip(row["output"].as_array().unwrap()) {
            assert_eq!(
                actual.clone().unwrap_or_default().to_string(),
                expected.to_string(),
                "{row}"
            );
        }
    }
    for row in data["rate"].as_array().unwrap() {
        let rate = row[0].as_f64().unwrap();
        let elapsed = row[1].as_i64().unwrap();
        assert_eq!(
            rate_quota(1000.0 / rate, (elapsed >= 0).then_some(elapsed as u64)),
            row[2].as_u64().unwrap() as usize,
            "{row}"
        );
    }
    for row in data["counter"].as_array().unwrap() {
        let limit = row[0].as_i64().unwrap();
        let active = row[1].as_u64().unwrap() as usize;
        assert_eq!(
            bound(&Some(limit.into())).saturating_sub(active),
            row[2].as_u64().unwrap() as usize,
            "{row}"
        );
    }
    for row in data["expired"].as_array().unwrap() {
        assert_eq!(
            expired(
                row[0].as_u64().unwrap(),
                row[1].as_u64().unwrap(),
                row[2].as_i64().unwrap()
            ),
            row[3] == 1,
            "{row}"
        );
    }
}

#[tokio::test]
async fn defaults_bound_ten_initializations_and_five_waiters_in_fifo_order() {
    let owner = Owner::new(Policy::default(), Limits::default()).unwrap();
    let handle = owner.handle();
    let mut active = Vec::new();
    for _ in 0..10 {
        active.push(handle.ask().await.unwrap());
    }
    let mut waiting = (0..5).map(|_| Box::pin(handle.ask())).collect::<Vec<_>>();
    for ask in &mut waiting {
        assert!(poll!(ask.as_mut()).is_pending());
    }
    assert_eq!(
        handle.status(),
        Status {
            active: 10,
            waiting: 5,
            closed: false
        }
    );
    assert!(matches!(handle.ask().await, Err(Error::Rejected)));
    drop(active.pop());
    assert_eq!(handle.status().active, 10, "granted before waiter resumes");
    assert!(poll!(waiting[1].as_mut()).is_pending());
    drop(waiting.remove(0).await.unwrap());
    assert_eq!(handle.status().waiting, 3);
    // Drop a granted future before its caller polls the receipt.
    drop(waiting.remove(0));
    assert_eq!(handle.status().waiting, 2);
    drop(waiting);
    drop(active);
    assert_eq!(handle.status().active, 0);
    assert_eq!(handle.status().waiting, 0);
    owner.shutdown().await;
}

#[tokio::test]
async fn queued_cancellation_returns_capacity_and_shutdown_waits_for_live_leases() {
    let owner = Owner::new(
        Policy {
            counter: Some(1.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    let handle = owner.handle();
    let lease = handle.ask().await.unwrap();
    let mut waiting = Box::pin(handle.ask());
    assert!(poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    assert_eq!(handle.status().waiting, 0);
    let mut waiting = Box::pin(handle.ask());
    assert!(poll!(waiting.as_mut()).is_pending());
    let mut stopped = Box::pin(owner.shutdown());
    assert!(poll!(stopped.as_mut()).is_pending());
    assert!(matches!(waiting.await, Err(Error::Closed)));
    assert!(matches!(handle.ask().await, Err(Error::Closed)));
    assert_eq!(handle.status().active, 1);
    drop(lease);
    stopped.await;
    assert_eq!(
        handle.status(),
        Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
}

#[tokio::test]
async fn dropping_owner_closes_handles_and_unpolled_grants_do_not_leak() {
    let owner = Owner::new(
        Policy {
            counter: Some(1.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    let handle = owner.handle();
    let lease = handle.ask().await.unwrap();
    let mut waiter = Box::pin(handle.ask());
    assert!(poll!(waiter.as_mut()).is_pending());
    drop(lease);
    assert_eq!(handle.status().active, 1);
    drop(owner);
    assert!(matches!(waiter.await, Err(Error::Closed)));
    assert_eq!(handle.status().active, 0);
}

#[tokio::test]
async fn native_unlimited_queue_still_respects_separate_local_budgets() {
    let owner = Owner::new(
        Policy {
            counter: None,
            rate: None,
            max_size: None,
            max_time_ms: None,
        },
        Limits {
            active: 1,
            waiting: 2,
        },
    )
    .unwrap();
    let handle = owner.handle();
    let lease = handle.ask().await.unwrap();
    let mut one = Box::pin(handle.ask());
    let mut two = Box::pin(handle.ask());
    assert!(poll!(one.as_mut()).is_pending());
    assert!(poll!(two.as_mut()).is_pending());
    assert!(matches!(handle.ask().await, Err(Error::Capacity)));
    drop(one);
    let mut three = Box::pin(handle.ask());
    assert!(poll!(three.as_mut()).is_pending());
    drop(lease);
    assert!(poll!(three.as_mut()).is_pending());
    drop(two.await.unwrap());
    drop(three.await.unwrap());
    owner.shutdown().await;
}

#[tokio::test]
async fn rate_timer_wakes_without_release_and_depleted_counter_still_expires() {
    let owner = Owner::new(
        Policy {
            counter: None,
            rate: Some(20.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    let handle = owner.handle();
    let first = handle.ask().await.unwrap();
    let started = Instant::now();
    let second = tokio::time::timeout(Duration::from_secs(2), handle.ask())
        .await
        .unwrap()
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(40));
    assert_eq!(handle.status().active, 2);
    drop((first, second));
    owner.shutdown().await;

    let owner = Owner::new(
        Policy {
            counter: Some(1.into()),
            max_time_ms: Some(10.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    let handle = owner.handle();
    let first = handle.ask().await.unwrap();
    let started = Instant::now();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), handle.ask())
            .await
            .unwrap(),
        Err(Error::Timeout)
    ));
    assert!(started.elapsed() >= Duration::from_millis(10));
    assert_eq!(handle.status().waiting, 0);
    assert_eq!(handle.status().active, 1);
    drop(first);
    owner.shutdown().await;
}

#[test]
fn accumulated_rate_credits_dispatch_fifo_burst_and_reset_fraction() {
    let owner = Owner::new(
        Policy {
            counter: Some(2.into()),
            rate: Some(3.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    let mut state = owner.0.state.lock().unwrap();
    let entries = (0..4)
        .map(|_| {
            Arc::new(Entry {
                state: AtomicU8::new(WAITING),
                since: 0,
            })
        })
        .collect::<Vec<_>>();
    state.queue.extend(entries.iter().cloned());
    assert!(state.pump(0, owner.0.limits));
    assert_eq!(state.active, 1);
    assert!(!state.pump(333_333, owner.0.limits));
    assert!(state.pump(333_334, owner.0.limits));
    assert_eq!(state.active, 2);
    state.active = 0;
    assert!(state.pump(1_333_334, owner.0.limits));
    assert_eq!(state.active, 2);
    assert!(state.queue.is_empty());
    assert!(
        entries
            .iter()
            .all(|e| e.state.load(Ordering::Relaxed) == ACTIVE)
    );
    assert_eq!(rate_quota(state.interval_ms.unwrap(), Some(333_333)), 0);
    drop(state);
}

#[tokio::test]
async fn signed_native_limits_and_expired_grants_are_not_silently_unlimited() {
    let owner = Owner::new(
        Policy {
            max_size: Some((-1).into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    assert!(matches!(owner.handle().ask().await, Err(Error::Rejected)));
    let owner = Owner::new(
        Policy {
            max_time_ms: Some((-1).into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    assert!(matches!(owner.handle().ask().await, Err(Error::Timeout)));
    let owner = Owner::new(
        Policy {
            counter: Some((-1).into()),
            max_time_ms: Some(1.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    assert!(matches!(owner.handle().ask().await, Err(Error::Timeout)));
    let owner = Owner::new(
        Policy {
            rate: Some((-1).into()),
            max_time_ms: Some(1.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    assert!(matches!(owner.handle().ask().await, Err(Error::Timeout)));
    let owner = Owner::new(Default::default(), Default::default()).unwrap();
    let handle = owner.handle();
    let mut unpolled = Box::pin(handle.ask());
    assert!(matches!(poll!(unpolled.as_mut()), Poll::Ready(Ok(_))));
    assert_eq!(handle.status().active, 0);
}
