use super::*;
use std::{
    cell::{Cell, RefCell},
    future::{Future, poll_fn},
    task::Poll,
};

async fn pending<F: Future>(mut f: std::pin::Pin<&mut F>) {
    assert!(
        poll_fn(|cx| Poll::Ready(f.as_mut().poll(cx)))
            .await
            .is_pending()
    );
}

#[tokio::test(start_paused = true)]
async fn native_delay_precedes_queue_timing_and_continuation_retains_one_lease() {
    let owner = jobs::Owner::new(default_policy(), Default::default()).unwrap();
    let handle = owner.handle();
    let clock_calls = Cell::new(0);
    let results = RefCell::new(Vec::new());
    let now = || {
        let n = clock_calls.get();
        clock_calls.set(n + 1);
        100 - i128::from(n) * 7
    };
    let record = |outcome, wait| results.borrow_mut().push((outcome, wait));
    let mut next = Box::pin(delayed(&handle, now, record));
    pending(next.as_mut()).await;
    tokio::time::advance(Duration::from_millis(4999)).await;
    pending(next.as_mut()).await;
    assert_eq!(clock_calls.get(), 0);
    assert_eq!((handle.status().active, handle.status().waiting), (0, 0));
    // Cross the exact five-second delay with one millisecond of timer-wheel allowance.
    tokio::time::advance(Duration::from_millis(2)).await;
    let lease = next.await.unwrap();
    assert_eq!(*results.borrow(), vec![(Outcome::Accepted, -7)]);
    assert_eq!(clock_calls.get(), 2);
    for _ in 0..2 {
        tokio::task::yield_now().await;
        assert_eq!(handle.status().active, 1);
        assert_eq!(results.borrow().len(), 1);
    }
    // The next native break returns the old callback before replacement delay.
    drop(lease);
    let mut replacement = Box::pin(delayed(&handle, now, record));
    pending(replacement.as_mut()).await;
    assert_eq!(handle.status().active, 0);
    assert_eq!(clock_calls.get(), 2);
    drop(replacement);
    assert_eq!(results.borrow().len(), 1);
    owner.finish().await;
    assert!(handle.status().closed);
}

#[tokio::test(start_paused = true)]
async fn delayed_outcomes_preserve_native_order_and_exclude_local_cancellation() {
    let owner = jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            max_time_ms: Some(10.into()),
            ..default_policy()
        },
        Default::default(),
    )
    .unwrap();
    let handle = owner.handle();
    let calls = RefCell::new(Vec::new());
    let clock = Cell::new(9i128);
    let record = |outcome, wait| {
        publish(outcome, wait, |name, value| {
            calls.borrow_mut().push((name.clone(), value.clone()));
            // A refused histogram update must not suppress the following counter.
            Err(registry::Error::Busy)
        })
    };
    let lease = observe(
        &handle,
        || {
            let n = clock.get();
            clock.set(n - 5);
            n
        },
        record,
    )
    .await
    .unwrap();
    assert_eq!(
        *calls.borrow(),
        vec![
            (
                queues::name(Queue::SyncTasks, Outcome::Accepted, true),
                Value::Integer((-5).into())
            ),
            (
                queues::name(Queue::SyncTasks, Outcome::Accepted, false),
                Value::Integer(1.into())
            ),
        ]
    );
    let cancelled = Cell::new(false);
    let mut waiter = Box::pin(observe(&handle, || 0, |_, _| cancelled.set(true)));
    pending(waiter.as_mut()).await;
    calls.borrow_mut().clear();
    assert!(matches!(
        observe(&handle, || 0, record).await,
        Err(jobs::Error::Rejected)
    ));
    assert_eq!(
        calls.borrow()[0].0,
        queues::name(Queue::SyncTasks, Outcome::Rejected, true)
    );
    assert_eq!(
        calls.borrow()[1].0,
        queues::name(Queue::SyncTasks, Outcome::Rejected, false)
    );
    drop(waiter);
    assert!(!cancelled.get());
    assert_eq!(handle.status().waiting, 0);
    calls.borrow_mut().clear();
    let mut expiry = Box::pin(observe(&handle, || 0, record));
    pending(expiry.as_mut()).await;
    tokio::time::advance(Duration::from_millis(10)).await;
    pending(expiry.as_mut()).await; // Native expiry is strictly greater than max_time.
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(matches!(expiry.await, Err(jobs::Error::Timeout)));
    assert_eq!(calls.borrow().len(), 2);
    assert_eq!(
        calls.borrow()[1].0,
        queues::name(Queue::SyncTasks, Outcome::Rejected, false)
    );
    let completed = calls.borrow().clone();
    owner.close();
    assert!(matches!(
        observe(&handle, || 0, record).await,
        Err(jobs::Error::Closed)
    ));
    assert_eq!(*calls.borrow(), completed);
    drop(lease);
    owner.finish().await;
    assert_eq!(handle.status().active, 0);

    let owner = jobs::Owner::new(
        default_policy(),
        jobs::Limits {
            waiting: 1,
            active: 1,
        },
    )
    .unwrap();
    let handle = owner.handle();
    let lease = handle.ask().await.unwrap();
    let mut waiter = Box::pin(handle.ask());
    pending(waiter.as_mut()).await;
    assert!(matches!(
        observe(&handle, || 0, record).await,
        Err(jobs::Error::Capacity)
    ));
    assert_eq!(*calls.borrow(), completed);
    drop(waiter);
    drop(lease);
    owner.finish().await;
}

#[tokio::test]
async fn raw_admission_and_closed_owner_do_not_manufacture_queue_outcomes() {
    use crate::{observe::reporter::Points, routing::Part};
    let store = Arc::new(registry::Store::new(Default::default()).unwrap());
    let mut metrics = registry::Owner::spawn(store.clone()).unwrap();
    for outcome in [Outcome::Accepted, Outcome::Rejected] {
        store
            .ensure(
                &queues::name(Queue::SyncTasks, outcome, false),
                registry::Kind::Counter,
                true,
            )
            .unwrap();
    }
    let owner = jobs::Owner::new(default_policy(), Default::default()).unwrap();
    let regulator = Regulator::new(owner.handle())
        .with_registry(metrics.client())
        .unwrap();
    let lease = regulator.raw().await.unwrap();
    let mut joined = Box::pin(owner.finish());
    pending(joined.as_mut()).await;
    assert!(regulator.handle().status().closed);
    assert_eq!(regulator.handle().status().active, 1);
    assert!(matches!(
        regulator.raw().await,
        Err(super::super::Error::Regulator(jobs::Error::Closed))
    ));
    drop(lease);
    joined.await;
    for outcome in [Outcome::Accepted, Outcome::Rejected] {
        assert_eq!(
            store
                .get_value(
                    &queues::name(Queue::SyncTasks, outcome, false),
                    &Points::One(Part::atom("value"))
                )
                .unwrap(),
            registry::Reading::Values(vec![(Part::atom("value"), Value::Integer(0.into()))])
        );
    }
    metrics.client().shutdown();
    metrics.finish().await;
    assert!(metrics.client().info().joined);
}
