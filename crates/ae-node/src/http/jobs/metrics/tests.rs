use super::*;
use ae_sync::{observe::reporter::Points, routing::Part};
use std::{cell::Cell, sync::Arc, task::Poll, time::Duration};

macro_rules! poll {
    ($future:expr) => {
        std::future::poll_fn(|cx| Poll::Ready(std::future::Future::poll($future, cx))).await
    };
}
fn registry() -> (Arc<registry::Store>, registry::Owner, registry::Client) {
    let store = Arc::new(registry::Store::new(Default::default()).unwrap());
    let owner = registry::Owner::spawn(store.clone()).unwrap();
    install(&store);
    let client = owner.client();
    (store, owner, client)
}
fn value(
    client: &registry::Client,
    queue: Queue,
    outcome: Outcome,
    wait: bool,
    point: &str,
) -> Value {
    let registry::Reading::Values(mut values) = client
        .get_value(&name(queue, outcome, wait), &Points::One(Part::atom(point)))
        .unwrap()
    else {
        panic!("enabled queue metric")
    };
    assert_eq!(values.len(), 1);
    values.remove(0).1
}
fn counter(client: &registry::Client, queue: Queue, outcome: Outcome) -> Value {
    value(client, queue, outcome, false, "value")
}
fn policy() -> jobs::Policy {
    jobs::Policy {
        counter: Some(1.into()),
        max_size: Some(1.into()),
        ..Default::default()
    }
}
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .unwrap()
}

#[tokio::test]
async fn actual_http_queue_outcomes_keep_signed_wait_order_and_cancellation_boundaries() {
    let (store, mut registry, client) = registry();
    assert_eq!(store.histogram_usage().workers, 16);
    let owner = jobs::Owner::new(policy(), Default::default()).unwrap();
    let handle = owner.handle();
    let binding = Binding {
        client: client.clone(),
        queue: Queue::Read,
    };
    let clock = Cell::new(1_000_000i128);
    let mut attempted = vec![];
    let first = within(observe(
        &handle,
        || {
            let old = clock.get();
            clock.set(876_543);
            old
        },
        |outcome, wait| {
            publish(Queue::Read, outcome, wait, |name, value| {
                attempted.push((name.clone(), value.clone()));
                client.update(name, value)
            });
        },
    ))
    .await
    .unwrap();
    assert_eq!(
        attempted,
        vec![
            (
                name(Queue::Read, Outcome::Accepted, true),
                Value::Integer((-123_457).into())
            ),
            (
                name(Queue::Read, Outcome::Accepted, false),
                Value::Integer(1.into())
            ),
        ]
    );
    assert_eq!(
        counter(&client, Queue::Read, Outcome::Accepted),
        Value::Integer(1.into())
    );
    assert_eq!(
        value(&client, Queue::Read, Outcome::Accepted, true, "min"),
        Value::Integer((-123_457).into())
    );
    let mut queued = Box::pin(ask(&handle, Some(&binding)));
    assert!(poll!(queued.as_mut()).is_pending());
    assert!(matches!(
        within(ask(&handle, Some(&binding))).await,
        Err(jobs::Error::Rejected)
    ));
    assert_eq!(
        counter(&client, Queue::Read, Outcome::Rejected),
        Value::Integer(1.into())
    );
    // Native default slot histograms count the slot mean plus min/max.
    // One observation therefore has n=3; the outcome counter above stays 1.
    assert_eq!(
        value(&client, Queue::Read, Outcome::Rejected, true, "n"),
        Value::Integer(3.into())
    );
    drop(queued);
    assert_eq!(handle.status().waiting, 0);
    // A callback that returns an error is still an accepted job. Recording was
    // already complete before the callback obtained this unchanged lease.
    let callback = || {
        drop(first);
        Err::<(), _>("ordinary callback result")
    };
    assert_eq!(callback(), Err("ordinary callback result"));
    assert_eq!(
        counter(&client, Queue::Read, Outcome::Accepted),
        Value::Integer(1.into())
    );
    assert_eq!(
        counter(&client, Queue::Read, Outcome::Rejected),
        Value::Integer(1.into())
    );
    // Native WS/GC use raw asks. The shared queue engine emits no metrics.
    drop(within(handle.ask()).await.unwrap());
    assert_eq!(
        counter(&client, Queue::Read, Outcome::Accepted),
        Value::Integer(1.into())
    );
    let mut expiring_policy = policy();
    expiring_policy.max_time_ms = Some(10.into());
    let expiring = jobs::Owner::new(expiring_policy, Default::default()).unwrap();
    let expiry_handle = expiring.handle();
    let lease = within(ask(&expiry_handle, Some(&binding))).await.unwrap();
    tokio::time::pause();
    let mut expiry = Box::pin(ask(&expiry_handle, Some(&binding)));
    assert!(poll!(expiry.as_mut()).is_pending());
    // Cross the strict 10ms expiry with room for the millisecond timer wheel.
    tokio::time::advance(Duration::from_millis(12)).await;
    assert!(matches!(within(expiry).await, Err(jobs::Error::Timeout)));
    tokio::time::resume();
    assert_eq!(
        counter(&client, Queue::Read, Outcome::Accepted),
        Value::Integer(2.into())
    );
    assert_eq!(
        counter(&client, Queue::Read, Outcome::Rejected),
        Value::Integer(2.into())
    );
    drop(lease);
    within(expiring.shutdown()).await;
    within(owner.shutdown()).await;
    within(registry.finish()).await;
    assert!(client.info().joined);
    assert_eq!(store.histogram_usage().workers, 0);
}

#[tokio::test]
async fn metric_refusals_and_local_limits_do_not_change_http_queue_results_or_leases() {
    let (store, mut registry, client) = registry();
    let binding = Binding {
        client: client.clone(),
        queue: Queue::Update,
    };
    within(
        client
            .delete(&name(Queue::Update, Outcome::Accepted, true))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        client.get_value(
            &name(Queue::Update, Outcome::Accepted, true),
            &Points::One(Part::atom("n"))
        ),
        Err(registry::Error::NotFound)
    );
    let owner = jobs::Owner::new(
        policy(),
        jobs::Limits {
            waiting: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let handle = owner.handle();
    let lease = within(ask(&handle, Some(&binding))).await.unwrap();
    // First update actually returns NotFound; the separate counter still runs.
    assert_eq!(
        counter(&client, Queue::Update, Outcome::Accepted),
        Value::Integer(1.into())
    );
    assert_eq!(handle.status().active, 1);
    install(&store);
    assert_eq!(
        counter(&client, Queue::Update, Outcome::Accepted),
        Value::Integer(1.into())
    );
    assert_eq!(
        store.histogram_usage().workers,
        16,
        "ensure does not duplicate existing probes"
    );
    client.set_global_enabled(false).unwrap();
    drop(lease);
    let unchanged = within(ask(&handle, Some(&binding))).await.unwrap();
    client.set_global_enabled(true).unwrap();
    assert_eq!(
        counter(&client, Queue::Update, Outcome::Accepted),
        Value::Integer(1.into())
    );
    drop(unchanged);
    // A local waiting capacity has no asserted native error counterpart.
    let local = jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            max_size: None,
            ..Default::default()
        },
        jobs::Limits {
            waiting: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let local_handle = local.handle();
    let local_lease = within(ask(&local_handle, Some(&binding))).await.unwrap();
    let mut queued = Box::pin(ask(&local_handle, Some(&binding)));
    assert!(poll!(queued.as_mut()).is_pending());
    assert!(matches!(
        within(ask(&local_handle, Some(&binding))).await,
        Err(jobs::Error::Capacity)
    ));
    assert_eq!(
        counter(&client, Queue::Update, Outcome::Rejected),
        Value::Integer(0.into())
    );
    local.close();
    assert!(matches!(queued.await, Err(jobs::Error::Closed)));
    assert_eq!(
        counter(&client, Queue::Update, Outcome::Rejected),
        Value::Integer(0.into())
    );
    assert_eq!(
        value(&client, Queue::Update, Outcome::Rejected, true, "n"),
        Value::Integer(0.into())
    );
    drop(local_lease);
    within(local.shutdown()).await;
    within(registry.finish()).await;
    assert!(client.info().joined);
    let after_close = within(ask(&handle, Some(&binding))).await.unwrap();
    assert_eq!(
        handle.status().active,
        1,
        "closed metric registry cannot refuse a job"
    );
    drop(after_close);
    within(owner.shutdown()).await;
    assert_eq!(handle.status().active, 0);
    assert_eq!(store.histogram_usage().workers, 0);
}
