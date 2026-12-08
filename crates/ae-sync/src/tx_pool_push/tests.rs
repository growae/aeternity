use super::*;
use crate::{
    observe::reporter::Points,
    routing::Part,
    test_support::{Node, invalid_signature, transaction},
};
use ae_mempool::pool::{Event, Location, PushOutcome};
use std::time::Duration;
use tokio::sync::oneshot;

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("bounded push fixture")
}
async fn until(predicate: impl Fn() -> bool) {
    within(async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
fn counter(store: &registry::Store, outcome: Outcome) -> num_bigint::BigInt {
    let registry::Reading::Values(values) = store
        .get_value(
            &queues::name(Queue::TxPoolPush, outcome, false),
            &Points::One(Part::atom("value")),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(values.len(), 1);
    let Value::Integer(value) = &values[0].1 else {
        panic!()
    };
    value.clone()
}
fn queue() -> jobs::Owner {
    jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            rate: None,
            max_size: Some(1.into()),
            max_time_ms: None,
        },
        Default::default(),
    )
    .unwrap()
}
fn submit(driver: &Driver, jobs: &blocking::Pool, node: &Node, tx: Arc<Signed>) -> Ticket {
    driver
        .submit(
            jobs.reserve(tx.encode().len().saturating_add(128)).unwrap(),
            jobs.executor(),
            node.client(),
            tx,
        )
        .unwrap()
}
#[tokio::test]
async fn received_cache_precedes_queue_and_callback_failure_is_an_accepted_outcome() {
    let node = Node::new();
    let jobs = blocking::Pool::new(1, 3, 64 * 1024).unwrap();
    let queue = queue();
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let mut occupied = Box::pin(handle.ask());
    assert!(
        std::future::poll_fn(|cx| Poll::Ready(occupied.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert_eq!(handle.status().waiting, 1);
    let store = Arc::new(registry::Store::new(Default::default()).unwrap());
    let mut metrics = registry::Owner::spawn(store.clone()).unwrap();
    for outcome in [Outcome::Accepted, Outcome::Rejected] {
        store
            .ensure(
                &queues::name(Queue::TxPoolPush, outcome, false),
                registry::Kind::Counter,
                true,
            )
            .unwrap();
        store
            .ensure_histogram(
                &queues::name(Queue::TxPoolPush, outcome, true),
                &registry::HistogramOptions::default(),
            )
            .unwrap();
    }
    let regulator = Regulator::new(handle.clone());
    let owner = Owner::new(regulator.clone());
    // Factory order: children capture the unbound handle, then outputs binds
    // the one shared registry before either child is launched.
    regulator.bind_registry(metrics.client()).unwrap();
    assert!(matches!(
        regulator.bind_registry(metrics.client()),
        Err(Error::Configuration)
    ));
    let driver = owner.driver();
    let bad = invalid_signature(&transaction());
    assert!(matches!(
        within(submit(&driver, &jobs, &node, bad.clone())).await,
        Err(Error::Regulator(jobs::Error::Rejected))
    ));
    assert_eq!(
        within(submit(&driver, &jobs, &node, bad))
            .await
            .unwrap()
            .outcome,
        PushOutcome::Cached
    );
    assert!(node.db.pool_view().unwrap().members(10).unwrap().is_empty());
    until(|| counter(&store, Outcome::Rejected) == 1.into()).await;
    assert_eq!(counter(&store, Outcome::Accepted), 0.into());
    drop(occupied);
    drop(held);
    let good = transaction();
    assert!(matches!(
        within(submit(&driver, &jobs, &node, good.clone()))
            .await
            .unwrap()
            .outcome,
        PushOutcome::Accepted {
            event: Event::Received,
            inserted: true,
            ..
        }
    ));
    let unsigned = Arc::new(Signed::new(good.transaction().clone(), vec![]));
    assert!(matches!(
        within(submit(&driver, &jobs, &node, unsigned)).await,
        Err(Error::Worker(worker::Error::Service(_)))
    ));
    until(|| counter(&store, Outcome::Accepted) == 2.into()).await;
    assert_eq!(counter(&store, Outcome::Rejected), 1.into());
    for (outcome, allowed) in [
        (Outcome::Rejected, vec![3.into()]),
        (Outcome::Accepted, vec![3.into(), 4.into()]),
    ] {
        let registry::Reading::Values(values) = store
            .get_value(
                &queues::name(Queue::TxPoolPush, outcome, true),
                &Points::One(Part::atom("n")),
            )
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(values.len(), 1);
        let Value::Integer(n) = &values[0].1 else {
            panic!()
        };
        // Native histogram n counts slot-average/min/max values, not updates.
        assert!(allowed.contains(n));
    }
    assert_eq!(
        node.db.pool_view().unwrap().location(good.hash()).unwrap(),
        Location::Pool
    );
    assert_eq!(
        (
            node.client().gossip_cache().stats().unwrap().miss,
            node.client().gossip_cache().stats().unwrap().hit
        ),
        (3.into(), 1.into())
    );
    within(owner.finish(&jobs)).await;
    assert_eq!(handle.status().active, 0);
    assert!(!handle.status().closed);
    jobs.stop();
    jobs.join().await;
    queue.finish().await;
    metrics.finish().await;
    assert!(metrics.client().info().joined);
}

#[tokio::test]
async fn accepted_completion_owns_lease_and_credits_after_observer_drop_or_unread_reply() {
    let jobs = blocking::Pool::new(1, 1, 128).unwrap();
    let queue = queue();
    let handle = queue.handle();
    let owner = Owner::new(Regulator::new(handle.clone()));
    let driver = owner.driver();
    for drop_observer in [true, false] {
        let lease = handle.ask().await.unwrap();
        let (deliver, ready) = oneshot::channel();
        let pending = jobs
            .reserve(128)
            .unwrap()
            .deferred(move |task| {
                let _ = deliver.send(task);
            })
            .unwrap();
        let task = within(ready).await.unwrap();
        let (reply, receipt) = oneshot::channel();
        // Controlled callback receipt exercises the same owned completion path
        // used by actual storage Tickets, without a production storage hook.
        driver.complete(
            &Handle::current(),
            task,
            async move {
                receipt.await.unwrap();
                Err(worker::Error::Disconnected)
            },
            Some(lease),
        );
        let (cancelled, _) = watch::channel(false);
        let mut observer = Some(Ticket {
            pending,
            timeout: None,
            cancelled,
        });
        if drop_observer {
            drop(observer.take());
        }
        assert_eq!(handle.status().active, 1);
        assert!(matches!(jobs.reserve(1), Err(blocking::Error::Busy)));
        assert!(
            tokio::time::timeout(Duration::from_millis(5), jobs.drain())
                .await
                .is_err()
        );
        reply.send(()).unwrap();
        within(jobs.drain()).await;
        assert_eq!(handle.status().active, 0);
        if let Some(observer) = observer {
            assert!(matches!(jobs.reserve(1), Err(blocking::Error::Busy)));
            assert!(matches!(
                within(observer).await,
                Err(Error::Worker(worker::Error::Disconnected))
            ));
        }
        drop(jobs.reserve(128).unwrap());
    }
    within(owner.finish(&jobs)).await;
    jobs.stop();
    jobs.join().await;
    queue.finish().await;
}

#[tokio::test]
async fn queued_cancellation_and_owner_close_preserve_cache_and_shared_queue() {
    let node = Node::new();
    let jobs = blocking::Pool::new(1, 2, 64 * 1024).unwrap();
    let queue = queue();
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let owner = Owner::new(Regulator::new(handle.clone()));
    let driver = owner.driver();
    let waiting = submit(&driver, &jobs, &node, transaction());
    until(|| handle.status().waiting == 1).await;
    // The only blocking thread remains available while the queue waits.
    assert_eq!(within(jobs.submit(1, |_| 7).unwrap()).await.unwrap(), 7);
    drop(waiting);
    until(|| handle.status().waiting == 0).await;
    assert_eq!(
        within(submit(&driver, &jobs, &node, transaction()))
            .await
            .unwrap()
            .outcome,
        PushOutcome::Cached
    );
    let waiting = submit(&driver, &jobs, &node, invalid_signature(&transaction()));
    until(|| handle.status().waiting == 1).await;
    within(owner.finish(&jobs)).await;
    assert!(matches!(within(waiting).await, Err(Error::Cancelled)));
    assert_eq!(handle.status().waiting, 0);
    assert_eq!(handle.status().active, 1);
    assert!(!handle.status().closed);
    assert!(node.db.pool_view().unwrap().members(10).unwrap().is_empty());
    drop(held);
    jobs.stop();
    jobs.join().await;
    queue.finish().await;
}

#[tokio::test]
async fn injected_feedback_handle_shares_actual_received_lease_without_owning_sampler() {
    let node = Node::new();
    let jobs = blocking::Pool::new(1, 2, 64 * 1024).unwrap();
    let queue = jobs::feedback::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            rate: None,
            max_size: Some(1.into()),
            max_time_ms: None,
        },
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let owner = Owner::new(Regulator::with_feedback(handle.clone()));
    let driver = owner.driver();
    let waiting = submit(&driver, &jobs, &node, transaction());
    until(|| handle.status().waiting == 1).await;
    assert!(node.db.pool_view().unwrap().members(10).unwrap().is_empty());
    drop(held);
    assert!(matches!(
        within(waiting).await.unwrap().outcome,
        PushOutcome::Accepted { inserted: true, .. }
    ));
    within(owner.finish(&jobs)).await;
    assert_eq!(handle.status().active, 0);
    assert!(!handle.status().closed);
    jobs.stop();
    jobs.join().await;
    within(queue.finish()).await.unwrap();
}

#[tokio::test]
async fn callback_deadline_excludes_preflight_and_releases_lease_before_receipt_drain() {
    for drop_observer in [false, true] {
        let jobs = blocking::Pool::new(1, 1, 128).unwrap();
        let queue = queue();
        let handle = queue.handle();
        let owner = Owner::new(Regulator::new(handle.clone()));
        let driver = owner.driver();
        let lease = handle.ask().await.unwrap();
        let (deliver, task_ready) = oneshot::channel();
        let pending = jobs
            .reserve(128)
            .unwrap()
            .deferred(move |task| {
                let _ = deliver.send(task);
            })
            .unwrap();
        let task = within(task_ready).await.unwrap();
        // Real bounded blocking work is ready before pausing Tokio's clock.
        tokio::time::pause();
        let (timed_out, timeout) = oneshot::channel();
        let (cancelled, _) = watch::channel(false);
        let mut observer = Some(Ticket {
            pending,
            timeout: Some(timeout),
            cancelled,
        });
        // A controlled caller-side preparation lasts six seconds. No accepted
        // mailbox call exists yet, so no five-second callback timer is running.
        tokio::time::advance(Duration::from_secs(6)).await;
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(Pin::new(observer.as_mut().unwrap()).poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(handle.status().active, 1);
        let (reply, receipt) = oneshot::channel();
        let (entered, started) = oneshot::channel();
        let submitted = Instant::now();
        driver.complete_timed(
            &Handle::current(),
            task,
            async move {
                let _ = entered.send(());
                receipt.await.unwrap();
                Err(worker::Error::Disconnected)
            },
            Some(lease),
            Some((submitted, timed_out)),
        );
        within(started).await.unwrap();
        tokio::time::advance(Duration::from_millis(4999)).await;
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(Pin::new(observer.as_mut().unwrap()).poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(handle.status().active, 1);
        if drop_observer {
            drop(observer.take());
        }
        // One millisecond timer-wheel rounding allowance, no earlier release.
        tokio::time::advance(Duration::from_millis(2)).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while handle.status().active != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "callback timeout owner did not run"
            );
            tokio::task::yield_now().await;
        }
        assert!(Instant::now().duration_since(submitted) <= Duration::from_millis(5001));
        if let Some(observer) = observer.take() {
            assert!(matches!(
                within(observer).await,
                Err(Error::Worker(worker::Error::Timeout))
            ));
        }
        assert!(matches!(jobs.reserve(1), Err(blocking::Error::Busy)));
        let mut drain = std::pin::pin!(jobs.drain());
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(drain.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        let mut finish = std::pin::pin!(owner.finish(&jobs));
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(finish.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert!(!handle.status().closed);
        reply.send(()).unwrap();
        within(drain).await;
        within(finish).await;
        tokio::time::resume();
        drop(jobs.reserve(128).unwrap());
        jobs.stop();
        jobs.join().await;
        queue.finish().await;
    }
}

#[tokio::test]
async fn ready_callback_reply_wins_expired_deadline_and_unread_reply_retains_credits() {
    for pending_once in [false, true] {
        let jobs = blocking::Pool::new(1, 1, 128).unwrap();
        let queue = queue();
        let handle = queue.handle();
        let owner = Owner::new(Regulator::new(handle.clone()));
        let lease = handle.ask().await.unwrap();
        let (deliver, ready) = oneshot::channel();
        let pending = jobs
            .reserve(128)
            .unwrap()
            .deferred(move |task| {
                let _ = deliver.send(task);
            })
            .unwrap();
        let task = within(ready).await.unwrap();
        tokio::time::pause();
        let (timed_out, timeout) = oneshot::channel();
        let (cancelled, _) = watch::channel(false);
        let observer = Ticket {
            pending,
            timeout: Some(timeout),
            cancelled,
        };
        let submitted = Instant::now();
        tokio::time::advance(CALLBACK_TIMEOUT + Duration::from_millis(1)).await;
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = polls.clone();
        owner.driver().complete_timed(
            &Handle::current(),
            task,
            std::future::poll_fn(move |_| {
                let prior = observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if pending_once && prior == 0 {
                    // Timer is already expired. Readiness arrives between its
                    // first receipt poll and the mandatory final ready recheck.
                    Poll::Pending
                } else {
                    Poll::Ready(Err(worker::Error::Disconnected))
                }
            }),
            Some(lease),
            Some((submitted, timed_out)),
        );
        within(jobs.drain()).await;
        assert_eq!(
            polls.load(std::sync::atomic::Ordering::SeqCst),
            if pending_once { 2 } else { 1 }
        );
        assert_eq!(handle.status().active, 0);
        assert!(matches!(jobs.reserve(1), Err(blocking::Error::Busy)));
        assert!(matches!(
            within(observer).await,
            Err(Error::Worker(worker::Error::Disconnected))
        ));
        drop(jobs.reserve(128).unwrap());
        within(owner.finish(&jobs)).await;
        tokio::time::resume();
        jobs.stop();
        jobs.join().await;
        queue.finish().await;
    }
}

#[tokio::test]
async fn registry_generation_fences_stale_bind_and_clear_without_moving_prior_outcomes() {
    fn metrics() -> (Arc<registry::Store>, registry::Owner) {
        let store = Arc::new(registry::Store::new(Default::default()).unwrap());
        let owner = registry::Owner::spawn(store.clone()).unwrap();
        for outcome in [Outcome::Accepted, Outcome::Rejected] {
            store
                .ensure(
                    &queues::name(Queue::TxPoolPush, outcome, false),
                    registry::Kind::Counter,
                    true,
                )
                .unwrap();
            store
                .ensure_histogram(
                    &queues::name(Queue::TxPoolPush, outcome, true),
                    &registry::HistogramOptions::default(),
                )
                .unwrap();
        }
        (store, owner)
    }
    let (old_store, mut old_metrics) = metrics();
    let (new_store, mut new_metrics) = metrics();
    let queue = queue();
    let handle = queue.handle();
    let regulator = Regulator::new(handle.clone());
    let captured = regulator.clone();
    let old_binding = regulator.registry_binding().unwrap();
    old_binding.bind(Some(old_metrics.client())).unwrap();
    // Native acceptance was logged before this callback began. Its still-held
    // lease is neither replayed nor reassigned by an output-owner replacement.
    let accepted = captured.ask().await.unwrap();
    assert_eq!(counter(&old_store, Outcome::Accepted), 1.into());
    assert_eq!(handle.status().active, 1);
    let replacement = regulator.registry_binding().unwrap();
    replacement.bind(Some(new_metrics.client())).unwrap();
    assert!(matches!(old_binding.bind(None), Err(Error::Configuration)));
    assert!(matches!(
        old_binding.bind(Some(old_metrics.client())),
        Err(Error::Configuration)
    ));
    drop(old_binding);
    let mut next = std::pin::pin!(captured.ask());
    assert!(
        std::future::poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert_eq!(handle.status().waiting, 1);
    assert_eq!(counter(&new_store, Outcome::Accepted), 0.into());
    drop(accepted);
    let next = within(next).await.unwrap();
    assert_eq!(counter(&new_store, Outcome::Accepted), 1.into());
    assert_eq!(counter(&old_store, Outcome::Accepted), 1.into());
    assert_eq!(counter(&old_store, Outcome::Rejected), 0.into());
    assert_eq!(counter(&new_store, Outcome::Rejected), 0.into());
    drop(next);
    // A new generation with no metrics explicitly clears the old binding.
    let absent = regulator.registry_binding().unwrap();
    absent.bind(None).unwrap();
    drop(replacement);
    drop(captured.ask().await.unwrap());
    assert_eq!(counter(&new_store, Outcome::Accepted), 1.into());
    assert_eq!(counter(&old_store, Outcome::Accepted), 1.into());
    assert_eq!(handle.status().active, 0);
    assert_eq!(handle.status().waiting, 0);
    assert!(!handle.status().closed);
    drop(absent);
    queue.finish().await;
    old_metrics.finish().await;
    new_metrics.finish().await;
    assert!(old_metrics.client().info().joined && new_metrics.client().info().joined);
}
