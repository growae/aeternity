use super::*;
use crate::test_support::{Node, transaction, within};
use std::{future::Future, task::Poll, time::Duration};
async fn once<F: Future>(mut future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}
async fn spin(predicate: impl Fn() -> bool) {
    for _ in 0..256 {
        if predicate() {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert!(predicate(), "bounded local task barrier");
}
#[test]
fn pure_owner_validation_requires_no_runtime_and_rejects_before_start() {
    assert!(tokio::runtime::Handle::try_current().is_err());
    Config::default().validate().unwrap();
    let mut config = Config {
        pending_samples: 0,
        ..Default::default()
    };
    assert_eq!(
        config.validate(),
        Err(Error::Sampler(sampler::Error::Configuration))
    );
    config = Config::default();
    config.policy.rate = None;
    config
        .feedback
        .rate_modifiers
        .push((b"mempool.size".to_vec().into(), 1.into()));
    assert_eq!(
        config.validate(),
        Err(Error::Feedback(feedback::Error::Queue(
            jobs::Error::Configuration
        )))
    );
    config = Config::default();
    config.limits.waiting = 0;
    assert_eq!(
        config.validate(),
        Err(Error::Feedback(feedback::Error::Queue(
            jobs::Error::Configuration
        )))
    );
    config = Config::default();
    config.feedback.bounds.entries = 1;
    assert!(config.validate().is_err());
    assert!(tokio::runtime::Handle::try_current().is_err());
}
#[tokio::test]
async fn current_info_counts_survive_visibility_changes_and_use_replacement() {
    use sampler::Source;
    let mut node = Node::new();
    let (binding_owner, binding) = bindings::Owner::new(&node.db);
    let mut source = CurrentPool(binding.clone());
    assert_eq!(source.sample().unwrap(), sampler::Size::default());
    let old = node.client();
    binding_owner.install(bindings::Pool::new(old.clone()), 1);
    within(old.force_push(transaction()).unwrap())
        .await
        .unwrap();
    assert_eq!(
        source.sample().unwrap(),
        sampler::Size {
            not_visited: Some(1),
            visited: Some(0)
        }
    );
    within(
        old.candidate(1_000_000, Default::default(), Default::default())
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        source.sample().unwrap(),
        sampler::Size {
            not_visited: Some(0),
            visited: Some(1)
        }
    );
    assert!(
        within(
            old.push(transaction(), ae_mempool::pool::Event::Created, false)
                .unwrap()
        )
        .await
        .is_err()
    );
    assert!(
        old.info().last_error.is_some(),
        "ordinary duplicate records a policy result"
    );
    let expected = old.info().pool;
    assert_eq!(expected.active + expected.visited, 1);
    let expected = sampler::Size {
        not_visited: Some(expected.active),
        visited: Some(expected.visited),
    };
    assert_eq!(source.sample().unwrap(), expected);
    binding_owner.withdraw();
    assert!(binding.current().is_none());
    assert_eq!(
        source.sample().unwrap(),
        expected,
        "intake visibility is not table absence"
    );
    let (closed_owner, closed_binding) = bindings::Owner::new(&node.db);
    closed_owner.install(bindings::Pool::new(old.clone()), 1);
    closed_owner.close();
    assert!(closed_binding.is_closed());
    assert_eq!(
        CurrentPool(closed_binding).sample().unwrap(),
        expected,
        "closed binding retains the running selected client"
    );
    node.stop_worker();
    assert!(!old.info().running);
    assert_eq!(source.sample().unwrap(), sampler::Size::default());
    // A fresh publication on the same binding replaces the selected owner.
    let worker = ae_storage::pool::worker::Worker::spawn(
        node.db.clone(),
        ae_protocol::NetworkProfile::mainnet(),
        Default::default(),
        ae_storage::pool::worker::Settings {
            origins_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    let replacement = worker.client();
    binding_owner.install(bindings::Pool::new(replacement.clone()), 2);
    let info = replacement.info();
    assert_eq!(
        source.sample().unwrap(),
        sampler::Size {
            not_visited: Some(info.pool.active),
            visited: Some(info.pool.visited)
        }
    );
    assert!(!old.same_worker(&replacement));
    worker.shutdown().unwrap();
}
#[tokio::test]
async fn fixed_sampler_changes_shared_gate_and_cancelled_finish_retains_all_joins() {
    let node = Node::new();
    let binding = bindings::Admission::fixed(&node.db, node.client());
    let mut config = Config::default();
    config.policy.counter = Some(2.into());
    config.feedback.counter_modifiers = vec![(b"mempool.size".to_vec().into(), 50.into())];
    config.thresholds = vec![(0.into(), 1.into())];
    tokio::time::pause();
    let mut owner = Owner::new(binding, config).unwrap();
    owner.start().unwrap();
    let queue = owner.handle();
    let a = queue.ask().await.unwrap();
    let b = queue.ask().await.unwrap();
    assert_eq!(owner.status().sampler.unwrap().samples, 0);
    // Cross the millisecond timer-wheel rounding boundary without changing the period.
    tokio::time::advance(Duration::from_millis(10_002)).await;
    spin(|| owner.status().sampler.unwrap().reports == 1).await;
    let status = owner.status().sampler.unwrap();
    assert_eq!(
        (status.samples, status.successful, status.history_len),
        (1, 1, 1)
    );
    assert_eq!(status.latest, Some(0.into()));
    assert_eq!(status.level, 1.into());
    assert_eq!(
        queue.status().active,
        2,
        "lowered counter never revokes leases"
    );
    let mut waiting = Box::pin(queue.ask());
    assert!(once(waiting.as_mut()).await.is_pending());
    drop(a);
    assert!(once(waiting.as_mut()).await.is_pending());
    drop(b);
    let granted = waiting.await.unwrap();
    owner.stop_sampling().await.unwrap();
    let mut finish = Box::pin(owner.finish());
    assert!(once(finish.as_mut()).await.is_pending());
    drop(finish);
    assert!(queue.status().closed);
    assert_eq!(queue.status().active, 1);
    assert!(
        owner.status().sampler.unwrap().joined,
        "sampler joined before active queue lease finishes"
    );
    drop(granted);
    owner.finish().await.unwrap();
    assert_eq!(
        queue.status(),
        jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
    assert!(owner.status().sampler.unwrap().joined);
    tokio::time::resume();
}

#[tokio::test]
async fn cpu_only_configuration_stays_inert_under_the_default_mempool_sampler() {
    let node = Node::new();
    let binding = bindings::Admission::fixed(&node.db, node.client());
    let config = Config {
        policy: jobs::Policy {
            counter: Some(2.into()),
            ..Config::default().policy
        },
        feedback: feedback::IndicatorSettings {
            counter_modifiers: vec![(jobs::scalar::Indicator::Cpu, 50.into())],
            ..Default::default()
        },
        thresholds: vec![(0.into(), 1.into())],
        ..Config::default()
    };
    let mut owner = Owner::new(binding, config).unwrap();
    owner.start().unwrap();
    owner.sampler.as_ref().unwrap().handle().trigger().unwrap();
    spin(|| owner.status().sampler.as_ref().unwrap().reports == 1).await;
    let status = owner.status().sampler.unwrap();
    assert_eq!(
        (status.samples, status.successful, status.history_len),
        (1, 1, 1)
    );
    assert_eq!(status.latest, Some(0.into()));
    assert_eq!(status.level, 1.into());
    let queue = owner.handle();
    let a = queue.ask().await.unwrap();
    let b = queue.ask().await.unwrap();
    assert_eq!(
        queue.status().active,
        2,
        "mempool report never becomes an atom cpu update"
    );
    owner.stop_sampling().await.unwrap();
    let mut finish = Box::pin(owner.finish());
    assert!(once(finish.as_mut()).await.is_pending());
    drop(a);
    drop(b);
    finish.await.unwrap();
    assert!(owner.status().sampler.unwrap().joined);
    assert!(queue.status().closed);
}
