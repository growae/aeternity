use crate::{
    configuration::{
        Configuration,
        resolution::{Context, Directories},
    },
    runtime::{Automatic, Settings},
};
use ae_sync::{
    jobs::{self, Limits, feedback},
    tx_pool_feedback::Config,
};
use futures_util::FutureExt;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

fn input(queue: Value) -> Configuration {
    Configuration::from_value(json!({"regulators":{"tx_pool_push":queue}})).unwrap()
}

fn managed(input: &Configuration, limits: Limits) -> Config {
    let context = Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let mut node = Automatic {
        config: Default::default(),
        clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
    };
    node.config.workers.tx_pool_push = Some(Config {
        limits,
        ..Config::default()
    });
    let mut settings = Settings::OnDemandAutomatic(Box::new(node));
    settings
        .configure_pool_sampler(&input.resolve(&context).unwrap(), None)
        .unwrap();
    let Settings::OnDemandAutomatic(node) = settings else {
        unreachable!()
    };
    node.config.workers.tx_pool_push.unwrap()
}

fn owner(config: Config) -> feedback::Owner {
    feedback::Owner::with_indicators(config.policy, config.limits, config.feedback).unwrap()
}

#[test]
fn positive_pool_limits_and_default_weights_reach_managed_settings() {
    let raw = input(json!({"counter":2,"rate":25,"max_size":3,"max_time":80}));
    let overridden = raw
        .with_environment(
            &[
                ("AE__REGULATORS__TX_POOL_PUSH__RATE".into(), "20".into()),
                ("AE__REGULATORS__TX_POOL_PUSH__MAX_SIZE".into(), "1".into()),
                ("AE__REGULATORS__TX_POOL_PUSH__MAX_TIME".into(), "90".into()),
            ]
            .into(),
        )
        .unwrap();
    let limits = Limits {
        active: 3,
        waiting: 4,
    };
    for (snapshot, rate, size, timeout) in [(&raw, 25, 3, 80), (&overridden, 20, 1, 90)] {
        let actual = managed(snapshot, limits);
        assert_eq!(
            actual.policy,
            jobs::Policy {
                counter: Some(2.into()),
                rate: Some(rate.into()),
                max_size: Some(size.into()),
                max_time_ms: Some(timeout.into()),
            }
        );
        assert_eq!((actual.limits.active, actual.limits.waiting), (3, 4));
        assert_eq!(
            actual.feedback.counter_modifiers,
            vec![(b"mempool.size".to_vec().into(), 15.into())]
        );
        assert_eq!(
            actual.feedback.rate_modifiers,
            vec![(b"mempool.size".to_vec().into(), 10.into())]
        );
    }
}

async fn wait_for_queue(handle: &feedback::Handle, active: usize, waiting: usize) {
    let expected = jobs::Status {
        active,
        waiting,
        closed: false,
    };
    for _ in 0..128 {
        if handle.status() == expected {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(handle.status(), expected);
}

#[tokio::test(start_paused = true)]
async fn configured_pool_rate_size_and_strict_timeout_control_admission() {
    let raw = input(json!({"counter":2,"rate":20,"max_size":1,"max_time":80}));
    let queue = owner(managed(
        &raw,
        Limits {
            active: 3,
            waiting: 2,
        },
    ));
    let handle = queue.handle();
    let first = handle.ask().now_or_never().unwrap().unwrap();
    tokio::time::advance(Duration::from_millis(1)).await;
    let mut second = Box::pin(handle.ask());
    assert!(second.as_mut().now_or_never().is_none());
    // At 20 per second, the second permit is due 50 ms after the first.
    tokio::time::advance(Duration::from_millis(48)).await;
    assert!(second.as_mut().now_or_never().is_none());
    assert_eq!(handle.status().waiting, 1);
    tokio::time::advance(Duration::from_millis(2)).await;
    wait_for_queue(&handle, 2, 0).await;
    let second = second.now_or_never().unwrap().unwrap();

    tokio::time::advance(Duration::from_millis(1)).await;
    let mut third = Box::pin(handle.ask());
    assert!(third.as_mut().now_or_never().is_none());
    // An arrival at exact equality makes the full queue check expiry synchronously.
    tokio::time::advance(Duration::from_millis(80)).await;
    assert!(matches!(
        handle.ask().now_or_never(),
        Some(Err(feedback::Error::Queue(jobs::Error::Rejected)))
    ));
    assert!(third.as_mut().now_or_never().is_none());
    assert_eq!(handle.status().waiting, 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    wait_for_queue(&handle, 2, 0).await;
    assert!(matches!(
        third.now_or_never(),
        Some(Err(feedback::Error::Queue(jobs::Error::Timeout)))
    ));
    drop((first, second));
    queue.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn default_pool_waiting_budget_is_reached_before_configured_size() {
    let actual = managed(&input(json!({})), Limits::default());
    assert_eq!(actual.policy.max_size, Some(5000.into()));
    assert_eq!(actual.limits.waiting, 1024);
    let queue = owner(actual);
    let handle = queue.handle();
    let active: Vec<_> = (0..5)
        .map(|_| handle.ask().now_or_never().unwrap().unwrap())
        .collect();
    // Each pinned future holds a waiting slot without launching a worker.
    let mut waiting = Vec::with_capacity(1024);
    for _ in 0..1024 {
        let mut request = Box::pin(handle.ask());
        assert!(request.as_mut().now_or_never().is_none());
        waiting.push(request);
    }
    assert_eq!(
        handle.status(),
        jobs::Status {
            active: 5,
            waiting: 1024,
            closed: false
        }
    );
    assert!(matches!(
        handle.ask().now_or_never(),
        Some(Err(feedback::Error::Queue(jobs::Error::Capacity)))
    ));
    drop(waiting.pop());
    assert_eq!(handle.status().waiting, 1023);
    let mut replacement = Box::pin(handle.ask());
    assert!(replacement.as_mut().now_or_never().is_none());
    assert_eq!(handle.status().waiting, 1024);
    drop((replacement, waiting, active));
    assert_eq!(handle.status().waiting, 0);
    assert_eq!(handle.status().active, 0);
    queue.shutdown().await.unwrap();
}
