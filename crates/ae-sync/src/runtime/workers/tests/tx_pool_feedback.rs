use super::*;
#[tokio::test]
async fn admission_replacement_retains_queue_and_sampler_until_parent_join() {
    let mut node = Node::new();
    node.stop_worker();
    let mut config = settings();
    config.gc = None;
    config.pool_gc = None;
    config.resilience = None;
    config.capabilities = None;
    let mut feedback = crate::tx_pool_feedback::Config::default();
    feedback.policy.counter = Some(1.into());
    config.tx_pool_push = Some(feedback);
    let (mut handle, service) = create(
        node.db.clone(),
        NetworkProfile::mainnet(),
        config,
        Default::default(),
    )
    .unwrap();
    let queue = handle.bindings().tx_pool_push.unwrap();
    let held = queue.ask().await.unwrap();
    let task = tokio::spawn(service.run());
    ready(&mut handle).await;
    assert_eq!(
        handle
            .status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .sampler
            .as_ref()
            .unwrap()
            .samples,
        0
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(10_002)).await;
    tokio::time::resume();
    within(async {
        while handle
            .status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .sampler
            .as_ref()
            .unwrap()
            .reports
            != 1
        {
            handle.changed().await.unwrap();
        }
    })
    .await;
    let sampled = handle.status().tx_pool_push.unwrap().sampler.unwrap();
    assert_eq!(
        (sampled.latest.clone(), sampled.history_len),
        (Some(0.into()), 1)
    );
    let binding = handle.bindings().admission;
    let old = binding.current().unwrap().client;
    let generation = handle.status().admission_generation;
    let next = tokio::time::timeout(
        Duration::from_secs(5),
        handle.restart(Child::Admission, generation).unwrap().wait(),
    )
    .await
    .unwrap()
    .unwrap();
    let retained = handle.status().tx_pool_push.unwrap().sampler.unwrap();
    assert_eq!(
        (
            retained.samples,
            retained.reports,
            retained.latest,
            retained.history_len
        ),
        (
            sampled.samples,
            sampled.reports,
            sampled.latest,
            sampled.history_len
        )
    );
    assert_eq!(next, generation + 1);
    assert!(!old.info().running);
    assert!(!old.same_worker(&binding.current().unwrap().client));
    let next_queue = handle.bindings().tx_pool_push.unwrap();
    assert_eq!(next_queue.status().active, 1);
    let mut wait = Box::pin(next_queue.ask());
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(
            wait.as_mut(),
            cx
        )))
        .await
        .is_pending()
    );
    assert_eq!(
        queue.status().waiting,
        1,
        "both handles share the original root"
    );
    handle.shutdown();
    within(async {
        while !queue.status().closed {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(matches!(
        within(wait).await,
        Err(crate::jobs::feedback::Error::Queue(
            crate::jobs::Error::Closed
        ))
    ));
    assert!(
        !task.is_finished(),
        "active lease keeps the root join pending"
    );
    drop(held);
    let status = within(task).await.unwrap();
    assert!(status.joined && status.error.is_none());
    assert!(status.tx_pool_push.unwrap().sampler.unwrap().joined);
    assert_eq!(
        queue.status(),
        crate::jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
}

#[tokio::test]
async fn grouped_sampling_survives_admission_replacement_and_joins_once() {
    use crate::jobs::sampler::cpu;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let mut node = Node::new();
    node.stop_worker();
    let mut config = settings();
    config.gc = None;
    config.pool_gc = None;
    config.resilience = None;
    config.capabilities = None;
    let mut feedback = crate::tx_pool_feedback::Config {
        timing: crate::jobs::sampler::Timing::new(10_000, 1_000).unwrap(),
        ..Default::default()
    };
    feedback.policy.counter = Some(1.into());
    feedback.cpu = Some(crate::tx_pool_feedback::CpuConfig::native_fallback({
        let calls = calls.clone();
        let reads = reads.clone();
        Arc::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            let reads = reads.clone();
            Ok(Box::new(move || {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(80.into())]))
            }) as Box<dyn cpu::Source>)
        })
    }));
    config.tx_pool_push = Some(feedback);
    let (mut handle, service) = create(
        node.db.clone(),
        NetworkProfile::mainnet(),
        config,
        Default::default(),
    )
    .unwrap();
    let queue = handle.bindings().tx_pool_push.unwrap();
    let held = queue.ask().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let task = tokio::spawn(service.run());
    ready(&mut handle).await;
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (1, 1)
    );
    assert!(handle.status().tx_pool_push.unwrap().sampler.is_none());
    assert_eq!(
        handle
            .status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .group
            .as_ref()
            .unwrap()
            .samples,
        0
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(10_002)).await;
    for _ in 0..256 {
        if handle.status().tx_pool_push.unwrap().group.unwrap().samples == 1 {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    let pending = handle.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!((pending.samples, pending.reports), (1, 0));
    tokio::time::advance(Duration::from_millis(1_002)).await;
    tokio::time::resume();
    within(async {
        while handle
            .status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .group
            .as_ref()
            .unwrap()
            .reports
            != 1
        {
            handle.changed().await.unwrap();
        }
    })
    .await;
    let sampled = handle.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!(
        (sampled.mempool.latest.clone(), sampled.mempool.history_len),
        (Some(0.into()), 1)
    );
    let binding = handle.bindings().admission;
    let old = binding.current().unwrap().client;
    let generation = handle.status().admission_generation;
    let next = tokio::time::timeout(
        Duration::from_secs(5),
        handle.restart(Child::Admission, generation).unwrap().wait(),
    )
    .await
    .unwrap()
    .unwrap();
    let retained = handle.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!(
        retained, sampled,
        "both component histories and reports survive the child replacement"
    );
    assert_eq!(retained.cpu.as_ref().unwrap().history_len, 1);
    assert_eq!(
        retained.cpu.as_ref().unwrap().latest,
        Some(cpu::Value::Number(cpu::Number::Integer(80.into())))
    );
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (1, 2)
    );
    assert_eq!(next, generation + 1);
    assert!(!old.info().running);
    assert!(!old.same_worker(&binding.current().unwrap().client));
    let next_queue = handle.bindings().tx_pool_push.unwrap();
    assert_eq!(next_queue.status().active, 1);
    let mut wait = Box::pin(next_queue.ask());
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(
            wait.as_mut(),
            cx
        )))
        .await
        .is_pending()
    );
    assert_eq!(
        queue.status().waiting,
        1,
        "both handles share the original root"
    );
    // The retained root still uses the delayed timing after child replacement.
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(10_002)).await;
    for _ in 0..256 {
        if handle.status().tx_pool_push.unwrap().group.unwrap().samples == 2 {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    let pending = handle.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!(
        (
            pending.samples,
            pending.reports,
            pending.cpu.unwrap().history_len
        ),
        (2, 1, 2)
    );
    handle.shutdown();
    tokio::time::resume();
    within(async {
        while !queue.status().closed {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(matches!(
        within(wait).await,
        Err(crate::jobs::feedback::Error::Queue(
            crate::jobs::Error::Closed
        ))
    ));
    assert!(
        !task.is_finished(),
        "active lease keeps the root join pending"
    );
    drop(held);
    let status = within(task).await.unwrap();
    assert!(status.joined && status.error.is_none());
    assert!(status.tx_pool_push.unwrap().group.unwrap().joined);
    assert_eq!(
        queue.status(),
        crate::jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
}

#[tokio::test]
async fn grouped_source_initialization_failure_rolls_back_started_children() {
    use crate::jobs::sampler::{cpu, group};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    for factory_failure in [true, false] {
        let calls = Arc::new(AtomicUsize::new(0));
        let reads = Arc::new(AtomicUsize::new(0));
        let mut node = Node::new();
        node.stop_worker();
        let config = Config {
            gc: None,
            pool_gc: None,
            resilience: None,
            capabilities: None,
            tx_pool_push: Some(crate::tx_pool_feedback::Config {
                cpu: Some(crate::tx_pool_feedback::CpuConfig::native_fallback({
                    let calls = calls.clone();
                    let reads = reads.clone();
                    Arc::new(move || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        if factory_failure {
                            return Err(cpu::ReadError::Read);
                        }
                        let reads = reads.clone();
                        Ok(Box::new(move || {
                            reads.fetch_add(1, Ordering::SeqCst);
                            Err(cpu::ReadError::Read)
                        }) as Box<dyn cpu::Source>)
                    })
                })),
                ..Default::default()
            }),
            ..settings()
        };
        let (handle, service) = create(
            node.db.clone(),
            NetworkProfile::mainnet(),
            config,
            Default::default(),
        )
        .unwrap();
        let binding = handle.bindings().admission;
        let queue = handle.bindings().tx_pool_push.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let status = within(tokio::spawn(service.run())).await.unwrap();
        assert!(status.joined && !status.running && !status.ready);
        assert_eq!(
            status.admission_generation, 1,
            "real pool child started before sampling initialization"
        );
        assert!(matches!(
            status.error,
            Some(Error::TxPoolPush(crate::tx_pool_feedback::Error::Group(
                group::Error::Factory(cpu::ReadError::Read)
                    | group::Error::Cpu(cpu::Error::Initialization(cpu::ReadError::Read))
            )))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(reads.load(Ordering::SeqCst), usize::from(!factory_failure));
        assert!(binding.is_closed());
        assert!(!binding.snapshot().value.unwrap().client.info().running);
        let feedback = status.tx_pool_push.unwrap();
        assert!(feedback.sampler.is_none() && feedback.group.is_none());
        assert_eq!(
            queue.status(),
            crate::jobs::Status {
                active: 0,
                waiting: 0,
                closed: true
            }
        );
    }
}

#[tokio::test]
async fn disabled_sampling_retains_real_admission_replacement_and_parent_join() {
    use crate::tx_pool_feedback::{Config as Feedback, Sampling};
    let mut node = Node::new();
    node.stop_worker();
    let config = Config {
        gc: None,
        pool_gc: None,
        resilience: None,
        capabilities: None,
        tx_pool_push: Some(Feedback {
            sampling: Sampling::Disabled,
            policy: crate::jobs::Policy {
                counter: Some(1.into()),
                ..Feedback::default().policy
            },
            ..Default::default()
        }),
        ..settings()
    };
    let (mut handle, service) = create(
        node.db.clone(),
        NetworkProfile::mainnet(),
        config,
        Default::default(),
    )
    .unwrap();
    let queue = handle.bindings().tx_pool_push.unwrap();
    let held = queue.ask().await.unwrap();
    let task = tokio::spawn(service.run());
    ready(&mut handle).await;
    let status = handle.status().tx_pool_push.unwrap();
    assert!(status.sampler.is_none() && status.group.is_none());
    let binding = handle.bindings().admission;
    let old = binding.current().unwrap().client;
    let generation = handle.status().admission_generation;
    let next = within(handle.restart(Child::Admission, generation).unwrap().wait())
        .await
        .unwrap();
    assert_eq!(next, generation + 1);
    assert!(!old.info().running);
    assert!(!old.same_worker(&binding.current().unwrap().client));
    let next_queue = handle.bindings().tx_pool_push.unwrap();
    assert_eq!(next_queue.status().active, 1);
    let mut waiting = Box::pin(next_queue.ask());
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(
            waiting.as_mut(),
            cx
        )))
        .await
        .is_pending()
    );
    assert_eq!(
        queue.status().waiting,
        1,
        "replacement retained the original admission queue"
    );
    let status = handle.status().tx_pool_push.unwrap();
    assert!(status.sampler.is_none() && status.group.is_none());
    handle.shutdown();
    within(async {
        while !queue.status().closed {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(matches!(
        within(waiting).await,
        Err(crate::jobs::feedback::Error::Queue(
            crate::jobs::Error::Closed
        ))
    ));
    assert!(!task.is_finished(), "accepted lease delays the parent join");
    drop(held);
    let status = within(task).await.unwrap();
    assert!(status.joined && status.error.is_none());
    let feedback = status.tx_pool_push.unwrap();
    assert!(feedback.sampler.is_none() && feedback.group.is_none());
    assert_eq!(
        queue.status(),
        crate::jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
}
