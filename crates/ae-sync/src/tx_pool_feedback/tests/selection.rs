use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn disabled_sampling_preserves_queue_and_cancelled_join_without_source_acquisition() {
    let node = Node::new();
    let binding = bindings::Admission::fixed(&node.db, node.client());
    let calls = Arc::new(AtomicUsize::new(0));
    let config = Config {
        sampling: Sampling::Disabled,
        policy: jobs::Policy {
            counter: Some(1.into()),
            ..Config::default().policy
        },
        cpu: Some(CpuConfig::native_fallback({
            let calls = calls.clone();
            Arc::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(cpu::ReadError::Read)
            })
        })),
        ..Default::default()
    };
    config.validate().unwrap();
    let mut owner = Owner::new(binding, config).unwrap();
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let mut waiting = Box::pin(queue.ask());
    assert!(once(waiting.as_mut()).await.is_pending());
    owner.start().unwrap();
    assert_eq!(owner.start(), Err(Error::Started));
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(30_002)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let status = owner.status();
    assert!(status.sampler.is_none() && status.group.is_none());
    assert_eq!(
        status.queue,
        jobs::Status {
            active: 1,
            waiting: 1,
            closed: false
        }
    );
    assert!(once(waiting.as_mut()).await.is_pending());
    owner.stop_sampling().await.unwrap();
    assert!(
        !queue.status().closed,
        "sampling stop does not discard the admission queue"
    );
    let mut finish = Box::pin(owner.finish());
    assert!(once(finish.as_mut()).await.is_pending());
    drop(finish);
    assert!(matches!(
        within(waiting).await,
        Err(feedback::Error::Queue(jobs::Error::Closed))
    ));
    assert_eq!(
        queue.status().active,
        1,
        "accepted lease still owns the pending queue join"
    );
    assert_eq!(owner.start(), Err(Error::Started));
    drop(held);
    within(owner.finish()).await.unwrap();
    assert_eq!(
        queue.status(),
        jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(owner.status().sampler.is_none() && owner.status().group.is_none());
}

#[tokio::test]
async fn explicit_mempool_selection_excludes_stored_cpu_while_default_still_acquires_it() {
    let node = Node::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let cpu = CpuConfig::native_fallback({
        let calls = calls.clone();
        Arc::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(cpu::ReadError::Read)
        })
    });
    let binding = bindings::Admission::fixed(&node.db, node.client());
    let mut explicit = Owner::new(
        binding.clone(),
        Config {
            sampling: Sampling::Mempool,
            cpu: Some(cpu.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    explicit.start().unwrap();
    assert_eq!(explicit.start(), Err(Error::Started));
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(10_002)).await;
    spin(|| explicit.status().sampler.unwrap().reports == 1).await;
    tokio::time::resume();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let status = explicit.status();
    assert!(status.group.is_none());
    let sampler = status.sampler.unwrap();
    assert_eq!(
        (sampler.samples, sampler.successful, sampler.latest),
        (1, 1, Some(0.into()))
    );
    within(explicit.finish()).await.unwrap();
    assert!(explicit.status().sampler.unwrap().joined);
    let mut implicit = Owner::new(
        binding,
        Config {
            cpu: Some(cpu),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "pure construction never acquires a CPU source"
    );
    assert!(matches!(implicit.start(), Err(Error::Group(_))));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the default still opts into stored CPU settings"
    );
    assert!(implicit.status().sampler.is_none() && implicit.status().group.is_none());
    within(implicit.finish()).await.unwrap();
    assert_eq!(implicit.start(), Err(Error::Closed));
}
