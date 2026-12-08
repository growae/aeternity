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
