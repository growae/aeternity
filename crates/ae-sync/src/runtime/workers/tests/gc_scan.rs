use super::*;

#[tokio::test]
async fn gc_replacement_borrows_root_queue_and_shutdown_joins_queued_scanner() {
    let mut node = Node::new();
    node.stop_worker();
    assert!(node.db.begin_gc(Default::default()).unwrap());
    let initial = node.db.gc_state().unwrap();
    assert!(initial.pending > 0);
    let mut config = settings();
    config.gc_scan.policy.rate = None;
    let (mut handle, service) = create(
        node.db.clone(),
        NetworkProfile::mainnet(),
        config,
        Default::default(),
    )
    .unwrap();
    let queue = service.gc_scan.as_ref().unwrap().handle();
    let held = queue.ask().await.unwrap();
    let task = tokio::spawn(service.run());
    ready(&mut handle).await;
    within(async {
        while queue.status().waiting != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let binding = handle.bindings().gc.unwrap();
    let old = binding.current().unwrap();
    let generation = handle.status().gc_generation;
    assert_eq!(node.db.gc_state().unwrap(), initial);
    let replacement = within(
        handle
            .restart(Child::GarbageCollection, generation)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert_eq!(replacement, generation + 1);
    within(async {
        while queue.status().waiting != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(old.info().is_none_or(|i| !i.running));
    assert!(!old.same_worker(&binding.current().unwrap()));
    assert_eq!(
        queue.status(),
        crate::jobs::Status {
            active: 1,
            waiting: 1,
            closed: false
        }
    );
    assert_eq!(node.db.gc_state().unwrap(), initial);
    handle.shutdown();
    within(async {
        while !queue.status().closed {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        queue.status(),
        crate::jobs::Status {
            active: 1,
            waiting: 0,
            closed: true
        }
    );
    assert!(
        !task.is_finished(),
        "root join still owns the caller-held lease"
    );
    assert_eq!(node.db.gc_state().unwrap(), initial);
    drop(held);
    let status = within(task).await.unwrap();
    assert!(status.joined && !status.running);
    assert!(binding.is_closed());
    assert_eq!(queue.status().active, 0);
}
