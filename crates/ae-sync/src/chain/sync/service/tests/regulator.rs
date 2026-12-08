use super::*;
use crate::{
    jobs,
    observe::{
        registry::{
            self,
            queues::{self, Outcome, Queue},
        },
        reporter::Points,
    },
    routing::Part,
};
use ae_chain::block::Block;

fn count(store: &registry::Store, outcome: Outcome) -> num_bigint::BigInt {
    let registry::Reading::Values(values) = store
        .get_value(
            &queues::name(Queue::SyncTasks, outcome, false),
            &Points::One(Part::atom("value")),
        )
        .unwrap()
    else {
        panic!("ordinary counter reading")
    };
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].0, Part::atom("value"));
    let registry::Value::Integer(value) = &values[0].1 else {
        panic!("integer counter")
    };
    value.clone()
}

#[tokio::test]
async fn real_post_backlog_resumes_through_delayed_queue_and_joins_after_commits() {
    let source = Node::new();
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    let keys: Vec<_> = blocks
        .iter()
        .enumerate()
        .filter_map(|(i, b)| matches!(b, Block::Key(_)).then_some(i))
        .collect();
    assert_eq!(keys.len(), 6);
    let seed = importer(&source);
    let mut preceding = 0;
    for &index in &keys {
        seed.import(
            common::import::packet(
                &blocks[index],
                &blocks[preceding..index],
                chain::Direction::Backward,
            ),
            blocks[index].hash().unwrap(),
            chain::Direction::Backward,
            u64::MAX - 600_000,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
        preceding = index + 1;
    }
    seed.stop();
    seed.join().await;
    let expected = blocks[*keys.last().unwrap()].hash().unwrap();
    assert_eq!(source.db.view().unwrap().status().tip, Some(expected));

    let node = Node::new();
    let mut owned = importer(&node);
    // The existing hook commits the actual first key before holding its acknowledgement.
    let gate = pause_after(&mut owned, 1);
    let queue = jobs::Owner::new(default_regulator_policy(), Default::default()).unwrap();
    let queue_handle = queue.handle();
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
    let regulator = Regulator::new(queue_handle.clone())
        .with_registry(metrics.client())
        .unwrap();
    let mut running = Running::configured(
        &node,
        &source,
        owned,
        Config {
            headers: 1,
            forward_chunks: 0,
            read_bytes: 3 * WEIGHT,
            ..Default::default()
        },
        Some(regulator),
    )
    .await;
    within(gate.entered).await.unwrap();
    running.shared().await;
    // Three actual importer slots: held post plus two authenticated downloads.
    // Their ordinary model transition produces the native pending-list break.
    within(async {
        loop {
            let snapshot = running.context.shared.lock().unwrap().metrics();
            if snapshot
                .tasks
                .iter()
                .any(|task| task.adding == 1 && task.pending == [1, 1])
            {
                break;
            }
            assert_eq!(running.handle.status().counts.failed, 0);
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        node.db.view().unwrap().status().tip,
        Some(blocks[0].hash().unwrap())
    );
    assert_eq!(running.context.importer.available().0, 0);
    // Actual aec_jobs outcome binding proves a delayed continuation reached ask.
    // The separate paused-clock unit binds five-second timing without relying
    // on this network test's setup latency or sampled status transitions.
    within(async {
        while count(&store, Outcome::Accepted) == 0.into() {
            assert_eq!(running.handle.status().counts.failed, 0);
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(count(&store, Outcome::Rejected), 0.into());
    assert_eq!(
        node.db.view().unwrap().status().tip,
        Some(blocks[0].hash().unwrap())
    );
    gate.release.send(()).unwrap();
    running.completed().await;
    let status = running.stop().await;
    assert_eq!(status.counts.failed, 0, "{status:?}");
    assert_eq!(status.counts.started, 3);
    assert_eq!(
        status.counts.finished + status.lifecycle.suppressed_generations,
        3
    );
    assert_eq!(node.db.view().unwrap().status().tip, Some(expected));
    assert_eq!(queue_handle.status().active, 0);
    assert_eq!(queue_handle.status().waiting, 0);
    queue.finish().await;
    assert!(queue_handle.status().closed);
    metrics.finish().await;
    assert!(metrics.client().info().joined);
    let node = node.reopen();
    assert_eq!(node.db.view().unwrap().status().tip, Some(expected));
}

#[tokio::test]
async fn raw_waiters_cancel_on_service_shutdown_without_closing_caller_queue() {
    let node = Node::new();
    let source = source().await;
    let queue = jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            ..default_regulator_policy()
        },
        Default::default(),
    )
    .unwrap();
    let queue_handle = queue.handle();
    let held = queue_handle.ask().await.unwrap();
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
    let regulator = Regulator::new(queue_handle.clone())
        .with_registry(metrics.client())
        .unwrap();
    let running = Running::configured(
        &node,
        &source,
        importer(&node),
        Config {
            read_bytes: 3 * WEIGHT,
            ..Default::default()
        },
        Some(regulator),
    )
    .await;
    // All three ordinary authenticated starts have reached the actual raw ask;
    // the caller's occupied counter prevents header/import work from beginning.
    within(async {
        while queue_handle.status().waiting != 3 {
            assert_eq!(running.handle.status().counts.failed, 0);
            assert!(running.handle.status().running);
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(queue_handle.status().active, 1);
    assert!(!queue_handle.status().closed);
    for outcome in [Outcome::Accepted, Outcome::Rejected] {
        assert_eq!(count(&store, outcome), 0.into());
    }
    let tip = node.db.view().unwrap().status().tip;
    // Normal whole-service shutdown cancels and joins its sessions/read/import
    // resources; it must not take ownership of an injected parent's queue.
    let status = running.stop().await;
    assert_eq!(status.counts.started, 3);
    assert_eq!(status.counts.cancelled, 3);
    assert_eq!(status.counts.finished, 0);
    assert_eq!(status.counts.failed, 0);
    assert_eq!(node.db.view().unwrap().status().tip, tip);
    assert_eq!(queue_handle.status().waiting, 0);
    assert_eq!(queue_handle.status().active, 1);
    assert!(!queue_handle.status().closed);
    for outcome in [Outcome::Accepted, Outcome::Rejected] {
        assert_eq!(count(&store, outcome), 0.into());
    }
    drop(held);
    assert_eq!(queue_handle.status().active, 0);
    queue.finish().await;
    assert!(queue_handle.status().closed);
    assert_eq!(queue_handle.status().waiting, 0);
    metrics.finish().await;
    assert!(metrics.client().info().joined);
}
