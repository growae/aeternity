use super::*;

async fn stalled(
    node: &Node,
    source: &Node,
    limit: Duration,
    ordinary: bool,
) -> (Running, Vec<blocking::Reservation>) {
    let owned = importer(node);
    let mut running = Running::empty(
        node,
        owned,
        Config {
            read_bytes: 3 * WEIGHT,
            capacity_timeout: limit,
            // A released reservation or the capacity deadline must win before this timer.
            retry_delay: Duration::from_secs(60),
            ..Default::default()
        },
        None,
    )
    .await;
    // Startup policy initialization needs a slot on this same importer.
    within(async {
        while running.handle.status().lifecycle.policy.is_none() {
            running.handle.changed().await.unwrap();
        }
    })
    .await;
    let held = (0..3)
        .map(|index| {
            if ordinary && index == 2 {
                running.context.importer.jobs.reserve(WEIGHT).unwrap()
            } else {
                running.context.importer.reserve_generation().unwrap()
            }
        })
        .collect();
    assert_eq!(running.context.importer.available(), (0, 0));
    running.connect(node, source, 0).await;
    (running, held)
}

async fn wait_for_retry(handle: &mut Handle) -> Phase {
    within(async {
        loop {
            let status = handle.status();
            assert!(status.running && status.last.is_none(), "{status:?}");
            if let [active] = status.active.as_slice()
                && active.progress.retries > 0
            {
                return active.progress.phase;
            }
            handle.changed().await.unwrap();
        }
    })
    .await
}

async fn complete(handle: &mut Handle) -> Option<Completion> {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if let Some(done) = handle.status().last {
                return done;
            }
            handle.changed().await.unwrap();
        }
    })
    .await
    .ok()
}

async fn release_one(node: Node, phase: Phase, ordinary: bool) {
    let source = source().await;
    let (mut running, mut held) = stalled(&node, &source, Duration::from_secs(45), ordinary).await;
    let waiting = wait_for_retry(&mut running.handle).await;
    let before = node.db.view().unwrap().status();
    drop(held.pop().unwrap());
    let done = complete(&mut running.handle).await;
    drop(held);
    let status = running.stop().await;
    assert_eq!(waiting, phase);
    let done = done.expect("session slept through returned generation capacity");
    assert!(done.result.is_ok(), "{done:?}");
    assert_eq!(status.counts.finished, 1);
    assert_eq!(status.counts.failed, 0);
    let current = node.db.view().unwrap();
    current.verify_tip().unwrap();
    assert_eq!(current.status(), source.db.view().unwrap().status());
    if phase == Phase::Forward {
        assert_eq!(current.status(), before);
        assert!(matches!(done.result, Ok(Finish::Forward { .. })));
    } else {
        assert_eq!(current.status().revision, before.revision + 3);
        assert_eq!(done.progress.committed, 3);
    }
}

#[tokio::test]
async fn shared_sync_wakes_when_one_of_three_downloads_releases_capacity() {
    release_one(Node::new(), Phase::Waiting, false).await;
}

#[tokio::test]
async fn forward_sync_wakes_when_one_of_three_downloads_releases_capacity() {
    release_one(source().await, Phase::Forward, false).await;
}

#[tokio::test]
async fn shared_sync_capacity_timeout_bounds_a_long_retry_interval() {
    let node = Node::new();
    let source = source().await;
    let before = node.db.view().unwrap().status();
    let (mut running, held) = stalled(&node, &source, Duration::from_millis(250), false).await;
    let done = complete(&mut running.handle).await;
    drop(held);
    let status = running.stop().await;
    let done = done.expect("capacity deadline was hidden by the retry interval");
    assert_eq!(done.result, Err(Error::Busy));
    assert_eq!(status.counts.failed, 1);
    assert_eq!(node.db.view().unwrap().status(), before);
}

#[tokio::test]
async fn shared_sync_wakes_after_an_ordinary_importer_job_releases_the_last_slot() {
    // No download count changes when the third reservation drops.
    release_one(Node::new(), Phase::Waiting, true).await;
}

#[tokio::test]
async fn forward_sync_wakes_after_an_ordinary_importer_job_releases_the_last_slot() {
    release_one(source().await, Phase::Forward, true).await;
}
