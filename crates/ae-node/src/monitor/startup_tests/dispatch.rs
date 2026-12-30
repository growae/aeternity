use super::*;

async fn queue_single(monitor: &Handle) -> impl Future<Output = Result<Hash256, Error>> + use<'_> {
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    single
}

// The observer barrier follows the mailbox drain and precedes dispatch.
async fn reach_dispatch(monitor: &Handle) -> test_support::ObservationHold {
    let mut gate = monitor.observation_probe().hold_next();
    within(gate.entered()).await.unwrap();
    gate
}

async fn join_while_locked(
    owner: Owner,
    release: std::sync::mpsc::Sender<()>,
    update: tokio::task::JoinHandle<()>,
) -> bool {
    let mut closing = Box::pin(owner.finish());
    let result = tokio::time::timeout(Duration::from_secs(3), &mut closing).await;
    release.send(()).unwrap();
    within(update).await.unwrap();
    match result {
        Ok(v) => {
            v.unwrap();
            true
        }
        Err(_) => {
            within(closing).await.unwrap();
            false
        }
    }
}

#[tokio::test]
async fn dispatch_cache_wait_shutdown_closes_all_eight_waiting_singles() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let gate = reach_dispatch(&monitor).await;
    let mut waiting = Vec::new();
    for _ in 0..8 {
        waiting.push(queue_single(&monitor).await);
    }
    assert_eq!(monitor.single_transaction().await, Err(Error::Busy));
    let (release, update) = hold_interval_update(&node, 60_000).await;
    let mut dispatch = monitor.observation_probe().hold_next();
    gate.release().unwrap();
    within(dispatch.entered()).await.unwrap();
    let mut next = monitor.observation_probe().hold_next();
    dispatch.release().unwrap();
    let progressed = matches!(
        tokio::time::timeout(Duration::from_secs(3), next.entered()).await,
        Ok(Ok(()))
    );
    let state = monitor.status();
    drop(next);
    let joined = join_while_locked(owner, release, update).await;
    for single in waiting {
        assert_eq!(within(single).await, Err(Error::Closed));
    }
    node.stop().await;
    assert!(
        progressed && joined,
        "identity wait blocked observation or shutdown"
    );
    assert_eq!(state.outstanding_commands, 8);
    assert!(!state.publisher_running && !state.publication_in_flight);
    let status = monitor.status();
    assert!(status.joined && status.publisher_joined && status.statistics.joined);
    assert_eq!(
        (status.outstanding_commands, status.publication_attempts),
        (0, 0)
    );
}

#[tokio::test]
async fn dispatch_cache_wait_stop_cancels_due_post_before_identity_is_available() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let mut registration = monitor.hold_next_publisher_registration();
    monitor.start_publishing().unwrap();
    within(registration.entered()).await.unwrap();
    let gate = reach_dispatch(&monitor).await;
    let (release, update) = hold_interval_update(&node, 60_000).await;
    let mut dispatch = monitor.observation_probe().hold_next();
    registration.release().unwrap();
    gate.release().unwrap();
    within(dispatch.entered()).await.unwrap();
    // Registration is now complete and its immediate self-post is due.
    // Let dispatch attempt the read with an empty command queue. Sending
    // Stop earlier would defer the self-post before the cache is consulted.
    let mut parked = monitor.observation_probe().hold_next();
    dispatch.release().unwrap();
    let advanced = matches!(
        tokio::time::timeout(Duration::from_secs(3), parked.entered()).await,
        Ok(Ok(()))
    );
    monitor.stop_publishing().unwrap();
    drop(parked);
    let stopped = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            monitor.timer_slots.load(Ordering::Acquire) == 0
                && monitor.status().outstanding_commands == 0
        }),
    )
    .await
    .is_ok();
    release.send(()).unwrap();
    within(update).await.unwrap();
    within(owner.finish()).await.unwrap();
    let txs = within(node.pool().peek(10, None, None).unwrap())
        .await
        .unwrap();
    node.stop().await;
    assert!(
        advanced && stopped,
        "Stop blocked behind a due publisher identity read"
    );
    assert!(txs.is_empty());
    let status = monitor.status();
    assert_eq!(
        (
            status.publication_attempts,
            status.submitted,
            status.publisher_restarts
        ),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn dispatch_cache_wait_child_can_close_before_a_policy_read() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let mut policy = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforePolicy);
    let single = queue_single(&monitor).await;
    within(policy.entered()).await.unwrap();
    let (release, update) = hold_interval_update(&node, 60_000).await;
    assert!(monitor.status().publisher_running);
    monitor.close();
    policy.release().unwrap();
    let joined = join_while_locked(owner, release, update).await;
    assert_eq!(within(single).await, Err(Error::Closed));
    node.stop().await;
    assert!(
        joined,
        "owned publisher blocked shutdown behind a policy read"
    );
    let status = monitor.status();
    assert!(status.joined && status.publisher_joined && status.statistics.joined);
    assert_eq!(
        (
            status.outstanding_commands,
            status.publication_attempts,
            status.submitted
        ),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn dispatch_cache_wait_reads_only_the_committed_identity() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let gate = reach_dispatch(&monitor).await;
    let (release, update) = hold_observer_update(&node).await;
    let single = queue_single(&monitor).await;
    let mut dispatch = monitor.observation_probe().hold_next();
    gate.release().unwrap();
    within(dispatch.entered()).await.unwrap();
    let mut next = monitor.observation_probe().hold_next();
    dispatch.release().unwrap();
    within(next.entered()).await.unwrap();
    assert_eq!(monitor.status().outstanding_commands, 1);
    assert!(!monitor.status().publication_in_flight);
    next.release().unwrap();
    release.send(()).unwrap();
    within(update).await.unwrap();
    // The update changed only the public field. Never use the earlier pair.
    let error = within(single).await.unwrap_err();
    assert!(matches!(error, Error::Configuration(_)));
    within(owner.finish()).await.unwrap();
    let state = monitor.status();
    assert_eq!(state.last_error, Some(error));
    assert_eq!(
        (
            state.publication_attempts,
            state.submitted,
            state.outstanding_commands
        ),
        (0, 0, 0)
    );
    assert!(
        within(node.pool().peek(10, None, None).unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    node.stop().await;
}

#[tokio::test]
async fn dispatch_cache_wait_preserves_fifo_and_confirms_an_earlier_spend() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let first = within(monitor.single_transaction()).await.unwrap();
    let gate = reach_dispatch(&monitor).await;
    let second = queue_single(&monitor).await;
    let mut dispatch = monitor.observation_probe().hold_next();
    gate.release().unwrap();
    within(dispatch.entered()).await.unwrap();
    let (release, update) = hold_interval_update(&node, 60_000).await;
    let mut parked = monitor.observation_probe().hold_next();
    dispatch.release().unwrap();
    within(parked.entered()).await.unwrap();
    let third = queue_single(&monitor).await;
    monitor.stop_publishing().unwrap();
    node.block(Kind::Key).await;
    node.block(Kind::Micro).await;
    node.block(Kind::Key).await;
    let revision = node.database.view().unwrap().status().revision;
    assert!(
        node.database
            .view()
            .unwrap()
            .location(first)
            .unwrap()
            .is_some()
    );
    parked.release().unwrap();
    until(|| {
        monitor.status().revision == Some(revision)
            && monitor.status().confirmed == 1
            && monitor.status().outstanding_commands == 2
    })
    .await;
    let state = monitor.status();
    assert_eq!(
        (state.queued, state.submitted, state.publication_attempts),
        (0, 1, 1)
    );
    assert!(!state.publication_in_flight && !state.publishing);
    release.send(()).unwrap();
    within(update).await.unwrap();
    let ordered = [within(second).await.unwrap(), within(third).await.unwrap()];
    let pool = within(node.pool().peek(10, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(pool.len(), 2);
    for (i, hash) in ordered.into_iter().enumerate() {
        let tx = pool.iter().find(|tx| tx.hash() == hash).unwrap();
        let TransactionLeaf::Spend(spend) = tx.transaction().leaf() else {
            panic!("expected monitor self-spend")
        };
        assert_eq!(spend.nonce(), &((i as u64) + 2).into());
    }
    within(owner.finish()).await.unwrap();
    let state = monitor.status();
    assert_eq!(
        (state.submitted, state.queued, state.outstanding_commands),
        (3, 2, 0)
    );
    node.stop().await;
}
