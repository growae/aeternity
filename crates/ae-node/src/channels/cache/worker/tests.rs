use super::*;
use crate::channels::supervision::tests::{Node, deadline, native};
use ae_types::AccountPublicKey;

fn state(amount: u64) -> Arc<State> {
    Arc::new(
        State::new(&ae_execution::channels::state::Initial {
            initiator: AccountPublicKey([1; 32]),
            responder: AccountPublicKey([2; 32]),
            initiator_amount: amount.into(),
            responder_amount: 50.into(),
            push_amount: 7.into(),
        })
        .unwrap(),
    )
}

#[tokio::test]
async fn stopping_close_watches_joins_task_ownership_before_returning() {
    let owner = Arc::new(());
    let released = Arc::downgrade(&owner);
    let (started, ready) = oneshot::channel();
    let task = tokio::spawn(async move {
        started.send(()).unwrap();
        std::future::pending::<()>().await;
        drop(owner);
    });
    ready.await.unwrap();
    let executor = tokio::runtime::Handle::current();
    let mut watch = CloseWatch {
        state: Arc::new(WatchState::default()),
        task: Some(task),
    };
    tokio::time::timeout_at(
        deadline(),
        tokio::task::spawn_blocking(move || {
            watch.stop(&executor);
            assert!(released.upgrade().is_none());
            assert!(watch.task.is_none());
            watch.stop(&executor);
        }),
    )
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test]
async fn cache_faults_retain_accepted_state_tokens_writer_and_live_owner_without_replay() {
    let expected = native();
    assert_eq!(
        expected["cache_restart"]["ram_survives_cache_restart"],
        true
    );
    let node = Node::start().await;
    let parent = &node.handle;
    let id = Id {
        channel: [9; 32],
        account: AccountPublicKey([1; 32]),
    };
    let initial = state(100);
    let updated = state(200);
    let old = Token::from_bytes([1; 32]);
    let token = Token::from_bytes([2; 32]);
    let lease = parent
        .cache_channel(id, initial, Options::new(), old.clone(), deadline())
        .await
        .unwrap();
    lease
        .update(updated.clone(), Options::new(), deadline())
        .await
        .unwrap();
    lease.change_token(token.clone(), deadline()).await.unwrap();
    let mut watcher = parent.watch_channels(deadline()).await.unwrap();
    watcher.register([9; 32], deadline()).await.unwrap();
    let importer = parent.importer().unwrap();
    for _ in 0..expected["policy"]["limit"].as_u64().unwrap() {
        fault(parent).await;
        let fetched = lease.fetch(deadline()).await.unwrap();
        assert!(Arc::ptr_eq(&fetched.state, &updated));
        assert!(lease.authenticate(token.clone(), deadline()).await.unwrap());
        assert!(!lease.authenticate(old.clone(), deadline()).await.unwrap());
        assert!(matches!(
            parent.restore_channel(id, token.clone(), deadline()).await,
            Err(Error::AlreadyOwned)
        ));
        assert!(Arc::ptr_eq(&parent.importer().unwrap(), &importer));
        watcher.barrier(deadline()).await.unwrap();
        let database = parent
            .information
            .channel_watches
            .database
            .upgrade()
            .unwrap();
        assert!(matches!(
            Writer::start(database, Default::default()),
            Err(ae_storage::channel_cache::Failure::AlreadyRunning)
        ));
    }
    drop(lease);
    let (restored, fetched) = parent
        .restore_channel(id, token.clone(), deadline())
        .await
        .unwrap();
    assert_eq!(
        fetched.state.serialize(Default::default()).unwrap(),
        updated.serialize(Default::default()).unwrap()
    );
    drop((restored, watcher));
    node.stop().await;
}

#[tokio::test]
async fn exhausted_cache_restart_budget_stops_node_and_flushes_accepted_state() {
    let mut node = Node::start().await;
    let parent = node.handle.clone();
    let id = Id {
        channel: [8; 32],
        account: AccountPublicKey([1; 32]),
    };
    let initial = state(100);
    let token = Token::from_bytes([3; 32]);
    let lease = parent
        .cache_channel(
            id,
            initial.clone(),
            Options::new(),
            token.clone(),
            deadline(),
        )
        .await
        .unwrap();
    let database = parent
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap();
    for _ in 0..5 {
        fault(&parent).await;
        lease.fetch(deadline()).await.unwrap();
    }
    let (entered, entry) = oneshot::channel();
    let (release, released) = mpsc::channel();
    let caller = parent.clone();
    let sixth = tokio::spawn(async move {
        call::<()>(&caller, deadline(), 1024, move |_| {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(15)).unwrap();
            panic!("sixth cache fault exhausts shared restart budget");
        })
        .await
    });
    tokio::time::timeout_at(deadline(), entry)
        .await
        .unwrap()
        .unwrap();
    let (draining, drain) = oneshot::channel();
    let (finish, finishing) = mpsc::channel();
    let sender = parent
        .information
        .channel_cache
        .connect(parent.clone())
        .unwrap();
    assert!(
        sender
            .try_send(Box::new(move |worker| {
                assert!(matches!(worker, Err(Error::Closed)));
                draining.send(()).unwrap();
                finishing.recv_timeout(Duration::from_secs(15)).unwrap();
                panic!("faulty queued task must not bypass terminal state flush");
            }))
            .is_ok()
    );
    release.send(()).unwrap();
    tokio::time::timeout_at(deadline(), drain)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(sixth.await.unwrap(), Err(Error::Closed)));
    tokio::time::timeout_at(deadline(), async {
        while parent.runtime_running() || !parent.information.channel_services.joined() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert!(!parent.status().joined);
    assert!(parent.take_exit().is_none());
    let mut observer = parent.clone();
    assert!(
        !tokio::time::timeout_at(deadline(), observer.changed())
            .await
            .unwrap()
            .unwrap()
            .joined
    );
    finish.send(()).unwrap();
    let exit = tokio::time::timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert_eq!(
        exit.status().failure,
        Some(runtime::Error::Channels(
            crate::channels::application::Error::RestartIntensity
        ))
    );
    assert_eq!(parent.status().failure, exit.status().failure);
    assert_eq!(
        parent.channels().unwrap().failure,
        Some(crate::channels::application::Error::RestartIntensity)
    );
    assert!(!parent.status().ready);
    assert!(lease.fetch(deadline()).await.is_err());
    let writer = Writer::start(database, Default::default()).unwrap();
    let mut saved = Stored::new(writer, Default::default());
    let restored = saved.reestablish(id, token).unwrap();
    assert_eq!(
        restored.state.serialize(Default::default()).unwrap(),
        initial.serialize(Default::default()).unwrap()
    );
}

#[tokio::test]
async fn failed_reply_does_not_replay_cache_mutation_or_release_the_writer() {
    use std::sync::atomic::AtomicUsize;
    let node = Node::start().await;
    let parent = &node.handle;
    let id = Id {
        channel: [7; 32],
        account: AccountPublicKey([1; 32]),
    };
    let token = Token::from_bytes([4; 32]);
    let lease = parent
        .cache_channel(id, state(100), Options::new(), token, deadline())
        .await
        .unwrap();
    let updated = state(300);
    let writes = Arc::new(AtomicUsize::new(0));
    let counted = writes.clone();
    let value = updated.clone();
    let result = call::<()>(parent, deadline(), STATE_JOB, move |worker| {
        counted.fetch_add(1, Ordering::SeqCst);
        assert!(worker.cache.update(id, value, Options::new()).unwrap());
        panic!("cache mutation completed before response failure");
    })
    .await;
    assert!(matches!(result, Err(Error::Closed)));
    assert!(Arc::ptr_eq(
        &lease.fetch(deadline()).await.unwrap().state,
        &updated
    ));
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    let hub = &parent.information.channel_cache;
    assert_eq!(hub.jobs.available_permits(), JOBS);
    assert_eq!(hub.bytes.available_permits(), BYTES);
    drop(lease);
    node.stop().await;
}
