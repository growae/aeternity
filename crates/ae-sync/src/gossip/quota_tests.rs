use super::*;
use crate::{
    quota::{ReadError, Selection, Source},
    test_support::*,
};
use std::sync::atomic::{AtomicUsize, Ordering};

async fn changed(h: &mut Handle, p: impl Fn(&Status) -> bool) -> Status {
    within(async {
        loop {
            let s = h.status();
            if p(&s) {
                return s;
            }
            h.changed().await.unwrap();
        }
    })
    .await
}
fn prepared(
    node: &Node,
    source: Arc<dyn Source>,
    config: Config,
    regulator: Option<Regulator>,
) -> (
    Handle,
    Events,
    Service,
    pool::Handle,
    tokio::task::JoinHandle<pool::Status>,
) {
    let (peers, incoming, task) = node.service(Default::default());
    let (h, e, s) = create_with_quota(
        node.db.clone(),
        crate::bindings::Admission::fixed(&node.db, node.client()),
        peers.clone(),
        incoming,
        NetworkProfile::mainnet(),
        ConsensusType::Pow,
        config,
        None,
        regulator,
        Some(source),
    )
    .unwrap();
    (h, e, s, peers, task)
}
#[tokio::test]
async fn quota_reads_are_late_skip_initial_backlog_and_fail_before_empty_peer_fanout() {
    within(async {
        let node = Node::new();
        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let source: Arc<dyn Source> = Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Selection::captured(2.into())
        });
        let binding = crate::bindings::Admission::fixed(&node.db, node.client());
        node.client()
            .force_push(transaction())
            .unwrap()
            .await
            .unwrap();
        let (peers, incoming, pt) = node.service(Default::default());
        let (mut h, _events, s) = create_with_quota(
            node.db.clone(),
            binding,
            peers.clone(),
            incoming,
            NetworkProfile::mainnet(),
            ConsensusType::Pow,
            Default::default(),
            None,
            None,
            Some(source),
        )
        .unwrap();
        assert!(h.status().quota_source);
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        node.client()
            .force_push(transaction())
            .unwrap()
            .await
            .unwrap();
        let task = tokio::spawn(s.run());
        changed(&mut h, |s| s.counts.fanout_events == 1).await;
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        h.set_policy(Policy {
            enabled: false,
            ..h.status().policy
        })
        .unwrap();
        node.client()
            .force_push(transaction())
            .unwrap()
            .await
            .unwrap();
        changed(&mut h, |s| s.counts.suppressed == 1).await;
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        assert_eq!(
            h.set_policy(Policy {
                max_peers: 1,
                ..h.status().policy
            }),
            Err(Error::QuotaOwned)
        );
        h.shutdown();
        assert!(!within(task).await.unwrap().running);
        peers.shutdown();
        within(pt).await.unwrap();
        for error in [
            ReadError::Value,
            ReadError::Expansion,
            ReadError::Unavailable,
        ] {
            let node = Node::new();
            let reads = Arc::new(AtomicUsize::new(0));
            let count = reads.clone();
            let source: Arc<dyn Source> = Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                Err(error)
            });
            let (h, _events, s, peers, pt) = prepared(&node, source, Default::default(), None);
            assert_eq!(reads.load(Ordering::SeqCst), 0);
            let task = tokio::spawn(s.run());
            node.client()
                .force_push(transaction())
                .unwrap()
                .await
                .unwrap();
            let ended = within(task).await.unwrap();
            assert_eq!(ended.last_error, Some(Error::Selection(error)));
            assert_eq!(
                (
                    ended.operations,
                    ended.counts.fanout_events,
                    ended.counts.sent
                ),
                (0, 0, 0)
            );
            assert_eq!(reads.load(Ordering::SeqCst), 1);
            assert!(node.client().info().running);
            assert!(h.regulator().status().closed);
            peers.shutdown();
            within(pt).await.unwrap();
        }
    })
    .await;
}

#[tokio::test]
async fn selected_quota_survives_queue_wait_and_shared_queue_custody() {
    within(async {
        let node = Node::new();
        let mode = Arc::new(AtomicUsize::new(2));
        let reads = Arc::new(AtomicUsize::new(0));
        let selected = mode.clone();
        let count = reads.clone();
        let source: Arc<dyn Source> = Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Selection::legacy(selected.load(Ordering::SeqCst))
        });
        let queue = crate::jobs::Owner::new(
            crate::jobs::Policy {
                counter: Some(1.into()),
                ..default_regulator_policy()
            },
            Default::default(),
        )
        .unwrap();
        let q = queue.handle();
        let held = q.ask().await.unwrap();
        let (mut h, _events, s, peers, pt) = prepared(
            &node,
            source,
            Default::default(),
            Some(Regulator::new(q.clone())),
        );
        let (local, (remote, mut events, driver)) = pair(61, 62).await;
        let driver = tokio::spawn(driver.run());
        peers
            .attach(connection(local), false)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let task = tokio::spawn(s.run());
        node.client()
            .force_push(transaction())
            .unwrap()
            .await
            .unwrap();
        within(async {
            while q.status().waiting != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        mode.store(0, Ordering::SeqCst);
        drop(held);
        let net::Event::Message(message) = within(events.recv()).await.unwrap() else {
            panic!("transaction")
        };
        assert_eq!(message.message().kind(), Kind::Transactions);
        changed(&mut h, |s| s.counts.sent == 1).await;
        node.client()
            .force_push(transaction())
            .unwrap()
            .await
            .unwrap();
        changed(&mut h, |s| s.counts.fanout_events == 2).await;
        assert_eq!(
            (reads.load(Ordering::SeqCst), h.status().counts.sent),
            (2, 1)
        );
        assert_eq!(q.status().waiting, 0);
        h.shutdown();
        assert!(!within(task).await.unwrap().running);
        assert!(!q.status().closed);
        assert_eq!(q.status().active, 0);
        peers.shutdown();
        within(pt).await.unwrap();
        within(driver).await.unwrap();
        assert!(remote.is_closed());
        queue.finish().await;
    })
    .await;
}
