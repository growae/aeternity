use super::*;
use crate::test_support::{Node, within};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

fn token(service: &Service) -> session::Token {
    let session::Local::Active(session) = service.manager.local() else {
        panic!("active")
    };
    session.pending().unwrap().token.clone()
}
fn complete(service: &mut Service, reply: session::Reply) -> Result<(), interval::ReadError> {
    service.finished(
        Key::Action(token(service)),
        Done::Action(Outcome::reply(Ok(reply))),
    )
}
fn prepare_finish(service: &mut Service) {
    let effects = service.manager.connect(Hash256([7; 32]), 1);
    service.effects(effects).unwrap();
    complete(
        service,
        session::Reply::Tree(Arc::new(
            protocol::Snapshot::build([], Default::default()).unwrap(),
        )),
    )
    .unwrap();
    complete(service, session::Reply::Init).unwrap();
    complete(service, session::Reply::Unfold(vec![])).unwrap();
    let outcome = Outcome {
        reply: Ok(session::Reply::Fetched(2)),
        fetched: 2,
        admitted: 1,
        rejected: 1,
    };
    service
        .finished(Key::Action(token(service)), Done::Action(outcome))
        .unwrap();
    assert!(
        matches!(service.manager.local(),session::Local::Active(s) if s.pending().is_some_and(|a| matches!(*a.work,session::Work::Finish(true))))
    );
}
#[tokio::test]
async fn successful_finish_removes_action_and_watch_before_late_interval_failure() {
    for error in [
        interval::ReadError::Value,
        interval::ReadError::Expansion,
        interval::ReadError::Unavailable,
        interval::ReadError::TimerRange,
    ] {
        let node = Node::new();
        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let (handle, _events, mut service) = create_with_interval(
            node.db.clone(),
            node.client(),
            Config::default(),
            interval::Reader::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                Err(error)
            }),
        )
        .unwrap();
        prepare_finish(&mut service);
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        assert_eq!(service.watches.len(), 1);
        assert_eq!(complete(&mut service, session::Reply::Finished), Err(error));
        // If either removal were after the read, propagation would skip it.
        assert!(service.watches.is_empty());
        assert!(service.actions.is_empty());
        assert!(service.cooldown.is_none());
        assert_eq!(service.current.counts.completed, 0);
        assert_eq!(service.current.counts.interval_reads, 1);
        assert_eq!(
            (
                service.current.counts.fetched,
                service.current.counts.admitted,
                service.current.counts.rejected
            ),
            (2, 1, 1)
        );
        handle.shutdown();
        let end = within(service.run()).await;
        assert!(!end.running);
        assert_eq!(end.local, Local::Idle);
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // Drive the real run loop as well: the final queued Finish future
        // must exit through the same error and retain it after joined cleanup.
        let (handle, _events, mut service) = create_with_interval(
            node.db.clone(),
            node.client(),
            Config::default(),
            interval::Reader::new(move || Err(error)),
        )
        .unwrap();
        prepare_finish(&mut service);
        let end = within(service.run()).await;
        assert_eq!(end.interval_failure, Some(error));
        assert_eq!(handle.status(), end);
        assert_eq!(
            (
                end.counts.completed,
                end.counts.interval_reads,
                end.operations,
                end.peers,
                end.incoming
            ),
            (0, 1, 0, 0, 0)
        );
        assert_eq!(
            (end.counts.fetched, end.counts.admitted, end.counts.rejected),
            (2, 1, 1)
        );
    }
}
#[tokio::test(start_paused = true)]
async fn interval_is_selected_once_and_abort_stale_remote_paths_do_not_read() {
    let node = Node::new();
    let reads = Arc::new(AtomicUsize::new(0));
    let millis = Arc::new(AtomicU64::new(10));
    let count = reads.clone();
    let selected = millis.clone();
    let (handle, _events, mut service) = create_with_interval(
        node.db.clone(),
        node.client(),
        Config::default(),
        interval::Reader::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(interval::Selection::legacy(selected.load(Ordering::SeqCst)))
        }),
    )
    .unwrap();
    prepare_finish(&mut service);
    let stale = token(&service);
    complete(&mut service, session::Reply::Finished).unwrap();
    let (_, deadline) = service.cooldown.clone().unwrap();
    assert_eq!(deadline, Instant::now() + Duration::from_millis(10));
    millis.store(100, Ordering::SeqCst);
    service
        .finished(
            Key::Action(stale),
            Done::Action(Outcome::reply(Ok(session::Reply::Finished))),
        )
        .unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_millis(9)).await;
    service.expire().unwrap();
    assert!(matches!(
        service.manager.local(),
        session::Local::Cooldown(_)
    ));
    tokio::time::advance(Duration::from_millis(1)).await;
    service.expire().unwrap();
    assert!(matches!(service.manager.local(), session::Local::Idle));
    assert!(service.actions.is_empty()); // eligibility alone does not start sync
    prepare_finish(&mut service);
    complete(&mut service, session::Reply::Finished).unwrap();
    assert_eq!(
        service.cooldown.as_ref().unwrap().1,
        Instant::now() + Duration::from_millis(100)
    );
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    service.manager.shutdown();
    service.cooldown = None;
    let effects = service.manager.connect(Hash256([8; 32]), 2);
    service.effects(effects).unwrap();
    let transition = service
        .manager
        .complete(&token(&service), Err(session::Failure::Action));
    service.transition(transition).unwrap();
    complete(&mut service, session::Reply::Finished).unwrap();
    let effects = service.manager.accept(Hash256([9; 32]), 3).unwrap();
    service.effects(effects).unwrap();
    let effects = service.manager.finish_remote(Hash256([9; 32]));
    service.effects(effects).unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    handle.shutdown();
    tokio::time::resume();
    let end = within(service.run()).await;
    assert!(!end.running);
    assert_eq!(end.operations, 0);
    assert_eq!(end.incoming, 0);
}
