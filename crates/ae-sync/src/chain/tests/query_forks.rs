use super::*;
use repository::forks::{Limits, Request};

#[tokio::test]
async fn fork_queries_track_mainnet_micros_rollback_and_retain_read_capacity() {
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let query = || importer.forks(Request::default(), Limits::default(), 1024, |r| r);
    let initial = query().unwrap().wait().await.unwrap();
    assert_eq!(initial.top, 0);
    assert!(initial.forks.is_empty());
    for block in &fixtures::blocks(&NetworkProfile::mainnet())[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let report = query().unwrap().wait_retained().await.unwrap();
        assert_eq!(report.value.top, 1);
        assert!(report.value.forks.is_empty());
        assert!(report.value.revision > initial.revision);
        assert!(matches!(importer.current(), Err(Error::Busy)));
        drop(report);
    }
    let held = query().unwrap().wait_retained().await.unwrap();
    importer
        .database()
        .rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    assert_eq!(held.value.top, 1);
    drop(held);
    let rolled = query().unwrap().wait().await.unwrap();
    assert_eq!(rolled.top, 0);
    assert!(rolled.revision > initial.revision);
    assert!(matches!(
        importer
            .forks(
                Request {
                    top: Some(1),
                    depth: 0
                },
                Limits::default(),
                0,
                |r| r
            )
            .unwrap()
            .wait()
            .await,
        Err(Error::Storage(repository::Error::MissingCanonicalKey(1)))
    ));
    let held = query().unwrap().wait_retained().await.unwrap();
    importer.stop();
    assert!(matches!(query(), Err(Error::Closed)));
    within(importer.join()).await;
    drop(held);
    assert_eq!(importer.available(), (1, 128 << 20));
}

#[tokio::test]
async fn fork_queries_cancel_queued_work_and_reject_retired_rendering() {
    let (_temp, importer) = setup(Config {
        jobs: 2,
        bytes: 256 << 20,
        ..Default::default()
    });
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let active = importer
        .jobs
        .submit(1, move |_| {
            entered_tx.send(()).unwrap();
            blocked.recv().unwrap();
        })
        .unwrap();
    entered.await.unwrap();
    let rendered = Arc::new(AtomicBool::new(false));
    let flag = rendered.clone();
    let queued = importer
        .forks(Request::default(), Limits::default(), 1024, move |_| {
            flag.store(true, Ordering::SeqCst);
        })
        .unwrap();
    assert!(matches!(importer.current(), Err(Error::Busy)));
    drop(queued);
    release.send(()).unwrap();
    active.await.unwrap();
    importer.jobs.drain().await;
    assert!(!rendered.load(Ordering::SeqCst));
    assert!(matches!(
        importer
            .forks(
                Request::default(),
                Limits {
                    entries: 0,
                    ..Default::default()
                },
                0,
                |r| r
            )
            .unwrap()
            .wait()
            .await,
        Err(Error::Busy)
    ));
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let active = importer
        .forks(Request::default(), Limits::default(), 0, move |r| {
            entered_tx.send(()).unwrap();
            blocked.recv().unwrap();
            r
        })
        .unwrap();
    entered.await.unwrap();
    importer.stop();
    release.send(()).unwrap();
    assert!(matches!(
        active.wait().await,
        Err(Error::Cancelled) | Err(Error::Closed)
    ));
    within(importer.join()).await;
}
