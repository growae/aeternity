use super::*;
use ae_chain::split_check::{Error as DiagnosticError, Limits, Operation, Reply, Request};

#[tokio::test]
async fn split_checks_keep_read_credit_and_exact_importer_lifecycle() {
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let importer = Arc::new(importer);
    let owner = importer.clone();
    let outcome = tokio::spawn(async move {
        let importer = owner;
        let request = || Request {
            height: 90_980,
            operation: Operation::Rewards,
        };
        // Original mainnet Fortuna=90,800 and reward delay=180: empty range.
        let held = importer
            .split_check(
                request(),
                Limits::default(),
                1024,
                Duration::from_secs(10),
                |r| r,
            )
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert_eq!(held.value, Ok(Reply::Amount(0.into())));
        assert!(matches!(importer.current(), Err(Error::Busy)));
        drop(held);
        assert_eq!(importer.available(), (1, 128 << 20));
        let state = importer.database().view().unwrap().status();
        let result = importer
            .split_check(
                Request {
                    height: 0,
                    operation: Operation::Balance("bad".into()),
                },
                Limits::default(),
                1024,
                Duration::from_secs(10),
                |r| r,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(result, Err(DiagnosticError::MissingSelected(1)));
        assert_eq!(importer.database().view().unwrap().status(), state);
        assert!(matches!(
            importer
                .split_check(request(), Limits::default(), 0, Duration::ZERO, |r| r)
                .unwrap()
                .wait()
                .await,
            Err(Error::Timeout)
        ));
    })
    .await;
    importer.stop();
    within(importer.join()).await;
    assert!(matches!(
        importer.split_check(
            Request {
                height: 0,
                operation: Operation::Rewards
            },
            Limits::default(),
            0,
            Duration::from_secs(1),
            |r| r
        ),
        Err(Error::Closed)
    ));
    assert_eq!(importer.available(), (1, 128 << 20));
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

#[tokio::test]
async fn dropped_split_check_waiters_cancel_queued_work_without_rendering() {
    let (_temp, importer) = setup(Config {
        jobs: 2,
        bytes: 256 << 20,
        ..Default::default()
    });
    let importer = Arc::new(importer);
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let active = importer
        .jobs
        .submit(1, move |_| {
            let _ = entered_tx.send(());
            blocked.recv_timeout(Duration::from_secs(10)).unwrap();
        })
        .unwrap();
    let rendered = Arc::new(AtomicBool::new(false));
    let owner = importer.clone();
    let observation = rendered.clone();
    let outcome = tokio::spawn(async move {
        let importer = owner;
        let rendered = observation;
        within(entered).await.unwrap();
        let flag = rendered.clone();
        let queued = importer
            .split_check(
                Request {
                    height: 90_980,
                    operation: Operation::Rewards,
                },
                Limits::default(),
                1024,
                Duration::from_secs(10),
                move |_| {
                    flag.store(true, Ordering::SeqCst);
                },
            )
            .unwrap();
        assert!(matches!(importer.current(), Err(Error::Busy)));
        drop(queued);
    })
    .await;
    let _ = release.send(());
    let active_result = tokio::time::timeout(Duration::from_secs(10), active).await;
    importer.stop();
    let joined = tokio::time::timeout(Duration::from_secs(10), importer.join()).await;
    active_result.unwrap().unwrap();
    joined.unwrap();
    assert!(!rendered.load(Ordering::SeqCst));
    assert_eq!(importer.available(), (2, 256 << 20));
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}

#[tokio::test]
async fn reward_diagnostic_remains_available_during_a_mainnet_generation() {
    let (_temp, owner) = setup(Config::default());
    let owner = owner.with_download_reads().unwrap();
    let reader = owner.borrowed();
    let query = || {
        reader.split_check(
            Request {
                height: 90_980,
                operation: Operation::Rewards,
            },
            Limits::default(),
            16 << 10,
            Duration::from_secs(10),
            |r| r,
        )
    };
    let full = reader.available();
    let download = owner.reserve_generation().unwrap();
    let remaining = reader.available();
    let weight = Limits::default()
        .retained_weight(reader.database().read_config())
        .unwrap()
        + (16 << 10);
    assert!(weight > remaining.1 && weight <= full.1);
    let held = query()
        .expect("empty range must fit during a download")
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(held.value, Ok(Reply::Amount(0.into())));
    assert_eq!(reader.available(), remaining);
    assert!(matches!(query(), Err(Error::Busy)));
    let status = reader.status_top_key(Duration::from_secs(1)).await.unwrap();
    assert_eq!(status.header.common.height, 0);
    drop(held);
    assert_eq!(
        query().unwrap().wait().await.unwrap(),
        Ok(Reply::Amount(0.into()))
    );
    drop(download);
    assert_eq!(reader.available(), full);
    owner.stop();
    within(owner.join()).await;
}

#[tokio::test]
async fn diagnostic_fallback_is_shared_bounded_and_only_available_for_downloads() {
    use crate::chain::query::whitelist;
    let (_temp, owner) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let owner = owner.with_download_reads().unwrap();
    let reader = owner.borrowed();
    let forks = || {
        reader.forks(Default::default(), Default::default(), 1024, |report| {
            report.top
        })
    };
    let keys = || reader.whitelist(Default::default(), 1024, |result| result);
    let full = owner.available();
    let ordinary = owner.reserve().unwrap();
    assert!(matches!(forks(), Err(Error::Busy)));
    assert!(matches!(keys(), Err(Error::Busy)));
    drop(ordinary);
    let download = owner.reserve_generation().unwrap();
    let selected = owner.database().view().unwrap().status();
    let during = owner.available();
    assert!(matches!(
        reader.split_check(
            Request {
                height: 90_980,
                operation: Operation::Rewards
            },
            Limits::default(),
            full.1,
            Duration::from_secs(1),
            |r| r
        ),
        Err(Error::Busy)
    ));
    let held = forks().unwrap().wait_retained().await.unwrap();
    assert_eq!(held.value, 0);
    assert!(matches!(keys(), Err(Error::Busy)));
    assert!(matches!(forks(), Err(Error::Busy)));
    assert!(matches!(
        reader.split_check(
            Request {
                height: 90_980,
                operation: Operation::Rewards
            },
            Limits::default(),
            0,
            Duration::from_secs(1),
            |r| r
        ),
        Err(Error::Busy)
    ));
    assert!(matches!(reader.current(), Err(Error::Busy)));
    assert_eq!(
        reader
            .status_top_key(Duration::from_secs(1))
            .await
            .unwrap()
            .header
            .common
            .height,
        0
    );
    assert_eq!(owner.available(), during);
    drop(held);
    assert_eq!(
        keys().unwrap().wait().await.unwrap(),
        whitelist::Report::StartTooLow
    );
    assert_eq!(owner.database().view().unwrap().status(), selected);
    drop(download);
    assert_eq!(owner.available(), full);
    owner.stop();
    within(owner.join()).await;
    assert!(matches!(forks(), Err(Error::Closed)));
}

#[tokio::test]
async fn draining_waits_for_an_operator_read_while_status_can_finish() {
    let (_temp, owner) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let owner = owner.with_download_reads().unwrap();
    let download = owner.reserve_generation().unwrap();
    let (signal, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let op = owner
        .split_check(
            Request {
                height: 90_980,
                operation: Operation::Rewards,
            },
            Limits::default(),
            1024,
            Duration::from_secs(10),
            move |r| {
                let _ = signal.send(());
                blocked.recv_timeout(Duration::from_secs(10)).unwrap();
                r
            },
        )
        .unwrap();
    within(entered).await.unwrap();
    assert_eq!(
        owner
            .status_top_key(Duration::from_secs(1))
            .await
            .unwrap()
            .header
            .common
            .height,
        0
    );
    drop(download);
    let mut drain = Box::pin(owner.drain_intake());
    assert!(
        tokio::time::timeout(Duration::from_millis(25), &mut drain)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    within(drain).await;
    assert_eq!(op.wait().await.unwrap(), Ok(Reply::Amount(0.into())));
    owner.stop();
    within(owner.join()).await;
}
