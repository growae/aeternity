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
