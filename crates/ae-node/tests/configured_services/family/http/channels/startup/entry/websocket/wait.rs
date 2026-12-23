use super::*;

enum WaitOutcome {
    Grant,
    Expire,
    Shutdown,
}

async fn exercise(outcome: WaitOutcome) {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_time_ms: matches!(outcome, WaitOutcome::Expire).then(|| 8_000.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let active = jobs.ask().await.unwrap();
    let config = Config {
        operation_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let (address, task) =
        queued_listener_with_config(running.handle(), settings.clone(), jobs.clone(), config).await;
    let mut socket = connect(
        address,
        &query_string("responder", 0, "&keep_running=false"),
    )
    .await;
    waiting(&jobs, 1).await;

    // Advance only the queue wait. Resume real time for sockets and actor work.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    assert_eq!(jobs.status().active, 1);
    assert_eq!(jobs.status().waiting, 1);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    if matches!(outcome, WaitOutcome::Expire) {
        tokio::time::advance(Duration::from_secs(7)).await;
    }
    tokio::time::resume();

    match outcome {
        WaitOutcome::Grant => {
            drop(active);
            assert_eq!(next(&mut socket).await["params"]["data"]["event"], "fsm_up");
            assert_eq!(settings.admission.admitted().unwrap(), 1);
            assert_eq!(jobs.status().active, 0);
            socket.close(None).await.unwrap();
            finish(task).await;
        }
        WaitOutcome::Expire => {
            assert!(matches!(
                timeout_at(deadline(), task).await.unwrap().unwrap(),
                Err(ws::Error::Startup)
            ));
            expect_close(&mut socket, 1000).await;
            assert_eq!(jobs.status().active, 1);
            assert_eq!(settings.admission.admitted().unwrap(), 0);
            drop(active);
        }
        WaitOutcome::Shutdown => {
            running.handle().request_shutdown();
            assert!(matches!(
                timeout_at(deadline(), task).await.unwrap().unwrap(),
                Err(ws::Error::Startup)
            ));
            assert_eq!(jobs.status().active, 1);
            assert_eq!(settings.admission.admitted().unwrap(), 0);
            drop(active);
        }
    }
    assert_eq!(jobs.status().active, 0);
    assert_eq!(jobs.status().waiting, 0);
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
    assert_eq!(settings.admission.admitted().unwrap(), 0);
}

#[tokio::test]
async fn granted_job_starts_with_a_fresh_operation_deadline() {
    exercise(WaitOutcome::Grant).await;
}

#[tokio::test]
async fn queue_expiry_can_outlast_the_operation_timeout() {
    exercise(WaitOutcome::Expire).await;
}

#[tokio::test]
async fn shutdown_cancels_an_unlimited_wait_without_consuming_the_job() {
    exercise(WaitOutcome::Shutdown).await;
}
