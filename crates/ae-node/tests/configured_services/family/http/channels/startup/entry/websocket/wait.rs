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

async fn disconnected_waiter(send_close: bool) {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            max_time_ms: (!send_close).then(|| 10_000.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let active = jobs.ask().await.unwrap();
    let listen = || queued_listener(running.handle(), settings.clone(), jobs.clone());
    let (address, pending) = listen().await;
    let mut pending_client = connect(
        address,
        &query_string("responder", 0, "&keep_running=false"),
    )
    .await;
    waiting(&jobs, 1).await;
    if send_close {
        pending_client.send(Message::Close(None)).await.unwrap();
    } else {
        drop(pending_client);
    }

    // Cowboy does not read the socket while websocket_init waits for a job.
    // A second request still sees a full queue after the client disconnects.
    let (address, other) = listen().await;
    let mut client = connect(address, &query_string("responder", 0, "")).await;
    assert!(matches!(
        timeout_at(deadline(), other).await.unwrap().unwrap(),
        Err(ws::Error::Startup)
    ));
    expect_close(&mut client, 1000).await;
    assert!(!pending.is_finished());
    assert_eq!(jobs.status().waiting, 1);
    assert_eq!(jobs.status().active, 1);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    if send_close {
        drop(active);
        // A clean close requires admission and entry into the socket loop.
        // Either the actor or the pending close may be polled first there.
        timeout_at(deadline(), pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        timeout_at(deadline(), async {
            while settings.admission.admitted().unwrap() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    } else {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(11)).await;
        tokio::time::resume();
        assert!(matches!(
            timeout_at(deadline(), pending).await.unwrap().unwrap(),
            Err(ws::Error::Startup)
        ));
        assert_eq!(jobs.status().active, 1);
        drop(active);
    }
    assert_eq!(jobs.status().waiting, 0);
    assert_eq!(jobs.status().active, 0);
    drop(timeout_at(deadline(), jobs.ask()).await.unwrap().unwrap());
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
}

#[tokio::test]
async fn websocket_close_while_waiting_keeps_the_queue_slot_until_grant() {
    disconnected_waiter(true).await;
}

#[tokio::test]
async fn tcp_disconnect_while_waiting_keeps_the_queue_slot_until_expiry() {
    disconnected_waiter(false).await;
}

#[tokio::test]
async fn early_release_does_not_disarm_the_finite_wait_timer() {
    early_release(None).await;
}

#[tokio::test]
async fn replenished_rate_credit_does_not_disarm_a_counter_timeout() {
    early_release(Some(10)).await;
}

async fn early_release(rate: Option<u32>) {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            max_time_ms: Some(10_000.into()),
            rate: rate.map(Into::into),
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let active = jobs.ask().await.unwrap();
    let (address, task) = queued_listener(running.handle(), settings.clone(), jobs.clone()).await;
    let mut client = connect(address, &query_string("responder", 0, "")).await;
    waiting(&jobs, 1).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    drop(active);
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert_eq!((jobs.status().waiting, jobs.status().active), (1, 0));
    assert!(!task.is_finished());
    assert!(matches!(jobs.ask().await, Err(ws::jobs::Error::Rejected)));
    tokio::time::advance(Duration::from_secs(8)).await;
    tokio::time::resume();
    assert!(matches!(
        timeout_at(deadline(), task).await.unwrap().unwrap(),
        Err(ws::Error::Startup)
    ));
    expect_close(&mut client, 1000).await;
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    assert_eq!((jobs.status().waiting, jobs.status().active), (0, 0));
    drop(timeout_at(deadline(), jobs.ask()).await.unwrap().unwrap());
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
}
