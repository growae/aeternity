use super::*;

enum Scenario {
    Granted,
    AtLimit,
    InvalidRole,
    Connected,
}

async fn exercise(scenario: Scenario) {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, mut settings) = settings();
    settings.admission = Admission::new(1, 2);
    let existing =
        matches!(scenario, Scenario::AtLimit).then(|| settings.admission.admit_new().unwrap());
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let occupied = jobs.ask().await.unwrap();
    let config = Config {
        idle_timeout: Duration::from_secs(3),
        ..Default::default()
    };
    let (address, task) =
        queued_listener_with_config(running.handle(), settings.clone(), jobs.clone(), config).await;
    let query = match scenario {
        Scenario::InvalidRole => existing_query(),
        _ => query_string("responder", 0, "&keep_running=false"),
    };
    let mut socket = connect(address, &query).await;
    waiting(&jobs, 1).await;
    if !matches!(scenario, Scenario::Connected) {
        // Cowboy cannot process its idle message until the callback returns.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::task::yield_now().await;
        assert_eq!(jobs.status().waiting, 1);
        assert!(!task.is_finished());
        tokio::time::resume();
    }
    drop(occupied);
    if matches!(scenario, Scenario::Connected) {
        assert_eq!(next(&mut socket).await["params"]["data"]["event"], "fsm_up");
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::time::resume();
        socket
            .send(Message::Ping(b"idle".to_vec().into()))
            .await
            .unwrap();
        assert_eq!(
            timeout_at(deadline(), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            Message::Pong(b"idle".to_vec().into())
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished(), "a read refreshes the timer");
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::time::resume();
    }
    let result = timeout_at(deadline(), task).await.unwrap().unwrap();
    match scenario {
        Scenario::AtLimit => {
            use ae_channels::admission::Error::ChannelCountLimitExceeded;
            use ae_node::channels::startup::fresh::AdmissionError;
            assert!(
                matches!(result,Err(ws::Error::Fresh(ref e))if matches!(e.as_ref(),
                StartError::Admission(AdmissionError::Admission(ChannelCountLimitExceeded)))),
                "{result:?}"
            );
            assert_eq!(settings.admission.admitted().unwrap(), 1);
            expect_close(&mut socket, 1000).await;
        }
        Scenario::InvalidRole => {
            assert!(matches!(
                result,
                Err(ws::Error::NativeStartup(
                    ae_channels::startup::Failure::LookupRole(_)
                ))
            ));
            expect_close(&mut socket, 1011).await;
        }
        Scenario::Connected | Scenario::Granted => {
            assert!(matches!(result, Err(ws::Error::Timeout)), "{result:?}");
            expect_close(&mut socket, 1000).await;
        }
    }
    drop(existing);
    assert_eq!(jobs.status().active, 0);
    assert_eq!(jobs.status().waiting, 0);
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
    assert_eq!(settings.admission.admitted().unwrap(), 0);
}

fn existing_query() -> String {
    format!(
        "protocol=json-rpc&role=bad&port=3014&existing_channel_id={}",
        api::encode(ApiType::Channel, &[3; 32])
    )
}

#[tokio::test]
async fn idle_during_admission_closes_before_the_first_actor_report() {
    exercise(Scenario::Granted).await;
}

#[tokio::test]
async fn queued_idle_precedes_the_scheduled_channel_limit_error() {
    exercise(Scenario::AtLimit).await;
}

#[tokio::test]
async fn callback_exception_precedes_a_queued_idle_message() {
    exercise(Scenario::InvalidRole).await;
}

#[tokio::test]
async fn incoming_ping_moves_the_normal_idle_close_deadline() {
    exercise(Scenario::Connected).await;
}
