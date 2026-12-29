use super::*;
use ae_channels::{jsonrpc, startup::Failure};

enum Case {
    MissingProtocol,
    InvalidProtocol,
    InvalidRole,
    InvalidRoleAfterIdle,
    ExpiredJob,
    ExpiredExisting,
}

async fn reject(case: Case) {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let expires = matches!(case, Case::ExpiredJob | Case::ExpiredExisting);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            max_time_ms: expires.then(|| 10_000.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let mut held = Some(jobs.ask().await.unwrap());
    let config = Config {
        idle_timeout: Duration::from_secs(3),
        ..Default::default()
    };
    let (address, task) =
        queued_listener_with_config(running.handle(), settings.clone(), jobs.clone(), config).await;
    let existing = format!(
        "protocol=json-rpc&role=bad&port=3014&existing_channel_id={}",
        api::encode(ApiType::Channel, &[3; 32])
    );
    let query = match case {
        Case::ExpiredExisting => existing.as_str(),
        Case::MissingProtocol => "",
        Case::InvalidProtocol => "protocol=other&role=bad&port=3014",
        _ => "protocol=json-rpc&role=bad&port=3014",
    };
    let mut socket = connect(address, query).await;
    if !matches!(case, Case::MissingProtocol | Case::InvalidProtocol) {
        waiting(&jobs, 1).await;
        if matches!(case, Case::InvalidRoleAfterIdle) || expires {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(5)).await;
            tokio::task::yield_now().await;
            assert!(!task.is_finished());
            assert_eq!(jobs.status().waiting, 1);
            assert_eq!(jobs.status().active, 1);
            if expires {
                tokio::time::advance(Duration::from_secs(6)).await;
            }
            tokio::time::resume();
        }
        if !expires {
            drop(held.take());
        }
    }

    // The protocol cases must finish while the sole job is still occupied.
    // Check the first frame directly so an intervening JSON reply also fails.
    let result = timeout_at(deadline(), task).await.unwrap().unwrap();
    match case {
        Case::MissingProtocol => assert!(
            matches!(
                result,
                Err(ws::Error::NativeStartup(Failure::Rejected(ref error)))
                    if error == &jsonrpc::Error::field("protocol", "missing")
            ),
            "{result:?}"
        ),
        Case::InvalidProtocol => assert!(
            matches!(
                result,
                Err(ws::Error::NativeStartup(Failure::InvalidProtocol))
            ),
            "{result:?}"
        ),
        Case::InvalidRole | Case::InvalidRoleAfterIdle => assert!(
            matches!(
                result,
                Err(ws::Error::NativeStartup(Failure::Rejected(ref error)))
                    if error == &jsonrpc::Error::field("role", "invalid")
            ),
            "{result:?}"
        ),
        Case::ExpiredExisting => assert!(
            matches!(
                result,
                Err(ws::Error::NativeStartup(Failure::LookupRole(_)))
            ),
            "{result:?}"
        ),
        Case::ExpiredJob => assert!(matches!(result, Err(ws::Error::Startup)), "{result:?}"),
    }
    let code = if matches!(case, Case::InvalidProtocol | Case::ExpiredExisting) {
        1011
    } else {
        1000
    };
    expect_close(&mut socket, code).await;
    assert_eq!(jobs.status().waiting, 0);
    assert_eq!(jobs.status().active, usize::from(held.is_some()));
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    drop(held);
    drop(timeout_at(deadline(), jobs.ask()).await.unwrap().unwrap());
    assert_eq!(jobs.status().active, 0);
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
}

#[tokio::test]
async fn missing_protocol_closes_normally_before_admission() {
    reject(Case::MissingProtocol).await;
}

#[tokio::test]
async fn invalid_protocol_closes_with_1011_before_admission() {
    reject(Case::InvalidProtocol).await;
}

#[tokio::test]
async fn invalid_fresh_role_closes_normally_after_grant() {
    reject(Case::InvalidRole).await;
}

#[tokio::test]
async fn invalid_fresh_role_after_queued_idle_closes_normally() {
    reject(Case::InvalidRoleAfterIdle).await;
}

#[tokio::test]
async fn expired_job_precedes_invalid_fresh_role_after_queued_idle() {
    reject(Case::ExpiredJob).await;
}

#[tokio::test]
async fn existing_channel_role_exception_precedes_idle_and_queue_expiry() {
    reject(Case::ExpiredExisting).await;
}

#[tokio::test]
async fn websocket_negative_minimum_depth_stops_without_json_and_releases_admission() {
    use ae_channels::{options, startup::init};
    use ae_node::channels::startup::fresh::AdmissionError;

    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, settings) = settings();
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
    for role in ["initiator", "responder"] {
        let (address, task) =
            queued_listener(running.handle(), settings.clone(), jobs.clone()).await;
        let query = query_string(role, 0, "").replace("minimum_depth=1", "minimum_depth=-1");
        let mut socket = connect(address, &query).await;
        let result = timeout_at(deadline(), task).await.unwrap().unwrap();
        assert!(
            matches!(
                &result,
                Err(ws::Error::Fresh(error)) if matches!(
                    error.as_ref(),
                    StartError::Admission(AdmissionError::Normalization(init::Error::Invalid {
                        field: "minimum_depth", value
                    })) if value == &options::Value::integer(-1)
                )
            ),
            "{role} {result:?}"
        );
        expect_close(&mut socket, 1000).await;
        assert_eq!(jobs.status().active, 0);
        assert_eq!(jobs.status().waiting, 0);
        assert_eq!(settings.admission.admitted().unwrap(), 0);
    }
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
}
