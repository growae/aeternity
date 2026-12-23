use super::*;
use ae_channels::{jsonrpc, startup::Failure};

fn query(channel: &str) -> String {
    format!("protocol=json-rpc&role=responder&port=3014&existing_channel_id={channel}")
}

async fn check_replies(address: std::net::SocketAddr, channel: &str, found: bool) {
    let missing = (2000, "Missing field: existing_fsm_id");
    let invalid = (1016, "Invalid fsm id");
    for (suffix, detail) in [
        ("", Some(missing)),
        ("&existing_fsm_id=", Some(invalid)),
        ("&existing_fsm_id=not_an_id", Some(invalid)),
        ("&existing_fsm_id", None),
    ] {
        let mut socket = connect(address, &(query(channel) + suffix)).await;
        if let Some((code, message)) = detail.filter(|_| found) {
            assert_eq!(
                next(&mut socket).await,
                json!({
                    "jsonrpc":"2.0", "version":1, "channel_id":null, "id":null,
                    "error":{"code":3, "message":"Rejected", "request":{},
                        "data":[{"code":code, "message":message}]}
                })
            );
        }
        expect_close(&mut socket, 1000).await;
    }
}

#[tokio::test]
async fn live_identifier_errors_preserve_both_channel_clients() {
    let mut world = World::new(true).await;
    check_replies(world.address, &world.channel, true).await;
    let unknown = api::encode(ApiType::Channel, &[93; 32]);
    check_replies(world.address, &unknown, false).await;
    ping(&mut world.a).await;
    ping(&mut world.b).await;
    let h = world.running.handle();
    until(|| h.channels().unwrap().jobs.active == 0).await;
    assert_eq!(h.channels().unwrap().admitted, 2);
    world.stop().await;
}

#[tokio::test]
async fn cached_identifier_errors_leave_the_original_session_available() {
    let mut world = World::new(false).await;
    world.leave().await;
    check_replies(world.address, &world.channel, true).await;
    let h = world.running.handle();
    until(|| h.channels().unwrap().jobs.active == 0).await;
    assert_eq!(h.channels().unwrap().admitted, 0);
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    assert_ne!(token(&next(&mut world.b).await), world.b_token);
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    assert_ne!(token(&next(&mut world.a).await), world.a_token);
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    world.update().await;
    world.stop().await;
}

async fn delayed_request(expire_job: bool) {
    let mut world = World::new(true).await;
    let (manager, settings) = settings();
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_time_ms: expire_job.then(|| 10_000.into()),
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
    let (address, task) = queued_listener_with_config(
        world.running.handle(),
        Arc::new(settings),
        jobs.clone(),
        config,
    )
    .await;
    let mut socket = connect(address, &query(&world.channel)).await;
    waiting(&jobs, 1).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(if expire_job { 11 } else { 5 })).await;
    tokio::time::resume();
    let mut occupied = Some(occupied);
    if !expire_job {
        drop(occupied.take());
    }
    let result = timeout_at(deadline(), task).await.unwrap().unwrap();
    if expire_job {
        assert!(matches!(result, Err(ws::Error::Startup)), "{result:?}");
    } else {
        assert!(
            matches!(result, Err(ws::Error::NativeStartup(Failure::Rejected(ref error)))
            if error == &jsonrpc::Error::field("existing_fsm_id_wrapper", "missing")),
            "{result:?}"
        );
    }
    expect_close(&mut socket, 1000).await;
    assert_eq!(jobs.status().waiting, 0);
    assert_eq!(jobs.status().active, usize::from(expire_job));
    drop(occupied);
    ping(&mut world.b).await;
    manager.shutdown().await;
    owner.shutdown().await;
    world.stop().await;
}

#[tokio::test]
async fn queued_idle_suppresses_missing_identifier_reply_but_preserves_internal_error() {
    delayed_request(false).await;
}

#[tokio::test]
async fn queue_expiry_takes_precedence_over_a_missing_identifier() {
    delayed_request(true).await;
}
