use super::*;
use ae_node::operational_log::{Handle as Log, Level, Limits, Owner, Settings, Sink};

fn records(log: &Log) -> Vec<String> {
    std::fs::read_to_string(log.settings().root.join(Sink::General.filename()))
        .unwrap()
        .lines()
        .map(|line| {
            let value: Value = serde_json::from_str(line).unwrap();
            assert_eq!(value["level"], "debug");
            assert_eq!(value["sink"], Sink::General.filename());
            let message = value["message"].as_str().unwrap();
            assert!(message.len() <= 4099);
            message.to_owned()
        })
        .collect()
}
fn contains(rows: &[String], direction: &str, kind: &str) -> bool {
    let prefix = format!("channel {direction}: Tuple([Atom(\"{kind}\")");
    rows.iter().any(|row| row.starts_with(&prefix))
}

#[tokio::test]
async fn configured_channel_logs_follow_funding_cached_reconnect_and_signed_updates() {
    let lab = Lab::new();
    let logger = Owner::open(
        Settings {
            root: lab.0.join("channel-log"),
            level: None,
            hwm: None,
            history_layout: None,
        },
        Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let log = logger.handle();
    assert!(log.enabled(Sink::General, Level::Debug));
    let (mut world, _) = World::funding_with_logging(false, "", false, Some(log.clone())).await;
    let node = world.running.handle();
    crate::family::http::channels::watcher::mine(&node, Kind::Micro).await;
    crate::family::http::channels::watcher::mine(&node, Kind::Key).await;
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    timeout_at(deadline(), log.flush()).await.unwrap().unwrap();
    let initial = records(&log);
    for kind in [
        "channel_open",
        "channel_accept",
        "funding_created",
        "funding_signed",
        "funding_locked",
    ] {
        for direction in ["send", "receive"] {
            assert!(
                contains(&initial, direction, kind),
                "{direction} {kind}: {initial:?}"
            );
        }
    }
    let mut policy = log.settings();
    policy.level = Some(Level::Info);
    log.configure(policy.clone()).unwrap();
    assert!(!log.enabled(Sink::General, Level::Debug));
    assert!(log.enabled(Sink::General, Level::Info));
    messages::exchange(&mut world).await;
    timeout_at(deadline(), log.flush()).await.unwrap().unwrap();
    assert_eq!(records(&log), initial);
    policy.level = Some(Level::Debug);
    log.configure(policy).unwrap();
    world.leave().await;
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    let b = token(&next(&mut world.b).await);
    assert_ne!(b, world.b_token);
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    let a = token(&next(&mut world.a).await);
    assert_ne!(a, world.a_token);
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    timeout_at(deadline(), log.flush()).await.unwrap().unwrap();
    let restored = records(&log);
    for kind in [
        "leave",
        "leave_ack",
        "channel_reestablish",
        "channel_reest_ack",
    ] {
        for direction in ["send", "receive"] {
            assert!(
                contains(&restored, direction, kind),
                "{direction} {kind}: {restored:?}"
            );
        }
    }
    // An ordinary long inband message reaches the peer intact while its
    // diagnostic text stays bounded. No payload or history encoder is changed.
    let to = api::encode(ApiType::AccountPubkey, responder().public_key().as_ref());
    let payload = "ordinary message ".repeat(600);
    send(&mut world.a, json!({"jsonrpc":"2.0","id":"long","method":"channels.message","params":{"to":to,"info":payload}})).await;
    assert_eq!(next(&mut world.a).await["result"], "ok");
    let delivered = event(&mut world.b, "channels.message").await;
    assert_eq!(delivered["params"]["data"]["message"]["info"], payload);
    timeout_at(deadline(), log.flush()).await.unwrap().unwrap();
    let before_close = records(&log);
    assert!(before_close.iter().any(|row| row.ends_with("...")));
    log.close();
    assert!(!log.enabled(Sink::General, Level::Debug));
    world.update().await;
    world.stop().await;
    let status = timeout_at(deadline(), logger.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(status.joined && !status.accepting);
    assert_eq!(records(&log), before_close);
}
