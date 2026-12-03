use super::*;
fn account(responding: bool) -> String {
    api::encode(
        ApiType::AccountPubkey,
        if responding {
            responder().public_key()
        } else {
            payer().public_key()
        }
        .as_ref(),
    )
}
fn message(id: &str, info: Value, from: Option<&str>, to: &str) -> Value {
    let mut params = json!({"to":to,"info":info});
    if let Some(from) = from {
        params["from"] = json!(from);
    }
    json!({"jsonrpc":"2.0","id":id,"method":"channels.message","params":params})
}
async fn received(socket: &mut Client, channel: &str, from: &str, to: &str, info: &str) {
    let report = event(socket, "channels.message").await;
    assert_eq!(
        report["params"]["data"]["message"],
        json!({"channel_id":channel,"from":from,"to":to,"info":info}),
        "{report}"
    );
}
pub(super) async fn exchange(world: &mut World) {
    let (a, b) = (account(false), account(true));
    send(
        &mut world.a,
        message("message", json!("after reconnect"), None, &b),
    )
    .await;
    assert_eq!(next(&mut world.a).await["result"], "ok");
    received(&mut world.b, &world.channel, &a, &b, "after reconnect").await;
}
async fn history(socket: &mut Client, direction: &str) -> Value {
    send(socket,json!({"jsonrpc":"2.0","id":"history","method":"channels.history.fetch","params":{"n":64,"type":[if direction == "send" { "snd" } else { "rcv" }]}})).await;
    let reply = next(socket).await;
    assert_eq!(reply["id"], "history", "{reply}");
    Value::Array(
        reply["result"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| v["tag"] == "inband_msg")
            .cloned()
            .collect(),
    )
}

#[tokio::test]
async fn websocket_messages_preserve_iodata_limits_errors_and_mixed_batch_replies() {
    let mut world = World::new(false).await;
    let (a, b) = (account(false), account(true));
    for (input, expected) in [
        (json!("hé"), "hé".into()),
        (json!(["a", [0, 255, [98]], "z"]), "a\0�bz".into()),
        (json!([]), String::new()),
        (json!("a".repeat(65000)), "a".repeat(65000)),
    ] {
        send(&mut world.a, message("valid", input, None, &b)).await;
        assert_eq!(next(&mut world.a).await["result"], "ok");
        received(&mut world.b, &world.channel, &a, &b, &expected).await;
    }
    for input in [
        json!({"text":"object"}),
        json!(65),
        json!(null),
        json!(true),
        json!([256]),
        json!([-1]),
        json!([1.0]),
        json!("a".repeat(65001)),
    ] {
        send(&mut world.a, message("invalid", input, None, &b)).await;
        assert_eq!(next(&mut world.a).await["error"]["code"], -32000);
    }
    for (from, to) in [(Some(b.as_str()), b.as_str()), (None, a.as_str())] {
        send(
            &mut world.a,
            message("address", json!("bad address"), from, to),
        )
        .await;
        assert_eq!(next(&mut world.a).await["error"]["code"], -32603);
    }
    send(&mut world.a,json!([message("silent",json!("batch"),Some(&a),&b),{"jsonrpc":"2.0","id":"ping","method":"channels.system","params":{"action":"ping"}}])).await;
    let reply = next(&mut world.a).await;
    assert!(
        reply.is_object(),
        "the native single reply is unwrapped: {reply}"
    );
    assert_eq!(reply["id"], "ping");
    received(&mut world.b, &world.channel, &a, &b, "batch").await;
    let sent = history(&mut world.a, "send").await;
    let received = history(&mut world.b, "receive").await;
    assert_eq!(sent.as_array().unwrap().len(), 5, "{sent}");
    assert_eq!(received.as_array().unwrap().len(), 5, "{received}");
    // The reference history formatter applies its API encoder twice.
    assert_eq!(
        sent[0]["info"]["channel_id"],
        api::encode(ApiType::Channel, world.channel.as_bytes())
    );
    world.stop().await;
}

#[tokio::test]
async fn websocket_message_during_signature_does_not_conflict_with_update() {
    let mut world = World::new(false).await;
    let (a, b) = (account(false), account(true));
    send(&mut world.a,json!([
        {"jsonrpc":"2.0","id":"transfer","method":"channels.update.new","params":{"from":a,"to":b,"amount":1}},
        message("during",json!("while signing"),None,&b)
    ])).await;
    let reply = next(&mut world.a).await;
    assert_eq!(reply.as_array().unwrap().len(), 2, "{reply}");
    assert!(
        reply
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["result"] == "ok")
    );
    received(&mut world.b, &world.channel, &a, &b, "while signing").await;
    sign(
        &mut world.a,
        "channels.sign.update",
        "channels.update",
        &world.profile,
        false,
    )
    .await;
    sign(
        &mut world.b,
        "channels.sign.update_ack",
        "channels.update_ack",
        &world.profile,
        true,
    )
    .await;
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    world.stop().await;
}

#[tokio::test]
async fn websocket_message_forwarding_uses_actor_policy_for_both_address_directions() {
    let mut world = World::with_options(false, "&msg_forwarding=true").await;
    let (a, b) = (account(false), account(true));
    let outsider = api::encode(ApiType::AccountPubkey, &[99; 32]);
    send(
        &mut world.a,
        message("forwarded", json!("forwarded"), Some(&outsider), &b),
    )
    .await;
    assert_eq!(next(&mut world.a).await["result"], "ok");
    received(&mut world.b, &world.channel, &outsider, &b, "forwarded").await;
    send(
        &mut world.a,
        message("please_forward", json!("please forward"), None, &outsider),
    )
    .await;
    assert_eq!(next(&mut world.a).await["result"], "ok");
    received(
        &mut world.b,
        &world.channel,
        &a,
        &outsider,
        "please forward",
    )
    .await;
    world.stop().await;
}

#[tokio::test]
async fn recovering_responder_logs_messages_without_replaying_them_to_future_peer() {
    let mut world = World::new(false).await;
    world.leave().await;
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    token(&next(&mut world.b).await);
    send(
        &mut world.b,
        message("absent", json!("no attached peer"), None, &account(false)),
    )
    .await;
    assert_eq!(next(&mut world.b).await["result"], "ok");
    let sent = history(&mut world.b, "send").await;
    assert_eq!(sent.as_array().unwrap().len(), 1, "{sent}");
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    token(&next(&mut world.a).await);
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    exchange(&mut world).await;
    let received = history(&mut world.a, "receive").await;
    assert_eq!(
        received,
        json!([]),
        "a detached responder must not replay old messages"
    );
    world.stop().await;
}

#[tokio::test]
async fn awaiting_open_message_admission_runs_after_payload_validation() {
    let lab = Lab::new();
    let (mut running, _, _) = launch_mode(&lab, true).await;
    let address = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap()[4]
        .status()
        .address;
    let mut b = connect(
        address,
        &query_string("responder", 0, "&keep_running=false"),
    )
    .await;
    token(&next(&mut b).await);
    send(
        &mut b,
        message("valid", json!("hello"), None, &account(false)),
    )
    .await;
    assert_eq!(next(&mut b).await["error"]["data"][0]["code"], 108);
    send(
        &mut b,
        message("invalid", json!({"not":"iodata"}), None, &account(false)),
    )
    .await;
    assert_eq!(next(&mut b).await["error"]["code"], -32000);
    ping(&mut b).await;
    assert!(running.shutdown().await.unwrap().status().joined);
}

#[tokio::test]
async fn pre_funding_message_is_logged_with_temporary_id_and_discarded_by_peer() {
    let lab = Lab::new();
    let (mut running, profile, _) = launch_mode(&lab, true).await;
    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let address = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap()[4]
        .status()
        .address;
    let mut b = connect(
        address,
        &query_string("responder", port, "&keep_running=false"),
    )
    .await;
    token(&next(&mut b).await);
    let mut a = connect(
        address,
        &query_string("initiator", port, "&keep_running=false"),
    )
    .await;
    token(&next(&mut a).await);
    sign(
        &mut a,
        "channels.sign.initiator_sign",
        "channels.initiator_sign",
        &profile,
        false,
    )
    .await;
    send(
        &mut a,
        message("early", json!("before funding"), None, &account(true)),
    )
    .await;
    assert_eq!(next(&mut a).await["result"], "ok");
    let sent = history(&mut a, "send").await;
    assert_eq!(sent.as_array().unwrap().len(), 1, "{sent}");
    sign(
        &mut b,
        "channels.sign.responder_sign",
        "channels.responder_sign",
        &profile,
        true,
    )
    .await;
    event(&mut a, "channels.on_chain_tx").await;
    event(&mut b, "channels.on_chain_tx").await;
    let h = running.handle();
    info::mine(&h, 1, Kind::Micro).await;
    info::mine(&h, 1, Kind::Key).await;
    let opened = event(&mut a, "channels.update").await;
    event(&mut b, "channels.update").await;
    let channel = opened["params"]["channel_id"].as_str().unwrap();
    assert_ne!(
        sent[0]["info"]["channel_id"],
        api::encode(ApiType::Channel, channel.as_bytes())
    );
    send(
        &mut a,
        message("after", json!("after funding"), None, &account(true)),
    )
    .await;
    assert_eq!(next(&mut a).await["result"], "ok");
    received(
        &mut b,
        channel,
        &account(false),
        &account(true),
        "after funding",
    )
    .await;
    assert_eq!(
        history(&mut b, "receive").await.as_array().unwrap().len(),
        1
    );
    assert!(running.shutdown().await.unwrap().status().joined);
}
