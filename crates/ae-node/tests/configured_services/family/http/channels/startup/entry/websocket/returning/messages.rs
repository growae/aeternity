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
async fn websocket_byte_list_messages_preserve_the_inband_limit_and_history() {
    let mut world = World::new(false).await;
    let (a, b) = (account(false), account(true));

    // The peer limit counts flattened bytes. A list of integer bytes can
    // exceed the ordinary JSON value budget well before reaching it.
    let maximum = ae_channels::codec::MAX_INBAND_MESSAGE;
    let bytes = vec![b'x'; maximum];
    send(&mut world.a, message("full", json!(bytes), None, &b)).await;
    assert_eq!(next(&mut world.a).await["result"], "ok");
    let expected = "x".repeat(maximum);
    received(&mut world.b, &world.channel, &a, &b, &expected).await;

    for bad in [json!(vec![0; maximum + 1]), json!([bytes, [256]])] {
        send(&mut world.a, message("bad", bad.clone(), None, &b)).await;
        let error = next(&mut world.a).await;
        assert_eq!(error["error"]["code"], -32000);
        assert_eq!(error["error"]["request"]["params"]["info"], bad);
    }

    // A mixed batch preserves the explicit reply and delivers the nested
    // iolist once. Neither rejected payload reaches the peer or its history.
    let nested = json!(["a", [vec![98; maximum - 2]], "c"]);
    send(
        &mut world.a,
        json!([
            message("nested", nested, None, &b),
            {"jsonrpc":"2.0","id":"ping","method":"channels.system","params":{"action":"ping"}}
        ]),
    )
    .await;
    let reply = next(&mut world.a).await;
    assert_eq!(reply["id"], "ping");
    assert_eq!(reply["result"]["tag"], "pong");
    let nested = format!("a{}c", "b".repeat(maximum - 2));
    received(&mut world.b, &world.channel, &a, &b, &nested).await;
    for (socket, direction) in [(&mut world.a, "send"), (&mut world.b, "receive")] {
        let rows = history(socket, direction).await;
        assert_eq!(rows.as_array().unwrap().len(), 2);
        assert_eq!(rows[0]["info"]["info"], nested);
        assert_eq!(rows[1]["info"]["info"], expected);
    }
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
async fn websocket_messages_switch_to_the_final_channel_id_at_the_first_signature() {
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
    let (from, to) = (account(false), account(true));
    let ack = |id: &str, channel: Option<&str>| {
        json!({
            "jsonrpc":"2.0","version":1,"id":id,"channel_id":channel,"result":"ok"
        })
    };
    // History encodes the channel and participants twice.
    let logged = |id: &str, info: &str| {
        json!({
            "channel_id":id, "info":info,
            "from":api::encode(ApiType::AccountPubkey, from.as_bytes()),
            "to":api::encode(ApiType::AccountPubkey, to.as_bytes())
        })
    };

    let create = event(&mut a, "channels.sign.initiator_sign").await;
    let opening = super::onchain::request(
        &mut a,
        "channels.history.fetch",
        json!({"n":1,"type":["snd"]}),
    )
    .await;
    assert_eq!(opening["result"][0]["tag"], "channel_open");
    let temporary = opening["result"][0]["info"]["temporary_channel_id"]
        .as_str()
        .unwrap();
    send(&mut a, message("early", json!("before signing"), None, &to)).await;
    assert_eq!(next(&mut a).await, ack("early", None));
    let sent = history(&mut a, "send").await;
    assert_eq!(sent.as_array().unwrap().len(), 1);
    assert_eq!(sent[0]["info"], logged(temporary, "before signing"));

    // funding_created follows the temporary message on the same peer stream.
    sign_report(&mut a, create, "channels.initiator_sign", &profile, false).await;
    let funding = loop {
        let frame = next(&mut b).await;
        if frame["method"] == "channels.sign.responder_sign" {
            break frame;
        }
        assert_eq!(frame["method"], "channels.info", "{frame}");
    };
    assert_eq!(history(&mut b, "receive").await, json!([]));
    let channel = funding["params"]["channel_id"].as_str().unwrap().to_owned();
    let encoded = api::encode(ApiType::Channel, channel.as_bytes());
    assert_ne!(temporary, encoded.as_str());
    let delivered = |info: &str| {
        json!({
            "jsonrpc":"2.0","version":1,"method":"channels.message",
            "params":{"channel_id":channel,
                "data":{"message":{"channel_id":channel,"from":from,"to":to,"info":info}}}
        })
    };

    // The initiator's socket learns the final ID on a later report.
    send(
        &mut a,
        message("pending", json!("before funding"), None, &to),
    )
    .await;
    assert_eq!(next(&mut a).await, ack("pending", None));
    assert_eq!(next(&mut b).await, delivered("before funding"));
    let sent = history(&mut a, "send").await;
    let received = history(&mut b, "receive").await;
    assert_eq!(sent.as_array().unwrap().len(), 2);
    assert_eq!(received.as_array().unwrap().len(), 1);
    assert_eq!(sent[0]["info"], logged(&encoded, "before funding"));
    assert_eq!(received[0]["info"], sent[0]["info"]);
    assert_eq!(sent[1]["info"], logged(temporary, "before signing"));

    sign_report(&mut b, funding, "channels.responder_sign", &profile, true).await;
    event(&mut a, "channels.on_chain_tx").await;
    event(&mut b, "channels.on_chain_tx").await;
    let h = running.handle();
    crate::family::http::channels::watcher::mine(&h, Kind::Micro).await;
    crate::family::http::channels::watcher::mine(&h, Kind::Key).await;
    for socket in [&mut a, &mut b] {
        let opened = event(socket, "channels.update").await;
        assert_eq!(opened["params"]["channel_id"], channel);
    }
    send(&mut a, message("after", json!("after funding"), None, &to)).await;
    assert_eq!(next(&mut a).await, ack("after", Some(&channel)));
    assert_eq!(next(&mut b).await, delivered("after funding"));
    for (socket, direction, before) in [(&mut a, "send", sent), (&mut b, "receive", received)] {
        let after = history(socket, direction).await;
        assert_eq!(after[0]["info"], logged(&encoded, "after funding"));
        assert_eq!(
            &after.as_array().unwrap()[1..],
            before.as_array().unwrap().as_slice()
        );
    }
    assert!(running.shutdown().await.unwrap().status().joined);
}
