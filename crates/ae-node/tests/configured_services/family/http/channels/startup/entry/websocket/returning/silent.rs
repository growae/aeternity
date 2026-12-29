use super::onchain::{request, state};
use super::*;

#[tokio::test]
async fn awaiting_open_preserves_implicit_replies_notifications_and_mixed_batches() {
    let lab = Lab::new();
    let (mut running, _, _) = launch_mode(&lab, true).await;
    let address = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap()[4]
        .status()
        .address;
    let mut socket = connect(
        address,
        &query_string("responder", 0, "&keep_running=false"),
    )
    .await;
    token(&next(&mut socket).await);
    let methods = [
        "channels.history.fetch",
        "channels.clean_contract_calls",
        "channels.get.offchain_state",
        "channels.leave",
    ];
    let calls =
        methods.map(|method| json!({"jsonrpc":"2.0", "id":method, "method":method, "params":{}}));
    // Without explicit replies the frontend acknowledges each ID in order.
    send(&mut socket, json!(calls)).await;
    let expected = methods
        .map(|id| json!({"jsonrpc":"2.0", "version":1, "channel_id":null, "id":id, "result":"ok"}));
    assert_eq!(next(&mut socket).await, json!(expected));

    // The same requests with no IDs emit nothing. A subsequent ping is a
    // deterministic barrier and the first response on the socket.
    let notifications =
        methods.map(|method| json!({"jsonrpc":"2.0", "method":method, "params":{}}));
    send(&mut socket, json!(notifications)).await;
    ping(&mut socket).await;

    // A real not_ready error survives and suppresses all implicit replies.
    let mut batch = calls.to_vec();
    let balances = json!({"jsonrpc":"2.0", "id":9, "method":"channels.get.balances", "params":{"accounts":[]}});
    batch.insert(1, balances.clone());
    send(&mut socket, Value::Array(batch)).await;
    let reply = next(&mut socket).await;
    assert_eq!(reply["id"], 9, "{reply}");
    assert_eq!(reply["error"]["request"], balances);
    assert_eq!(reply["error"]["data"][0]["code"], 108);
    let invalid = request(&mut socket, "channels.history.fetch", json!({"n":"bad"})).await;
    assert_eq!(invalid["error"]["code"], -32603, "{invalid}");
    ping(&mut socket).await;
    let h = running.handle();
    assert!(running.shutdown().await.unwrap().status().joined);
    let status = h.channels().unwrap();
    assert_eq!(
        (status.admitted, status.websockets, status.jobs.active),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn cached_responder_ignores_leave_result_and_can_still_reestablish() {
    let mut world = World::new(false).await;
    world.leave().await;
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    assert_ne!(token(&next(&mut world.b).await), world.b_token);
    let before = state(&mut world.b).await;
    assert!(before.is_object());
    // The restored responder is waiting for its peer. Leave is an unknown
    // request in this phase and the WebSocket frontend ignores the result.
    let reply = request(&mut world.b, "channels.leave", json!({})).await;
    assert_eq!(reply["result"], "ok", "{reply}");
    assert_eq!(state(&mut world.b).await, before);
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

#[tokio::test]
async fn contract_call_round_guard_precedes_lookup_and_follows_parameter_decoding() {
    let mut world = World::new(false).await;
    let before = state(&mut world.a).await;
    let method = "channels.get.contract_call";
    let query = |round: i64| {
        json!({
            "contract_id": api::encode(ApiType::ContractPubkey, &[21;32]),
            "caller_id": api::encode(ApiType::AccountPubkey, payer().public_key().as_ref()),
            "round": round,
        })
    };
    for round in [-1, 0] {
        let reply = request(&mut world.a, method, query(round)).await;
        assert_eq!(reply["result"], "ok", "{reply}");
    }
    let mut malformed = query(0);
    malformed["contract_id"] = json!("invalid");
    let reply = request(&mut world.a, method, malformed.clone()).await;
    assert_eq!(reply["error"]["data"][0]["code"], 1006, "{reply}");
    malformed["round"] = json!("0");
    let reply = request(&mut world.a, method, malformed).await;
    assert_eq!(reply["error"]["data"][0]["code"], 1008, "{reply}");

    // Only the positive round reaches the actor and reports call_not_found.
    let batch = [-1, 1, 0]
        .map(|round| json!({"jsonrpc":"2.0", "id":round, "method":method, "params":query(round)}));
    send(&mut world.a, json!(batch)).await;
    let reply = next(&mut world.a).await;
    assert_eq!(reply["id"], 1, "{reply}");
    assert_eq!(reply["channel_id"], world.channel);
    assert_eq!(reply["error"]["data"][0]["code"], 1004, "{reply}");
    assert_eq!(state(&mut world.a).await, before);
    world.stop().await;
}

#[tokio::test]
async fn peer_acknowledged_leave_interrupts_a_postponed_call_without_a_partial_batch() {
    let mut world = World::new(false).await;
    let h = world.running.handle();
    // The first leave goes to the peer. The second call cannot complete
    // before the owner exits from awaiting_leave_ack. Even the earlier
    // pong must be discarded when the synchronous call loses its owner.
    send(
        &mut world.a,
        json!([
            {"jsonrpc":"2.0","id":7,"method":"channels.system","params":{"action":"ping"}},
            {"jsonrpc":"2.0","id":8,"method":"channels.leave"},
            {"jsonrpc":"2.0","id":9,"method":"channels.leave"}
        ]),
    )
    .await;
    expect_close(&mut world.a, 1011).await;
    let left = event(&mut world.b, "channels.leave").await;
    assert_eq!(left["params"]["channel_id"], world.channel);
    closed(&mut world.b).await;
    until(|| {
        let s = h.channels().unwrap();
        s.admitted == 0 && s.websockets == 0 && s.jobs.active == 0
    })
    .await;

    // The peer handshake finished and both sides can resume their state.
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    token(&next(&mut world.b).await);
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    token(&next(&mut world.a).await);
    for socket in [&mut world.a, &mut world.b] {
        let update = event(socket, "channels.update").await;
        assert_eq!(update["params"]["data"], left["params"]["data"]);
    }
    world.update().await;
    world.stop().await;
}
