use super::onchain::{notice, request, state};
use super::*;

fn transfer() -> Value {
    json!({"from":api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()),
        "to":api::encode(ApiType::AccountPubkey,responder().public_key().as_ref()),"amount":1})
}
async fn history(socket: &mut Client) -> Value {
    // Native received snapshot_solo entries cannot be rendered. The socket
    // assertions inspect reports and sends; owner tests compare raw records.
    let reply = request(
        socket,
        "channels.history.fetch",
        json!({"n":128,"type":["rpt","snd","req"]}),
    )
    .await;
    assert!(reply["result"].is_array(), "{reply}");
    reply["result"].clone()
}
fn denied(reply: Value) {
    assert_eq!(reply["error"]["data"][0]["code"], 1018, "{reply}");
}
async fn begin(socket: &mut Client, method: &str, params: Value, tag: &str) {
    let reply = request(socket, method, params).await;
    assert_eq!(reply["result"], "ok", "{method}: {reply}");
    event(socket, &format!("channels.sign.{tag}")).await;
}
pub(super) async fn abort(socket: &mut Client, method: &str, code: Value) {
    let reply = request(socket, method, json!({"error":code})).await;
    assert_eq!(reply["result"], "ok", "{reply}");
    notice(socket, "aborted_update").await;
}

#[tokio::test]
async fn websocket_abort_local_calls_preserve_ledger_and_reject_wrong_tags_without_conflicts() {
    let mut world = World::with_options(false, "&log_keep=128&ttl=0").await;
    world.update().await;
    let before = state(&mut world.a).await;
    for (method, params, request_tag, response_tag) in [
        ("channels.update.new", transfer(), "update", "update"),
        (
            "channels.deposit",
            json!({"amount":1}),
            "deposit_tx",
            "deposit_tx",
        ),
        (
            "channels.withdraw",
            json!({"amount":1}),
            "withdraw_tx",
            "withdraw_tx",
        ),
        (
            "channels.shutdown",
            json!({}),
            "shutdown_sign",
            "shutdown_sign",
        ),
        (
            "channels.close_solo",
            json!({}),
            "close_solo_sign",
            "close_solo_sign",
        ),
        (
            "channels.snapshot_solo",
            json!({}),
            "snapshot_solo_tx",
            "snapshot_solo_sign",
        ),
    ] {
        for code in [json!(42), json!("+0042")] {
            begin(&mut world.a, method, params.clone(), request_tag).await;
            let log = history(&mut world.a).await;
            denied(request(&mut world.a, "channels.initiator_sign", json!({"error":42})).await);
            denied(
                request(
                    &mut world.a,
                    "channels.snapshot_solo_tx",
                    json!({"error":"2"}),
                )
                .await,
            );
            assert_eq!(
                history(&mut world.a).await,
                log,
                "denied calls changed history"
            );
            abort(&mut world.a, &format!("channels.{response_tag}"), code).await;
            assert_eq!(state(&mut world.a).await, before, "{method}");
            let log = history(&mut world.a).await;
            assert!(
                log.as_array()
                    .unwrap()
                    .iter()
                    .all(|e| e["tag"] != "conflict"),
                "{log}"
            );
            denied(
                request(
                    &mut world.a,
                    &format!("channels.{response_tag}"),
                    json!({"error":42}),
                )
                .await,
            );
            assert_eq!(history(&mut world.a).await, log);
        }
    }
    let latest = super::solo::transfer(&mut world).await;
    let signed = ae_execution::channels::state::Signed::decode(
        &api::decode_as(ApiType::Transaction, latest.as_str().unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(signed.transaction().leaf().nonce(), &3.into());
    world.stop().await;
}

#[tokio::test]
async fn websocket_abort_acknowledgements_send_correct_peer_errors_without_local_conflicts() {
    let mut world = World::with_options(false, "&log_keep=128&ttl=0").await;
    let before = state(&mut world.b).await;
    for (method, params, tag, ack, error_tag) in [
        (
            "channels.update.new",
            transfer(),
            "update",
            "update_ack",
            "update_error",
        ),
        (
            "channels.deposit",
            json!({"amount":1}),
            "deposit_tx",
            "deposit_ack",
            "deposit_error",
        ),
        (
            "channels.withdraw",
            json!({"amount":1}),
            "withdraw_tx",
            "withdraw_ack",
            "withdraw_error",
        ),
        (
            "channels.shutdown",
            json!({}),
            "shutdown_sign",
            "shutdown_sign_ack",
            "shutdown_error",
        ),
    ] {
        let reply = request(&mut world.a, method, params).await;
        assert_eq!(reply["result"], "ok", "{method}: {reply}");
        sign(
            &mut world.a,
            &format!("channels.sign.{tag}"),
            &format!("channels.{tag}"),
            &world.profile,
            false,
        )
        .await;
        event(&mut world.b, &format!("channels.sign.{ack}")).await;
        abort(&mut world.b, &format!("channels.{ack}"), json!(42)).await;
        let conflict = event(&mut world.a, "channels.conflict").await;
        assert_eq!(conflict["params"]["data"]["error_code"], 42, "{conflict}");
        assert_eq!(state(&mut world.b).await, before);
        let log = history(&mut world.b).await;
        let log = log.as_array().unwrap();
        assert!(log.iter().all(|e| e["tag"] != "conflict"), "{log:?}");
        assert!(
            log.iter().any(|e| e["type"] == "send"
                && e["tag"] == error_tag
                && e["info"]["error_code"] == 42),
            "{log:?}"
        );
    }
    world.update().await;
    world.stop().await;
}

#[tokio::test]
async fn websocket_abort_numeric_string_ack_terminates_transport_after_acknowledging_call() {
    let mut world = World::new(false).await;
    assert_eq!(
        request(&mut world.a, "channels.update.new", transfer()).await["result"],
        "ok"
    );
    sign(
        &mut world.a,
        "channels.sign.update",
        "channels.update",
        &world.profile,
        false,
    )
    .await;
    event(&mut world.b, "channels.sign.update_ack").await;
    abort(&mut world.b, "channels.update_ack", json!("42")).await;
    closed(&mut world.a).await;
    closed(&mut world.b).await;
    let h = world.running.handle();
    until(|| {
        let s = h.channels().unwrap();
        s.admitted == 0 && s.websockets == 0
    })
    .await;
    world.stop().await;
}

#[tokio::test]
async fn websocket_abort_recovery_denies_immediately_then_accepts_local_close_before_attachment() {
    let mut world = World::new(false).await;
    world.leave().await;
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    world.b_token = token(&next(&mut world.b).await);
    denied(request(&mut world.b, "channels.update", json!({"error":"42"})).await);
    begin(
        &mut world.b,
        "channels.close_solo",
        json!({}),
        "close_solo_sign",
    )
    .await;
    abort(&mut world.b, "channels.close_solo_sign", json!("42")).await;
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    world.a_token = token(&next(&mut world.a).await);
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    world.update().await;
    world.stop().await;
}

#[tokio::test]
async fn websocket_abort_funding_calls_are_denied_without_losing_signatures() {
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
    // awaiting_open answers calls before checking the sign tag. After
    // attachment the same abort reaches the funding-specific refusal.
    for (method, code) in [
        ("channels.responder_sign", json!("42")),
        ("channels.initiator_sign", json!(1)),
        ("channels.update_ack", json!("+0042")),
        ("channels.snapshot_solo_tx", json!(65535)),
    ] {
        let params = json!({"error":code});
        let reply = request(&mut b, method, params.clone()).await;
        assert_eq!(
            reply,
            json!({
                "jsonrpc":"2.0","version":1,"channel_id":null,"id":method,
                "error":{"code":3,"message":"Rejected",
                    "data":[{"code":108,"message":"Not ready"}],
                    "request":{"jsonrpc":"2.0","id":method,"method":method,"params":params}}
            })
        );
    }
    // Invalid codes fail in the JSON-RPC layer before the FSM sees them.
    for code in [json!(0), json!("65536")] {
        let reply = request(&mut b, "channels.responder_sign", json!({"error":code})).await;
        assert_eq!(reply["error"]["code"], -32603, "{reply}");
    }
    ping(&mut b).await;
    let mut a = connect(
        address,
        &query_string("initiator", port, "&keep_running=false"),
    )
    .await;
    token(&next(&mut a).await);
    let initial = event(&mut a, "channels.sign.initiator_sign").await;
    let before = history(&mut a).await;
    for code in [json!(42), json!("42")] {
        denied(request(&mut a, "channels.initiator_sign", json!({"error":code})).await);
    }
    assert_eq!(history(&mut a).await, before);
    sign_report(&mut a, initial, "channels.initiator_sign", &profile, false).await;
    let initial = event(&mut b, "channels.sign.responder_sign").await;
    let before = history(&mut b).await;
    for code in [json!(42), json!("42")] {
        denied(request(&mut b, "channels.responder_sign", json!({"error":code})).await);
    }
    assert_eq!(history(&mut b).await, before);
    sign_report(&mut b, initial, "channels.responder_sign", &profile, true).await;
    event(&mut a, "channels.on_chain_tx").await;
    event(&mut b, "channels.on_chain_tx").await;
    let h = running.handle();
    crate::family::http::channels::watcher::mine(&h, Kind::Micro).await;
    crate::family::http::channels::watcher::mine(&h, Kind::Key).await;
    event(&mut a, "channels.update").await;
    event(&mut b, "channels.update").await;
    assert!(running.shutdown().await.unwrap().status().joined);
    let s = h.channels().unwrap();
    assert_eq!((s.admitted, s.websockets, s.jobs.active), (0, 0, 0));
}
