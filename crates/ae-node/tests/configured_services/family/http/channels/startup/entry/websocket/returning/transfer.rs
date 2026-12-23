use super::onchain::{request, state};
use super::*;

const METHOD: &str = "channels.update.new";

fn transfer_call(from: &str, to: &str, amount: i64) -> Value {
    json!({"jsonrpc":"2.0","method":METHOD,"params":{"from":from,"to":to,"amount":amount}})
}

fn rejection(call: &Value, channel: Option<&str>, code: u16, message: &str) -> Value {
    json!({
        "jsonrpc":"2.0", "version":1, "id":call["id"], "channel_id":channel,
        "error":{"code":3, "message":"Rejected", "request":call,
            "data":[{"code":code,"message":message}]}
    })
}

#[tokio::test]
async fn open_channel_transfer_rejects_wrong_pairs_before_signing_and_accepts_both_directions() {
    let mut world = World::new(false).await;
    let before_a = state(&mut world.a).await;
    let before_b = state(&mut world.b).await;
    assert!(before_a.is_object() && before_b.is_object());
    let a = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let b = api::encode(ApiType::AccountPubkey, responder().public_key().as_ref());
    let other = |last| {
        let mut key = [0; 32];
        key[31] = last;
        api::encode(ApiType::AccountPubkey, &key)
    };
    let x = other(42);
    let y = other(43);
    let channel = Some(world.channel.as_str());
    // Mirror aehttp_sc_SUITE:sc_ws_failed_update for both senders.
    for (socket, from, to, first, second) in [
        (&mut world.a, &a, &b, &x, &y),
        (&mut world.b, &b, &a, &y, &x),
    ] {
        // Errors are explicit even for requests without an id.
        let call = transfer_call(first, second, 1);
        send(socket, call.clone()).await;
        assert_eq!(
            next(socket).await,
            rejection(&call, channel, 1003, "Invalid pubkeys")
        );

        let calls = [
            (
                transfer_call(from, to, 3_000_000_000_000_000),
                1001,
                "Insufficient balance",
            ),
            (transfer_call(from, to, -1), 1002, "Negative amount"),
            (transfer_call(from, from, -1), 1002, "Negative amount"),
            (transfer_call(from, from, 1), 1003, "Invalid pubkeys"),
            (transfer_call(first, to, 1), 1003, "Invalid pubkeys"),
            (transfer_call(from, second, 1), 1003, "Invalid pubkeys"),
        ];
        let mut batch = Vec::new();
        let mut expected = Vec::new();
        for (id, (mut call, code, message)) in calls.into_iter().enumerate() {
            call["id"] = json!(id);
            call["params"]["meta"] = json!(["note"]);
            expected.push(rejection(&call, channel, code, message));
            batch.push(call);
        }
        send(socket, Value::Array(batch)).await;
        assert_eq!(next(socket).await, Value::Array(expected));
    }
    // State reads are barriers on both sockets. No signature prompt or peer
    // update should be waiting ahead of either reply.
    assert_eq!(state(&mut world.a).await, before_a);
    assert_eq!(state(&mut world.b).await, before_b);
    world.update().await;

    // The initiator can also propose a transfer in the opposite direction.
    let reverse = json!({"from":b,"to":a,"amount":1});
    assert_eq!(request(&mut world.a, METHOD, reverse).await["result"], "ok");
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
    let left = event(&mut world.a, "channels.update").await;
    let right = event(&mut world.b, "channels.update").await;
    assert_eq!(left["params"]["data"], right["params"]["data"]);
    let balances = request(
        &mut world.a,
        "channels.get.balances",
        json!({"accounts":[a,b]}),
    )
    .await;
    assert_eq!(
        balances["result"],
        json!([
            {"account":a,"balance":999_999_999_999_990u64},
            {"account":b,"balance":2_000_000_000_000_010u64}
        ])
    );
    world.stop().await;
}

#[tokio::test]
async fn awaiting_open_transfer_precedes_pair_check_but_follows_amount_check() {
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
    let a = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    for (amount, code, message) in [(1, 108, "Not ready"), (-1, 1002, "Negative amount")] {
        let mut call = transfer_call(&a, &a, amount);
        call["id"] = json!(amount);
        send(&mut socket, call.clone()).await;
        assert_eq!(
            next(&mut socket).await,
            rejection(&call, None, code, message)
        );
    }
    ping(&mut socket).await;
    assert!(running.shutdown().await.unwrap().status().joined);
}
