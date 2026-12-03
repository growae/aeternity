use super::*;
use crate::family::http::channels::watcher::mine;
use ae_tx::{TransactionLeaf, channels::Operation};

pub(super) async fn request(socket: &mut Client, method: &str, params: Value) -> Value {
    send(
        socket,
        json!({"jsonrpc":"2.0","id":method,"method":method,"params":params}),
    )
    .await;
    let reply = next(socket).await;
    assert_eq!(reply["id"], method, "{reply}");
    reply
}
pub(super) async fn state(socket: &mut Client) -> Value {
    request(socket, "channels.get.offchain_state", json!({})).await["result"].clone()
}
pub(super) async fn takeover(world: &mut World) {
    let mut replacement = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    assert_eq!(token(&next(&mut replacement).await), world.a_token);
    closed(&mut world.a).await;
    world.a = replacement;
}
pub(super) async fn sign_onchain(world: &mut World, kind: &str, ttl: u64, nonce: u64) {
    let (tag, ack) = match kind {
        "deposit" => ("deposit_tx", "deposit_ack"),
        "withdraw" => ("withdraw_tx", "withdraw_ack"),
        "shutdown" => ("shutdown_sign", "shutdown_sign_ack"),
        _ => unreachable!(),
    };
    let report = event(&mut world.a, &format!("channels.sign.{tag}")).await;
    let raw = api::decode_as(
        ApiType::Transaction,
        report["params"]["data"]["signed_tx"].as_str().unwrap(),
    )
    .unwrap();
    let unsigned: ae_execution::channels::state::Signed =
        ae_tx::SignedTransaction::decode(&raw).unwrap();
    let tx = unsigned.transaction().clone();
    let TransactionLeaf::Channel(channel) = tx.leaf() else {
        panic!("channel transaction")
    };
    assert_eq!(channel.ttl(), &ttl.into());
    assert_eq!(channel.nonce(), &nonce.into());
    assert_ne!(
        channel.fee(),
        &100000000000000u64.into(),
        "startup pricing is not inherited"
    );
    match (kind, channel.operation()) {
        ("deposit", Operation::Deposit { from, .. }) => assert_eq!(*from, payer().public_key()),
        ("withdraw", Operation::Withdraw { to, .. }) => assert_eq!(*to, payer().public_key()),
        ("shutdown", Operation::CloseMutual { from, .. }) => {
            assert_eq!(from.value, payer().public_key().0)
        }
        other => panic!("unexpected transaction {other:?}"),
    }
    if kind != "shutdown" {
        assert_eq!(
            report["params"]["data"]["updates"][1],
            json!({"op":"OffChainMeta","data":"onchain metadata"})
        );
    }
    let mut bytes = world.profile.signing_prefix(false);
    bytes.extend(tx.encode());
    let signed = ae_tx::SignedTransaction::new(tx, vec![payer().sign(&bytes)]);
    assert_eq!(
        request(
            &mut world.a,
            &format!("channels.{tag}"),
            json!({"signed_tx":api::encode(ApiType::Transaction,&signed.encode())})
        )
        .await["result"],
        "ok"
    );
    sign(
        &mut world.b,
        &format!("channels.sign.{ack}"),
        &format!("channels.{ack}"),
        &world.profile,
        true,
    )
    .await;
}
pub(super) async fn notice(socket: &mut Client, name: &str) {
    eprintln!("waiting for channel notice {name}");
    loop {
        let report = event(socket, "channels.info").await;
        if report["params"]["data"]["event"] == name {
            return;
        }
    }
}
async fn settle_adjustment(world: &mut World, kind: &str) {
    eprintln!("{kind}: waiting for submission reports");
    for socket in [&mut world.a, &mut world.b] {
        event(socket, "channels.on_chain_tx").await;
    }
    let handle = world.running.handle();
    mine(&handle, Kind::Micro).await;
    eprintln!("{kind}: waiting for inclusion reports");
    for socket in [&mut world.a, &mut world.b] {
        let report = event(socket, "channels.on_chain_tx").await;
        assert_eq!(
            report["params"]["data"]["info"], "channel_changed",
            "{report}"
        );
    }
    mine(&handle, Kind::Key).await;
    for socket in [&mut world.a, &mut world.b] {
        notice(socket, &format!("own_{kind}_locked")).await;
        notice(socket, &format!("{kind}_locked")).await;
    }
    let a = event(&mut world.a, "channels.update").await;
    let b = event(&mut world.b, "channels.update").await;
    assert_eq!(a["params"]["data"], b["params"]["data"]);
}
async fn balance(world: &mut World, expected: u64) {
    let account = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    for socket in [&mut world.a, &mut world.b] {
        let reply = request(
            socket,
            "channels.get.balances",
            json!({"accounts":[account]}),
        )
        .await;
        assert_eq!(reply["result"][0]["balance"], expected, "{reply}");
    }
}
#[tokio::test]
async fn onchain_websocket_takeover_deposit_withdraw_and_mutual_close_use_actor_defaults() {
    let mut world = World::with_options(true, "&ttl=777").await;
    takeover(&mut world).await;
    for (kind, amount, nonce, expected) in [
        ("deposit", 17, 2, 1000000000000007),
        ("withdraw", 5, 3, 1000000000000002),
    ] {
        // JSON-RPC does not expose a per-command TTL; this value is ignored.
        assert_eq!(
            request(
                &mut world.a,
                &format!("channels.{kind}"),
                json!({"amount":amount,"meta":["onchain metadata"],"ttl":3})
            )
            .await["result"],
            "ok"
        );
        sign_onchain(&mut world, kind, 777, nonce).await;
        settle_adjustment(&mut world, kind).await;
        balance(&mut world, expected).await;
    }
    assert_eq!(
        request(&mut world.a, "channels.shutdown", json!({})).await["result"],
        "ok"
    );
    sign_onchain(&mut world, "shutdown", 777, 4).await;
    for socket in [&mut world.a, &mut world.b] {
        let report = event(socket, "channels.on_chain_tx").await;
        assert_eq!(report["params"]["data"]["info"], "close_mutual", "{report}");
        notice(socket, "closing").await;
    }
    let h = world.running.handle();
    mine(&h, Kind::Micro).await;
    for socket in [&mut world.a, &mut world.b] {
        let report = event(socket, "channels.on_chain_tx").await;
        assert_eq!(
            report["params"]["data"]["info"], "channel_closed",
            "{report}"
        );
    }
    mine(&h, Kind::Key).await;
    for socket in [&mut world.a, &mut world.b] {
        notice(socket, "closed_confirmed").await;
        closed(socket).await;
    }
    world.stop().await;
}
#[tokio::test]
async fn onchain_websocket_signed_pricing_errors_preserve_state_and_valid_preset_accepts_negative_gas()
 {
    let mut world = World::with_options(false, "&ttl=0").await;
    let before = state(&mut world.a).await;
    for method in ["channels.deposit", "channels.withdraw"] {
        let negative = request(&mut world.a, method, json!({"amount":-1})).await;
        assert_eq!(negative["error"]["data"][0]["code"], 1002, "{negative}");
        for params in [
            json!({"amount":0}),
            json!({"amount":1,"fee":"-1"}),
            json!({"amount":1,"nonce":"-1"}),
            json!({"amount":1,"gas_price":"-1"}),
        ] {
            let reply = request(&mut world.a, method, params).await;
            assert_eq!(reply["error"]["code"], -32603, "{reply}");
            assert_eq!(state(&mut world.a).await, before);
        }
    }
    let withdrawal = request(
        &mut world.a,
        "channels.withdraw",
        json!({"amount":u64::MAX}),
    )
    .await;
    assert_eq!(withdrawal["error"]["code"], -32603, "{withdrawal}");
    let close = request(
        &mut world.a,
        "channels.shutdown",
        json!({"fee":u64::MAX.to_string()}),
    )
    .await;
    assert_eq!(close["error"]["data"][0]["code"], 1001, "{close}");
    assert_eq!(state(&mut world.a).await, before);
    // The explicit fee must also cover this node's higher miner gas-price policy.
    let reply = request(
        &mut world.a,
        "channels.deposit",
        json!({"amount":7,"fee":"100000000000001","gas_price":"-1","meta":["onchain metadata"]}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
    sign_onchain(&mut world, "deposit", 0, 2).await;
    settle_adjustment(&mut world, "deposit").await;
    balance(&mut world, 999999999999997).await;
    world.stop().await;
}
#[tokio::test]
async fn onchain_websocket_negative_startup_ttl_survives_live_takeover_but_not_cached_restart() {
    // Native caching also omits the depth strategy. Factor zero keeps the
    // restored txfee strategy at one confirmation on this tiny test chain.
    let mut world = World::with_options(false, "&minimum_depth=0").await;
    for replacement in [false, true] {
        if replacement {
            takeover(&mut world).await;
        }
        let before = state(&mut world.a).await;
        let reply = request(&mut world.a, "channels.deposit", json!({"amount":1})).await;
        assert_eq!(reply["error"]["code"], -32603, "{reply}");
        assert_eq!(state(&mut world.a).await, before);
    }
    world.leave().await;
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
    let reply = request(
        &mut world.a,
        "channels.deposit",
        json!({"amount":7,"meta":["onchain metadata"]}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
    sign_onchain(&mut world, "deposit", 0, 2).await;
    settle_adjustment(&mut world, "deposit").await;
    world.stop().await;
}
