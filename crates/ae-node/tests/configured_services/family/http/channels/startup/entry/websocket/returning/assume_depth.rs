use super::onchain::{notice, request, sign_onchain, state, takeover};
use super::*;
use crate::family::http::channels::watcher::mine;
use ae_execution::channels::state::Signed;
use ae_types::Hash256;

fn hash(report: &Value) -> Hash256 {
    Signed::decode(
        &api::decode_as(
            ApiType::Transaction,
            report["params"]["data"]["tx"].as_str().unwrap(),
        )
        .unwrap(),
    )
    .unwrap()
    .hash()
}
async fn assume(socket: &mut Client, hash: Hash256) {
    let reply = request(
        socket,
        "channels.assume_minimum_depth",
        json!({"tx_hash":api::encode(ApiType::TxHash,&hash.0)}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
}
async fn late(socket: &mut Client, hash: Hash256, kind: &str) {
    loop {
        let report = event(socket, "channels.info").await;
        if report["params"]["data"]["event"] == "minimum_depth_achieved" {
            assert_eq!(
                report["params"]["data"]["notice"], "already_assumed",
                "{report}"
            );
            assert_eq!(report["params"]["data"]["tx_type"], kind, "{report}");
            assert_eq!(
                report["params"]["data"]["tx_hash"],
                api::encode(ApiType::TxHash, &hash.0),
                "{report}"
            );
            break;
        }
    }
}
async fn same_update(world: &mut World) {
    let a = event(&mut world.a, "channels.update").await;
    let b = event(&mut world.b, "channels.update").await;
    assert_eq!(a["params"]["data"], b["params"]["data"]);
}
async fn adjustment(world: &mut World, kind: &str, nonce: u64) -> Hash256 {
    let reply = request(
        &mut world.a,
        &format!("channels.{kind}"),
        json!({"amount":1,"meta":["onchain metadata"]}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
    sign_onchain(world, kind, 0, nonce).await;
    let a = event(&mut world.a, "channels.on_chain_tx").await;
    let b = event(&mut world.b, "channels.on_chain_tx").await;
    assert_eq!(hash(&a), hash(&b));
    hash(&a)
}

#[tokio::test]
async fn websocket_assumed_funding_opens_before_inclusion_and_reports_real_depth_after_takeover() {
    let (mut world, funding) = World::funding(true, "&ttl=0").await;
    assume(&mut world.a, funding).await;
    notice(&mut world.a, "own_funding_locked").await;
    assume(&mut world.b, funding).await;
    same_update(&mut world).await;
    takeover(&mut world).await;
    let before = state(&mut world.a).await;
    mine(&world.running.handle(), Kind::Micro).await;
    for socket in [&mut world.a, &mut world.b] {
        event(socket, "channels.on_chain_tx").await;
    }
    mine(&world.running.handle(), Kind::Key).await;
    late(&mut world.a, funding, "channel_create_tx").await;
    late(&mut world.b, funding, "channel_create_tx").await;
    assert_eq!(state(&mut world.a).await, before);
    assert_eq!(state(&mut world.b).await, before);
    let again = request(
        &mut world.a,
        "channels.assume_minimum_depth",
        json!({"tx_hash":api::encode(ApiType::TxHash,&funding.0)}),
    )
    .await;
    assert_eq!(again["error"]["code"], -32603, "{again}");
    world.update().await;
    world.stop().await;
}

#[tokio::test]
async fn websocket_assumed_adjustments_advance_once_and_report_late_depth_during_signing() {
    let mut world = World::with_options(false, "&ttl=0").await;
    for (kind, nonce, tx_type) in [
        ("deposit", 2, "channel_deposit_tx"),
        ("withdraw", 3, "channel_withdraw_tx"),
    ] {
        let transaction = adjustment(&mut world, kind, nonce).await;
        assume(&mut world.a, transaction).await;
        notice(&mut world.a, &format!("own_{kind}_locked")).await;
        assume(&mut world.b, transaction).await;
        same_update(&mut world).await;
        let before = state(&mut world.a).await;
        mine(&world.running.handle(), Kind::Micro).await;
        for socket in [&mut world.a, &mut world.b] {
            event(socket, "channels.on_chain_tx").await;
        }
        let transfer = json!({"from":api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()),"to":api::encode(ApiType::AccountPubkey,responder().public_key().as_ref()),"amount":1});
        assert_eq!(
            request(&mut world.a, "channels.update.new", transfer).await["result"],
            "ok"
        );
        event(&mut world.a, "channels.sign.update").await;
        mine(&world.running.handle(), Kind::Key).await;
        late(&mut world.a, transaction, tx_type).await;
        late(&mut world.b, transaction, tx_type).await;
        super::abort::abort(&mut world.a, "channels.update", json!(42)).await;
        assert_eq!(state(&mut world.a).await, before);
        assert_eq!(state(&mut world.b).await, before);
    }
    super::solo::transfer(&mut world).await;
    world.stop().await;
}

#[tokio::test]
async fn websocket_mismatched_depth_request_waits_for_real_transition_then_rejects() {
    let mut world = World::with_options(false, "&ttl=0").await;
    let transaction = adjustment(&mut world, "deposit", 2).await;
    assume(&mut world.b, transaction).await;
    notice(&mut world.b, "own_deposit_locked").await;
    send(&mut world.a,json!({"jsonrpc":"2.0","id":"mismatch","method":"channels.assume_minimum_depth","params":{"tx_hash":api::encode(ApiType::TxHash,&[93;32])}})).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(20), world.a.next())
            .await
            .is_err()
    );
    mine(&world.running.handle(), Kind::Micro).await;
    mine(&world.running.handle(), Kind::Key).await;
    let reply = next(&mut world.a).await;
    assert_eq!(reply["id"], "mismatch", "{reply}");
    assert_eq!(reply["error"]["code"], -32603, "{reply}");
    let a = event(&mut world.a, "channels.update").await;
    let (mut updated, mut confirmed) = (false, false);
    while !updated || !confirmed {
        let report = next(&mut world.b).await;
        if report["method"] == "channels.update" {
            assert_eq!(report["params"]["data"], a["params"]["data"]);
            updated = true;
        }
        if report["params"]["data"]["event"] == "minimum_depth_achieved" {
            assert_eq!(report["params"]["data"]["notice"], "already_assumed");
            assert_eq!(
                report["params"]["data"]["tx_hash"],
                api::encode(ApiType::TxHash, &transaction.0)
            );
            confirmed = true;
        }
    }
    assert_eq!(state(&mut world.a).await, state(&mut world.b).await);
    world.stop().await;
}

#[tokio::test]
async fn websocket_assumed_closed_confirmation_replies_before_stopping_owned_channels() {
    let mut world = World::with_options(false, "&ttl=0").await;
    assert_eq!(
        request(&mut world.a, "channels.shutdown", json!({})).await["result"],
        "ok"
    );
    sign_onchain(&mut world, "shutdown", 0, 2).await;
    for socket in [&mut world.a, &mut world.b] {
        event(socket, "channels.on_chain_tx").await;
    }
    mine(&world.running.handle(), Kind::Micro).await;
    let a = event(&mut world.a, "channels.on_chain_tx").await;
    let b = event(&mut world.b, "channels.on_chain_tx").await;
    assert_eq!(a["params"]["data"]["info"], "channel_closed");
    assert_eq!(hash(&a), hash(&b));
    for socket in [&mut world.a, &mut world.b] {
        assume(socket, hash(&a)).await;
        notice(socket, "closed_confirmed").await;
        closed(socket).await;
    }
    world.stop().await;
}

#[tokio::test]
async fn websocket_assumed_depth_before_open_preserves_not_ready_and_encoding_errors() {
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
    let reply = request(
        &mut socket,
        "channels.assume_minimum_depth",
        json!({"tx_hash":api::encode(ApiType::TxHash,&[1;32])}),
    )
    .await;
    assert_eq!(reply["error"]["data"][0]["code"], 108, "{reply}");
    // The original formatter has no broken-encoding code for tx_hash, so the
    // malformed request produces no frame. A following ping still succeeds.
    send(&mut socket,json!({"jsonrpc":"2.0","id":"invalid","method":"channels.assume_minimum_depth","params":{"tx_hash":"invalid"}})).await;
    ping(&mut socket).await;
    assert!(running.shutdown().await.unwrap().status().joined);
}
