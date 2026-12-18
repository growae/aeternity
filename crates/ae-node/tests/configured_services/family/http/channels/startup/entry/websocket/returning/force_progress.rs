use super::onchain::{request, state, takeover};
use super::*;
use crate::family::http::channels::watcher::mine;
use ae_execution::channels::state::Signed;
use ae_tx::{
    TransactionLeaf,
    channels::{Operation, Update},
};

fn params(mut call: Value) -> Value {
    call["gas_price"] = json!(1_000_000_000u64);
    // Native optional-parameter filtering ignores these fields for this method.
    call["ttl"] = json!(-1);
    call["fee"] = json!(-1);
    call["block_hash"] = json!("ignored");
    call
}
fn unsigned(report: &Value) -> Signed {
    Signed::decode(
        &api::decode_as(
            ApiType::Transaction,
            report["params"]["data"]["signed_tx"].as_str().unwrap(),
        )
        .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn websocket_force_progress_signs_submits_and_applies_after_live_takeover() {
    let mut world = World::with_options(true, "&ttl=777").await;
    let call = params(super::contracts::create(&mut world).await);
    takeover(&mut world).await;
    let before = state(&mut world.a).await;
    assert_eq!(
        request(&mut world.a, "channels.force_progress", call.clone()).await["result"],
        "ok"
    );
    let report = event(&mut world.a, "channels.sign.force_progress_tx").await;
    let first = unsigned(&report);
    let TransactionLeaf::Channel(tx) = first.transaction().leaf() else {
        panic!()
    };
    assert_eq!(tx.ttl(), &0.into());
    assert_eq!(tx.nonce(), &2.into());
    let Operation::ForceProgress {
        from,
        update,
        round,
        payload,
        ..
    } = tx.operation()
    else {
        panic!()
    };
    assert_eq!(*from, payer().public_key());
    assert_eq!(*round, 3.into());
    assert!(!payload.is_empty());
    assert!(
        matches!(update, Update::CallContract { caller, gas, gas_price, .. } if *caller == payer().public_key() && *gas == 1_000_000.into() && *gas_price == 1_000_000_000u64.into())
    );
    assert_eq!(
        report["params"]["data"]["updates"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    super::abort::abort(&mut world.a, "channels.force_progress_sign", json!(42)).await;
    assert_eq!(state(&mut world.a).await, before);
    assert_eq!(
        request(&mut world.a, "channels.force_progress", call).await["result"],
        "ok"
    );
    let retry = unsigned(&event(&mut world.a, "channels.sign.force_progress_tx").await);
    let TransactionLeaf::Channel(tx) = retry.transaction().leaf() else {
        panic!()
    };
    let forced = super::solo::submit(
        &mut world.a,
        "channels.force_progress_tx",
        tx.as_ref().clone(),
        &world.profile,
        false,
    )
    .await;
    let handle = world.running.handle();
    super::solo::wait_for_pool(&handle, forced.hash()).await;
    super::solo::received_signature(&mut world.a, "force_progress_tx", &forced).await;
    assert_eq!(state(&mut world.a).await, before);
    mine(&handle, Kind::Micro).await;
    for socket in [&mut world.a, &mut world.b] {
        super::solo::report(
            socket,
            &world.channel,
            "consumed_forced_progress",
            "channel_force_progress_tx",
            &super::solo::encoded(&forced),
            &handle,
            &forced,
        )
        .await;
    }
    let after = state(&mut world.a).await;
    assert_ne!(after, before);
    assert_eq!(state(&mut world.b).await, after);
    super::solo::transfer(&mut world).await;
    world.stop().await;
}

#[tokio::test]
async fn websocket_force_progress_errors_preserve_raw_guards_ttl_and_execution_order() {
    let mut world = World::new(false).await;
    let call = params(super::contracts::create(&mut world).await);
    let before = state(&mut world.a).await;
    let mut invalid = call.clone();
    invalid["abi_version"] = json!(-1);
    // The retained startup TTL is invalid and wins before any ABI check.
    assert_eq!(
        request(&mut world.a, "channels.force_progress", invalid).await["error"]["code"],
        -32603
    );
    assert_eq!(state(&mut world.a).await, before);
    world.stop().await;

    let mut world = World::with_options(false, "&ttl=0").await;
    let call = params(super::contracts::create(&mut world).await);
    let before = state(&mut world.a).await;
    for abi in [
        json!(-1),
        json!(0),
        json!(65539),
        serde_json::from_str("18446744073709551619").unwrap(),
    ] {
        let mut invalid = call.clone();
        invalid["abi_version"] = abi;
        invalid["nonce"] = json!(-1);
        assert_eq!(
            request(&mut world.a, "channels.force_progress", invalid.clone()).await["error"]["data"]
                [0]["code"],
            1019
        );
        invalid["amount"] = json!(u64::MAX);
        assert_eq!(
            request(&mut world.a, "channels.force_progress", invalid).await["error"]["data"][0]["code"],
            1001
        );
    }
    let mut invalid = call.clone();
    invalid["nonce"] = json!(-1);
    assert_eq!(
        request(&mut world.a, "channels.force_progress", invalid).await["error"]["code"],
        -32603
    );
    for (field, value) in [
        ("amount", json!(-1)),
        ("gas_price", json!(-1)),
        ("gas", json!(-1)),
        ("gas", json!("100")),
        ("gas", json!(1.0)),
        ("gas", Value::Null),
    ] {
        let mut invalid = call.clone();
        invalid[field] = value;
        assert_eq!(
            request(&mut world.a, "channels.force_progress", invalid.clone()).await["result"],
            "ok"
        );
        send(
            &mut world.a,
            json!([
                {"jsonrpc":"2.0","id":"silent","method":"channels.force_progress","params":invalid},
                {"jsonrpc":"2.0","id":"alive","method":"channels.system","params":{"action":"ping"}}
            ]),
        )
        .await;
        assert_eq!(next(&mut world.a).await["id"], "alive");
    }
    assert_eq!(state(&mut world.a).await, before);
    world.stop().await;
}

#[tokio::test]
async fn websocket_force_progress_waits_for_peer_ack_then_uses_newest_signed_round() {
    let mut world = World::with_options(false, "&ttl=0").await;
    let call = super::contracts::create(&mut world).await;
    assert_eq!(
        request(&mut world.a, "channels.update.call_contract", call.clone()).await["result"],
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
    send(&mut world.a,json!({"jsonrpc":"2.0","id":"queued","method":"channels.force_progress","params":params(call)})).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(20), world.a.next())
            .await
            .is_err()
    );
    sign(
        &mut world.b,
        "channels.sign.update_ack",
        "channels.update_ack",
        &world.profile,
        true,
    )
    .await;
    let reply = next(&mut world.a).await;
    assert_eq!(reply["id"], "queued", "{reply}");
    assert_eq!(reply["result"], "ok", "{reply}");
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    let report = event(&mut world.a, "channels.sign.force_progress_tx").await;
    let tx = unsigned(&report);
    let TransactionLeaf::Channel(tx) = tx.transaction().leaf() else {
        panic!()
    };
    assert!(matches!(tx.operation(),Operation::ForceProgress { round, .. } if *round == 4.into()));
    super::abort::abort(&mut world.a, "channels.force_progress_sign", json!(42)).await;
    assert_eq!(state(&mut world.a).await, state(&mut world.b).await);
    world.stop().await;
}

#[tokio::test]
async fn websocket_force_progress_before_peer_open_returns_not_ready() {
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
    let call = params(super::contracts::requests().1);
    assert_eq!(
        request(&mut socket, "channels.force_progress", call).await["error"]["data"][0]["code"],
        108
    );
    ping(&mut socket).await;
    assert!(running.shutdown().await.unwrap().status().joined);
}
