use super::onchain::{notice, request, state, takeover};
use super::*;
use crate::family::http::channels::watcher::mine;
use ae_execution::channels::state::Signed;
use ae_state::transport::Proofs;
use ae_tx::{ChannelTransaction, Transaction, TransactionLeaf, channels::Operation};

async fn candidate(socket: &mut Client, method: &str, ttl: u64, nonce: u64) -> ChannelTransaction {
    eprintln!("waiting for solo signing request {method}");
    let report = event(socket, method).await;
    let signed = Signed::decode(
        &api::decode_as(
            ApiType::Transaction,
            report["params"]["data"]["signed_tx"].as_str().unwrap(),
        )
        .unwrap(),
    )
    .unwrap();
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!()
    };
    assert_eq!(tx.ttl(), &ttl.into());
    assert_eq!(tx.nonce(), &nonce.into());
    assert_eq!(report["params"]["data"]["updates"], json!([]));
    tx.as_ref().clone()
}
pub(super) async fn submit(
    socket: &mut Client,
    method: &str,
    tx: ChannelTransaction,
    profile: &ae_protocol::NetworkProfile,
    respondent: bool,
) -> Signed {
    let tx = Transaction::new(TransactionLeaf::Channel(Box::new(tx)));
    let mut data = profile.signing_prefix(false);
    data.extend(tx.encode());
    let signature = if respondent {
        responder().sign(&data)
    } else {
        payer().sign(&data)
    };
    let signed = Signed::new(tx, vec![signature]);
    let reply = request(
        socket,
        method,
        json!({"signed_tx":api::encode(ApiType::Transaction,&signed.encode())}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
    signed
}
pub(super) fn encoded(tx: &Signed) -> String {
    api::encode(ApiType::Transaction, &tx.encode())
}

pub(super) async fn received_signature(socket: &mut Client, tag: &str, tx: &Signed) {
    // signed is not an allowed JSON tag filter. Ask for the newest receive
    // before mining, excluding earlier unrenderable snapshot_solo atoms.
    let reply = request(
        socket,
        "channels.history.fetch",
        json!({"n":1,"type":["rcv"]}),
    )
    .await;
    let rows = reply["result"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    check_signature(&rows[0], tag, tx);
}

fn check_signature(row: &Value, tag: &str, tx: &Signed) {
    assert_eq!(row["type"], "receive");
    assert_eq!(row["tag"], "signed");
    assert_eq!(
        row["info"],
        json!({"tx_type":tag,"tx":api::encode(ApiType::Transaction,encoded(tx).as_bytes())})
    );
}

async fn received_unlock(world: &mut World, settle: &Signed) {
    // Only the waiting settler receives the unlock. Read before the
    // subsequent microblock triggers channel_closed on both sockets.
    let method = "channels.history.fetch";
    let history = request(&mut world.b, method, json!({"n":2,"type":["rcv"]})).await;
    let rows = history["result"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["type"], "receive");
    assert_eq!(rows[0]["tag"], "channel_unlocked");
    assert_eq!(rows[0]["info"], "encode_error");
    check_signature(&rows[1], "settle_tx", settle);
    let other = request(&mut world.a, method, json!({"n":1,"type":["rcv"]})).await;
    assert_eq!(other["result"][0]["tag"], "channel_closing");

    // Public filters reject this tag even though it occurs in output.
    let params = json!({"tag":["channel_unlocked"]});
    let invalid = request(&mut world.b, method, params.clone()).await;
    assert_eq!(invalid["error"]["code"], -32603);
    assert_eq!(invalid["error"]["request"]["params"], params);
}

pub(super) async fn report(
    socket: &mut Client,
    channel: &str,
    name: &str,
    kind: &str,
    tx: &str,
    handle: &node::Handle,
    mined: &Signed,
) {
    // Do not skip an intervening report. A stale close reports the latest
    // jointly signed state, while the watcher received the stale transaction.
    let data = json!({"tx":tx,"type":kind,"info":name});
    assert_eq!(
        next(socket).await,
        json!({"jsonrpc":"2.0","version":1,"method":"channels.on_chain_tx",
            "params":{"channel_id":channel,"data":data}})
    );
    if name == "can_slash" {
        assert_eq!(
            next(socket).await,
            json!({"jsonrpc":"2.0","version":1,"method":"channels.info",
                "params":{"channel_id":channel,"data":{"event":"closing"}}})
        );
    }
    let reply = request(
        socket,
        "channels.history.fetch",
        json!({"n":2,"type":["rpt"],"tag":["on_chain_tx"]}),
    )
    .await;
    let rows = reply["result"].as_array().unwrap();
    let mut expected = data;
    expected["tx"] = json!(api::encode(ApiType::Transaction, tx.as_bytes()));
    assert_eq!(rows[0]["type"], "report");
    assert_eq!(rows[0]["tag"], "on_chain_tx");
    assert_eq!(rows[0]["info"], expected);
    assert_eq!(rows.iter().filter(|row| row["info"] == expected).count(), 1);

    // Read the callback and its report together, newest first. Public filters
    // allow the on_chain_tx report tag but not the raw watcher tags.
    let closing = name == "can_slash";
    let index = usize::from(closing);
    let reply = request(
        socket,
        "channels.history.fetch",
        json!({"n":index + 2,"type":["rpt","rcv"]}),
    )
    .await;
    let entries = reply["result"].as_array().unwrap();
    assert_eq!(entries.len(), index + 2);
    if closing {
        assert_eq!(entries[0]["tag"], "info");
        assert_ne!(encoded(mined), tx);
    }
    assert_eq!(entries[index], rows[0]);
    let received = &entries[index + 1];
    let tag = match name {
        "can_slash" | "solo_closing" => "channel_closing",
        "channel_closed" => "channel_closed",
        _ => "channel_changed",
    };
    assert_eq!(received["type"], "receive");
    assert_eq!(received["tag"], tag);

    // The controlled chain stays at this micro until both clients finish.
    let id = api::decode_as(ApiType::Channel, channel).unwrap();
    let observation = handle
        .channel_closing_observation(id.try_into().unwrap(), Default::default(), deadline())
        .await
        .unwrap();
    let twice = |kind, bytes: &[u8]| api::encode(kind, api::encode(kind, bytes).as_bytes());
    let body = &received["info"];
    assert_eq!(body["tx"], twice(ApiType::Transaction, &mined.encode()));
    assert_eq!(body["tx_hash"], twice(ApiType::TxHash, &mined.hash().0));
    assert_eq!(
        body["block_hash"],
        twice(ApiType::MicroBlockHash, &observation.tip.0)
    );
    if tag == "channel_closed" {
        assert!(observation.channel.is_none());
        assert_eq!(body["height"], observation.height);
        assert_eq!(body["tx_type"], kind);
    } else {
        let state = observation.channel.unwrap();
        assert_eq!(
            body["chan_id"],
            api::encode(ApiType::Channel, channel.as_bytes())
        );
        assert_eq!(body["channel"]["id"], channel);
        assert_eq!(body["channel"]["round"], state.round.to_u64().unwrap());
        assert_eq!(
            body["channel"]["state_hash"],
            api::encode(ApiType::State, &state.state_hash)
        );
        assert_eq!(
            body["channel"]["locked_until"],
            state.locked_until.to_u64().unwrap()
        );
    }
}

pub(super) async fn transfer(world: &mut World) -> Value {
    transfer_at(world, None).await
}
async fn transfer_at(world: &mut World, block: Option<[u8; 32]>) -> Value {
    let from = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let to = api::encode(ApiType::AccountPubkey, responder().public_key().as_ref());
    let mut params = json!({"from":from,"to":to,"amount":1});
    if let Some(hash) = block {
        params["block_hash"] = json!(api::encode(ApiType::KeyBlockHash, &hash));
    }
    assert_eq!(
        request(&mut world.a, "channels.update.new", params).await["result"],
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
    sign(
        &mut world.b,
        "channels.sign.update_ack",
        "channels.update_ack",
        &world.profile,
        true,
    )
    .await;
    let a = event(&mut world.a, "channels.update").await;
    let b = event(&mut world.b, "channels.update").await;
    assert_eq!(a["params"]["data"], b["params"]["data"]);
    a["params"]["data"]["state"].clone()
}
async fn peer_update_pins(world: &mut World, count: usize) -> Vec<Value> {
    async fn pins(socket: &mut Client, direction: &str, count: usize) -> Vec<Value> {
        let history = request(
            socket,
            "channels.history.fetch",
            json!({"n": count, "type":[direction], "tag":["update"]}),
        )
        .await;
        let updates = history["result"].as_array().unwrap();
        assert_eq!(updates.len(), count, "{history}");
        updates
            .iter()
            .map(|row| row["info"]["block_hash"].clone())
            .collect()
    }
    let sent = pins(&mut world.a, "snd", count).await;
    assert_eq!(sent, pins(&mut world.b, "rcv", count).await);
    sent
}

#[tokio::test]
async fn websocket_live_takeover_keeps_block_selection_until_cached_restart() {
    let mut world = World::with_options(
        false,
        "&bh_delta_not_older_than=10&bh_delta_not_newer_than=0&bh_delta_pick=1",
    )
    .await;
    let handle = world.running.handle();
    // Funding closes at key 2. The initial update selects key 1.
    transfer(&mut world).await;
    takeover(&mut world).await;
    mine(&handle, Kind::Key).await;
    // The live actor now selects key 2. An explicit zero hash requests
    // the top environment for that update alone.
    transfer(&mut world).await;
    transfer_at(&mut world, Some([0; 32])).await;
    transfer(&mut world).await;
    let live = peer_update_pins(&mut world, 4).await;

    // aesc_fsm:opts_to_cache/0 omits block_hash_delta. Starting new actors
    // from the saved channel therefore restores the default tip selection.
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
    transfer(&mut world).await;
    let restored = peer_update_pins(&mut world, 1).await;
    let exit = world.running.shutdown().await.unwrap();
    assert!(exit.status().joined);
    let status = handle.channels().unwrap();
    assert!(status.joined);
    assert_eq!(
        (status.admitted, status.websockets, status.jobs.active),
        (0, 0, 0)
    );
    let view = exit
        .configured()
        .unwrap()
        .chain()
        .database()
        .view()
        .unwrap();
    let key = |height| view.canonical_key(height).unwrap().unwrap().0;
    // Native channel history applies the micro block hash encoder twice,
    // including when the pinned block is a key block.
    let encoded = |hash: [u8; 32]| {
        let inner = api::encode(ApiType::MicroBlockHash, &hash);
        json!(api::encode(ApiType::MicroBlockHash, inner.as_bytes()))
    };
    assert_eq!(live, [key(2), [0; 32], key(2), key(1)].map(encoded));
    assert_eq!(restored, [encoded(key(3))]);
}
async fn pooled(h: &node::Handle, hash: ae_types::Hash256) -> bool {
    h.pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
        .peek(20, None, None)
        .unwrap()
        .await
        .unwrap()
        .iter()
        .any(|tx| tx.hash() == hash)
}
pub(super) async fn wait_for_pool(h: &node::Handle, hash: ae_types::Hash256) {
    // Native signed responses acknowledge the cast, before the actor finishes
    // authentication and pool admission. Observe admission before mining.
    timeout_at(deadline(), async {
        while !pooled(h, hash).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn solo_websocket_calls_before_channel_open_report_not_ready_and_keep_the_owner() {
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
    for method in [
        "channels.close_solo",
        "channels.snapshot_solo",
        "channels.slash",
        "channels.settle",
    ] {
        let reply = request(&mut socket, method, json!({})).await;
        assert_eq!(reply["error"]["data"][0]["code"], 108, "{reply}");
    }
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
async fn solo_websocket_snapshot_stale_close_slash_and_delayed_settle_complete_after_takeover() {
    let mut world = World::with_options(true, "&ttl=777").await;
    // The snapshot adds one more key before the stale close. Ensure
    // shutdown reaches fee splitting at the resulting height of five.
    for _ in 0..2 {
        mine(&world.running.handle(), Kind::Key).await;
    }
    takeover(&mut world).await;
    let not_offchain = request(&mut world.a, "channels.snapshot_solo", json!({})).await;
    assert_eq!(
        not_offchain["error"]["data"][0]["code"], 1012,
        "{not_offchain}"
    );
    world.update().await;
    let accounts = [payer().public_key(), responder().public_key()]
        .map(|key| api::encode(ApiType::AccountPubkey, key.as_ref()));
    let poi = request(
        &mut world.a,
        "channels.get.poi",
        json!({"accounts":accounts}),
    )
    .await;
    let proof = Proofs::deserialize(
        &api::decode_as(ApiType::Poi, poi["result"]["poi"].as_str().unwrap()).unwrap(),
        Default::default(),
    )
    .unwrap();
    let reply = request(
        &mut world.a,
        "channels.snapshot_solo",
        json!({"ttl":-1,"block_hash":api::encode(ApiType::KeyBlockHash,&[99;32])}),
    )
    .await;
    assert_eq!(
        reply["result"], "ok",
        "TTL and pin are not exposed by this JSON-RPC method: {reply}"
    );
    let tx = candidate(&mut world.a, "channels.sign.snapshot_solo_tx", 777, 2).await;
    let snapshot = submit(
        &mut world.a,
        "channels.snapshot_solo_sign",
        tx,
        &world.profile,
        false,
    )
    .await;
    let h = world.running.handle();
    wait_for_pool(&h, snapshot.hash()).await;
    received_signature(&mut world.a, "snapshot_solo_tx", &snapshot).await;
    mine(&h, Kind::Micro).await;
    for socket in [&mut world.a, &mut world.b] {
        report(
            socket,
            &world.channel,
            "channel_changed",
            "channel_snapshot_solo_tx",
            &encoded(&snapshot),
            &h,
            &snapshot,
        )
        .await;
    }
    mine(&h, Kind::Key).await;
    let depth = loop {
        let report = event(&mut world.a, "channels.info").await;
        if report["params"]["data"]["event"] == "min_depth_achieved" {
            break report;
        }
    };
    assert_eq!(
        depth["params"]["data"],
        json!({
            "event":"min_depth_achieved",
            "type":"channel_snapshot_solo_tx",
            "tx_hash":ae_codec::jsx::clean_string(&snapshot.hash().0),
        })
    );
    let history = request(
        &mut world.a,
        "channels.history.fetch",
        json!({"type":["rpt"],"tag":["info"],"n":1}),
    )
    .await;
    assert_eq!(
        history["result"][0]["info"],
        json!({
            "event":"min_depth_achieved",
            "type":"channel_snapshot_solo_tx",
            "tx_hash":api::encode(ApiType::TxHash,&snapshot.hash().0),
        }),
        "{history}"
    );
    let already = request(
        &mut world.a,
        "channels.snapshot_solo",
        json!({"fee":"-1","nonce":"-1"}),
    )
    .await;
    assert_eq!(already["error"]["data"][0]["code"], 1013, "{already}");
    assert!(!pooled(&h, snapshot.hash()).await);
    let latest = transfer(&mut world).await;
    assert_eq!(
        request(&mut world.a, "channels.close_solo", json!({})).await["result"],
        "ok"
    );
    let tx = candidate(&mut world.a, "channels.sign.close_solo_sign", 777, 3).await;
    let Operation::CloseSolo { channel, from, .. } = tx.operation() else {
        panic!()
    };
    assert_eq!(*from, payer().public_key());
    // Native accepts another signed close template. The old proof and empty
    // payload close the snapshotted round, exercising the peer's real slash.
    let stale = ChannelTransaction::new(
        Operation::CloseSolo {
            channel: *channel,
            from: *from,
            payload: vec![],
            proof,
        },
        tx.nonce().clone(),
        tx.fee().clone(),
        tx.ttl().clone(),
        Default::default(),
    )
    .unwrap();
    let close = submit(
        &mut world.a,
        "channels.close_solo_sign",
        stale,
        &world.profile,
        false,
    )
    .await;
    wait_for_pool(&h, close.hash()).await;
    received_signature(&mut world.a, "close_solo_tx", &close).await;
    mine(&h, Kind::Micro).await;
    for socket in [&mut world.a, &mut world.b] {
        report(
            socket,
            &world.channel,
            "can_slash",
            "channel_offchain_tx",
            latest.as_str().unwrap(),
            &h,
            &close,
        )
        .await;
    }
    for socket in [&mut world.a, &mut world.b] {
        oversize_fee(socket, &world.channel, true).await;
    }
    for method in ["channels.close_solo", "channels.snapshot_solo"] {
        assert_eq!(
            request(&mut world.a, method, json!({})).await["error"]["code"],
            -32603
        );
    }
    // Native watcher history orders same-height microblocks by hash.
    mine(&h, Kind::Key).await;
    let before_abort = state(&mut world.b).await;
    assert_eq!(
        request(&mut world.b, "channels.slash", json!({})).await["result"],
        "ok"
    );
    candidate(&mut world.b, "channels.sign.slash_tx", 777, 1).await;
    super::abort::abort(&mut world.b, "channels.slash_sign", json!(42)).await;
    assert_eq!(state(&mut world.b).await, before_abort);
    assert_eq!(
        request(&mut world.b, "channels.slash", json!({})).await["result"],
        "ok"
    );
    let tx = candidate(&mut world.b, "channels.sign.slash_tx", 777, 1).await;
    assert!(matches!(tx.operation(),Operation::Slash{from,..} if *from==responder().public_key()));
    let slash = submit(
        &mut world.b,
        "channels.slash_sign",
        tx,
        &world.profile,
        true,
    )
    .await;
    wait_for_pool(&h, slash.hash()).await;
    received_signature(&mut world.b, "slash_tx", &slash).await;
    mine(&h, Kind::Micro).await;
    for socket in [&mut world.a, &mut world.b] {
        report(
            socket,
            &world.channel,
            "solo_closing",
            "channel_slash_tx",
            &encoded(&slash),
            &h,
            &slash,
        )
        .await;
    }
    let before_abort = state(&mut world.b).await;
    assert_eq!(
        request(&mut world.b, "channels.settle", json!({})).await["result"],
        "ok"
    );
    candidate(&mut world.b, "channels.sign.settle_sign", 777, 2).await;
    super::abort::abort(&mut world.b, "channels.settle_sign", json!("42")).await;
    assert_eq!(state(&mut world.b).await, before_abort);
    assert_eq!(
        request(&mut world.b, "channels.settle", json!({})).await["result"],
        "ok"
    );
    let tx = candidate(&mut world.b, "channels.sign.settle_sign", 777, 2).await;
    let settle = submit(
        &mut world.b,
        "channels.settle_sign",
        tx,
        &world.profile,
        true,
    )
    .await;
    assert!(
        !pooled(&h, settle.hash()).await,
        "settlement waits for unlock"
    );
    received_signature(&mut world.b, "settle_tx", &settle).await;
    for _ in 0..6 {
        mine(&h, Kind::Key).await;
    }
    wait_for_pool(&h, settle.hash()).await;
    received_unlock(&mut world, &settle).await;
    mine(&h, Kind::Micro).await;
    for socket in [&mut world.a, &mut world.b] {
        report(
            socket,
            &world.channel,
            "channel_closed",
            "channel_settle_tx",
            &encoded(&settle),
            &h,
            &settle,
        )
        .await;
    }
    mine(&h, Kind::Key).await;
    for socket in [&mut world.a, &mut world.b] {
        notice(socket, "closed_confirmed").await;
        closed(socket).await;
    }
    world.stop().await;
}

#[tokio::test]
async fn history_count_uses_the_decoded_integer_and_preserves_the_connection() {
    let mut world = World::with_options(false, "&ttl=0").await;
    let method = "channels.history.fetch";
    let params = |n: Value| json!({"type":["rpt"],"tag":["info"],"n":n});
    let baseline = request(&mut world.a, method, params(json!(64))).await;
    let reports = baseline["result"].as_array().unwrap();
    assert!(reports.len() >= 2);
    let zeros = "0".repeat(4096);
    let huge = "9".repeat(4097);
    for (count, expected) in [
        (json!(format!("+{zeros}1")), 1),
        (json!(format!("{zeros}2")), 2),
        (json!(huge), reports.len()),
        (json!(format!("-{huge}")), 1),
        (json!(0), 1),
        (json!("-0"), 1),
    ] {
        let reply = request(&mut world.a, method, params(count)).await;
        assert_eq!(reply["result"], json!(reports[..expected]));
    }
    let invalid = params(json!(format!("{zeros}1_")));
    let reply = request(&mut world.a, method, invalid.clone()).await;
    assert_eq!(reply["error"]["code"], -32603);
    assert_eq!(reply["error"]["request"]["params"], invalid);
    let reply = request(&mut world.a, method, params(json!(2))).await;
    assert_eq!(reply["result"], json!(reports[..2]));
    world.stop().await;
}

async fn repeated_history_filters(socket: &mut Client) {
    let method = "channels.history.fetch";
    let filters = json!({"n":1,"type":["req","rpt"],"tag":["debug","info"]});
    let baseline = request(socket, method, filters).await;
    assert_eq!(baseline["result"][0]["tag"], "info", "{baseline}");
    assert_eq!(baseline["result"][0]["type"], "report");

    // The matching type and tag both occur only after the first 64 entries.
    // Invalid final entries must still be rejected, even after a valid match.
    let mut types = vec!["req"; 64];
    types.push("rpt");
    let mut tags = vec!["debug"; 64];
    tags.push("info");
    let repeated = json!({"n":1,"type":types,"tag":tags});
    for (key, bad) in [("type", "evt"), ("tag", "close")] {
        let mut invalid = repeated.clone();
        invalid[key].as_array_mut().unwrap().push(json!(bad));
        let reply = request(socket, method, invalid.clone()).await;
        assert_eq!(reply["error"]["code"], -32603, "{reply}");
        assert_eq!(reply["error"]["request"]["params"], invalid);
    }
    let reply = request(socket, method, repeated).await;
    assert_eq!(reply["result"], baseline["result"]);
    // Selecting the rejected snapshot atom still takes the implicit
    // acknowledgement path rather than producing an empty history.
    let received = request(socket, method, json!({"type":vec!["rcv";65]})).await;
    assert_eq!(received["result"], "ok");
    let empty = request(socket, method, json!({"tag":[]})).await;
    assert_eq!(empty["result"], json!([]));
}

#[tokio::test]
async fn solo_websocket_raw_pricing_and_snapshot_errors_preserve_stable_state() {
    let mut world = World::with_options(false, "&ttl=0").await;
    let before = state(&mut world.a).await;
    for method in ["channels.slash", "channels.settle"] {
        let reply = request(&mut world.a, method, json!({"nonce":"-1"})).await;
        assert_eq!(reply["error"]["code"], -32603, "{reply}");
    }
    let snap = request(
        &mut world.a,
        "channels.snapshot_solo",
        json!({"fee":"-1","nonce":"-1"}),
    )
    .await;
    assert_eq!(snap["error"]["data"][0]["code"], 1012, "{snap}");
    // Native logs the snapshot request as an atom even when it is rejected.
    // fold_history cannot encode that entry. The frontend catches it and
    // falls back to the ordinary acknowledgement for a request with an ID.
    assert_eq!(
        request(&mut world.a, "channels.history.fetch", json!({})).await["result"],
        "ok"
    );
    assert!(
        request(
            &mut world.a,
            "channels.history.fetch",
            json!({"type":["rpt"]})
        )
        .await["result"]
            .is_array()
    );
    repeated_history_filters(&mut world.a).await;
    for params in [
        json!({"fee":"-1"}),
        json!({"nonce":"-1"}),
        json!({"gas_price":"-1"}),
    ] {
        let reply = request(&mut world.a, "channels.close_solo", params).await;
        assert_eq!(reply["error"]["code"], -32603, "{reply}");
        assert_eq!(state(&mut world.a).await, before);
    }
    world.update().await;
    let before = state(&mut world.a).await;
    let history =
        request(&mut world.a, "channels.history.fetch", json!({"n":1})).await["result"].clone();
    assert!(history.is_array());
    let invalid = request(
        &mut world.a,
        "channels.snapshot_solo",
        json!({"nonce":"-1"}),
    )
    .await;
    assert_eq!(invalid["error"]["code"], -32603, "{invalid}");
    assert_eq!(state(&mut world.a).await, before);
    assert_eq!(
        request(&mut world.a, "channels.history.fetch", json!({"n":1})).await["result"],
        history
    );
    world.stop().await;
}

#[tokio::test]
async fn solo_websocket_invalid_actor_ttl_precedes_snapshot_eligibility_after_takeover() {
    let mut world = World::new(true).await;
    takeover(&mut world).await;
    let before = state(&mut world.a).await;
    let history =
        request(&mut world.a, "channels.history.fetch", json!({"n":1})).await["result"].clone();
    assert!(history.is_array());
    for method in ["channels.snapshot_solo", "channels.close_solo"] {
        let reply = request(
            &mut world.a,
            method,
            json!({"ttl":777,"nonce":"-1","fee":"-1"}),
        )
        .await;
        assert_eq!(reply["error"]["code"], -32603, "{reply}");
        assert_eq!(state(&mut world.a).await, before);
        assert_eq!(
            request(&mut world.a, "channels.history.fetch", json!({"n":1})).await["result"],
            history
        );
    }
    world.stop().await;
}

async fn restart_responder(world: &mut World) {
    world.leave().await;
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    world.b_token = token(&next(&mut world.b).await);
}

#[tokio::test]
async fn cached_responder_close_rejection_keeps_pending_attachment_and_reestablishes() {
    let mut world = World::new(false).await;
    restart_responder(&mut world).await;
    let invalid = request(&mut world.b, "channels.snapshot_solo", json!({"fee":-1})).await;
    assert_eq!(invalid["error"]["data"][0]["code"], 1012, "{invalid}");
    assert_eq!(
        request(&mut world.b, "channels.close_solo", json!({})).await["result"],
        "ok"
    );
    candidate(&mut world.b, "channels.sign.close_solo_sign", 0, 1).await;
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    world.a_token = token(&next(&mut world.a).await);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(30),
            event(&mut world.a, "channels.update")
        )
        .await
        .is_err(),
        "peer reestablished before signature rejection"
    );
    let reply = request(
        &mut world.b,
        "channels.close_solo_sign",
        json!({"error":42}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    world.update().await;
    world.stop().await;
}

// A solo submission can be the restored responder's first entry to
// open. It reports the jointly signed ledger, even without a peer.
// Read both frames strictly so duplicates also fail the next query.
async fn first_restored_update(world: &mut World, before: &Value) {
    assert_eq!(
        next(&mut world.b).await,
        json!({
            "jsonrpc":"2.0","version":1,"method":"channels.info",
            "params":{"channel_id":world.channel,"data":{"event":"open"}}
        })
    );
    let saved = before["signed_tx"].as_str().unwrap();
    assert_eq!(
        next(&mut world.b).await,
        json!({
            "jsonrpc":"2.0","version":1,"method":"channels.update",
            "params":{"channel_id":world.channel,"data":{"state":saved}}
        })
    );
}

#[tokio::test]
async fn cached_responder_snapshot_submits_without_peer_and_keeps_restored_ledger() {
    let mut world = World::new(false).await;
    world.update().await;
    restart_responder(&mut world).await;
    let before = state(&mut world.b).await;
    let bad = request(&mut world.b, "channels.snapshot_solo", json!({"fee":-1})).await;
    assert!(bad.get("error").is_some(), "{bad}");
    assert_eq!(state(&mut world.b).await, before);
    assert_eq!(
        request(&mut world.b, "channels.snapshot_solo", json!({})).await["result"],
        "ok"
    );
    let tx = candidate(&mut world.b, "channels.sign.snapshot_solo_tx", 0, 1).await;
    let signed = submit(
        &mut world.b,
        "channels.snapshot_solo_sign",
        tx,
        &world.profile,
        true,
    )
    .await;
    let h = world.running.handle();
    until(|| h.channels().unwrap().admitted == 1).await;
    wait_for_pool(&h, signed.hash()).await;
    first_restored_update(&mut world, &before).await;
    mine(&h, Kind::Micro).await;
    assert_eq!(state(&mut world.b).await, before);
    ping(&mut world.b).await;
    world.stop().await;
}

#[tokio::test]
async fn cached_responder_close_submits_without_peer_or_fabricated_watcher() {
    let mut world = World::new(false).await;
    restart_responder(&mut world).await;
    let before = state(&mut world.b).await;
    assert_eq!(
        request(&mut world.b, "channels.close_solo", json!({})).await["result"],
        "ok"
    );
    let tx = candidate(&mut world.b, "channels.sign.close_solo_sign", 0, 1).await;
    let signed = submit(
        &mut world.b,
        "channels.close_solo_sign",
        tx,
        &world.profile,
        true,
    )
    .await;
    let h = world.running.handle();
    wait_for_pool(&h, signed.hash()).await;
    first_restored_update(&mut world, &before).await;
    mine(&h, Kind::Micro).await;
    assert_eq!(state(&mut world.b).await, before);
    ping(&mut world.b).await;
    world.stop().await;
}

#[tokio::test]
async fn cached_responder_shutdown_joins_unsigned_solo_and_pending_listener() {
    let mut world = World::new(false).await;
    restart_responder(&mut world).await;
    assert_eq!(
        request(&mut world.b, "channels.close_solo", json!({})).await["result"],
        "ok"
    );
    candidate(&mut world.b, "channels.sign.close_solo_sign", 0, 1).await;
    world.stop().await;
}

async fn oversize_fee(socket: &mut Client, channel: &str, closing: bool) {
    let before = state(socket).await;
    assert!(!before.is_null());
    for id in [Some(0), None] {
        let mut command = json!({"jsonrpc":"2.0","method":"channels.shutdown",
            "params":{"fee":u64::MAX.to_string()}});
        if let Some(id) = id {
            command["id"] = json!(id);
        }
        send(socket, command.clone()).await;
        let error = if closing {
            json!({"code":-32603,"message":"Internal error","request":command})
        } else {
            json!({"code":3,"message":"Rejected","request":command,
               "data":[{"code":1001,"message":"Insufficient balance"}]})
        };
        assert_eq!(
            next(socket).await,
            json!({"jsonrpc":"2.0","version":1,
           "channel_id":channel,"id":id,"error":error})
        );
        assert_eq!(state(socket).await, before);
    }
}

#[tokio::test]
async fn mutual_close_fee_errors_follow_the_channel_phase_and_allow_retry() {
    let mut world = World::with_options(false, "&ttl=0").await;
    for socket in [&mut world.a, &mut world.b] {
        oversize_fee(socket, &world.channel, false).await;
    }
    let r = request(&mut world.a, "channels.close_solo", json!({})).await;
    assert_eq!(r["result"], "ok", "{r}");
    let tx = candidate(&mut world.a, "channels.sign.close_solo_sign", 0, 2).await;
    let signed = submit(
        &mut world.a,
        "channels.close_solo_sign",
        tx,
        &world.profile,
        false,
    )
    .await;
    let h = world.running.handle();
    wait_for_pool(&h, signed.hash()).await;
    mine(&h, Kind::Micro).await;
    for socket in [&mut world.a, &mut world.b] {
        let r = event(socket, "channels.on_chain_tx").await;
        assert_eq!(r["params"]["data"]["info"], "solo_closing", "{r}");
        notice(socket, "closing").await;
        oversize_fee(socket, &world.channel, true).await;
    }
    // The tip is already Ceres, but closing shutdown still sees the
    // Roma genesis until key 5. An otherwise valid fee must fail too.
    for _height in 2..5 {
        for socket in [&mut world.a, &mut world.b] {
            let before = state(socket).await;
            let reply = request(socket, "channels.shutdown", json!({})).await;
            assert_eq!(reply["error"]["code"], -32603, "{reply}");
            assert_eq!(state(socket).await, before);
        }
        mine(&h, Kind::Key).await;
    }
    // After activation, distinguish failure to split the fee from a
    // blanket refusal by retrying with an affordable fee.
    for socket in [&mut world.a, &mut world.b] {
        oversize_fee(socket, &world.channel, true).await;
    }
    let retry = request(&mut world.b, "channels.shutdown", json!({})).await;
    assert_eq!(retry["result"], "ok", "{retry}");
    let signing = next(&mut world.b).await;
    assert_eq!(
        signing["method"], "channels.sign.shutdown_sign",
        "{signing}"
    );
    assert_eq!(signing["params"]["channel_id"], world.channel);
    world.stop().await;
}
