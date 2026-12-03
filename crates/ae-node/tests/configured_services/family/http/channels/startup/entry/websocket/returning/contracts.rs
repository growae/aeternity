use super::*;
use ae_tx::channels::Update;

pub(super) fn requests() -> (Value, Value) {
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    )))
    .unwrap();
    let row = fixture["vms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["protocol"] == 8)
        .unwrap();
    let decode = |n: usize| {
        Update::decode(&hex::decode(row["steps"][n]["updates"][0].as_str().unwrap()).unwrap())
            .unwrap()
    };
    let Update::CreateContract {
        version,
        code,
        deposit,
        call_data,
        ..
    } = decode(0)
    else {
        panic!()
    };
    let create = json!({"vm_version":version.vm,"abi_version":version.abi,"deposit":deposit.to_u64().unwrap(),
        "code":api::encode(ApiType::ContractBytearray,&code),"call_data":api::encode(ApiType::ContractBytearray,&call_data),
        "meta":["create metadata"]});
    let Update::CallContract {
        abi_version,
        amount,
        call_data,
        ..
    } = decode(1)
    else {
        panic!()
    };
    let contract = ae_state::contracts::contract_id(
        payer().public_key(),
        ae_state::contracts::Nonce::Number(&2.into()),
    );
    let call = json!({"contract_id":api::encode(ApiType::ContractPubkey,&contract.0),"abi_version":abi_version.to_u64().unwrap(),
        "amount":amount.to_u64().unwrap(),"call_data":api::encode(ApiType::ContractBytearray,&call_data),"meta":["call metadata"]});
    (create, call)
}
async fn request(socket: &mut Client, method: &str, params: Value) -> Value {
    send(
        socket,
        json!({"jsonrpc":"2.0","id":method,"method":method,"params":params}),
    )
    .await;
    let reply = next(socket).await;
    assert_eq!(reply["id"], method, "{reply}");
    reply
}
async fn state(socket: &mut Client) -> Value {
    request(socket, "channels.get.offchain_state", json!({})).await["result"].clone()
}
async fn complete(world: &mut World) {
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
}
pub(super) async fn create(world: &mut World) -> Value {
    let (create, call) = requests();
    assert_eq!(
        request(&mut world.a, "channels.update.new_contract", create).await["result"],
        "ok"
    );
    complete(world).await;
    let reply = request(
        &mut world.a,
        "channels.get.contract",
        json!({"pubkey":call["contract_id"]}),
    )
    .await;
    assert_eq!(
        reply["result"]["contract"]["owner_id"],
        api::encode(ApiType::AccountPubkey, payer().public_key().as_ref()),
        "{reply}"
    );
    call
}
#[tokio::test]
async fn contract_websocket_create_dry_run_call_and_live_takeover_preserve_actor_identity() {
    let mut world = World::new(true).await;
    // The returning frontend has no initiator/responder startup account options.
    let mut replacement = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    assert_eq!(token(&next(&mut replacement).await), world.a_token);
    closed(&mut world.a).await;
    world.a = replacement;
    let call = create(&mut world).await;
    let before = state(&mut world.a).await;
    let peer_before = state(&mut world.b).await;
    let dry = request(&mut world.a, "channels.dry_run.call_contract", call.clone()).await;
    assert_eq!(dry["result"]["return_type"], "ok", "{dry}");
    assert_eq!(dry["result"]["caller_nonce"], 3, "{dry}");
    assert_eq!(dry["result"]["gas_price"], 1, "{dry}");
    assert_eq!(state(&mut world.a).await, before);
    assert_eq!(state(&mut world.b).await, peer_before);
    assert_eq!(
        request(&mut world.a, "channels.dry_run.call_contract", call.clone()).await["result"],
        dry["result"]
    );
    let responder_dry = request(&mut world.b, "channels.dry_run.call_contract", call.clone()).await;
    assert_eq!(
        responder_dry["result"]["caller_id"],
        api::encode(ApiType::AccountPubkey, responder().public_key().as_ref()),
        "{responder_dry}"
    );
    assert_eq!(state(&mut world.b).await, peer_before);
    let query = json!({"contract_id":call["contract_id"],"caller_id":api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()),"round":3});
    assert_eq!(
        request(&mut world.a, "channels.get.contract_call", query.clone()).await["error"]["data"]
            [0]["code"],
        1004
    );
    assert_eq!(
        request(&mut world.a, "channels.update.call_contract", call).await["result"],
        "ok"
    );
    complete(&mut world).await;
    for socket in [&mut world.a, &mut world.b] {
        assert_eq!(
            request(socket, "channels.get.contract_call", query.clone()).await["result"],
            dry["result"]
        );
    }
    assert_ne!(state(&mut world.a).await, before);
    world.stop().await;
}
#[tokio::test]
async fn contract_websocket_errors_preserve_native_validation_order_and_keep_state() {
    let mut world = World::new(false).await;
    let call = create(&mut world).await;
    let before = state(&mut world.a).await;
    for method in [
        "channels.update.call_contract",
        "channels.dry_run.call_contract",
    ] {
        for abi in [
            json!(-1),
            json!(0),
            json!(65539),
            serde_json::from_str("18446744073709551619").unwrap(),
        ] {
            let mut invalid = call.clone();
            invalid["abi_version"] = abi;
            assert_eq!(
                request(&mut world.a, method, invalid.clone()).await["error"]["data"][0]["code"],
                1019
            );
            invalid["amount"] = json!(u64::MAX);
            assert_eq!(
                request(&mut world.a, method, invalid).await["error"]["data"][0]["code"],
                1001
            );
            assert_eq!(state(&mut world.a).await, before);
        }
        let mut negative = call.clone();
        negative["amount"] = json!(-1);
        assert_eq!(
            request(&mut world.a, method, negative.clone()).await["result"],
            "ok"
        );
        send(
            &mut world.a,
            json!([
                {"jsonrpc":"2.0","id":"silent","method":method,"params":negative},
                {"jsonrpc":"2.0","id":"alive","method":"channels.system","params":{"action":"ping"}}
            ]),
        )
        .await;
        let reply = next(&mut world.a).await;
        assert_eq!(reply["id"], "alive", "{reply}");
        assert_eq!(state(&mut world.a).await, before);
    }
    for vm in [
        json!(-1),
        json!(65544),
        serde_json::from_str("18446744073709551624").unwrap(),
    ] {
        let (mut invalid, _) = requests();
        invalid["vm_version"] = vm;
        invalid["deposit"] = json!(u64::MAX);
        assert_eq!(
            request(&mut world.a, "channels.update.new_contract", invalid).await["error"]["code"],
            -32603
        );
    }
    let mut bad_pin = call.clone();
    bad_pin["abi_version"] = json!(-1);
    bad_pin["block_hash"] = json!(api::encode(ApiType::KeyBlockHash, &[93; 32]));
    assert_eq!(
        request(&mut world.a, "channels.dry_run.call_contract", bad_pin).await["error"]["code"],
        -32603
    );
    let (mut negative, _) = requests();
    negative["deposit"] = json!(-1);
    assert_eq!(
        request(&mut world.a, "channels.update.new_contract", negative).await["result"],
        "ok"
    );
    assert_eq!(state(&mut world.a).await, before);
    world.stop().await;
}

#[tokio::test]
async fn contract_dry_run_race_acknowledges_before_conflict_and_restores_stable_state() {
    let mut world = World::new(false).await;
    let call = create(&mut world).await;
    let before = state(&mut world.a).await;
    assert_eq!(
        request(&mut world.a, "channels.update.call_contract", call.clone()).await["result"],
        "ok"
    );
    let signing = event(&mut world.a, "channels.sign.update").await;
    assert_eq!(
        signing["params"]["data"]["updates"][1],
        json!({"op":"OffChainMeta","data":"call metadata"})
    );
    assert_eq!(
        request(&mut world.a, "channels.dry_run.call_contract", call.clone()).await["result"],
        "ok"
    );
    let conflict = event(&mut world.a, "channels.conflict").await;
    assert_eq!(conflict["params"]["data"]["error_code"], 2, "{conflict}");
    assert_eq!(state(&mut world.a).await, before);
    assert_eq!(
        request(&mut world.a, "channels.dry_run.call_contract", call).await["result"]["return_type"],
        "ok"
    );
    world.stop().await;
}
