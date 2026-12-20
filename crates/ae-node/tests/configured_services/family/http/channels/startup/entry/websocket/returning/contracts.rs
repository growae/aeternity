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

#[tokio::test]
async fn pending_transfer_recovers_from_single_and_batched_contract_dry_runs() {
    let mut world = World::new(false).await;
    let call = create(&mut world).await;
    let a_before = state(&mut world.a).await;
    let b_before = state(&mut world.b).await;
    let from = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let to = api::encode(ApiType::AccountPubkey, responder().public_key().as_ref());
    let transfer = json!({"from":from,"to":to,"amount":1});
    let dry = json!({
        "jsonrpc":"2.0","id":0,"method":"channels.dry_run.call_contract","params":call
    });
    let ping = json!({
        "jsonrpc":"2.0","id":"ping","method":"channels.system","params":{"action":"ping"}
    });
    // The explicit pong suppresses the implicit ok for the racing request.
    for (frame, id, result) in [
        (dry.clone(), json!(0), json!("ok")),
        (
            json!([dry, ping]),
            json!("ping"),
            json!({"action":"system","tag":"pong"}),
        ),
    ] {
        let reply = request(&mut world.a, "channels.update.new", transfer.clone()).await;
        assert_eq!(reply["result"], "ok", "{reply}");
        let signing = next(&mut world.a).await;
        assert_eq!(signing["method"], "channels.sign.update", "{signing}");
        assert_eq!(
            signing["params"]["data"]["updates"],
            json!([{"op":"OffChainTransfer","from":from,"to":to,"amount":1}])
        );
        send(&mut world.a, frame).await;
        assert_eq!(
            next(&mut world.a).await,
            json!({"jsonrpc":"2.0","version":1,"channel_id":world.channel,"id":id,"result":result})
        );
        assert_eq!(
            next(&mut world.a).await,
            json!({
                "jsonrpc":"2.0","version":1,"method":"channels.conflict",
                "params":{
                    "channel_id":world.channel,
                    "data":{"channel_id":world.channel,"round":2,"error_code":2,"error_msg":"conflict"}
                }
            })
        );
        assert_eq!(state(&mut world.a).await, a_before);
        assert_eq!(state(&mut world.b).await, b_before);
    }

    // Both attempts left round three available for the same contract call.
    let preview = request(&mut world.a, "channels.dry_run.call_contract", call.clone()).await;
    assert_eq!(preview["result"]["return_type"], "ok", "{preview}");
    assert_eq!(preview["result"]["caller_nonce"], 3, "{preview}");
    let query = json!({"contract_id":call["contract_id"],"caller_id":from,"round":3});
    let reply = request(&mut world.a, "channels.update.call_contract", call).await;
    assert_eq!(reply["result"], "ok", "{reply}");
    complete(&mut world).await;
    for socket in [&mut world.a, &mut world.b] {
        let receipt = request(socket, "channels.get.contract_call", query.clone()).await;
        assert_eq!(receipt["result"], preview["result"], "{receipt}");
    }
    world.stop().await;
}

#[tokio::test]
async fn contract_websocket_cleanup_is_local_preserves_state_and_allows_later_call() {
    let native: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_jsonrpc.json"
    )))
    .unwrap();
    let mut world = World::new(false).await;
    let empty_calls = state(&mut world.a).await["calls"].clone();
    let call = create(&mut world).await;
    assert_eq!(
        request(&mut world.a, "channels.update.call_contract", call.clone()).await["result"],
        "ok"
    );
    complete(&mut world).await;
    let channel = world.channel.clone();
    let query = |round: u64| {
        json!({"contract_id":call["contract_id"],
            "caller_id":api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()),
            "round":round})
    };
    let mut old_calls = Vec::new();
    // Both the real constructor and the negotiated invocation have receipts.
    for round in [2, 3] {
        let query = query(round);
        let receipt = request(&mut world.a, "channels.get.contract_call", query.clone()).await;
        assert_eq!(receipt["result"]["return_type"], "ok", "{receipt}");
        assert_eq!(receipt["result"]["caller_nonce"], round, "{receipt}");
        assert_eq!(
            request(&mut world.b, "channels.get.contract_call", query.clone()).await,
            receipt
        );
        old_calls.push((query, receipt));
    }
    let before = state(&mut world.a).await;
    let peer_before = state(&mut world.b).await;
    assert_ne!(before["calls"], empty_calls);
    let contract_query = json!({"pubkey":call["contract_id"]});
    let contract = request(
        &mut world.a,
        "channels.get.contract",
        contract_query.clone(),
    )
    .await;
    assert!(contract["result"]["contract"].is_object(), "{contract}");
    assert!(
        contract["result"]["contract_state"].is_object(),
        "{contract}"
    );
    let balance_query = json!({"accounts":[
        api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()),
        api::encode(ApiType::AccountPubkey,responder().public_key().as_ref())]});
    let balances = request(&mut world.a, "channels.get.balances", balance_query.clone()).await;
    assert_eq!(balances["result"].as_array().unwrap().len(), 2);

    let mut expected = native["frames"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == "channels.clean_contract_calls")
        .unwrap()["result"]
        .clone();
    expected["id"] = json!("channels.clean_contract_calls");
    expected["channel_id"] = json!(channel);
    assert_eq!(
        request(&mut world.a, "channels.clean_contract_calls", json!({})).await,
        expected
    );
    let after = state(&mut world.a).await;
    assert_eq!(after["calls"], empty_calls);
    // Local receipt pruning does not change the agreed state or contract data.
    for field in ["trees", "signed_tx", "half_signed_tx"] {
        assert_eq!(after[field], before[field], "{field}");
    }
    assert_eq!(state(&mut world.b).await, peer_before);
    assert_eq!(
        request(&mut world.a, "channels.get.contract", contract_query).await,
        contract
    );
    assert_eq!(
        request(&mut world.a, "channels.get.balances", balance_query).await,
        balances
    );
    let missing = |query: &Value| {
        let mut expected = native["errors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["reason"] == "call_not_found" && row["request"].is_null())
            .unwrap()["result"]
            .clone();
        expected["channel_id"] = json!(channel);
        expected["id"] = json!("channels.get.contract_call");
        expected["error"]["request"] = json!({"jsonrpc":"2.0",
            "id":"channels.get.contract_call","method":"channels.get.contract_call",
            "params":query});
        expected
    };
    for (query, receipt) in &old_calls {
        assert_eq!(
            request(&mut world.a, "channels.get.contract_call", query.clone()).await,
            missing(query)
        );
        assert_eq!(
            request(&mut world.b, "channels.get.contract_call", query.clone()).await,
            *receipt
        );
    }

    // A later actual update must still execute and retain its new receipt.
    assert_eq!(
        request(&mut world.a, "channels.update.call_contract", call.clone()).await["result"],
        "ok"
    );
    complete(&mut world).await;
    let next = request(&mut world.a, "channels.get.contract_call", query(4)).await;
    assert_eq!(next["result"]["return_type"], "ok", "{next}");
    assert_eq!(next["result"]["caller_nonce"], 4, "{next}");
    assert_eq!(
        request(&mut world.b, "channels.get.contract_call", query(4)).await,
        next
    );
    for (query, receipt) in &old_calls {
        assert_eq!(
            request(&mut world.a, "channels.get.contract_call", query.clone()).await,
            missing(query)
        );
        assert_eq!(
            request(&mut world.b, "channels.get.contract_call", query.clone()).await,
            *receipt
        );
    }
    world.stop().await;
}

#[tokio::test]
async fn contract_websocket_poi_proves_account_full_store_and_each_signed_state() {
    use ae_execution::channels::state::Signed;
    use ae_state::{Trees, contracts::store::Contents, transport::Proofs};
    use ae_trie::MemoryStore;
    use ae_tx::{TransactionLeaf, channels::Operation};
    use ae_types::AccountPublicKey;

    fn verify(
        reply: &Value,
        state: &Value,
        contract: [u8; 32],
        accounts: &[AccountPublicKey],
    ) -> (Proofs, Contents) {
        let proof = Proofs::deserialize(
            &api::decode_as(ApiType::Poi, reply["result"]["poi"].as_str().unwrap()).unwrap(),
            Default::default(),
        )
        .unwrap();
        let trees = Trees::deserialize_from_binary(
            &api::decode_as(ApiType::StateTrees, state["trees"].as_str().unwrap()).unwrap(),
            MemoryStore::default(),
            MemoryStore::default(),
            Default::default(),
        )
        .unwrap();
        let signed = Signed::decode(
            &api::decode_as(ApiType::Transaction, state["signed_tx"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
            panic!("channel state transaction")
        };
        let Operation::Offchain { state_hash, .. } = tx.operation() else {
            panic!("signed offchain state")
        };
        assert_eq!(proof.hash().as_ref(), state_hash.as_slice());
        assert_eq!(proof.roots(), trees.roots());
        assert_eq!(state["half_signed_tx"], "");
        for key in accounts {
            let expected = trees.accounts.lookup(*key).unwrap().unwrap();
            let actual = proof
                .lookup_account(*key, Default::default())
                .unwrap()
                .unwrap();
            assert_eq!(actual.serialize().unwrap(), expected.serialize().unwrap());
            proof
                .verify_account(*key, &expected, Default::default())
                .unwrap();
        }
        let expected = trees.contracts.record(contract).unwrap().unwrap();
        let store = trees
            .contracts
            .read_store(contract)
            .unwrap()
            .contents()
            .unwrap();
        assert!(!store.is_empty(), "the actual FATE program stores state");
        let (actual, contents) = proof
            .lookup_contract(contract, Default::default())
            .unwrap()
            .unwrap();
        assert_eq!(actual.serialize().unwrap(), expected.serialize().unwrap());
        assert_eq!(contents, store);
        proof
            .verify_contract(contract, &expected, &store, Default::default())
            .unwrap();
        (proof, store)
    }

    let mut world = World::new(false).await;
    let call = create(&mut world).await;
    let contract: [u8; 32] = api::decode_as(
        ApiType::ContractPubkey,
        call["contract_id"].as_str().unwrap(),
    )
    .unwrap()
    .try_into()
    .unwrap();
    let participants = [payer().public_key(), responder().public_key()];
    let encoded = participants.map(|key| api::encode(ApiType::AccountPubkey, key.as_ref()));
    // The contract account is deliberately absent from accounts: the public
    // contracts filter must include its account path as well as its full store.
    let filter = json!({"accounts":encoded,"contracts":[call["contract_id"]]});
    let before = state(&mut world.a).await;
    let peer_before = state(&mut world.b).await;
    let first = request(&mut world.a, "channels.get.poi", filter.clone()).await;
    assert_eq!(
        request(&mut world.b, "channels.get.poi", filter.clone()).await,
        first
    );
    let accounts = [participants[0], participants[1], AccountPublicKey(contract)];
    let (old_proof, old_store) = verify(&first, &before, contract, &accounts);
    let duplicates = json!({"accounts":[encoded[0],encoded[0],encoded[1]],
        "contracts":[call["contract_id"],call["contract_id"]]});
    assert_eq!(
        request(&mut world.a, "channels.get.poi", duplicates).await,
        first
    );
    let public_contract = request(
        &mut world.a,
        "channels.get.contract",
        json!({"pubkey":call["contract_id"]}),
    )
    .await;
    let public_store: serde_json::Map<_, _> = old_store
        .iter()
        .map(|(key, value)| {
            (
                api::encode(ApiType::ContractStoreKey, key),
                Value::String(api::encode(ApiType::ContractStoreValue, value)),
            )
        })
        .collect();
    assert_eq!(
        public_contract["result"]["contract_state"],
        Value::Object(public_store)
    );

    let missing = json!({"contracts":[api::encode(ApiType::ContractPubkey,&[99;32])]});
    let native: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_jsonrpc.json"
    )))
    .unwrap();
    let mut expected = native["frames"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == "channels.get.poi")
        .unwrap()["result"]
        .clone();
    expected["channel_id"] = json!(world.channel);
    expected["id"] = json!("channels.get.poi");
    expected["error"]["request"] = json!({"jsonrpc":"2.0","id":"channels.get.poi",
        "method":"channels.get.poi","params":missing});
    assert_eq!(
        request(&mut world.a, "channels.get.poi", missing).await,
        expected
    );
    assert_eq!(
        request(&mut world.a, "channels.get.poi", filter.clone()).await,
        first
    );
    assert_eq!(state(&mut world.a).await, before);
    assert_eq!(state(&mut world.b).await, peer_before);

    assert_eq!(
        request(&mut world.a, "channels.update.call_contract", call).await["result"],
        "ok"
    );
    complete(&mut world).await;
    let after = state(&mut world.a).await;
    let later = request(&mut world.a, "channels.get.poi", filter.clone()).await;
    assert_eq!(
        request(&mut world.b, "channels.get.poi", filter).await,
        later
    );
    let (new_proof, new_store) = verify(&later, &after, contract, &accounts);
    assert_ne!(new_proof.hash(), old_proof.hash());
    assert_ne!(
        new_store, old_store,
        "constructor stores 7, normal call stores 77"
    );
    // The already returned proof remains a complete witness of the earlier
    // signed state after the live actor commits the next contract call.
    assert_eq!(verify(&first, &before, contract, &accounts).0, old_proof);
    assert_eq!(state(&mut world.a).await, after);
    world.stop().await;
}
