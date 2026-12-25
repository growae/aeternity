use super::*;
use ae_tx::channels::Update;

fn socket(world: &mut Established, owner: u64) -> &mut Socket {
    if owner == 1 {
        &mut world.world.a
    } else {
        &mut world.world.b
    }
}

fn operation(step: &J) -> (&'static str, J) {
    match Update::decode(&hex::decode(step["update"].as_str().unwrap()).unwrap()).unwrap() {
        Update::CreateContract {
            version,
            code,
            deposit,
            call_data,
            ..
        } => (
            "channels.update.new_contract",
            json!({"vm_version":version.vm,"abi_version":version.abi,
                "deposit":deposit.to_u64().unwrap(),
                "code":api::encode(ApiType::ContractBytearray,&code),
                "call_data":api::encode(ApiType::ContractBytearray,&call_data)}),
        ),
        Update::CallContract {
            contract,
            abi_version,
            amount,
            call_data,
            gas,
            gas_price,
            ..
        } => (
            "channels.update.call_contract",
            json!({"contract_id":api::encode(ApiType::ContractPubkey,&contract),
                "abi_version":abi_version.to_u64().unwrap(),"amount":amount.to_u64().unwrap(),
                "gas":gas.to_u64().unwrap(),"gas_price":gas_price.to_u64().unwrap(),
                "call_data":api::encode(ApiType::ContractBytearray,&call_data)}),
        ),
        _ => panic!("native contract update"),
    }
}

pub(super) async fn state_matches(world: &mut Established, expected: &J) {
    for owner in [1, 2] {
        let state = request(
            socket(world, owner),
            "channels.get.offchain_state",
            json!({}),
        )
        .await;
        assert_eq!(state["result"], expected["client"]);
    }
    let balances = request(
        &mut world.world.a,
        "channels.get.balances",
        json!({"accounts":[
            api::encode(ApiType::AccountPubkey,&world.initiator.0),
            api::encode(ApiType::AccountPubkey,&world.responder.0)
        ]}),
    )
    .await;
    for i in 0..2 {
        assert_eq!(balances["result"][i]["balance"], expected["balances"][i]);
    }
}

async fn receipt_visibility(world: &mut Established, step: &J, visible: [bool; 2]) {
    let call = &step["call_client"];
    let method = "channels.get.contract_call";
    let query = json!({"jsonrpc":"2.0","id":method,"method":method,"params":{
        "contract_id":call["contract_id"],"caller_id":call["caller_id"],"round":step["round"]
    }});
    for (owner, present) in [1, 2].into_iter().zip(visible) {
        let mut expected =
            json!({"jsonrpc":"2.0","version":1,"id":method,"channel_id":world.channel});
        if present {
            expected["result"] = call.clone();
        } else {
            expected["error"] = json!({"code":3,"message":"Rejected","request":query,
                "data":[{"code":1004,"message":"Call not found"}]});
        }
        let client = socket(world, owner);
        send(client, query.clone()).await;
        assert_eq!(next(client).await, expected, "owner {owner}, {query}");
    }
}

pub(super) async fn receipt_matches(world: &mut Established, step: &J) {
    receipt_visibility(world, step, [true, true]).await;
}

async fn prune(socket: &mut Socket) {
    let reply = request(socket, "channels.clean_contract_calls", json!({})).await;
    assert_eq!(reply["result"], json!({"action":"calls_pruned"}));
}

pub(super) async fn update(world: &mut Established, step: &J) {
    let owner = step["owner"].as_u64().unwrap();
    let account = if owner == 1 {
        world.initiator
    } else {
        world.responder
    };
    let (method, params) = operation(step);
    if method == "channels.update.call_contract" {
        let before = world.state().await;
        for _ in 0..2 {
            let dry = request(
                socket(world, owner),
                "channels.dry_run.call_contract",
                params.clone(),
            )
            .await;
            assert_eq!(dry["result"], step["call_client"]);
            receipt_visibility(world, step, [false, false]).await;
            for participant in [1, 2] {
                assert_eq!(
                    request(
                        socket(world, participant),
                        "channels.get.offchain_state",
                        json!({})
                    )
                    .await["result"],
                    before
                );
            }
        }
    }
    assert_eq!(
        request(socket(world, owner), method, params).await["result"],
        "ok"
    );
    let report = event(socket(world, owner), "channels.sign.update").await;
    let candidate = signed_report(&report);
    assert_eq!(
        hex::encode(candidate.transaction().leaf().encode()),
        step["candidate"]
    );
    let first = dual::signed(&world.world, &candidate, account, false);
    signature(socket(world, owner), "channels.update", &first).await;
    let report = event(socket(world, 3 - owner), "channels.sign.update_ack").await;
    let complete = dual::signed(&world.world, &signed_report(&report), account, true);
    assert_eq!(hex::encode(complete.encode()), step["signed"]);
    signature(socket(world, 3 - owner), "channels.update_ack", &complete).await;
    world.settled(&complete).await;
    state_matches(world, &step["state"]).await;
    receipt_matches(world, step).await;
}

async fn sequence(row: &J) {
    let mut world = Established::with_row(
        Established::row_for_pair(
            row["initiator_abi"].as_u64().unwrap(),
            row["responder_abi"].as_u64().unwrap(),
            true,
        ),
        Duration::from_secs(10),
        false,
    )
    .await;
    assert_eq!(
        api::decode_as(ApiType::Channel, &world.channel).unwrap(),
        hex::decode(row["channel_key"].as_str().unwrap()).unwrap()
    );
    let record = world.world.fixture.record();
    state_matches(&mut world, &row["initial"]).await;
    let steps = row["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 4);
    for step in &steps[..3] {
        update(&mut world, step).await;
    }
    let query = json!({"pubkey":steps[0]["call_client"]["contract_id"]});
    let contract =
        request(&mut world.world.a, "channels.get.contract", query.clone()).await["result"].clone();
    assert_eq!(
        contract["contract"]["owner_id"],
        api::encode(ApiType::AccountPubkey, &world.initiator.0)
    );
    assert!(contract["contract_state"].is_object());
    recovery::leave(&mut world).await;
    world.world.b = recovery::returning(&world, true).await;
    let new_b = token(&next(&mut world.world.b).await);
    assert_ne!(new_b, world.world.b_token);
    world.world.b_token = new_b;
    world.world.a = recovery::returning(&world, false).await;
    let new_a = token(&next(&mut world.world.a).await);
    assert_ne!(new_a, world.world.a_token);
    world.world.a_token = new_a;
    event(&mut world.world.a, "channels.update").await;
    event(&mut world.world.b, "channels.update").await;
    state_matches(&mut world, &steps[2]["state"]).await;
    for step in &steps[..3] {
        receipt_matches(&mut world, step).await;
    }
    receipt_visibility(&mut world, &steps[3], [false, false]).await;
    // Receipt cleanup is local to each participant.
    prune(&mut world.world.a).await;
    for step in &steps[..3] {
        receipt_visibility(&mut world, step, [false, true]).await;
    }
    receipt_visibility(&mut world, &steps[3], [false, false]).await;
    assert_eq!(world.state().await, row["pruned"]["client"]);
    assert_eq!(
        request(&mut world.world.b, "channels.get.offchain_state", json!({})).await["result"],
        steps[2]["state"]["client"]
    );
    prune(&mut world.world.b).await;
    for step in &steps[..3] {
        receipt_visibility(&mut world, step, [false, false]).await;
    }
    receipt_visibility(&mut world, &steps[3], [false, false]).await;
    state_matches(&mut world, &row["pruned"]).await;
    for participant in [1, 2] {
        assert_eq!(
            request(
                socket(&mut world, participant),
                "channels.get.contract",
                query.clone()
            )
            .await["result"],
            contract
        );
    }
    update(&mut world, &steps[3]).await;
    for step in &steps[..3] {
        receipt_visibility(&mut world, step, [false, false]).await;
    }
    assert_eq!(world.world.fixture.record(), record);
    world.stop().await;
}

async fn cases(mixed: bool) {
    let native: J = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/erlang_channel_ga_contracts.json"
    ))
    .unwrap();
    assert_eq!(native["cases"].as_array().unwrap().len(), 4);
    let mut count = 0;
    for row in native["cases"].as_array().unwrap() {
        if (row["initiator_abi"] != row["responder_abi"]) == mixed {
            sequence(row).await;
            count += 1;
        }
    }
    assert_eq!(count, 2);
}

#[tokio::test]
async fn dual_ga_contracts_match_native_calls_state_and_reconnect_history() {
    cases(false).await;
}

#[tokio::test]
async fn mixed_ga_contracts_match_native_calls_state_and_reconnect_history() {
    cases(true).await;
}
