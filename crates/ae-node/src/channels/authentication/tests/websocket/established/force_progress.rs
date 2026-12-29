use super::*;
use ae_state::{
    accounts::Account,
    calls::{Call, Calls, ReturnType, ga_call_id},
};
use ae_tx::channels::Update;
use ae_types::Unsigned;

pub(super) mod same_height;

// The watcher can still be reading the block just included. Only retry
// this read-only audit on importer contention, within the original deadline.
pub(super) async fn observation(
    world: &Established,
    channel: [u8; 32],
) -> crate::channels::report::Observation {
    use crate::channels::{report, watch};
    let end = deadline();
    loop {
        match world
            .world
            .fixture
            .node
            .handle
            .channel_change_observation(channel, report::Previous::Unknown, Default::default(), end)
            .await
        {
            Ok(value) => return value,
            Err(report::Error::Runtime(watch::Error::Importer(ae_sync::chain::Error::Busy))) => {
                tokio::task::yield_now().await;
            }
            Err(error) => panic!("channel history audit failed: {error:?}"),
        }
    }
}

fn socket(world: &mut Established, owner: u64) -> &mut Socket {
    if owner == 1 {
        &mut world.world.a
    } else {
        &mut world.world.b
    }
}

fn accounts(world: &Established) -> [Account; 2] {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let trees = view
        .trees(world.world.fixture.top(), Default::default())
        .unwrap();
    [world.initiator, world.responder]
        .map(|account| trees.accounts.lookup(account).unwrap().unwrap())
}

fn native_nonces(snapshot: &J, peers: [AccountPublicKey; 2]) -> [Unsigned; 2] {
    let raw = tree(field(snapshot, "accounts"));
    let accounts =
        ae_state::accounts::Accounts::from_root(raw.root_hash(), raw.store().clone()).unwrap();
    peers.map(|account| accounts.lookup(account).unwrap().unwrap().nonce().clone())
}

fn check_ledger(
    world: &Established,
    before: &[Account; 2],
    signed: &Signed,
    step: &J,
    closing: bool,
) {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let top = world.world.fixture.top();
    assert_eq!(view.location(signed.hash()).unwrap(), Some(top));
    let Header::Micro(header) = view.header(top).unwrap().unwrap() else {
        panic!()
    };
    let trees = view.trees(top, Default::default()).unwrap();
    let after = [world.initiator, world.responder]
        .map(|account| trees.accounts.lookup(account).unwrap().unwrap());
    let Wrapper::GaMeta(meta) = signed.transaction().layers()[0].wrapper() else {
        panic!()
    };
    let index = step["owner"].as_u64().unwrap() as usize - 1;
    let actor = [world.initiator, world.responder][index];
    assert_eq!(meta.account, actor);
    let auth_contract = before[index].authorization().unwrap().contract.value;
    let auth_id = ga_call_id(meta.auth_id().0, auth_contract).0;
    let auth = trees.calls.lookup(&actor.0, auth_id).unwrap().unwrap();
    assert_eq!(auth.return_type, ReturnType::Ok);
    assert_eq!(auth.height, header.common.height.into());
    let native_tree = tree(field(&step["result"]["value"][1][1], "calls"));
    let native_calls =
        Calls::from_root(native_tree.root_hash(), native_tree.store().clone()).unwrap();
    let mut expected_auth = native_calls.lookup(&actor.0, auth_id).unwrap().unwrap();
    assert_eq!(
        expected_auth.height,
        step["height"].as_u64().unwrap_or(50).into()
    );
    if let Some(height) = step["height"].as_u64() {
        assert_eq!(header.common.height, height);
        assert_eq!(
            before,
            &unilateral::native_accounts(&step["before"], [world.initiator, world.responder])
        );
        assert_eq!(
            after,
            unilateral::native_accounts(
                &step["result"]["value"][1][1],
                [world.initiator, world.responder]
            )
        );
    }
    // The older open-channel fixture uses height 50. The closing fixture
    // matches the actual header height; its call comparison needs no adjustment.
    expected_auth.height = auth.height.clone();
    assert_eq!(auth, expected_auth);
    let call_id: [u8; 32] = hex::decode(step["call_id"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(call_id, ga_call_id(meta.auth_id().0, signed.hash().0).0);
    let call = trees
        .calls
        .lookup(&signed.hash().0, call_id)
        .unwrap()
        .unwrap();
    let expected = Call::deserialize(
        call_id,
        &hex::decode(step["call"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(call, expected);
    assert_eq!(call.return_type, ReturnType::Ok);
    assert_eq!(call.gas_used, 66.into());
    let total = signed
        .transaction()
        .leaf()
        .fee()
        .add(&meta.fee)
        .add(&auth.gas_used.mul_u64(auth.gas_price.to_u64().unwrap()))
        .add(&call.gas_used.mul_u64(call.gas_price.to_u64().unwrap()));
    let peers = [world.initiator, world.responder];
    let native_before = native_nonces(&step["before"], peers);
    let native_after = native_nonces(&step["result"]["value"][1][1], peers);
    for i in 0..2 {
        assert_eq!(before[i].nonce(), &native_before[i]);
        assert_eq!(after[i].nonce(), &native_after[i]);
        let expected = if i == index {
            before[i].balance().checked_sub(&total).unwrap()
        } else {
            before[i].balance().clone()
        };
        assert_eq!(after[i].balance(), &expected);
    }
    // Native aesc_utils:spend writes the transaction nonce even for a GA.
    assert_eq!(after[index].nonce(), &0.into());
    assert_eq!(after[1 - index].nonce(), before[1 - index].nonce());
    let key: [u8; 32] = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let expected = ae_state::channels::Channel::deserialize(
        key,
        &hex::decode(
            step["channel"]
                .as_str()
                .unwrap_or_else(|| step["channel"]["bytes"].as_str().unwrap()),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(trees.channels.lookup(key).unwrap().unwrap(), expected);
    assert_eq!(
        expected.round,
        Unsigned::from(step["round"].as_u64().unwrap())
    );
    assert_eq!(expected.solo_round, 3.into());
    assert_eq!(expected.is_solo_closing(), closing);
}

pub(super) async fn included(world: &Established, signed: &Signed) {
    let handle = &world.world.fixture.node.handle;
    timeout_at(deadline(), async {
        loop {
            let pending = handle
                .pow()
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
                .unwrap();
            if pending.iter().any(|tx| tx.hash() == signed.hash()) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    world
        .world
        .fixture
        .clock
        .0
        .fetch_add(10_000, Ordering::Release);
    world.world.fixture.mine(Kind::Micro).await;
}

pub(super) enum Phase {
    Open,
    Closing,
    RestoredClosing,
}

async fn responder_enters_closing(world: &mut Established) {
    assert_eq!(
        next(&mut world.world.b).await,
        json!({
            "jsonrpc":"2.0", "version":1, "method":"channels.info",
            "params":{"channel_id":world.channel, "data":{"event":"closing"}}
        })
    );
}

pub(super) async fn force(world: &mut Established, step: &J, phase: Phase) {
    let closing = !matches!(phase, Phase::Open);
    let restored = matches!(phase, Phase::RestoredClosing);
    let owner = step["owner"].as_u64().unwrap();
    eprintln!("GA force progress: owner {owner}, round {}", step["round"]);
    let actor = if owner == 1 {
        world.initiator
    } else {
        world.responder
    };
    let Update::CallContract {
        caller,
        contract,
        abi_version,
        amount,
        gas,
        gas_price,
        call_data,
        ..
    } = Update::decode(&hex::decode(step["update"].as_str().unwrap()).unwrap()).unwrap()
    else {
        panic!()
    };
    assert_eq!(caller, actor);
    let params = json!({"contract_id":api::encode(ApiType::ContractPubkey,&contract),
        "abi_version":abi_version.to_u64().unwrap(),"amount":amount.to_u64().unwrap(),
        "gas":gas.to_u64().unwrap(),"gas_price":gas_price.to_u64().unwrap(),
        "call_data":api::encode(ApiType::ContractBytearray,&call_data)});
    let before = accounts(world);
    let state = world.state().await;
    assert_eq!(
        request(socket(world, owner), "channels.force_progress", params).await["result"],
        "ok"
    );
    let report = event(socket(world, owner), "channels.sign.force_progress_tx").await;
    let candidate = signed_report(&report);
    assert_eq!(
        hex::encode(candidate.transaction().leaf().encode()),
        step["candidate"]
    );
    let TransactionLeaf::Channel(tx) = candidate.transaction().leaf() else {
        panic!()
    };
    let Operation::ForceProgress { payload, round, .. } = tx.operation() else {
        panic!()
    };
    assert_eq!(payload.is_empty(), step["payload_empty"].as_bool().unwrap());
    assert_eq!(round, &Unsigned::from(step["round"].as_u64().unwrap()));
    assert_eq!(tx.nonce(), &0.into());
    let signed = dual::signed(&world.world, &candidate, actor, false);
    assert_eq!(signed.encode(), bytes(&step["signed"]));
    assert_eq!(signed.transaction().layers().len(), 1);
    signature(socket(world, owner), "channels.force_progress_tx", &signed).await;
    // A restarted responder reported open. When signing the next force it
    // enters closing on submission, before the transaction is included.
    if restored && owner == 2 {
        responder_enters_closing(world).await;
    }
    assert_eq!(world.state().await, state);
    let previous = world.world.fixture.top();
    included(world, &signed).await;
    check_ledger(world, &before, &signed, step, closing);
    let audit = observation(world, tx.operation().channel().unwrap())
        .await
        .status
        .unwrap()
        .latest
        .unwrap();
    assert_eq!(audit.block, world.world.fixture.top());
    assert_eq!(audit.transaction.as_ref(), &signed);
    if step["payload_empty"] == true && step["check_same_generation"] != false {
        let database = world.world.fixture.database();
        let view = database.view().unwrap();
        let top = world.world.fixture.top();
        let header = view.require_header(top).unwrap();
        assert_eq!(header.common().previous_hash, previous.0);
        assert_eq!(
            header.common().height,
            view.require_header(previous).unwrap().common().height
        );
        eprintln!(
            "Successive forced microblocks: prior {previous:?}, current {top:?}, native index prefers prior: {}",
            previous > top
        );
    }
    for participant in [1, 2] {
        loop {
            let report = next(socket(world, participant)).await;
            eprintln!(
                "GA force progress round {}, participant {participant}: {} {:?}",
                step["round"], report["method"], report["params"]["data"]["info"]
            );
            assert_ne!(report["method"], "channels.error", "{report}");
            if restored {
                assert_eq!(report["method"], "channels.on_chain_tx", "{report}");
            }
            if report["method"] == "channels.on_chain_tx" {
                assert_eq!(
                    report["params"]["data"]["info"], "consumed_forced_progress",
                    "{report}"
                );
                assert_eq!(
                    report["params"]["data"]["tx"],
                    api::encode(ApiType::Transaction, &signed.encode())
                );
                break;
            }
        }
    }
    // When the initiator signed, the responder learns the new phase
    // immediately after reporting consumed_forced_progress instead.
    if restored && owner == 1 {
        responder_enters_closing(world).await;
    }
    contracts::state_matches(world, &step["state"]).await;
    // Native get_contract_call is admitted only while open. The state query
    // above checks the complete serialized call tree in either lifecycle.
    if !closing {
        let mut offchain_receipt = step.clone();
        offchain_receipt["call_client"] = step["offchain_call_client"].clone();
        contracts::receipt_matches(world, &offchain_receipt).await;
    }
}

pub(super) async fn cooperate(world: &mut Established, row: &J) {
    let Update::Transfer { from, to, amount } =
        Update::decode(&hex::decode(row["update"].as_str().unwrap()).unwrap()).unwrap()
    else {
        panic!()
    };
    let owner = row["owner"].as_u64().unwrap();
    let params = json!({"from":api::encode(ApiType::AccountPubkey,&from.0),"to":api::encode(ApiType::AccountPubkey,&to.0),"amount":amount.to_u64().unwrap()});
    assert_eq!(
        request(socket(world, owner), "channels.update.new", params).await["result"],
        "ok"
    );
    let report = event(socket(world, owner), "channels.sign.update").await;
    let candidate = signed_report(&report);
    assert_eq!(
        hex::encode(candidate.transaction().leaf().encode()),
        row["candidate"]
    );
    let first = dual::signed(&world.world, &candidate, from, false);
    signature(socket(world, owner), "channels.update", &first).await;
    let report = event(socket(world, 3 - owner), "channels.sign.update_ack").await;
    let complete = dual::signed(&world.world, &signed_report(&report), from, true);
    assert_eq!(hex::encode(complete.encode()), row["signed"]);
    signature(socket(world, 3 - owner), "channels.update_ack", &complete).await;
    world.settled(&complete).await;
    contracts::state_matches(world, &row["state"]).await;
}

pub(super) fn open_cases() -> J {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_ga_force_progress.json"
    )))
    .unwrap()
}

async fn sequences(mixed: bool) {
    let native = open_cases();
    assert_eq!(native["cases"].as_array().unwrap().len(), 8);
    let mut count = 0;
    for row in native["cases"].as_array().unwrap() {
        if (row["initiator_abi"] != row["responder_abi"]) != mixed {
            continue;
        }
        eprintln!(
            "GA force progress case: ABI {}/{}, first owner {}",
            row["initiator_abi"], row["responder_abi"], row["first_owner"]
        );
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
        contracts::state_matches(&mut world, &row["initial"]).await;
        contracts::update(&mut world, &row["create"]).await;
        let anchor = world.world.fixture.database().view().unwrap().status();
        for step in row["steps"].as_array().unwrap() {
            force(&mut world, step, Phase::Open).await;
        }
        same_height::check_replay(&world, row, anchor);
        let record = world.world.fixture.record();
        cooperate(&mut world, &row["continuation"]).await;
        assert_eq!(world.world.fixture.record(), record);
        world.stop().await;
        count += 1;
    }
    assert_eq!(count, 4);
}

#[tokio::test]
async fn dual_ga_force_progress_matches_native_receipts_fees_and_returns_to_cooperation() {
    sequences(false).await;
}

#[tokio::test]
async fn mixed_ga_force_progress_matches_native_receipts_fees_and_returns_to_cooperation() {
    sequences(true).await;
}
