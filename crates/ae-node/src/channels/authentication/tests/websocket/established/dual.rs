use super::*;

pub(super) fn row(abi: u64) -> J {
    let fixture: J = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/erlang_channel_runtime_dual_ga.json"
    ))
    .unwrap();
    fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["abi"] == abi)
        .unwrap()
        .clone()
}

pub(super) fn signed(
    world: &World,
    unsigned: &Signed,
    first: AccountPublicKey,
    both: bool,
) -> Signed {
    let layers = world.fixture.signed.transaction().layers();
    assert_eq!(layers.len(), 2);
    let mut proofs: Vec<_> = layers
        .iter()
        .map(|layer| {
            let Wrapper::GaMeta(meta) = layer.wrapper() else {
                panic!("GA fixture wrapper")
            };
            meta.clone()
        })
        .collect();
    assert_ne!(proofs[0].account, proofs[1].account);
    proofs.sort_by_key(|meta| meta.account != first);
    assert_eq!(proofs[0].account, first);
    if !both {
        proofs.truncate(1);
    }
    let mut tx = Transaction::new(unsigned.transaction().leaf().clone());
    for mut meta in proofs {
        meta.gas_price = 1_000_000_000u64.into();
        meta.fee = 100_000_000_000_000u64.into();
        meta.gas = 50_000u64.into();
        tx = tx.wrap(Wrapper::GaMeta(meta), vec![]);
    }
    Signed::new(tx, vec![])
}

fn socket(world: &mut Established, initiator: bool) -> &mut Socket {
    if initiator {
        &mut world.world.a
    } else {
        &mut world.world.b
    }
}

async fn update(world: &mut Established, initiator: bool, round: u64) {
    let (from, to) = if initiator {
        (world.initiator, world.responder)
    } else {
        (world.responder, world.initiator)
    };
    let params = json!({"from":api::encode(ApiType::AccountPubkey, &from.0),"to":api::encode(ApiType::AccountPubkey, &to.0),"amount":1});
    assert_eq!(
        request(socket(world, initiator), "channels.update.new", params).await["result"],
        "ok"
    );
    let report = event(socket(world, initiator), "channels.sign.update").await;
    let first = signed(&world.world, &signed_report(&report), from, false);
    signature(socket(world, initiator), "channels.update", &first).await;
    let report = event(socket(world, !initiator), "channels.sign.update_ack").await;
    let complete = signed(&world.world, &signed_report(&report), from, true);
    signature(socket(world, !initiator), "channels.update_ack", &complete).await;
    world.settled(&complete).await;
    assert_eq!(complete.transaction().leaf().nonce(), &round.into());
    assert!(complete.signatures().is_empty());
    assert_eq!(complete.transaction().layers().len(), 2);
    assert!(
        complete
            .transaction()
            .layers()
            .iter()
            .all(|layer| layer.inner_signatures().is_empty())
    );
    let balances = request(&mut world.world.a, "channels.get.balances", json!({"accounts":[
        api::encode(ApiType::AccountPubkey, &world.initiator.0),api::encode(ApiType::AccountPubkey, &world.responder.0)
    ]})).await;
    assert_eq!(
        balances["result"][0]["balance"],
        if initiator { 999 } else { 1000 }
    );
    assert_eq!(
        balances["result"][1]["balance"],
        if initiator { 2001 } else { 2000 }
    );
}

#[tokio::test]
async fn funded_dual_ga_channels_update_from_both_roles_and_restore_cached_state() {
    for abi in [1, 3] {
        let mut world = Established::with_participants(abi, true).await;
        cached(&mut world).await;
        world.stop().await;
    }
}

pub(super) async fn cached(world: &mut Established) {
    let record = world.world.fixture.record();
    update(world, true, 2).await;
    update(world, false, 3).await;
    let state = world.state().await;
    recovery::leave(world).await;
    world.world.b = recovery::returning(world, true).await;
    let next_b = startup_token(
        &world.world.fixture,
        "cached",
        "responder",
        &next(&mut world.world.b).await,
    );
    assert_ne!(next_b, world.world.b_token);
    world.world.b_token = next_b;
    world.world.a = recovery::returning(world, false).await;
    let next_a = startup_token(
        &world.world.fixture,
        "cached",
        "initiator",
        &next(&mut world.world.a).await,
    );
    assert_ne!(next_a, world.world.a_token);
    world.world.a_token = next_a;
    event(&mut world.world.a, "channels.update").await;
    event(&mut world.world.b, "channels.update").await;
    assert_eq!(world.state().await, state);
    assert_eq!(
        request(&mut world.world.b, "channels.get.offchain_state", json!({})).await["result"],
        state
    );
    update(world, true, 4).await;
    update(world, false, 5).await;
    assert_eq!(world.world.fixture.record(), record);
}
