use super::*;

#[path = "database/process.rs"]
mod process;

#[tokio::test]
async fn live_channel_survives_database_close_reopen_and_another_signed_round() {
    run(false).await;
}

#[tokio::test]
async fn retired_channel_survives_database_close_reopen_and_another_signed_round() {
    run(true).await;
}

async fn state(socket: &mut Client) -> Value {
    send(
        socket,
        json!({"jsonrpc":"2.0","id":"state","method":"channels.get.offchain_state","params":{}}),
    )
    .await;
    let reply = next(socket).await;
    assert_eq!(reply["id"], "state", "{reply}");
    assert!(reply["result"].is_object(), "{reply}");
    reply["result"].clone()
}

fn round(state: &Value) -> u64 {
    ae_execution::channels::state::Signed::decode(
        &api::decode_as(ApiType::Transaction, state["signed_tx"].as_str().unwrap()).unwrap(),
    )
    .unwrap()
    .transaction()
    .leaf()
    .nonce()
    .to_u64()
    .unwrap()
}

async fn reopen(world: World, expected: &Value) -> World {
    let World {
        _lab: lab,
        running,
        profile,
        a,
        b,
        a_token,
        b_token,
        channel,
        ..
    } = world;
    let handle = running.handle();
    let exit = running.shutdown().await.unwrap();
    assert!(exit.status().joined);
    let status = handle.channels().unwrap();
    assert!(status.joined);
    assert_eq!(
        (status.admitted, status.websockets, status.jobs.active),
        (0, 0, 0)
    );
    assert!(status.socket_cleanup.joined);
    drop(a);
    drop(b);
    let database = exit.configured().unwrap().chain().database();
    assert!(database.is_persistent());
    let prior = database.view().unwrap().status();
    let released = Arc::downgrade(database);
    drop(handle);
    drop(exit);
    assert!(
        released.upgrade().is_none(),
        "old database owner survived shutdown"
    );

    // Open the same directory through configuration again. The previous node,
    // database, actors and cache worker have all been released, so no in-memory
    // channel state can satisfy this restoration.
    let prepared = crate::family::http::startup::prepared(
        &lab,
        crate::family::http::startup::settings(),
        false,
    )
    .0;
    assert_eq!(
        prepared
            .configured()
            .chain()
            .database()
            .view()
            .unwrap()
            .status(),
        prior
    );
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    ready(&mut running.handle()).await;
    let handle = running.handle();
    let channel_key = api::decode_as(ApiType::Channel, &channel)
        .unwrap()
        .try_into()
        .unwrap();
    let status = handle
        .channel_cache_status(channel_key, deadline())
        .await
        .unwrap();
    assert!(status.state.in_ram.is_empty());
    assert_eq!(status.state.on_disk.len(), 2);
    assert_eq!(handle.channels().unwrap().admitted, 0);
    let address = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap()[4]
        .status()
        .address;
    let mut b = connect(address, &returning(&channel, "responder", &b_token)).await;
    let next_b = token(&next(&mut b).await);
    assert_ne!(next_b, b_token);
    let mut a = connect(address, &returning(&channel, "initiator", &a_token)).await;
    let next_a = token(&next(&mut a).await);
    assert_ne!(next_a, a_token);
    event(&mut a, "channels.update").await;
    event(&mut b, "channels.update").await;
    assert_eq!(&state(&mut a).await, expected);
    assert_eq!(&state(&mut b).await, expected);
    World {
        _lab: lab,
        running,
        profile,
        address,
        a,
        b,
        a_token: next_a,
        b_token: next_b,
        channel,
    }
}

async fn transfer(world: &mut World) {
    let from = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let to = api::encode(ApiType::AccountPubkey, responder().public_key().as_ref());
    send(&mut world.a, json!({"jsonrpc":"2.0","id":"transfer","method":"channels.update.new","params":{"from":from,"to":to,"amount":1}})).await;
    assert_eq!(next(&mut world.a).await["result"], "ok");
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
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
}

async fn run(retire: bool) {
    let mut world = World::new(false).await;
    world.update().await;
    let saved = state(&mut world.a).await;
    assert_eq!(state(&mut world.b).await, saved);
    assert_eq!(round(&saved), 2);
    if retire {
        world.leave().await;
    }
    world = reopen(world, &saved).await;
    messages::exchange(&mut world).await;
    transfer(&mut world).await;
    let advanced = state(&mut world.a).await;
    assert_eq!(state(&mut world.b).await, advanced);
    assert_eq!(round(&advanced), 3);
    assert_ne!(advanced, saved);
    // Repeat the real database reopen after the post-recovery update. This
    // checks that the new generation's signed state is itself durable.
    world = reopen(world, &advanced).await;
    messages::exchange(&mut world).await;
    world.stop().await;
}
