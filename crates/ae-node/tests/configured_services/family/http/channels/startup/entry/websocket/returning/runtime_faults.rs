use super::*;
use ae_node::channels::{
    application::{
        Error,
        test_support::{self as faults, Registry},
    },
    registry::{Resident, Status},
    service::Phase,
};

fn resident(world: &World, role: Role) -> Resident {
    let parent = world.running.handle();
    let key = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let found = parent.channel_by_role(key, role).unwrap().unwrap();
    faults::resident(&parent, found.id).unwrap().unwrap()
}

async fn terminal_frames(socket: &mut Client) -> Vec<Value> {
    timeout_at(deadline(), async {
        let mut frames = Vec::new();
        loop {
            match socket.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return frames,
                Some(Ok(Message::Text(text))) => frames.push(serde_json::from_str(&text).unwrap()),
                other => panic!("unexpected closing frame {other:?}"),
            }
        }
    })
    .await
    .unwrap()
}

fn finished(owner: &Resident) {
    assert_eq!(owner.handle().phase(), Phase::Finished);
    assert!(matches!(
        owner.status(),
        Status::Failed(_) | Status::Stopped(_)
    ));
}

async fn fail(mut world: World, registry: Registry, owners: Vec<Resident>) {
    let parent = world.running.handle();
    let before = parent.channels().unwrap();
    assert_eq!(before.admitted, owners.len());
    assert_eq!(before.websockets, owners.len());
    assert!(!before.closed && !before.joined && parent.status().ready);
    let addresses: Vec<_> = before
        .listeners
        .bindings
        .iter()
        .map(|b| b.address)
        .collect();
    assert!(!addresses.is_empty());
    assert!(owners.iter().all(|r| matches!(r.status(), Status::Running)));
    let failed = parent.clone();
    assert!(
        tokio::spawn(async move { faults::panic_while_locked(&failed, registry) })
            .await
            .unwrap_err()
            .is_panic()
    );
    // Do not request shutdown: the actual poisoned owner must stop the node.
    let exit = timeout_at(deadline(), world.running.wait())
        .await
        .unwrap()
        .unwrap();
    let expected = match registry {
        Registry::Admission => Error::Admission(ae_channels::admission::Error::Closed),
        Registry::Listeners => Error::Listeners(ae_channels::listener::manager::Error::Closed),
    };
    let status = exit.status();
    assert!(!status.running && !status.ready && status.joined);
    assert!(matches!(status.failure, Some(node::Error::Channels(ref e)) if e == &expected));
    assert!(status.http.as_ref().unwrap().joined);
    assert!(faults::joined(&parent));
    assert!(matches!(parent.channels(), Err(e) if e == expected));
    assert_eq!(parent.channel_watch_count(), 0);
    assert_eq!(
        faults::available_transport_bytes(&parent),
        (64 << 20, 64 << 20)
    );
    for owner in &owners {
        finished(owner);
    }
    // Native HTTP stop also tears down channels_socket. Whole-node failure
    // requires closure and joined owners, not a final WebSocket report ACK.
    closed(&mut world.a).await;
    closed(&mut world.b).await;
    for address in addresses.into_iter().chain([world.address]) {
        drop(TcpListener::bind(address).await.unwrap());
    }
}

#[tokio::test]
async fn admission_failure_joins_funded_runtime_owned_channels_for_both_keep_policies() {
    for keep in [false, true] {
        let mut world = World::new(keep).await;
        world.update().await;
        let owners = vec![
            resident(&world, Role::Initiator),
            resident(&world, Role::Responder),
        ];
        assert!(owners.iter().all(|r| r.handle().phase() == Phase::Updates));
        fail(world, Registry::Admission, owners).await;
    }
}

#[tokio::test]
async fn listener_registry_failure_joins_channels_awaiting_a_websocket_signature() {
    for keep in [false, true] {
        let mut world = World::new(keep).await;
        let params = json!({"from":api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()),
            "to":api::encode(ApiType::AccountPubkey,responder().public_key().as_ref()),"amount":1});
        assert_eq!(
            onchain::request(&mut world.a, "channels.update.new", params).await["result"],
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
        event(&mut world.b, "channels.sign.update_ack").await;
        let owners = vec![
            resident(&world, Role::Initiator),
            resident(&world, Role::Responder),
        ];
        fail(world, Registry::Listeners, owners).await;
    }
}

#[tokio::test]
async fn admission_failure_joins_funding_actors_and_releases_depth_watches() {
    for keep in [false, true] {
        let (world, _) = World::funding(keep, "").await;
        let parent = world.running.handle();
        let owners = vec![
            resident(&world, Role::Initiator),
            resident(&world, Role::Responder),
        ];
        until(|| parent.channel_watch_count() == 2).await;
        assert!(owners.iter().all(|r| r.handle().phase() == Phase::Funding));
        fail(world, Registry::Admission, owners).await;
    }
}

#[tokio::test]
async fn listener_registry_failure_joins_cached_responder_waiting_for_peer() {
    let mut world = World::new(false).await;
    world.leave().await;
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    assert_ne!(token(&next(&mut world.b).await), world.b_token);
    // The recovering responder owns a task before peer attachment publishes
    // its role/account aliases. Inspect retained owners, not public lookup.
    let owners: Vec<_> = faults::residents(&world.running.handle())
        .unwrap()
        .into_iter()
        .filter(|owner| owner.handle().phase() == Phase::Reconnect)
        .collect();
    assert_eq!(owners.len(), 1);
    fail(world, Registry::Listeners, owners).await;
}

#[tokio::test]
async fn individual_fsm_stop_delivers_died_before_socket_close_and_keeps_http_alive() {
    for keep in [false, true] {
        let mut world = World::new(keep).await;
        let parent = world.running.handle();
        let owners = [
            resident(&world, Role::Initiator),
            resident(&world, Role::Responder),
        ];
        until(|| owners.iter().all(|r| r.handle().phase() == Phase::Updates)).await;
        // Stop both actual runtime-owned FSMs without stopping HTTP or the node.
        for owner in &owners {
            owner.stop();
        }
        for socket in [&mut world.a, &mut world.b] {
            let frames = terminal_frames(socket).await;
            let died = json!({"jsonrpc":"2.0","version":1,"method":"channels.info", "params":{
                "channel_id":world.channel, "data":{"event":"died"}}});
            assert_eq!(frames.last(), Some(&died), "{frames:?}");
            assert_eq!(frames.iter().filter(|f| **f == died).count(), 1);
        }
        until(|| {
            let s = parent.channels().unwrap();
            s.admitted == 0
                && s.websockets == 0
                && s.jobs.active == 0
                && owners
                    .iter()
                    .all(|r| matches!(r.status(), Status::Failed(_) | Status::Stopped(_)))
        })
        .await;
        for owner in &owners {
            finished(owner);
        }
        assert!(parent.status().ready);
        assert!(parent.channels().unwrap().failure.is_none());
        // The same configured HTTP endpoint still starts a real responder.
        let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = reserved.local_addr().unwrap().port();
        drop(reserved);
        let mut live = connect(world.address, &query_string("responder", port, "")).await;
        token(&next(&mut live).await);
        ping(&mut live).await;
        live.close(None).await.unwrap();
        world.stop().await;
    }
}
