use super::*;
use ae_channels::options::{Cached, Connection, Value as Term, term_map};
use ae_node::channels::cache::{Id, Token};
use num_traits::ToPrimitive;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn cached_positive_linger_survives_handshake_retry_signed_update_and_node_shutdown() {
    run(1).await;
}

#[tokio::test]
async fn cached_zero_linger_survives_handshake_retry_signed_update_and_node_shutdown() {
    run(0).await;
}

pub(super) async fn persisted(handle: &node::Handle, channel: [u8; 32]) {
    timeout_at(deadline(), async {
        loop {
            let status = handle
                .channel_cache_status(channel, deadline())
                .await
                .unwrap();
            if status.state.in_ram.is_empty() {
                assert_eq!(status.state.on_disk.len(), 2);
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

pub(super) async fn reconnect(world: &mut World, initiator_started: bool) {
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    let token_b = token(&next(&mut world.b).await);
    assert_ne!(token_b, world.b_token);
    world.b_token = token_b;
    if !initiator_started {
        world.a = connect(
            world.address,
            &returning(&world.channel, "initiator", &world.a_token),
        )
        .await;
        let token_a = token(&next(&mut world.a).await);
        assert_ne!(token_a, world.a_token);
        world.a_token = token_a;
    }
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    let status = world.running.handle().channels().unwrap();
    assert_eq!(status.socket_cleanup.active, 1);
    assert_eq!(status.socket_cleanup.retiring, 0);
    assert!(!status.socket_cleanup.failed);
}

pub(super) async fn configure(world: &World, value: u64) -> Connection {
    let handle = world.running.handle();
    let channel: [u8; 32] = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let id = Id {
        channel,
        account: payer().public_key(),
    };
    persisted(&handle, channel).await;
    until(|| handle.channels().unwrap().listeners.bindings.is_empty()).await;

    // These are native-shaped saved options. The WebSocket query does not
    // expose arbitrary TCP properties; returning startup must consume cache.
    let (owner, fetched) = handle
        .restore_channel(id, Token::from_client(&world.a_token).unwrap(), deadline())
        .await
        .unwrap();
    let mut cached = Cached::from_cache(&fetched.options).unwrap();
    let Some(Term::List(properties)) = &mut cached.connection.noise else {
        panic!("saved Noise properties")
    };
    properties.extend([
        Term::Tuple(vec![Term::atom("timeout"), Term::integer(1000)]),
        Term::Tuple(vec![
            Term::atom("tcp"),
            Term::List(vec![
                Term::Tuple(vec![
                    Term::atom("linger"),
                    Term::Tuple(vec![Term::atom("true"), Term::integer(5)]),
                ]),
                Term::Tuple(vec![
                    Term::atom("linger"),
                    Term::Tuple(vec![
                        Term::atom("true"),
                        Term::integer((1u64 << 32) + value),
                    ]),
                ]),
            ]),
        ]),
    ]);
    let saved: Connection = cached.connection;
    let mut options = fetched.options;
    options.insert(
        "connection".into(),
        term_map(&saved.terms()).encode().unwrap(),
    );
    owner
        .update_options_if_current(fetched.state, options, deadline())
        .await
        .unwrap();
    drop(owner);
    persisted(&handle, channel).await;
    saved
}

async fn run(value: u64) {
    let mut world = World::new(false).await;
    let handle = world.running.handle();
    let channel: [u8; 32] = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let id = Id {
        channel,
        account: payer().public_key(),
    };
    world.leave().await;
    let saved = configure(&world, value).await;
    let Some(Term::Integer(port)) = &saved.port else {
        panic!("saved port")
    };
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], port.to_u16().unwrap()));

    // This first peer accepts TCP but leaves Noise unfinished. The saved
    // receive timeout must retire that descriptor while the FSM keeps retrying.
    let listener = TcpListener::bind(address).await.unwrap();
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    let token_a = token(&next(&mut world.a).await);
    assert_ne!(token_a, world.a_token);
    world.a_token = token_a;
    let (mut stalled, _) = timeout_at(deadline(), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut first = [0; 34];
    timeout_at(deadline(), stalled.read_exact(&mut first))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&first[..2], &[0, 32]);
    assert_eq!(handle.channels().unwrap().socket_cleanup.active, 1);
    let ended = tokio::time::timeout(Duration::from_secs(3), stalled.read(&mut [0; 1]))
        .await
        .unwrap();
    assert!(
        matches!(ended, Ok(0))
            || matches!(ended, Err(ref error) if error.kind() == std::io::ErrorKind::ConnectionReset)
    );
    drop(stalled);
    drop(listener);
    until(|| handle.channels().unwrap().socket_cleanup.active == 0).await;
    assert_eq!(handle.channels().unwrap().admitted, 1);

    reconnect(&mut world, true).await;
    messages::exchange(&mut world).await;
    world.update().await;
    world.leave().await;
    persisted(&handle, channel).await;
    until(|| handle.channels().unwrap().socket_cleanup.active == 0).await;
    let (owner, fetched) = handle
        .restore_channel(id, Token::from_client(&world.a_token).unwrap(), deadline())
        .await
        .unwrap();
    assert_eq!(
        Cached::from_cache(&fetched.options).unwrap().connection,
        saved
    );
    assert_eq!(
        fetched
            .state
            .latest_signed()
            .unwrap()
            .1
            .transaction()
            .leaf()
            .nonce(),
        &2u64.into()
    );
    drop(owner);
    persisted(&handle, channel).await;

    // Reuse the same persisted properties again, then let node shutdown own
    // retirement of the live transport instead of explicitly leaving first.
    reconnect(&mut world, false).await;
    messages::exchange(&mut world).await;
    world.stop().await;
    let status = handle.channels().unwrap();
    assert!(status.socket_cleanup.joined && status.socket_cleanup.closed);
    assert_eq!(
        (
            status.socket_cleanup.active,
            status.socket_cleanup.retiring,
            status.socket_cleanup.workers
        ),
        (0, 0, 0)
    );
    assert!(!status.socket_cleanup.failed);
}
