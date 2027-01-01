use super::*;
use ae_channels::noise::Role;
#[path = "returning/abort.rs"]
mod abort;
#[path = "returning/assume_depth.rs"]
mod assume_depth;
#[path = "returning/channel_count.rs"]
mod channel_count;
#[path = "returning/contracts.rs"]
mod contracts;
#[path = "returning/database.rs"]
mod database;
#[path = "returning/delayed.rs"]
mod delayed;
#[path = "returning/detached_adjustment.rs"]
mod detached_adjustment;
#[path = "returning/diagnostics.rs"]
mod diagnostics;
#[path = "returning/force_progress.rs"]
mod force_progress;
#[path = "returning/identifiers.rs"]
mod identifiers;
#[cfg(unix)]
#[path = "returning/linger.rs"]
mod linger;
#[path = "returning/lock_conflict.rs"]
mod lock_conflict;
#[path = "returning/messages.rs"]
mod messages;
#[path = "returning/onchain.rs"]
mod onchain;
#[path = "returning/relay.rs"]
mod relay;
#[cfg(feature = "test-support")]
#[path = "returning/runtime_faults.rs"]
mod runtime_faults;
#[path = "returning/silent.rs"]
mod silent;
#[path = "returning/solo.rs"]
mod solo;
#[path = "returning/transfer.rs"]
mod transfer;

struct World {
    _lab: Lab,
    running: node::Running,
    profile: ae_protocol::NetworkProfile,
    address: std::net::SocketAddr,
    a: Client,
    b: Client,
    a_token: String,
    b_token: String,
    channel: String,
}
#[track_caller]
fn token(up: &Value) -> String {
    assert_eq!(up["params"]["data"]["event"], "fsm_up", "{up}");
    up["params"]["data"]["fsm_id"].as_str().unwrap().into()
}
fn returning(channel: &str, role: &str, token: &str) -> String {
    // Reconnect must use the live actor or cached connection, not these new
    // handler host/port values. They are deliberately unsuitable for dialing.
    format!(
        "protocol=json-rpc&role={role}&host=invalid.invalid&port=1&existing_channel_id={channel}&existing_fsm_id={}",
        token.replace('+', "%2B").replace('=', "%3D")
    )
}
async fn until(mut predicate: impl FnMut() -> bool) {
    timeout_at(deadline(), async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
async fn closed(socket: &mut Client) {
    timeout_at(deadline(), async {
        loop {
            match socket.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                Some(Ok(Message::Text(_))) => (),
                other => panic!("unexpected closing frame {other:?}"),
            }
        }
    })
    .await
    .unwrap();
}
async fn ping(socket: &mut Client) {
    send(
        socket,
        json!({"jsonrpc":"2.0","id":"alive","method":"channels.system","params":{"action":"ping"}}),
    )
    .await;
    let reply = next(socket).await;
    assert_eq!(reply["id"], "alive", "{reply}");
    assert_eq!(
        reply["result"],
        json!({"action":"system", "tag":"pong"}),
        "{reply}"
    );
}
impl World {
    async fn new(keep: bool) -> Self {
        Self::with_options(keep, "").await
    }
    async fn with_options(keep: bool, options: &str) -> Self {
        let (mut world, _) = Self::funding(keep, options).await;
        let h = world.running.handle();
        // A command receipt can precede release of its importer admission.
        // The bounded helper retries only Busy with no produced block.
        crate::family::http::channels::watcher::mine(&h, Kind::Micro).await;
        crate::family::http::channels::watcher::mine(&h, Kind::Key).await;
        let update = event(&mut world.a, "channels.update").await;
        assert_eq!(update["params"]["channel_id"], world.channel);
        event(&mut world.b, "channels.update").await;
        world
    }
    async fn funding(keep: bool, options: &str) -> (Self, ae_types::Hash256) {
        Self::funding_with_debug(keep, options, false).await
    }
    async fn funding_with_debug(
        keep: bool,
        options: &str,
        debug: bool,
    ) -> (Self, ae_types::Hash256) {
        Self::funding_with_logging(keep, options, debug, None).await
    }
    async fn funding_with_logging(
        keep: bool,
        options: &str,
        debug: bool,
        logging: Option<ae_node::operational_log::Handle>,
    ) -> (Self, ae_types::Hash256) {
        let lab = Lab::new();
        let (mut running, profile, _) = launch_mode_with_logging(&lab, true, debug, logging).await;
        let address = running
            .listen_configured_http(Default::default(), None)
            .await
            .unwrap()[4]
            .status()
            .address;
        // A temporary responder reserves an OS-assigned port in the node's
        // listener manager. Keep its lease until the real responder shares
        // that listener and has cached the concrete port for reestablishment.
        let h = running.handle();
        let mut reservation = connect(
            address,
            &query_string("responder", 0, "&keep_running=false"),
        )
        .await;
        let reservation_token = token(&next(&mut reservation).await);
        let listeners = h.channels().unwrap().listeners;
        let [binding] = listeners.bindings.as_slice() else {
            panic!("expected a single responder listener: {listeners:?}");
        };
        let port = binding.address.port();
        assert_ne!(port, 0);
        assert_eq!(binding.owners, 1);

        let extra = format!("&keep_running={keep}{options}");
        let mut b = connect(address, &query_string("responder", port, &extra)).await;
        let b_token = token(&next(&mut b).await);
        assert_ne!(b_token, reservation_token);
        let shared = h.channels().unwrap().listeners;
        assert_eq!(shared.bindings.len(), 1);
        assert_eq!(shared.bindings[0].address, binding.address);
        assert_eq!(shared.bindings[0].owners, 2);

        // Only the intended responder may receive the initiator's opening.
        reservation.close(None).await.unwrap();
        until(|| {
            let state = h.channels().unwrap();
            state.admitted == 1 && state.websockets == 1 && state.listeners.owned_leases == 1
        })
        .await;
        let mut a = connect(address, &query_string("initiator", port, &extra)).await;
        let a_token = token(&next(&mut a).await);
        sign(
            &mut a,
            "channels.sign.initiator_sign",
            "channels.initiator_sign",
            &profile,
            false,
        )
        .await;
        sign(
            &mut b,
            "channels.sign.responder_sign",
            "channels.responder_sign",
            &profile,
            true,
        )
        .await;
        let report = event(&mut a, "channels.on_chain_tx").await;
        let signed = ae_execution::channels::state::Signed::decode(
            &api::decode_as(
                ApiType::Transaction,
                report["params"]["data"]["tx"].as_str().unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        let channel = report["params"]["channel_id"].as_str().unwrap().to_owned();
        event(&mut b, "channels.on_chain_tx").await;
        (
            Self {
                _lab: lab,
                running,
                profile,
                address,
                a,
                b,
                a_token,
                b_token,
                channel,
            },
            signed.hash(),
        )
    }
    async fn leave(&mut self) {
        send(
            &mut self.a,
            json!({"jsonrpc":"2.0","id":"leave","method":"channels.leave"}),
        )
        .await;
        let reply = next(&mut self.a).await;
        assert_eq!(reply["id"], "leave", "{reply}");
        assert_eq!(reply["result"], "ok", "{reply}");
        event(&mut self.a, "channels.leave").await;
        event(&mut self.b, "channels.leave").await;
        closed(&mut self.a).await;
        closed(&mut self.b).await;
        let h = self.running.handle();
        until(|| {
            let s = h.channels().unwrap();
            s.admitted == 0 && s.websockets == 0 && s.jobs.active == 0
        })
        .await;
    }
    async fn update(&mut self) {
        let from = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
        let to = api::encode(ApiType::AccountPubkey, responder().public_key().as_ref());
        send(&mut self.a, json!({"jsonrpc":"2.0","id":"transfer","method":"channels.update.new","params":{"from":from,"to":to,"amount":1}})).await;
        assert_eq!(next(&mut self.a).await["result"], "ok");
        sign(
            &mut self.a,
            "channels.sign.update",
            "channels.update",
            &self.profile,
            false,
        )
        .await;
        sign(
            &mut self.b,
            "channels.sign.update_ack",
            "channels.update_ack",
            &self.profile,
            true,
        )
        .await;
        event(&mut self.a, "channels.update").await;
        event(&mut self.b, "channels.update").await;
        send(&mut self.a, json!({"jsonrpc":"2.0","id":"balance","method":"channels.get.balances","params":{"accounts":[from,to]}})).await;
        let reply = next(&mut self.a).await;
        assert_eq!(reply["result"][0]["balance"], 999999999999989u64, "{reply}");
        assert_eq!(
            reply["result"][1]["balance"], 2000000000000011u64,
            "{reply}"
        );
    }
    async fn stop(self) {
        let h = self.running.handle();
        assert!(self.running.shutdown().await.unwrap().status().joined);
        let s = h.channels().unwrap();
        assert!(s.joined);
        assert_eq!((s.admitted, s.websockets, s.jobs.active), (0, 0, 0));
    }
}

#[tokio::test]
async fn large_log_keep_starts_a_channel_and_returns_event_history() {
    // Both values exceed the local window bound, and the second also
    // exceeds the machine integer range. Neither should prevent setup.
    for keep in ["4097", "18446744073709551616"] {
        let mut world = World::with_options(false, &format!("&log_keep={keep}")).await;
        world.update().await;
        for socket in [&mut world.a, &mut world.b] {
            let reply = onchain::request(
                socket,
                "channels.history.fetch",
                json!({"type":["rpt"],"tag":["info"],"n":64}),
            )
            .await;
            assert_eq!(reply["channel_id"], world.channel);
            let rows = reply["result"].as_array().unwrap();
            assert!(rows.len() >= 2);
            assert_eq!(
                rows.last().unwrap()["info"]["event"],
                api::encode(ApiType::Bytearray, b"fsm_up")
            );
            assert!(
                rows.iter().any(|row| {
                    row["info"]["event"] == api::encode(ApiType::Bytearray, b"open")
                })
            );
            ping(socket).await;
        }
        world.stop().await;
    }
}

#[tokio::test]
async fn configured_live_reconnect_authenticates_takeover_retains_jobs_and_preserves_actor() {
    let mut world = World::new(true).await;
    let h = world.running.handle();
    let key: [u8; 32] = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let actor = h.channel_by_role(key, Role::Initiator).unwrap().unwrap().id;
    let bad = ae_channels::cache::Token::from_bytes([99; 32]).for_client();
    let mut denied = connect(world.address, &returning(&world.channel, "initiator", &bad)).await;
    assert_eq!(next(&mut denied).await["error"]["data"][0]["code"], 1016);
    closed(&mut denied).await;
    ping(&mut world.a).await;
    let mut replacement = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    assert_eq!(token(&next(&mut replacement).await), world.a_token);
    closed(&mut world.a).await;
    assert_eq!(
        h.channel_by_role(key, Role::Initiator).unwrap().unwrap().id,
        actor
    );
    assert_eq!(
        (
            h.channels().unwrap().admitted,
            h.channels().unwrap().jobs.active
        ),
        (2, 1)
    );
    // The newly attached WebSocket has never dispatched a client frame; native
    // takeover leaves it alive even with a correctly authenticated competitor.
    let mut untouched = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    // The original handler stops this second reconnect without a JSON
    // reply. The competing socket still receives a normal closing frame.
    let frame = timeout_at(deadline(), untouched.next())
        .await
        .expect("reconnect refusal timed out")
        .expect("missing WebSocket close frame")
        .expect("reconnect closed without a handshake");
    let Message::Close(Some(close)) = frame else {
        panic!("expected a close frame before any application data, got {frame:?}");
    };
    assert_eq!(u16::from(close.code), 1000);
    assert!(close.reason.is_empty());
    // Cowboy dispatches control frames too. A ping alone makes the old
    // frontend eligible for authenticated takeover.
    replacement
        .send(Message::Ping(vec![1].into()))
        .await
        .unwrap();
    assert!(
        matches!(timeout_at(deadline(), replacement.next()).await.unwrap(), Some(Ok(Message::Pong(data))) if data.as_ref() == [1])
    );
    let mut after_ping = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    assert_eq!(token(&next(&mut after_ping).await), world.a_token);
    closed(&mut replacement).await;
    replacement = after_ping;
    ping(&mut replacement).await;
    replacement.close(None).await.unwrap();
    until(|| {
        let s = h.channels().unwrap();
        s.websockets == 1 && s.jobs.active == 0
    })
    .await;
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    assert_eq!(token(&next(&mut world.a).await), world.a_token);
    assert_eq!(h.channels().unwrap().jobs.active, 1);
    messages::exchange(&mut world).await;
    world.update().await;
    world.stop().await;
}

#[tokio::test]
async fn live_retry_after_restored_responder_exits_closes_with_1011() {
    let mut world = World::new(false).await;
    world.leave().await;
    let h = world.running.handle();
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    world.b_token = token(&next(&mut world.b).await);
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    token(&next(&mut world.a).await);
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    let key = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    assert!(h.channel_by_role(key, Role::Responder).unwrap().is_some());

    // This dispatch makes the current frontend eligible for replacement.
    // Unlike a newly funded owner, a restored responder cannot survive the
    // old frontend's DOWN. The retry loses its live target during startup.
    ping(&mut world.b).await;
    let mut replacement = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    let frame = timeout_at(deadline(), replacement.next())
        .await
        .expect("reconnect retry timed out")
        .expect("missing WebSocket close frame")
        .expect("reconnect closed without a handshake");
    let Message::Close(Some(close)) = frame else {
        panic!("expected a close before any application data, got {frame:?}");
    };
    assert_eq!(u16::from(close.code), 1011);
    assert!(close.reason.is_empty());
    closed(&mut world.b).await;
    until(|| {
        h.channel_by_role(key, Role::Responder).unwrap().is_none()
            && h.channels().unwrap().jobs.active == 0
    })
    .await;
    world.stop().await;
}

#[tokio::test]
async fn configured_cached_reestablishment_rotates_tokens_uses_cached_ports_and_resumes_updates() {
    let mut world = World::new(false).await;
    world.leave().await;
    let h = world.running.handle();
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    let new_b = token(&next(&mut world.b).await);
    assert_ne!(new_b, world.b_token);
    assert_eq!(
        (
            h.channels().unwrap().admitted,
            h.channels().unwrap().jobs.active
        ),
        (1, 0)
    );
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    let new_a = token(&next(&mut world.a).await);
    assert_ne!(new_a, world.a_token);
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    // Native restart only registers the responder's role/account aliases;
    // the restarted initiator remains anonymous in gproc.
    let key = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    assert!(h.channel_by_role(key, Role::Initiator).unwrap().is_none());
    assert!(h.channel_by_role(key, Role::Responder).unwrap().is_some());
    let mut denied = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    assert_eq!(next(&mut denied).await["error"]["data"][0]["code"], 1016);
    closed(&mut denied).await;
    assert_eq!(h.channels().unwrap().jobs.active, 0);
    messages::exchange(&mut world).await;
    world.update().await;
    world.leave().await;
    // Once the anonymous initiator retires, its cache is available again;
    // the old token must also fail this actual cached-start authentication.
    let mut denied = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    assert_eq!(next(&mut denied).await["error"]["data"][0]["code"], 1016);
    closed(&mut denied).await;
    world.stop().await;
}

#[tokio::test]
async fn cached_responder_retries_an_occupied_port_before_ack_and_resumes_real_peer_updates() {
    let mut world = World::new(false).await;
    let h = world.running.handle();
    let address = h.channels().unwrap().listeners.bindings[0].address;
    world.leave().await;
    until(|| h.channels().unwrap().listeners.bindings.is_empty()).await;
    let occupied = TcpListener::bind(address).await.unwrap();
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    until(|| h.channels().unwrap().admitted == 1).await;
    assert_eq!(h.channels().unwrap().jobs.active, 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(150), world.b.next())
            .await
            .is_err()
    );
    assert!(h.channels().unwrap().listeners.bindings.is_empty());
    drop(occupied);
    let token_b = token(&next(&mut world.b).await);
    assert_ne!(token_b, world.b_token);
    assert_eq!(h.channels().unwrap().jobs.active, 0);
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    assert_ne!(token(&next(&mut world.a).await), world.a_token);
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    world.update().await;
    world.stop().await;
    drop(TcpListener::bind(address).await.unwrap());
}

#[tokio::test]
async fn leave_releases_both_cache_owners_before_the_next_responder_start() {
    let mut world = World::new(false).await;
    let h = world.running.handle();
    let channel = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let initiator = payer().public_key();
    let responder = responder().public_key();
    world.leave().await;
    // The first cache operation after both admissions retire must observe
    // both saves. Leave the immediate restart test below free of this read.
    for role in [Role::Initiator, Role::Responder] {
        assert!(h.channel_by_role(channel, role).unwrap().is_none());
    }
    let saved = h.channel_cache_status(channel, deadline()).await.unwrap();
    assert!(saved.state.in_ram.is_empty());
    assert_eq!(saved.state.on_disk.len(), 2);
    assert!(saved.state.on_disk.contains(&initiator));
    assert!(saved.state.on_disk.contains(&responder));
    assert!(saved.close_watch_pending);

    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    assert_ne!(token(&next(&mut world.b).await), world.b_token);
    let status = h.channels().unwrap();
    assert_eq!(
        (status.admitted, status.websockets, status.jobs.active),
        (1, 1, 0)
    );
    let resumed = h.channel_cache_status(channel, deadline()).await.unwrap();
    assert_eq!(resumed.state.in_ram, vec![responder]);
    assert_eq!(resumed.state.on_disk, vec![initiator]);
    assert!(!resumed.close_watch_pending);
    world.stop().await;
}

#[tokio::test]
async fn node_shutdown_joins_cached_responder_waiting_for_its_returning_peer() {
    let mut world = World::new(false).await;
    world.leave().await;
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    assert_ne!(token(&next(&mut world.b).await), world.b_token);
    assert_eq!(world.running.handle().channels().unwrap().admitted, 1);
    world.stop().await;
}

#[tokio::test]
async fn cached_start_cancellation_before_acknowledgement_retires_admission_and_job() {
    let mut world = World::new(false).await;
    world.leave().await;
    let h = world.running.handle();
    let (manager, mut settings) = settings();
    // Returning channels bypass the native new-channel maximum.
    settings.admission = Admission::new(0, 2);
    let count = Arc::new(AtomicUsize::new(0));
    let query = params(&returning(&world.channel, "responder", &world.b_token));
    let prepared = h
        .prepare_channel_startup(&query, || accepted(&count), deadline())
        .await
        .unwrap();
    let mut pending = Box::pin(prepared.start_cached(&settings, deadline()));
    timeout_at(
        deadline(),
        std::future::poll_fn(|cx| {
            assert!(
                std::future::Future::poll(pending.as_mut(), cx).is_pending(),
                "initialization must still be awaiting acknowledgement"
            );
            if settings.admission.admitted().unwrap() == 1 {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    drop(pending);
    until(|| count.load(Ordering::SeqCst) == 0 && settings.admission.admitted().unwrap() == 0)
        .await;
    manager.shutdown().await;
    world.stop().await;
}

#[tokio::test]
async fn cached_bind_wait_cancellation_and_deadline_preserve_cache_for_another_start() {
    let mut world = World::new(false).await;
    let h = world.running.handle();
    let address = h.channels().unwrap().listeners.bindings[0].address;
    world.leave().await;
    until(|| h.channels().unwrap().listeners.bindings.is_empty()).await;
    let occupied = TcpListener::bind(address).await.unwrap();
    let (manager, mut settings) = settings();
    settings.bind = address.ip();
    settings.admission = Admission::new(0, 1);
    let count = Arc::new(AtomicUsize::new(0));
    let query = params(&returning(&world.channel, "responder", &world.b_token));
    for cancel in [true, false] {
        let prepared = h
            .prepare_channel_startup(&query, || accepted(&count), deadline())
            .await
            .unwrap();
        let end = tokio::time::Instant::now() + Duration::from_secs(1);
        let mut pending = Box::pin(prepared.start_cached(&settings, end));
        timeout_at(
            deadline(),
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(pending.as_mut(), cx).is_pending());
                if settings.admission.admitted().unwrap() == 1 {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(manager.snapshot().unwrap().bindings.is_empty());
        if cancel {
            drop(pending);
        } else {
            assert!(matches!(
                pending.await,
                Err(ae_node::channels::startup::returning::Error::Startup(
                    StartError::Opening(ae_channels::opening::Error::Timeout)
                ))
            ));
        }
        until(|| count.load(Ordering::SeqCst) == 0 && settings.admission.admitted().unwrap() == 0)
            .await;
        assert_eq!(manager.snapshot().unwrap().owned_leases, 0);
    }
    drop(occupied);
    let mut started = h
        .prepare_channel_startup(&query, || accepted(&count), deadline())
        .await
        .unwrap()
        .start_cached(&settings, deadline())
        .await
        .unwrap();
    assert!(matches!(
        started.client.recv(deadline()).await.unwrap().message.info,
        Payload::FsmUp(_)
    ));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    started.actor.stop();
    stopped(&mut started.actor).await;
    drop(started);
    until(|| settings.admission.admitted().unwrap() == 0).await;
    manager.shutdown().await;
    world.stop().await;
    drop(TcpListener::bind(address).await.unwrap());
}
