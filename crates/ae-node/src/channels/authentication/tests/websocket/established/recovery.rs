use super::*;

mod process;
mod removed;

pub(super) async fn replace_closing_clients(world: &mut Established) {
    removed::replace_closing_clients(world).await;
}

pub(super) async fn refused_after_removal(world: &Established) {
    removed::refused_after_removal(world).await;
}

pub(super) async fn returning(world: &Established, responder: bool) -> Socket {
    let (role, token) = if responder {
        ("responder", &world.world.b_token)
    } else {
        ("initiator", &world.world.a_token)
    };
    connect_returning(world.world.address, &world.channel, role, token).await
}
async fn connect_returning(
    address: std::net::SocketAddr,
    channel: &str,
    role: &str,
    token: &str,
) -> Socket {
    let token = token.replace('+', "%2B").replace('=', "%3D");
    // Both a live reattachment and cached restoration retain the original
    // connection options; these replacement host/port values are unused.
    let query = format!(
        "protocol=json-rpc&role={role}&host=invalid.invalid&port=1&existing_channel_id={channel}&existing_fsm_id={token}"
    );
    let stream = TcpStream::connect(address).await.unwrap();
    tokio_tungstenite::client_async(format!("ws://{address}/channel?{query}"), stream)
        .await
        .unwrap()
        .0
}
pub(super) async fn leave(world: &mut Established) {
    assert_eq!(
        request(&mut world.world.a, "channels.leave", json!({})).await["result"],
        "ok"
    );
    event(&mut world.world.a, "channels.leave").await;
    event(&mut world.world.b, "channels.leave").await;
    closed(&mut world.world.a).await;
    closed(&mut world.world.b).await;
    wait_retired(world).await;
}

pub(super) async fn wait_retired(world: &Established) {
    let parent = &world.world.fixture.node.handle;
    timeout_at(deadline(), async {
        loop {
            let state = parent.channels().unwrap();
            if state.admitted == 0 && state.websockets == 0 && state.jobs.active == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
async fn transfer(world: &mut Established, round: u64) {
    let signed = world.begin().await;
    signature(&mut world.world.a, "channels.update", &signed).await;
    let committed = world.complete().await;
    let TransactionLeaf::Channel(tx) = committed.transaction().leaf() else {
        panic!()
    };
    assert_eq!(*tx.nonce(), round.into());
}

#[tokio::test]
async fn ga_live_client_replacement_preserves_pending_signature_and_owner_at_both_roles() {
    for abi in [1, 3] {
        for responder in [false, true] {
            let mut world = Established::new(abi).await;
            let record = world.world.fixture.record();
            let before = world.state().await;
            let signed = faults::stage(&mut world, responder).await;
            let role = if responder {
                Role::Responder
            } else {
                Role::Initiator
            };
            let owner = world.owner(role);
            let mut replacement = returning(&world, responder).await;
            let current_token = if responder {
                &world.world.b_token
            } else {
                &world.world.a_token
            };
            assert_eq!(&token(&next(&mut replacement).await), current_token);
            let old = if responder {
                &mut world.world.b
            } else {
                &mut world.world.a
            };
            closed(old).await;
            *old = replacement;
            assert_eq!(world.owner(role).id(), owner.id());
            assert!(matches!(owner.status(), registry::Status::Running));
            // The captured signing request remains valid after normal client
            // replacement; the actor keeps its pending operation and state.
            faults::finish(&mut world, responder, &signed).await;
            assert_ne!(world.state().await, before);
            assert_eq!(world.world.fixture.record(), record);
            transfer(&mut world, 3).await;
            world.stop().await;
        }
    }
}

#[tokio::test]
async fn ga_cached_channels_restore_exact_signed_state_and_continue_across_repeated_restarts() {
    for abi in [1, 3] {
        let mut world = Established::new(abi).await;
        let record = world.world.fixture.record();
        transfer(&mut world, 2).await;
        for round in [3, 4] {
            let stable = world.state().await;
            leave(&mut world).await;
            let old_b = world.world.b_token.clone();
            world.world.b = returning(&world, true).await;
            world.world.b_token = token(&next(&mut world.world.b).await);
            assert_ne!(world.world.b_token, old_b);
            let old_a = world.world.a_token.clone();
            world.world.a = returning(&world, false).await;
            world.world.a_token = token(&next(&mut world.world.a).await);
            assert_ne!(world.world.a_token, old_a);
            let a = event(&mut world.world.a, "channels.update").await;
            let b = event(&mut world.world.b, "channels.update").await;
            assert_eq!(a["params"]["data"], b["params"]["data"]);
            assert_eq!(world.state().await, stable);
            transfer(&mut world, round).await;
            assert_eq!(world.world.fixture.record(), record);
        }
        world.stop().await;
    }
}

#[tokio::test]
async fn cached_responder_replays_a_postponed_signature_once_after_a_slow_reestablishment() {
    use ae_channels::signing::Tag;
    let timeout = Duration::from_millis(500);
    for abi in [1, 3] {
        let mut world = Established::with_timeout(abi, timeout).await;
        let proposal = world.begin().await;
        signature(&mut world.world.a, "channels.update", &proposal).await;
        let signed = world.complete().await;
        let stable = world.state().await;
        let record = world.world.fixture.record();
        leave(&mut world).await;

        world.world.b = returning(&world, true).await;
        world.world.b_token = token(&next(&mut world.world.b).await);
        // The role is registered only after the initiator returns.
        let active: Vec<_> = world
            .world
            .fixture
            .node
            .handle
            .information
            .channel_registry
            .retained_residents()
            .unwrap()
            .into_iter()
            .filter(|r| matches!(r.status(), registry::Status::Running))
            .collect();
        let [responder] = active.as_slice() else {
            panic!("expected only the returning responder");
        };
        // During reestablishment, the actor postpones this cast. An ordered
        // history read confirms the actor saw it before the delay.
        signature(&mut world.world.b, "channels.update_ack", &signed).await;
        assert!(
            signing_history(responder, Some("drop"))
                .await
                .entries()
                .is_empty()
        );
        tokio::time::sleep(timeout + Duration::from_millis(50)).await;
        assert!(
            signing_history(responder, Some("drop"))
                .await
                .entries()
                .is_empty()
        );

        world.world.a = returning(&world, false).await;
        world.world.a_token = token(&next(&mut world.world.a).await);
        world.settled(&signed).await;
        assert_eq!(world.owner(Role::Responder).id(), responder.id());
        assert_eq!(world.state().await, stable);
        assert_eq!(
            request(&mut world.world.b, "channels.get.offchain_state", json!({})).await["result"],
            stable
        );
        let history = signing_history(responder, Some("drop")).await;
        let [row] = history.entries() else {
            panic!("expected exactly one postponed signing reply");
        };
        assert_eq!(
            row.entry.value.as_ref(),
            &client::HistoryValue::Signature {
                tag: Tag::UpdateAck,
                transaction: signed.encode().into(),
            }
        );
        transfer(&mut world, 3).await;
        assert_eq!(world.world.fixture.record(), record);
        world.stop().await;
    }
}

// Keep real WebSocket reads and their deadlines unchanged. A phase wrapper only
// adds live ownership diagnostics before resuming the exact original failure.
struct RecoveryTrace<'a> {
    parent: &'a crate::runtime::Handle,
    responder: &'a registry::Resident,
    abi: u64,
    round: u64,
}
impl RecoveryTrace<'_> {
    async fn phase<T>(&self, phase: &str, future: impl std::future::Future<Output = T>) -> T {
        use futures_util::FutureExt;
        match std::panic::AssertUnwindSafe(future).catch_unwind().await {
            Ok(value) => value,
            Err(panic) => {
                let residents = self
                    .parent
                    .information
                    .channel_registry
                    .retained_residents()
                    .map(|residents| {
                        residents
                            .into_iter()
                            .map(|resident| {
                                (
                                    resident.id(),
                                    resident.status(),
                                    resident.handle().phase(),
                                    resident.handle().updates().map(|updates| updates.status()),
                                )
                            })
                            .collect::<Vec<_>>()
                    });
                eprintln!(
                    "GA retained recovery phase={phase} abi={} round={}; parent={:?}; channels={:?}; responder_id={:?}; responder={:?}; responder_updates={:?}; retained_task_records={residents:?}",
                    self.abi,
                    self.round,
                    self.parent.status(),
                    self.parent.channels(),
                    self.responder.id(),
                    self.responder.status(),
                    self.responder
                        .handle()
                        .updates()
                        .map(|updates| updates.status())
                );
                std::panic::resume_unwind(panic)
            }
        }
    }
}

#[tokio::test]
async fn ga_cached_initiator_reestablishes_with_retained_responder_and_continues_signed_updates() {
    for abi in [1, 3] {
        let mut world = Established::with_policy(abi, Duration::from_secs(10), true).await;
        let parent = world.world.fixture.node.handle.clone();
        let record = world.world.fixture.record();
        let responder = world.owner(Role::Responder);
        let mut initiator = world.owner(Role::Initiator);
        let mut initiator_ids = vec![initiator.id()];
        let channel: [u8; 32] = api::decode_as(ApiType::Channel, &world.channel)
            .unwrap()
            .try_into()
            .unwrap();
        let responder_token = world.world.b_token.clone();
        let mut trace = RecoveryTrace {
            parent: &parent,
            responder: &responder,
            abi,
            round: 2,
        };
        trace
            .phase("initial signed transfer", transfer(&mut world, 2))
            .await;
        for round in [3u64, 4] {
            trace.round = round;
            let stable = trace
                .phase("read stable initiator state", world.state())
                .await;
            let signed = Signed::decode(
                &api::decode_as(ApiType::Transaction, stable["signed_tx"].as_str().unwrap())
                    .unwrap(),
            )
            .unwrap();
            let layers = signed.transaction().layers();
            assert_eq!(layers.len(), 1);
            let Wrapper::GaMeta(meta) = layers[0].wrapper() else {
                panic!("native GA wrapper")
            };
            assert_eq!(meta.abi_version, abi.into());
            assert_eq!(meta.account, world.initiator);
            assert_eq!(stable["half_signed_tx"], "");
            assert_eq!(
                trace
                    .phase(
                        "initiator leave request",
                        request(&mut world.world.a, "channels.leave", json!({}))
                    )
                    .await["result"],
                "ok"
            );
            let a = trace
                .phase(
                    "initiator leave report",
                    event(&mut world.world.a, "channels.leave"),
                )
                .await;
            let b = trace
                .phase(
                    "responder leave report",
                    event(&mut world.world.b, "channels.leave"),
                )
                .await;
            assert_eq!(a["params"]["data"]["state"], stable["signed_tx"]);
            assert_eq!(b["params"]["data"]["state"], stable["signed_tx"]);
            trace
                .phase("initiator expected close", closed(&mut world.world.a))
                .await;
            let down = trace
                .phase(
                    "retained responder peer_disconnected",
                    event(&mut world.world.b, "channels.info"),
                )
                .await;
            assert_eq!(down["params"]["data"]["event"], "peer_disconnected");
            assert!(down["params"]["data"].get("fsm_id").is_none());
            assert_eq!(down["params"]["channel_id"], world.channel);
            timeout_at(deadline(), async {
                loop {
                    let status = parent.channels().unwrap();
                    // The retained task map keeps finished supervisor entries
                    // until reserve()/finish(); it is not an active-owner count.
                    if matches!(initiator.status(), registry::Status::Stopped(stopped)
                        if stopped.reason == ae_channels::lifecycle::Stop::Leave)
                        && status.admitted == 1
                        && status.websockets == 1
                        && !responder
                            .handle()
                            .updates()
                            .unwrap()
                            .status()
                            .peer_connected
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap_or_else(|error| {
                let residents = parent
                    .information
                    .channel_registry
                    .retained_residents()
                    .map(|residents| {
                        residents
                            .into_iter()
                            .map(|resident| {
                                (resident.id(), resident.status(), resident.handle().phase())
                            })
                            .collect::<Vec<_>>()
                    });
                panic!(
                    "GA retained recovery abi={abi} round={round}: {error:?}; \
                     initiator={:?}; responder={:?}; application={:?}; \
                     responder_updates={:?}; retained_task_records={residents:?}",
                    initiator.status(),
                    responder.status(),
                    parent.channels(),
                    responder.handle().updates().map(|updates| updates.status()),
                );
            });
            assert!(matches!(responder.status(), registry::Status::Running));
            assert_eq!(responder.handle().phase(), service::Phase::Updates);
            // The peer-loss cast is an atom in the native receive log. History
            // queries that select it return the id-bearing fallback. Filtering
            // to the newest info report still returns the actual report.
            let fixture: J = serde_json::from_str(include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/erlang_channel_peer_loss.json"
            )))
            .unwrap();
            let expected = &fixture
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["action"] == "reestablish" && row["info"] == true)
                .unwrap()["frames"];
            for (params, frame) in [
                (json!({"n": 1}), 1usize),
                (json!({"n": 2}), 2),
                (json!({"type": ["rcv"]}), 4),
                (json!({"n": 1, "type": ["rpt"], "tag": ["info"]}), 1),
            ] {
                let mut reply = trace
                    .phase(
                        "retained responder disconnect history",
                        request(&mut world.world.b, "channels.history.fetch", params),
                    )
                    .await;
                if let Some(rows) = reply["result"].as_array_mut() {
                    for entry in rows {
                        assert!(entry.as_object_mut().unwrap().remove("time").is_some());
                    }
                }
                assert_eq!(reply["result"], expected[frame], "{reply}");
            }
            // This same live client/actor can still read its exact retained state
            // while only the initiator has retired to the channel cache.
            assert_eq!(
                trace
                    .phase(
                        "retained responder offchain state",
                        request(&mut world.world.b, "channels.get.offchain_state", json!({}))
                    )
                    .await["result"],
                stable
            );
            let old_token = world.world.a_token.clone();
            world.world.a = trace
                .phase(
                    "cached initiator WebSocket handshake",
                    returning(&world, false),
                )
                .await;
            world.world.a_token = token(
                &trace
                    .phase("cached initiator fsm_up", next(&mut world.world.a))
                    .await,
            );
            assert_ne!(world.world.a_token, old_token);
            for (phase, socket) in [
                ("initiator channel_reestablished", &mut world.world.a),
                ("responder channel_reestablished", &mut world.world.b),
            ] {
                loop {
                    let report = trace.phase(phase, next(socket)).await;
                    assert!(report.get("error").is_none(), "{report}");
                    if report["method"] == "channels.info"
                        && report["params"]["data"]["event"] == "channel_reestablished"
                    {
                        assert!(report["params"]["data"].get("fsm_id").is_none());
                        assert_eq!(report["params"]["channel_id"], world.channel);
                        break;
                    }
                }
            }
            let a = trace
                .phase(
                    "restored initiator update report",
                    event(&mut world.world.a, "channels.update"),
                )
                .await;
            let b = trace
                .phase(
                    "retained responder update report",
                    event(&mut world.world.b, "channels.update"),
                )
                .await;
            assert_eq!(a["params"]["data"]["state"], stable["signed_tx"]);
            assert_eq!(a["params"]["data"], b["params"]["data"]);
            assert_eq!(
                trace
                    .phase("verify restored initiator state", world.state())
                    .await,
                stable
            );
            assert_eq!(
                trace
                    .phase(
                        "retained responder offchain state",
                        request(&mut world.world.b, "channels.get.offchain_state", json!({}))
                    )
                    .await["result"],
                stable
            );
            assert_eq!(world.owner(Role::Responder).id(), responder.id());
            assert!(matches!(responder.status(), registry::Status::Running));
            assert!(
                responder
                    .handle()
                    .updates()
                    .unwrap()
                    .status()
                    .peer_connected
            );
            assert!(
                parent
                    .channel_by_role(channel, Role::Initiator)
                    .unwrap()
                    .is_none()
            );
            assert!(
                parent
                    .channel_by_account(channel, world.initiator.0)
                    .unwrap()
                    .is_none()
            );
            let registered = parent
                .channel_owner_by_role(channel, Role::Initiator)
                .unwrap()
                .unwrap();
            assert_eq!(
                parent
                    .channel_owner_by_account(channel, world.initiator.0)
                    .unwrap()
                    .unwrap()
                    .id,
                registered.id
            );
            let residents = parent
                .information
                .channel_registry
                .retained_residents()
                .unwrap();
            let diagnostics = residents
                .iter()
                .map(|resident| {
                    (
                        resident.id(),
                        resident.status(),
                        resident.handle().phase(),
                        resident.handle().updates().map(|updates| updates.status()),
                    )
                })
                .collect::<Vec<_>>();
            let mut returned = residents
                .into_iter()
                .filter(|resident| {
                    resident.id() != responder.id()
                        && !initiator_ids.contains(&resident.id())
                        && matches!(resident.status(), registry::Status::Running)
                        && resident.handle().phase() == service::Phase::Updates
                })
                .collect::<Vec<_>>();
            assert_eq!(
                returned.len(),
                1,
                "GA retained recovery abi={abi} round={round}: expected one new live initiator; \
                 responder={:?}; prior_initiators={initiator_ids:?}; \
                 retained_task_records={diagnostics:?}",
                responder.id(),
            );
            let restored = returned.pop().unwrap();
            assert_eq!(registered.id, restored.id());
            assert_ne!(restored.id(), initiator.id());
            assert!(matches!(restored.status(), registry::Status::Running));
            assert_eq!(restored.handle().phase(), service::Phase::Updates);
            let restored_state = restored.handle().updates().unwrap().status();
            assert!(restored_state.connected && restored_state.peer_connected);
            assert_eq!(restored_state.round, (round - 1).into());
            let status = parent.channels().unwrap();
            assert_eq!((status.admitted, status.websockets), (2, 2));
            // Both the cached ACK and the following update use the original
            // AEVM/FATE authorization fixture and actual channel service paths.
            trace
                .phase(
                    "signed transfer after reestablishment",
                    transfer(&mut world, round),
                )
                .await;
            let accounts = [
                api::encode(ApiType::AccountPubkey, &world.initiator.0),
                api::encode(ApiType::AccountPubkey, &world.responder.0),
            ];
            let balances = trace
                .phase(
                    "read post-transfer balances",
                    request(
                        &mut world.world.a,
                        "channels.get.balances",
                        json!({"accounts":accounts}),
                    ),
                )
                .await;
            assert_eq!(balances["result"][0]["balance"], 1001 - round);
            assert_eq!(balances["result"][1]["balance"], 1999 + round);
            assert_eq!(world.world.fixture.record(), record);
            initiator_ids.push(restored.id());
            initiator = restored;
        }
        // Keep the same responder client throughout both peer-return cycles.
        // Only now authenticate a normal live replacement with its original
        // token; peer-disconnected/reestablished reports do not carry that token.
        let stable = trace
            .phase("read stable initiator state", world.state())
            .await;
        let mut replacement = trace
            .phase(
                "retained responder live replacement handshake",
                returning(&world, true),
            )
            .await;
        assert_eq!(
            token(
                &trace
                    .phase(
                        "retained responder live replacement fsm_up",
                        next(&mut replacement)
                    )
                    .await
            ),
            responder_token
        );
        trace
            .phase(
                "replaced responder expected close",
                closed(&mut world.world.b),
            )
            .await;
        world.world.b = replacement;
        assert_eq!(world.owner(Role::Responder).id(), responder.id());
        assert!(matches!(responder.status(), registry::Status::Running));
        assert_eq!(
            trace
                .phase("verify restored initiator state", world.state())
                .await,
            stable
        );
        assert_eq!(
            trace
                .phase(
                    "retained responder offchain state",
                    request(&mut world.world.b, "channels.get.offchain_state", json!({}))
                )
                .await["result"],
            stable
        );
        assert_eq!(world.world.fixture.record(), record);
        world.stop().await;
        let status = parent.channels().unwrap();
        assert!(status.joined);
        assert_eq!(
            (status.admitted, status.websockets, status.jobs.active),
            (0, 0, 0)
        );
    }
}
