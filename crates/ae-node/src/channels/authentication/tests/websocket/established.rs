use super::*;
use ae_channels::noise::Role;
use ae_tx::Wrapper;
use ae_types::AccountPublicKey;

mod closing_force;
mod contracts;
mod dual;
mod faults;
mod force_progress;
mod mixed;
mod operations;
mod recording;
mod recovery;
mod unilateral;

struct Established {
    world: World,
    channel: String,
    initiator: AccountPublicKey,
    responder: AccountPublicKey,
}

async fn report(world: &mut World, responder: bool, method: &str) -> J {
    let owners = world
        .fixture
        .node
        .handle
        .information
        .channel_registry
        .retained_residents()
        .unwrap();
    let socket = if responder {
        &mut world.b
    } else {
        &mut world.a
    };
    loop {
        match timeout_at(deadline(), socket.next()).await.unwrap() {
            Some(Ok(Message::Text(text))) => {
                let value: J = serde_json::from_str(&text).unwrap();
                if value["method"] == method {
                    return value;
                }
                eprintln!("while waiting for {method}: {}", value["method"]);
            }
            other => panic!(
                "waiting for {method}: {other:?}; residents {:?}",
                owners.iter().map(|o| o.status()).collect::<Vec<_>>()
            ),
        }
    }
}

fn signed_report(report: &J) -> Signed {
    Signed::decode(
        &api::decode_as(
            ApiType::Transaction,
            report["params"]["data"]["signed_tx"].as_str().unwrap(),
        )
        .unwrap(),
    )
    .unwrap()
}

async fn request(socket: &mut Socket, method: &str, params: J) -> J {
    send(
        socket,
        json!({"jsonrpc":"2.0","id":method,"method":method,"params":params}),
    )
    .await;
    let reply = next(socket).await;
    assert_eq!(reply["id"], method, "{reply}");
    assert!(reply.get("error").is_none(), "{reply}");
    reply
}

async fn signature(socket: &mut Socket, method: &str, signed: &Signed) {
    let reply = request(
        socket,
        method,
        json!({"signed_tx":api::encode(ApiType::Transaction,&signed.encode())}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
}

impl Established {
    async fn new(abi: u64) -> Self {
        Self::with_timeout(abi, Duration::from_secs(10)).await
    }
    async fn with_timeout(abi: u64, operation_timeout: Duration) -> Self {
        Self::with_policy(abi, operation_timeout, false).await
    }
    fn native_row(abi: u64) -> J {
        let native: J = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/erlang_channel_runtime_ga.json"
        ))
        .unwrap();
        native["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["abi"] == abi)
            .unwrap()
            .clone()
    }
    async fn with_policy(abi: u64, operation_timeout: Duration, keep_responder: bool) -> Self {
        let row = Self::native_row(abi);
        Self::with_row(row, operation_timeout, keep_responder).await
    }
    fn row_for_pair(abi: u64, responder_abi: u64, dual: bool) -> J {
        if dual && abi != responder_abi {
            mixed::row(abi, responder_abi)
        } else if dual {
            dual::row(abi)
        } else {
            Self::native_row(abi)
        }
    }
    async fn with_participants(abi: u64, dual: bool) -> Self {
        Self::with_row(
            Self::row_for_pair(abi, abi, dual),
            Duration::from_secs(10),
            false,
        )
        .await
    }
    async fn with_row(row: J, operation_timeout: Duration, keep_responder: bool) -> Self {
        Self::with_amounts(row, operation_timeout, keep_responder, [1000, 2000]).await
    }
    async fn with_amounts(
        row: J,
        operation_timeout: Duration,
        keep_responder: bool,
        amounts: [u64; 2],
    ) -> Self {
        Self::with_amounts_depth(
            row,
            operation_timeout,
            keep_responder,
            amounts,
            ("plain", 1),
        )
        .await
    }
    async fn with_amounts_depth(
        row: J,
        operation_timeout: Duration,
        keep_responder: bool,
        amounts: [u64; 2],
        depth: (&str, u64),
    ) -> Self {
        let fixture = Fixture::from_row(&row, false).await;
        Self::with_fixture(
            row,
            fixture,
            operation_timeout,
            keep_responder,
            amounts,
            depth,
        )
        .await
    }
    async fn with_fixture(
        row: J,
        fixture: Fixture,
        operation_timeout: Duration,
        keep_responder: bool,
        amounts: [u64; 2],
        depth: (&str, u64),
    ) -> Self {
        let (mut world, channel) = Self::prepare_funding(
            row,
            fixture,
            operation_timeout,
            keep_responder,
            amounts,
            depth,
        )
        .await;
        world.submit().await;
        world.ack(&native_cast_reply()).await;
        let report = report(&mut world, true, "channels.sign.responder_sign").await;
        let signed = Self::authorize(&world, &signed_report(&report), true);
        signature(&mut world.b, "channels.responder_sign", &signed).await;
        Self::confirm_funding(world, channel, &signed).await
    }
    async fn prepare_funding(
        row: J,
        fixture: Fixture,
        operation_timeout: Duration,
        keep_responder: bool,
        amounts: [u64; 2],
        depth: (&str, u64),
    ) -> (World, ae_state::channels::Channel) {
        let channel = ae_state::channels::Channel::deserialize(
            bytes(&row["channel_key"]).try_into().unwrap(),
            &bytes(&row["channel"]),
        )
        .unwrap();
        let mut world = World::with_fixture_amounts(
            fixture,
            operation_timeout,
            (channel.initiator, channel.responder),
            keep_responder,
            amounts,
            depth,
        )
        .await;
        let inner = Transaction::new(world.pending.transaction().leaf().clone());
        let Wrapper::GaMeta(mut meta) = world.pending.transaction().layers()[0].wrapper().clone()
        else {
            panic!()
        };
        // The captured authorization fixture uses consensus-valid pricing.
        // Fresh transactions also satisfy this node's configured pool policy.
        meta.gas_price = 1_000_000_000u64.into();
        meta.fee = 100_000_000_000_000u64.into();
        meta.gas = 50_000u64.into();
        world.pending = Signed::new(inner.wrap(Wrapper::GaMeta(meta), vec![]), vec![]);
        (world, channel)
    }
    async fn confirm_funding(
        mut world: World,
        channel: ae_state::channels::Channel,
        signed: &Signed,
    ) -> Self {
        let report = self::report(&mut world, false, "channels.on_chain_tx").await;
        let committed = api::decode_as(
            ApiType::Transaction,
            report["params"]["data"]["tx"].as_str().unwrap(),
        )
        .unwrap();
        assert_eq!(committed, signed.encode());
        let channel_id = report["params"]["channel_id"].as_str().unwrap().to_owned();
        self::report(&mut world, true, "channels.on_chain_tx").await;
        world.fixture.clock.0.store(22344, Ordering::Release);
        world.fixture.mine(Kind::Micro).await;
        world.fixture.clock.0.store(32344, Ordering::Release);
        world.fixture.mine(Kind::Key).await;
        let a = self::report(&mut world, false, "channels.update").await;
        let b = self::report(&mut world, true, "channels.update").await;
        assert_eq!(a["params"]["channel_id"], channel_id);
        assert_eq!(a["params"]["data"], b["params"]["data"]);
        // Funding emits its update report before the composing service joins
        // that owner and publishes the established update task.
        let owners = world
            .fixture
            .node
            .handle
            .information
            .channel_registry
            .retained_residents()
            .unwrap();
        assert_eq!(owners.len(), 2);
        for owner in owners {
            let mut handle = owner.handle().clone();
            timeout_at(deadline(), async {
                while handle.phase() == service::Phase::Funding {
                    handle.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            assert_eq!(handle.phase(), service::Phase::Updates);
        }
        Self {
            world,
            channel: channel_id,
            initiator: channel.initiator,
            responder: channel.responder,
        }
    }
    fn authorize(world: &World, unsigned: &Signed, both: bool) -> Signed {
        if world.fixture.signed.transaction().layers().len() == 2 {
            let Wrapper::GaMeta(meta) = world.pending.transaction().layers()[0].wrapper() else {
                panic!("initiator GA wrapper")
            };
            return dual::signed(world, unsigned, meta.account, both);
        }
        let inner = Transaction::new(unsigned.transaction().leaf().clone());
        let mut signatures = Vec::new();
        if both {
            let mut seed = [0; 32];
            seed[31] = 2;
            let key = ae_crypto::Ed25519SecretKey::from_seed(&seed);
            let mut payload = world
                .fixture
                .node
                .handle
                .information
                .network
                .signing_prefix(false);
            payload.extend(inner.encode());
            signatures.push(key.sign(&payload));
        }
        Signed::new(
            inner.wrap(
                world.pending.transaction().layers()[0].wrapper().clone(),
                signatures,
            ),
            vec![],
        )
    }
    fn owner(&self, role: Role) -> registry::Resident {
        let parent = &self.world.fixture.node.handle;
        let key = api::decode_as(ApiType::Channel, &self.channel)
            .unwrap()
            .try_into()
            .unwrap();
        let found = parent.channel_owner_by_role(key, role).unwrap().unwrap();
        parent
            .information
            .channel_registry
            .resident(found.id)
            .unwrap()
            .unwrap()
    }
    async fn begin(&mut self) -> Signed {
        let params = json!({"from":api::encode(ApiType::AccountPubkey, &self.initiator.0),"to":api::encode(ApiType::AccountPubkey, &self.responder.0),"amount":1});
        assert_eq!(
            request(&mut self.world.a, "channels.update.new", params).await["result"],
            "ok"
        );
        let report = event(&mut self.world.a, "channels.sign.update").await;
        Self::authorize(&self.world, &signed_report(&report), false)
    }
    async fn complete(&mut self) -> Signed {
        let report = event(&mut self.world.b, "channels.sign.update_ack").await;
        let signed = Self::authorize(&self.world, &signed_report(&report), true);
        signature(&mut self.world.b, "channels.update_ack", &signed).await;
        self.settled(&signed).await;
        signed
    }
    async fn settled(&mut self, signed: &Signed) {
        let a = event(&mut self.world.a, "channels.update").await;
        let b = event(&mut self.world.b, "channels.update").await;
        assert_eq!(a["params"]["data"], b["params"]["data"]);
        assert_eq!(
            a["params"]["data"]["state"],
            api::encode(ApiType::Transaction, &signed.encode())
        );
    }
    async fn state(&mut self) -> J {
        request(&mut self.world.a, "channels.get.offchain_state", json!({})).await["result"].clone()
    }
    async fn stop(self) {
        self.world.stop().await
    }
}

fn native_cast_reply() -> J {
    native()["cases"][0]["reply"].clone()
}

async fn signing_history(
    owner: &registry::Resident,
    operation: Option<&str>,
) -> client::HistorySnapshot {
    use crate::channels::update_service::Reply;
    let query = client::HistoryQuery::new(
        64,
        operation.map(|op| vec![op.to_owned()]),
        Some(vec!["signed".into()]),
    )
    .unwrap();
    let Reply::History(history) = owner
        .handle()
        .commands()
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("expected signing history");
    };
    history
}

#[tokio::test]
async fn funding_replays_an_early_responder_signature_once_after_a_slow_initiator() {
    use ae_channels::signing::Tag;

    let timeout = Duration::from_millis(500);
    for abi in [1, 3] {
        let row = Established::native_row(abi);
        let fixture = Fixture::from_row(&row, false).await;
        let (mut world, channel) =
            Established::prepare_funding(row, fixture, timeout, false, [1000, 2000], ("plain", 1))
                .await;
        let responder = world
            .fixture
            .node
            .handle
            .information
            .channel_registry
            .retained_residents()
            .unwrap()
            .into_iter()
            .find(|r| r.id() != world.owner.id())
            .unwrap();

        // Both clients know the proposed create transaction. The responder's
        // only reply reaches accepted before the peer sends funding_created.
        let signed = Established::authorize(&world, &world.pending, true);
        signature(&mut world.b, "channels.responder_sign", &signed).await;
        assert!(signing_history(&responder, None).await.entries().is_empty());
        tokio::time::sleep(timeout + Duration::from_millis(50)).await;
        assert!(signing_history(&responder, None).await.entries().is_empty());
        assert_eq!(responder.handle().phase(), service::Phase::Funding);

        world.submit().await;
        world.ack(&native_cast_reply()).await;
        let request = report(&mut world, true, "channels.sign.responder_sign").await;
        assert_eq!(
            Established::authorize(&world, &signed_report(&request), true).encode(),
            signed.encode()
        );
        // No second response is sent. Both participants must still settle.
        let mut live = Established::confirm_funding(world, channel, &signed).await;
        assert_eq!(live.owner(Role::Responder).id(), responder.id());
        let history = signing_history(&responder, None).await;
        let [entry] = history.entries() else {
            panic!("expected exactly one accepted funding signature");
        };
        assert_eq!(entry.entry.operation, "rcv");
        assert_eq!(
            entry.entry.value.as_ref(),
            &client::HistoryValue::Signature {
                tag: Tag::FundingCreated,
                transaction: signed.encode().into(),
            }
        );
        let update = live.begin().await;
        signature(&mut live.world.a, "channels.update", &update).await;
        live.complete().await;
        live.stop().await;
    }
}

#[tokio::test]
async fn postponed_signature_casts_survive_a_slow_update_acknowledgement() {
    use crate::channels::update_service::CommandError;
    use ae_channels::signing::Tag;

    let timeout = Duration::from_millis(500);
    let mut world = Established::with_timeout(3, timeout).await;
    let owner = world.owner(Role::Initiator);
    let signed = world.begin().await;

    // The first cast waits across both awaiting_signature and awaiting_update_ack.
    signature(&mut world.world.a, "channels.update_ack", &signed).await;
    signature(&mut world.world.a, "channels.update", &signed).await;
    let report = event(&mut world.world.b, "channels.sign.update_ack").await;
    let committed = Established::authorize(&world.world, &signed_report(&report), true);
    signature(&mut world.world.a, "channels.update", &signed).await;
    // A direct ticketed request still has an absolute deadline.
    let mut ticket = owner
        .handle()
        .commands()
        .submit_signature(
            Tag::Update,
            signed.clone(),
            tokio::time::Instant::now() + timeout,
        )
        .unwrap();
    assert!(
        signing_history(&owner, Some("drop"))
            .await
            .entries()
            .is_empty()
    );
    tokio::time::sleep(timeout + Duration::from_millis(50)).await;
    assert!(
        signing_history(&owner, Some("drop"))
            .await
            .entries()
            .is_empty()
    );

    signature(&mut world.world.b, "channels.update_ack", &committed).await;
    world.settled(&committed).await;
    assert!(matches!(
        ticket.wait(deadline()).await,
        Err(CommandError::Timeout)
    ));
    // open/3 records each postponed cast once. History is newest first.
    let history = signing_history(&owner, Some("drop")).await;
    assert_eq!(history.entries().len(), 2);
    for (row, tag) in history.entries().iter().zip([Tag::Update, Tag::UpdateAck]) {
        assert_eq!(
            row.entry.value.as_ref(),
            &client::HistoryValue::Signature {
                tag,
                transaction: signed.encode().into(),
            }
        );
    }
    assert_eq!(
        world.state().await["signed_tx"],
        api::encode(ApiType::Transaction, &committed.encode())
    );
    world.stop().await;
}

#[tokio::test]
async fn funded_ga_channels_execute_native_programs_for_both_participants_and_commit_updates() {
    for abi in [1, 3] {
        let mut world = Established::new(abi).await;
        let record = world.world.fixture.record();
        let before = world.state().await;
        let signed = world.begin().await;
        signature(&mut world.world.a, "channels.update", &signed).await;
        world.complete().await;
        let accounts = [
            api::encode(ApiType::AccountPubkey, &world.initiator.0),
            api::encode(ApiType::AccountPubkey, &world.responder.0),
        ];
        let balances = request(
            &mut world.world.a,
            "channels.get.balances",
            json!({"accounts":accounts}),
        )
        .await;
        assert_eq!(balances["result"][0]["balance"], 999);
        assert_eq!(balances["result"][1]["balance"], 2001);
        assert_ne!(world.state().await, before);
        assert_eq!(world.world.fixture.record(), record);
        assert_eq!(
            world.owner(Role::Initiator).handle().phase(),
            service::Phase::Updates
        );
        assert_eq!(
            world.owner(Role::Responder).handle().phase(),
            service::Phase::Updates
        );
        world.stop().await;
    }
}

// The native frontend builds replies only after the entire batch has run.
// A synchronous call on the stopped owner interrupts that fold. A local
// ping and a second idempotent stop can still complete.
#[tokio::test]
async fn stop_in_batch_preserves_local_results_but_drops_interrupted_callbacks() {
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let stop = |id: u64| json!({"jsonrpc":"2.0","id":id,"method":"channels.system","params":{"action":"stop"}});
    let pong = |id: u64| json!({"jsonrpc":"2.0","id":id,"method":"channels.system","params":{"action":"ping"}});
    let history =
        |id: u64| json!({"jsonrpc":"2.0","id":id,"method":"channels.history.fetch","params":{}});
    let leave = json!({"jsonrpc":"2.0","id":2,"method":"channels.leave"});
    let state = json!({"jsonrpc":"2.0","id":2,"method":"channels.get.offchain_state","params":{}});
    let prune =
        json!({"jsonrpc":"2.0","id":2,"method":"channels.clean_contract_calls","params":{}});
    for (batch, retained) in [
        (json!([stop(1), history(2)]), None),
        (json!([pong(1), stop(2), history(3)]), None),
        (json!([history(1), stop(2), history(3)]), None),
        (json!([stop(1), leave]), None),
        (json!([stop(1), state]), None),
        (json!([stop(1), prune]), None),
        (json!([history(1), stop(2)]), Some("history")),
        (json!([stop(1), pong(2)]), Some("pong")),
        (json!([pong(1), stop(2)]), Some("first_pong")),
        (json!([stop(1)]), Some("stop")),
        (json!([stop(1), stop(2)]), Some("both")),
    ] {
        let mut pair = Established::new(3).await;
        let owner = pair.owner(Role::Initiator);
        let socket = &mut pair.world.a;
        ping(socket).await;
        send(socket, batch.clone()).await;
        let mut frames = Vec::<J>::new();
        let until = deadline();
        let close = loop {
            match timeout_at(until, socket.next()).await.unwrap() {
                Some(Ok(Message::Text(text))) => frames.push(serde_json::from_str(&text).unwrap()),
                Some(Ok(Message::Close(Some(frame)))) => break frame,
                other => panic!("expected a close status for {batch}, received {other:?}"),
            }
        };
        let expected = if retained.is_some() {
            CloseCode::Normal
        } else {
            CloseCode::Error
        };
        assert_eq!(close.code, expected, "{batch}");
        assert!(close.reason.is_empty(), "{batch}");
        assert!(owner.handle().stopping(), "{batch}");
        assert!(
            !matches!(
                owner.status(),
                registry::Status::Running | registry::Status::Handoff
            ),
            "{batch}"
        );
        if let Some(kind) = retained {
            let replies: Vec<_> = frames
                .iter()
                .filter(|m| m.get("method").is_none())
                .collect();
            assert_eq!(replies.len(), 1, "{batch}: {frames:?}");
            let reply = replies[0];
            let result = |id: u64, v: J| json!({"jsonrpc":"2.0","version":1,"channel_id":pair.channel,"id":id,"result":v});
            match kind {
                "history" => {
                    assert_eq!(reply["id"], 1);
                    assert!(reply["result"].is_array(), "{reply}");
                }
                "pong" | "first_pong" => {
                    let id = if kind == "pong" { 2 } else { 1 };
                    assert_eq!(*reply, result(id, json!({"action":"system","tag":"pong"})));
                }
                "stop" => assert_eq!(*reply, result(1, json!("ok"))),
                "both" => assert_eq!(
                    *reply,
                    json!([result(1, json!("ok")), result(2, json!("ok"))])
                ),
                _ => unreachable!(),
            }
        } else {
            assert!(frames.is_empty(), "{batch}: {frames:?}");
        }
        pair.stop().await;
    }
}
