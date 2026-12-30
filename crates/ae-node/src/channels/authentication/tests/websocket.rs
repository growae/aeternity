use super::*;
use crate::channels::{client, funding_service, registry, service};
use ae_codec::api::{self, ApiType};
use ae_tx::{TransactionLeaf, channels::Operation};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

mod established;

type Socket = WebSocketStream<TcpStream>;
struct World {
    fixture: Fixture,
    a: Socket,
    b: Socket,
    pending: Signed,
    owner: registry::Resident,
    address: std::net::SocketAddr,
    a_token: String,
    b_token: String,
}
fn token(up: &J) -> String {
    assert_eq!(up["params"]["data"]["event"], "fsm_up", "{up}");
    up["params"]["data"]["fsm_id"].as_str().unwrap().into()
}
fn startup_token(fixture: &Fixture, phase: &str, role: &str, up: &J) -> String {
    if up["params"]["data"]["event"] != "fsm_up" {
        panic!(
            "{phase} {role} expected fsm_up, received {up}, channels={:?}",
            fixture.node.handle.channels()
        );
    }
    token(up)
}
fn native() -> J {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_signature_cast.json"
    ))
    .unwrap()
}
async fn next(socket: &mut Socket) -> J {
    match timeout_at(deadline(), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Message::Text(text) => serde_json::from_str(&text).unwrap(),
        other => panic!("unexpected WebSocket frame {other:?}"),
    }
}
async fn event(socket: &mut Socket, method: &str) -> J {
    loop {
        let report = next(socket).await;
        if report["method"] == method {
            return report;
        }
    }
}
async fn send(socket: &mut Socket, value: J) {
    socket.send(Message::text(value.to_string())).await.unwrap();
}
async fn closed(socket: &mut Socket) -> Vec<J> {
    timeout_at(deadline(), async {
        let mut reports = Vec::new();
        loop {
            match socket.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return reports,
                Some(Ok(Message::Text(text))) => reports.push(serde_json::from_str(&text).unwrap()),
                other => panic!("unexpected closing frame {other:?}"),
            }
        }
    })
    .await
    .unwrap()
}
async fn ping(socket: &mut Socket) {
    send(
        socket,
        json!({"jsonrpc":"2.0","id":"ping","method":"channels.system","params":{"action":"ping"}}),
    )
    .await;
    let reply = next(socket).await;
    assert_eq!(reply["id"], "ping", "{reply}");
    assert_eq!(reply["result"], json!({"action":"system","tag":"pong"}));
}
async fn listen_websocket(
    fixture: &mut Fixture,
    operation_timeout: Duration,
) -> std::net::SocketAddr {
    fixture
        .node
        .running
        .as_mut()
        .unwrap()
        .listen_configured_http(
            crate::http::ConfiguredLimits {
                timeout: operation_timeout,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap()[4]
        .status()
        .address
}

async fn connect_fresh(
    address: std::net::SocketAddr,
    role: &str,
    port: u16,
    (initiator, responder): (ae_types::AccountPublicKey, ae_types::AccountPublicKey),
    keep_responder: bool,
    [initiator_amount, responder_amount]: [u64; 2],
    (depth_strategy, depth_value): (&str, u64),
) -> Socket {
    let keep = role == "responder" && keep_responder;
    let query = format!(
        "protocol=json-rpc&role={role}&host=127.0.0.1&port={port}&initiator_id={}&responder_id={}&initiator_amount={initiator_amount}&responder_amount={responder_amount}&channel_reserve=1&push_amount=0&lock_period=5&minimum_depth_strategy={depth_strategy}&minimum_depth={depth_value}&keep_running={keep}&fee=100000000000000&log_keep=64",
        api::encode(ApiType::AccountPubkey, &initiator.0),
        api::encode(ApiType::AccountPubkey, &responder.0)
    );
    let stream = TcpStream::connect(address).await.unwrap();
    tokio_tungstenite::client_async(format!("ws://{address}/channel?{query}"), stream)
        .await
        .unwrap()
        .0
}

impl World {
    async fn new(abi: u64) -> Self {
        Self::with_timeout(abi, Duration::from_secs(10)).await
    }
    async fn with_timeout(abi: u64, operation_timeout: Duration) -> Self {
        let fixture = Fixture::new(abi, true).await;
        let TransactionLeaf::Channel(tx) = fixture.signed.transaction().leaf() else {
            panic!()
        };
        let Operation::Create {
            initiator,
            responder,
            ..
        } = tx.operation()
        else {
            panic!()
        };
        let participants = (*initiator, *responder);
        Self::with_fixture(fixture, operation_timeout, participants).await
    }
    async fn with_fixture(
        fixture: Fixture,
        operation_timeout: Duration,
        participants: (ae_types::AccountPublicKey, ae_types::AccountPublicKey),
    ) -> Self {
        Self::with_fixture_policy(fixture, operation_timeout, participants, false).await
    }
    async fn with_fixture_policy(
        fixture: Fixture,
        operation_timeout: Duration,
        participants: (ae_types::AccountPublicKey, ae_types::AccountPublicKey),
        keep_responder: bool,
    ) -> Self {
        Self::with_fixture_amounts(
            fixture,
            operation_timeout,
            participants,
            keep_responder,
            [1000, 2000],
            ("plain", 1),
        )
        .await
    }
    async fn with_fixture_amounts(
        mut fixture: Fixture,
        operation_timeout: Duration,
        (initiator, responder): (ae_types::AccountPublicKey, ae_types::AccountPublicKey),
        keep_responder: bool,
        amounts: [u64; 2],
        depth: (&str, u64),
    ) -> Self {
        let address = listen_websocket(&mut fixture, operation_timeout).await;
        // Keep the actual listener bound until the responder owns it. Closing a
        // temporary socket first lets a concurrent fixture take the same port.
        let services = &fixture.node.handle.information.channel_services;
        let reservation = services.reserve_responder_listener();
        let listener = reservation.local_addr();
        let connect = |role| {
            connect_fresh(
                address,
                role,
                listener.port(),
                (initiator, responder),
                keep_responder,
                amounts,
                depth,
            )
        };
        let mut b = connect("responder").await;
        let b_token = startup_token(&fixture, "fresh", "responder", &next(&mut b).await);
        assert!(reservation.is_live());
        let owners = || {
            services
                .status()
                .unwrap()
                .listeners
                .bindings
                .into_iter()
                .find(|binding| binding.address == listener)
                .expect("responder listener")
                .owners
        };
        assert_eq!(owners(), 2);
        drop(reservation);
        assert_eq!(owners(), 1);
        let hub = &fixture.node.handle.information.channel_registry;
        let existing = hub.retained_residents().unwrap();
        assert_eq!(existing.len(), 1);
        let mut a = connect("initiator").await;
        let a_token = startup_token(&fixture, "fresh", "initiator", &next(&mut a).await);
        let report = event(&mut a, "channels.sign.initiator_sign").await;
        assert_eq!(
            event(&mut b, "channels.info").await["params"]["data"]["event"],
            "channel_open"
        );
        let pending = Signed::decode(
            &api::decode_as(
                ApiType::Transaction,
                report["params"]["data"]["signed_tx"].as_str().unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        let pending = Signed::new(
            pending.transaction().clone().wrap(
                fixture
                    .signed
                    .transaction()
                    .layers()
                    .iter()
                    .find_map(|layer| match layer.wrapper() {
                        ae_tx::Wrapper::GaMeta(meta) if meta.account == initiator => {
                            Some(layer.wrapper().clone())
                        }
                        _ => None,
                    })
                    .expect("initiator GA fixture"),
                vec![],
            ),
            vec![],
        );
        assert!(report["params"]["channel_id"].is_null());
        let owners = hub.retained_residents().unwrap();
        assert_eq!(owners.len(), 2);
        let owner = owners
            .into_iter()
            .find(|r| r.id() != existing[0].id())
            .unwrap();
        Self {
            fixture,
            a,
            b,
            pending,
            owner,
            address,
            a_token,
            b_token,
        }
    }
    async fn submit_method(&mut self, method: &str) {
        send(&mut self.a,json!({"jsonrpc":"2.0","id":1,"method":method,"params":{"signed_tx":api::encode(ApiType::Transaction,&self.pending.encode())}})).await;
    }
    async fn submit(&mut self) {
        self.submit_method("channels.initiator_sign").await;
    }
    async fn ack(&mut self, expected: &J) {
        assert_eq!(&next(&mut self.a).await, expected);
    }
    fn resident(&self) -> registry::Resident {
        self.owner.clone()
    }
    async fn barrier(&mut self) {
        send(&mut self.a, json!({"jsonrpc":"2.0","id":"barrier","method":"channels.history.fetch","params":{"n":1}})).await;
        loop {
            let reply = next(&mut self.a).await;
            if reply["id"] == "barrier" {
                assert!(reply.get("error").is_none(), "{reply}");
                return;
            }
        }
    }
    async fn stop(self) {
        self.fixture.node.stop().await;
    }
}

#[tokio::test]
async fn ga_signed_cast_acknowledges_before_the_authentication_worker_returns() {
    let native = native();
    assert_eq!(native["cases"].as_array().unwrap().len(), 80);
    for abi in [1, 3] {
        let mut world = World::new(abi).await;
        let (entered, release) = world.fixture.probes().arm(Point::AfterSnapshot, false);
        let cases: Vec<_> = native["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["abi"] == abi && row["target"] == "held")
            .collect();
        assert_eq!(cases.len(), 20);
        world.submit().await;
        timeout_at(deadline(), entered).await.unwrap().unwrap();
        // The original API queues all twenty aliases without waiting for the
        // FSM. This gate holds a real native GA program's node-owned read.
        for (index, case) in cases.into_iter().enumerate() {
            assert_eq!(case["queued_before_execution"], 1);
            if index != 0 {
                world.submit_method(case["method"].as_str().unwrap()).await;
            }
            tokio::time::timeout(Duration::from_millis(500), world.ack(&case["reply"]))
                .await
                .expect("signed cast must be acknowledged before authentication completes");
        }
        ping(&mut world.a).await;
        assert!(matches!(
            world
                .fixture
                .node
                .handle
                .importer()
                .unwrap()
                .service_work(128 << 20),
            Err(ae_sync::chain::Error::Busy)
        ));
        send(&mut world.a, json!({"jsonrpc":"2.0","id":"abort","method":"channels.initiator_sign","params":{"error":42}})).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), world.a.next())
                .await
                .is_err()
        );
        release.send(()).unwrap();
        let abort = next(&mut world.a).await;
        assert_eq!(abort["id"], "abort");
        assert_eq!(abort["error"]["data"][0]["code"], 1018, "{abort}");
        event(&mut world.b, "channels.sign.responder_sign").await;
        world.stop().await;
    }
}

#[tokio::test]
async fn rejected_ga_cast_keeps_the_fsm_alive_and_retries_with_a_fresh_environment() {
    let expected = &native()["cases"][0]["reply"];
    for abi in [1, 3] {
        let mut world = World::new(abi).await;
        let owner = world.resident();
        world.fixture.micro().await;
        let record = world.fixture.record();
        world.submit().await;
        world.ack(expected).await;
        world.barrier().await;
        assert!(matches!(owner.status(), registry::Status::Running));
        assert_eq!(world.fixture.record(), record);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), world.b.next())
                .await
                .is_err()
        );
        world
            .fixture
            .database()
            .rollback(Target::Key(world.fixture.key), Default::default())
            .unwrap();
        let record = world.fixture.record();
        world.submit().await;
        world.ack(expected).await;
        event(&mut world.b, "channels.sign.responder_sign").await;
        assert_eq!(world.fixture.record(), record);
        world.stop().await;
    }
}

#[tokio::test]
async fn ga_read_panic_terminates_the_fsm_after_ack_and_retains_the_operational_cause() {
    let native = native();
    for abi in [1, 3] {
        let exception = native["authentication_read_exceptions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["abi"] == abi)
            .unwrap();
        assert_eq!(
            exception["result"],
            json!({"class":"error","reason":"injected_authentication_read"})
        );
        for point in [Point::BeforeSnapshot, Point::AfterSnapshot] {
            let mut world = World::new(abi).await;
            let mut owner = world.resident();
            let record = world.fixture.record();
            let (entered, release) = world.fixture.probes().arm(point, true);
            world.submit().await;
            timeout_at(deadline(), entered).await.unwrap().unwrap();
            world.ack(&native["cases"][0]["reply"]).await;
            release.send(()).unwrap();
            while matches!(owner.status(), registry::Status::Running) {
                owner.changed(deadline()).await.unwrap();
            }
            let registry::Status::Failed(error) = owner.status() else {
                panic!("{:?}", owner.status())
            };
            let service::Error::Funding(funding_service::Error::Client(error)) = error.as_ref()
            else {
                panic!("{error:?}")
            };
            let client::Error::Signature(error) = error.as_ref() else {
                panic!("{error:?}")
            };
            assert!(
                matches!(
                    error.as_ref(),
                    AsyncError::Authentication(Error::Node(watch::Error::Importer(
                        ae_sync::chain::Error::WorkerPanicked
                    )))
                ),
                "{error:?}"
            );
            let reports = closed(&mut world.a).await;
            let died = json!({"jsonrpc":"2.0","version":1,"method":"channels.info","params":{"channel_id":null,"data":{"event":"died"}}});
            assert_eq!(reports.last(), Some(&died));
            assert_eq!(reports.iter().filter(|r| **r == died).count(), 1);
            closed(&mut world.b).await;
            let importer = world.fixture.node.handle.importer().unwrap();
            drop(
                timeout_at(deadline(), importer.service_work_wait(128 << 20))
                    .await
                    .unwrap()
                    .unwrap(),
            );
            assert!(world.fixture.node.handle.status().ready);
            assert_eq!(world.fixture.record(), record);
            assert_eq!(world.fixture.node.handle.channel_watch_count(), 0);
            world.stop().await;
        }
    }
}

#[tokio::test]
async fn ga_cast_deadline_keeps_read_capacity_owned_until_worker_exit_and_allows_retry() {
    let expected = &native()["cases"][0]["reply"];
    for abi in [1, 3] {
        let mut world = World::with_timeout(abi, Duration::from_millis(500)).await;
        let owner = world.resident();
        let record = world.fixture.record();
        let importer = world.fixture.node.handle.importer().unwrap();
        let (entered, release) = world.fixture.probes().arm(Point::AfterSnapshot, false);
        world.submit().await;
        timeout_at(deadline(), entered).await.unwrap().unwrap();
        world.ack(expected).await;
        tokio::time::sleep(Duration::from_millis(650)).await;
        world.barrier().await;
        ping(&mut world.a).await;
        assert!(matches!(owner.status(), registry::Status::Running));
        assert!(matches!(
            importer.service_work(128 << 20),
            Err(ae_sync::chain::Error::Busy)
        ));
        release.send(()).unwrap();
        drop(
            timeout_at(deadline(), importer.service_work_wait(128 << 20))
                .await
                .unwrap()
                .unwrap(),
        );
        world.submit().await;
        world.ack(expected).await;
        event(&mut world.b, "channels.sign.responder_sign").await;
        assert_eq!(world.fixture.record(), record);
        world.stop().await;
    }
}

#[tokio::test]
async fn parent_shutdown_joins_pending_ga_reads_and_closes_configured_websockets() {
    let expected = &native()["cases"][0]["reply"];
    for abi in [1, 3] {
        for point in [Point::BeforeSnapshot, Point::AfterSnapshot] {
            let mut world = World::new(abi).await;
            let parent = world.fixture.node.handle.clone();
            let owner = world.resident();
            let database = world.fixture.database();
            let record = world.fixture.record();
            let (entered, release) = world.fixture.probes().arm(point, false);
            world.submit().await;
            timeout_at(deadline(), entered).await.unwrap().unwrap();
            world.ack(expected).await;
            parent.request_shutdown();
            let mut stopping = Box::pin(world.fixture.node.running.take().unwrap().wait());
            assert!(
                tokio::time::timeout(Duration::from_millis(150), stopping.as_mut())
                    .await
                    .is_err()
            );
            release.send(()).unwrap();
            let exit = timeout_at(deadline(), stopping).await.unwrap().unwrap();
            assert!(exit.status().joined && !exit.status().running);
            assert!(exit.status().http.as_ref().unwrap().joined);
            assert_eq!(owner.handle().phase(), service::Phase::Finished);
            closed(&mut world.a).await;
            closed(&mut world.b).await;
            let state = parent.channels().unwrap();
            assert!(state.closed && state.joined);
            assert_eq!(
                (
                    state.admitted,
                    state.websockets,
                    state.jobs.active,
                    state.jobs.waiting
                ),
                (0, 0, 0, 0)
            );
            assert_eq!(parent.channel_watch_count(), 0);
            assert_eq!(
                database
                    .view()
                    .unwrap()
                    .require_record(world.fixture.key)
                    .unwrap()
                    .encode(),
                record
            );
        }
    }
}
