use super::*;
use ae_channels::{
    admission::Admission,
    listener::{Intake, manager::Manager},
    noise::session::Budget,
    routing::Router,
    signing::Tag,
};
use ae_node::channels::{
    client::Payload,
    registry, service,
    startup::fresh::{Settings, StartError},
};

#[path = "entry/signed_relay.rs"]
mod signed_relay;
#[path = "entry/websocket.rs"]
mod websocket;

fn settings() -> (Manager, Settings) {
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let settings = Settings {
        configuration: None,
        ports: Default::default(),
        admission: Admission::new(2, 2),
        listeners: manager.handle(),
        router,
        budget,
        bind: "127.0.0.1".parse().unwrap(),
        transport: Default::default(),
        service: Default::default(),
    };
    (manager, settings)
}
fn query(role: &str, port: impl std::fmt::Display, extra: &str) -> Params {
    params(&format!(
        "protocol=json-rpc&role={role}&host=127.0.0.1&port={port}&initiator_id={}&responder_id={}&lock_period=5&channel_reserve=2&initiator_amount=1000000000000000&responder_amount=2000000000000000&push_amount=10&minimum_depth_strategy=plain&minimum_depth=1&fee=100000000000000&gas_price=-1&ttl=-1&log_keep=64{extra}",
        api::encode(ApiType::AccountPubkey, payer().public_key().as_ref()),
        api::encode(ApiType::AccountPubkey, responder().public_key().as_ref())
    ))
}
async fn launch(lab: &Lab) -> (node::Running, ae_protocol::NetworkProfile, [u8; 32]) {
    launch_mode(lab, false).await
}
async fn launch_mode(
    lab: &Lab,
    configured: bool,
) -> (node::Running, ae_protocol::NetworkProfile, [u8; 32]) {
    launch_mode_with_debug(lab, configured, false).await
}
async fn launch_mode_with_debug(
    lab: &Lab,
    configured: bool,
    debug: bool,
) -> (node::Running, ae_protocol::NetworkProfile, [u8; 32]) {
    launch_mode_with_logging(lab, configured, debug, None).await
}
async fn launch_mode_with_logging(
    lab: &Lab,
    configured: bool,
    debug: bool,
    logging: Option<ae_node::operational_log::Handle>,
) -> (node::Running, ae_protocol::NetworkProfile, [u8; 32]) {
    lab.write("alloc.json",serde_json::to_vec(&json!({api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()):1_000_000_000_000_000_000u64,api::encode(ApiType::AccountPubkey,responder().public_key().as_ref()):1_000_000_000_000_000_000u64})).unwrap());
    let mut prepared = if configured {
        let mut http = crate::family::http::startup::settings();
        http["internal"]["debug_endpoints"] = json!(debug);
        crate::family::http::startup::prepared(lab, http, false).0
    } else {
        prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()))
    };
    prepared.configure_channel_logging(logging);
    let network = prepared.configured().chain().settings().profile().clone();
    let genesis = prepared.configured().chain().identity().genesis.0;
    let running = prepared
        .launch(commands(lab), || Ok(Default::default()))
        .unwrap();
    ready(&mut running.handle()).await;
    info::mine(&running.handle(), 1, Kind::Key).await;
    (running, network, genesis)
}
async fn stopped(actor: &mut registry::Resident) -> registry::Status {
    loop {
        let status = actor.status();
        if !matches!(
            status,
            registry::Status::Running | registry::Status::Handoff
        ) {
            return status;
        }
        actor.changed(deadline()).await.unwrap();
    }
}
async fn signature(
    client: &mut ae_node::channels::client::Receiver,
    tag: Tag,
) -> Arc<ae_channels::signing::Request> {
    loop {
        let report = client.recv(deadline()).await.unwrap();
        if let Payload::Sign(request) = &report.message.info {
            assert_eq!(request.tag, tag);
            return request.clone();
        }
        assert!(!matches!(report.message.info, Payload::Died(_)));
    }
}
fn signed(
    request: &ae_channels::signing::Request,
    network: &ae_protocol::NetworkProfile,
    both: bool,
) -> ae_execution::channels::state::Signed {
    let tx = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(tx.encode());
    let mut signatures = vec![payer().sign(&bytes)];
    if both {
        signatures.push(responder().sign(&bytes));
    }
    ae_tx::SignedTransaction::new(tx, signatures)
}
#[tokio::test]
async fn fresh_queries_start_retained_actors_and_fund_with_original_connection_and_options() {
    let lab = Lab::new();
    let (running, network, _) = launch(&lab).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let count = Arc::new(AtomicUsize::new(0));
    let mut b = node
        .prepare_channel_startup(
            &query("responder", 0, "&msg_forwarding=true"),
            || accepted(&count),
            deadline(),
        )
        .await
        .unwrap()
        .start_fresh(&settings, deadline())
        .await
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(settings.admission.admitted().unwrap(), 1);
    let mut a = node
        .prepare_channel_startup(
            &query("initiator", b.local_addr.unwrap().port(), ""),
            || accepted(&count),
            deadline(),
        )
        .await
        .unwrap()
        .start_fresh(&settings, deadline())
        .await
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(settings.admission.admitted().unwrap(), 2);
    assert_eq!(a.options["ttl"], Term::integer(-1));
    assert_eq!(b.options["msg_forwarding"], Term::atom("true"));
    for started in [&mut a, &mut b] {
        assert!(matches!(
            started.client.recv(deadline()).await.unwrap().message.info,
            Payload::FsmUp(_)
        ));
    }
    let request = signature(&mut a.client, Tag::Create).await;
    let one = signed(&request, &network, false);
    // Creation ignores startup ttl; negative gas is compatible with preset fee.
    assert_eq!(
        one.transaction().view().fee(),
        &100_000_000_000_000u64.into()
    );
    a.actor
        .handle()
        .commands()
        .submit_signature(Tag::Create, one, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signature(&mut b.client, Tag::FundingCreated).await;
    let both = signed(&request, &network, true);
    b.actor
        .handle()
        .commands()
        .submit_signature(Tag::FundingCreated, both, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    for started in [&mut a, &mut b] {
        loop {
            if matches!(
                started.client.recv(deadline()).await.unwrap().message.info,
                Payload::OnChain { .. }
            ) {
                break;
            }
        }
    }
    crate::family::http::channels::watcher::mine(&node, Kind::Micro).await;
    crate::family::http::channels::watcher::mine(&node, Kind::Key).await;
    for started in [&mut a, &mut b] {
        let mut handle = started.actor.handle().clone();
        while handle.phase() != service::Phase::Updates {
            handle.changed().await.unwrap();
        }
    }
    a.actor
        .handle()
        .commands()
        .update(
            vec![ae_tx::channels::Update::Transfer {
                from: payer().public_key(),
                to: responder().public_key(),
                amount: 1.into(),
            }]
            .into(),
            ae_node::channels::updates::Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signature(&mut a.client, Tag::Update).await;
    a.actor
        .handle()
        .commands()
        .submit_signature(Tag::Update, signed(&request, &network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signature(&mut b.client, Tag::UpdateAck).await;
    b.actor
        .handle()
        .commands()
        .submit_signature(Tag::UpdateAck, signed(&request, &network, true), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    for started in [&mut a, &mut b] {
        loop {
            let report = started.client.recv(deadline()).await.unwrap();
            if let Payload::Signed(bytes) = &report.message.info {
                let signed = ae_execution::channels::state::Signed::decode(bytes).unwrap();
                if signed.transaction().leaf().nonce() == &2.into() {
                    break;
                }
            }
        }
        started
            .actor
            .handle()
            .updates()
            .unwrap()
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        while !matches!(started.actor.status(), registry::Status::Handoff) {
            started.actor.changed(deadline()).await.unwrap();
        }
        let handoff = started.actor.take_handoff().unwrap();
        let fetched = handoff.session.cache().fetch(deadline()).await.unwrap();
        let cached = ae_channels::options::Cached::from_cache(&fetched.options).unwrap();
        assert_eq!(
            ae_channels::options::term_map(&cached.connection.terms()),
            started.options["connection"]
        );
        assert_eq!(
            cached.timeouts,
            ae_channels::options::Cached::from_terms(&started.options)
                .unwrap()
                .timeouts
        );
        assert_eq!(fetched.state.latest_signed().unwrap().0, 2.into());
        handoff.session.shutdown().await;
        stopped(&mut started.actor).await;
    }
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    manager.shutdown().await;
    assert!(running.shutdown().await.unwrap().status().joined);
}

#[tokio::test]
async fn fresh_initialization_ack_precedes_negative_timer_and_connection_failure() {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let count = Arc::new(AtomicUsize::new(0));
    for (role, port, extra) in [
        ("responder", 0, "&timeout_idle=-1"),
        ("initiator", -1, "&timeout_accept=-1"),
        ("initiator", -1, ""),
    ] {
        let mut started = node
            .prepare_channel_startup(&query(role, port, extra), || accepted(&count), deadline())
            .await
            .unwrap()
            .start_fresh(&settings, deadline())
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert!(matches!(
            started.client.recv(deadline()).await.unwrap().message.info,
            Payload::FsmUp(_)
        ));
        let registry::Status::Failed(error) = stopped(&mut started.actor).await else {
            panic!("late native failure");
        };
        if extra.is_empty() {
            assert!(matches!(
                error.as_ref(),
                service::Error::Funding(ae_node::channels::funding_service::Error::Opening(
                    ae_channels::opening::Error::Io(_)
                ))
            ));
        } else {
            assert!(matches!(
                error.as_ref(),
                service::Error::Funding(ae_node::channels::funding_service::Error::Timer(
                    ae_channels::timers::Error::Negative
                ))
            ));
        }
        assert_eq!(settings.admission.admitted().unwrap(), 0);
    }
    let result = node
        .prepare_channel_startup(
            &query("responder", -1, "&timeout_idle=-1"),
            || accepted(&count),
            deadline(),
        )
        .await
        .unwrap()
        .start_fresh(&settings, deadline())
        .await;
    assert!(matches!(result, Err(StartError::Malformed("listen_port"))));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    manager.shutdown().await;
    assert!(running.shutdown().await.unwrap().status().joined);
}

#[tokio::test]
async fn fresh_startup_cancellation_and_generation_change_retire_both_owners() {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let count = Arc::new(AtomicUsize::new(0));
    let admitted = node
        .prepare_channel_startup(&query("responder", 0, ""), || accepted(&count), deadline())
        .await
        .unwrap()
        .admit_fresh(
            &settings.ports,
            &settings.admission,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    let mut pending = Box::pin(admitted.start(&settings, deadline()));
    std::future::poll_fn(|cx| {
        assert!(pending.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(count.load(Ordering::SeqCst), 1);
    drop(pending);
    tokio::time::timeout_at(deadline(), async {
        while count.load(Ordering::SeqCst) != 0 || settings.admission.admitted().unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let admitted = node
        .prepare_channel_startup(&query("responder", 0, ""), || accepted(&count), deadline())
        .await
        .unwrap()
        .admit_fresh(
            &settings.ports,
            &settings.admission,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    node.request_shutdown();
    assert!(matches!(
        admitted.start(&settings, deadline()).await,
        Err(StartError::Unavailable)
    ));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    manager.shutdown().await;
    assert!(running.wait().await.unwrap().status().joined);
}

#[tokio::test]
async fn channel_initialization_ack_and_reports_match_original_otp_callbacks() {
    use ae_channels::{noise::Role, opening, timers};
    use ae_node::channels::funding_service::{
        Error as FundingError,
        opening::{AdmittedConnect, Request},
    };
    let lab = Lab::new();
    let (running, _, genesis) = launch(&lab).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let passive = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_initialization.json"
    )))
    .unwrap();
    for row in fixture.as_array().unwrap() {
        let role = if row["role"] == "initiator" {
            Role::Initiator
        } else {
            Role::Responder
        };
        let setup = opening::Setup {
            chain_hash: genesis,
            minimum_depth: Default::default(),
            terms: opening::Terms {
                initiator: payer().public_key().0,
                responder: responder().public_key().0,
                initiator_amount: 100.into(),
                responder_amount: 100.into(),
                push_amount: 0.into(),
                channel_reserve: 1.into(),
                lock_period: 5.into(),
            },
        };
        let owner = settings.admission.admit_new().unwrap();
        let request = match role {
            Role::Initiator => Request::AdmittedConnect(Box::new(AdmittedConnect {
                address: passive.local_addr().unwrap(),
                temporary: [9; 32],
                connecting: opening::Connecting::from_admitted(setup, owner, Default::default())
                    .unwrap(),
                budget: settings.budget.clone(),
            })),
            Role::Responder => Request::Accept(Box::new(
                opening::Responder::listen_admitted(
                    "127.0.0.1:0".parse().unwrap(),
                    ae_channels::routing::Initiator::Exact(payer().public_key().0),
                    setup,
                    owner,
                    &settings.listeners,
                    &settings.router,
                    Default::default(),
                )
                .unwrap(),
            )),
        };
        let policy = row["policy"].as_str().unwrap();
        let timeout = match policy {
            "negative" => timers::Value::Milliseconds((-1).into()),
            "zero" => timers::Value::Milliseconds(0.into()),
            "positive" => timers::Value::Milliseconds(5000.into()),
            "infinity" => timers::Value::Infinity,
            "invalid_atom" => timers::Value::InvalidTerm(Term::atom("bad")),
            "invalid_binary" => timers::Value::InvalidTerm(Term::Binary(b"bad".to_vec())),
            "invalid_tuple" => timers::Value::InvalidTerm(Term::Tuple(vec![
                Term::atom("bad"),
                Term::atom("timer"),
            ])),
            _ => unreachable!(),
        };
        let mut config = service::Config::default();
        config.funding.timeouts = timers::Policy::normalize(std::collections::BTreeMap::from([
            ("accept".into(), timeout.clone()),
            ("idle".into(), timeout),
        ]))
        .unwrap();
        config
            .funding
            .reports
            .flags
            .set("info", row["report_info"].as_bool().unwrap())
            .unwrap();
        let (mut service, mut client) = node.start_channel_service(request, config).unwrap();
        let ack = service.wait_initialized(deadline()).await;
        assert_eq!(ack.is_ok(), row["ack"].as_bool().unwrap(), "{row}");
        if matches!(policy, "positive" | "infinity") {
            service.stop();
        }
        let outcome = service.finish(deadline()).await;
        let reason = match outcome {
            Err(service::Error::Funding(FundingError::Timer(timers::Error::InvalidValue))) => {
                "function_clause"
            }
            Err(service::Error::Funding(FundingError::Timer(timers::Error::Negative))) => {
                "bad_action_from_state_function"
            }
            Err(service::Error::Funding(FundingError::EventTimeout(_)))
            | Err(service::Error::Stopped) => "normal",
            other => panic!(
                "{row}: {}",
                match other {
                    Ok(_) => "unexpected success".into(),
                    Err(e) => format!("{e:?}"),
                }
            ),
        };
        assert_eq!(reason, row["reason"].as_str().unwrap(), "{row}");
        let mut up = 0;
        let mut reports = 0;
        while let Ok(report) = client.recv(deadline()).await {
            reports += 1;
            if matches!(report.message.info, Payload::FsmUp(_)) {
                up += 1;
            }
        }
        assert_eq!(
            up,
            row["effects"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|e| **e == "fsm_up")
                .count(),
            "{row}"
        );
        if !row["ack"].as_bool().unwrap() {
            assert_eq!(reports, 0, "failed native init has no terminate callback");
        }
        assert_eq!(settings.admission.admitted().unwrap(), 0);
    }
    drop(passive);
    manager.shutdown().await;
    assert!(running.shutdown().await.unwrap().status().joined);
}
