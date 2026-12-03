use super::*;
use ae_channels::{
    options::Value as Term,
    startup::{Failure, Limits, Params},
};
use ae_node::channels::startup::{Error, Fault, Target};
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "startup/entry.rs"]
mod entry;
#[path = "startup/fresh.rs"]
mod fresh_checks;

struct Lease(Arc<AtomicUsize>);
impl Lease {
    fn new(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count.clone())
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(10)
}
fn params(query: &str) -> Params {
    Params::parse(query.as_bytes(), Limits::default()).unwrap()
}
fn existing(channel: [u8; 32]) -> String {
    format!(
        "protocol=json-rpc&role=responder&port=3014&existing_channel_id={}&existing_fsm_id={}",
        api::encode(ApiType::Channel, &channel),
        ae_channels::cache::Token::from_bytes([7; 32])
            .for_client()
            .replace('+', "%2B")
            .replace('=', "%3D")
    )
}
fn fresh() -> Params {
    params(&format!(
        "protocol=json-rpc&role=responder&port=-1&push_amount=0&initiator_id=any&responder_id={}&lock_period=5&channel_reserve=2&initiator_amount=10&responder_amount=20",
        api::encode(ApiType::AccountPubkey, &[2; 32])
    ))
}
async fn accepted(count: &Arc<AtomicUsize>) -> Result<Option<Lease>, &'static str> {
    Ok(Some(Lease::new(count)))
}

#[tokio::test]
async fn runtime_startup_reads_real_channel_state_and_retains_read_and_admission_credits() {
    let lab = Lab::new();
    let initiator = payer().public_key();
    let responder = responder().public_key();
    lab.write("alloc.json",serde_json::to_vec(&json!({api::encode(ApiType::AccountPubkey,initiator.as_ref()):1_000_000_000_000_000_000u64,api::encode(ApiType::AccountPubkey,responder.as_ref()):1_000_000_000_000_000_000u64})).unwrap());
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let channel = channel_id(initiator, Nonce::Number(&1.into()), responder).0;
    let create = signed(
        prepared.configured(),
        1,
        Operation::Create {
            initiator,
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder,
            responder_amount: 2_000_000_000_000_000u64.into(),
            reserve: 10.into(),
            lock_period: 20.into(),
            delegates: CreateDelegates::Separate {
                initiator: vec![],
                responder: vec![],
            },
            state_hash: [1; 32],
        },
    );
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut node = running.handle();
    ready(&mut node).await;
    let count = Arc::new(AtomicUsize::new(0));
    let query = params(&existing(channel));
    assert!(
        matches!(node.prepare_channel_startup(&query, || accepted(&count), deadline()).await,
        Err(Error::Native(Failure::Rejected(ae_channels::jsonrpc::Error::Atom(s)))) if s == "not_found")
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    info::mine(&node, 1, Kind::Key).await;
    admit(&node, create).await;
    info::mine(&node, 1, Kind::Micro).await;
    let startup = node
        .prepare_channel_startup(&query, || accepted(&count), deadline())
        .await
        .unwrap();
    assert!(
        matches!(startup.target(),Target::Cached(id) if id.channel == channel && id.account == responder)
    );
    let values = &startup.parsed().options;
    for (name, n) in [
        ("initiator_amount", 1_000_000_000_000_000u64),
        ("responder_amount", 2_000_000_000_000_000u64),
        ("lock_period", 20),
        ("channel_reserve", 10),
        ("push_amount", 0),
    ] {
        assert_eq!(values[name], Term::integer(n));
    }
    assert_eq!(values["initiator"], Term::Binary(initiator.0.to_vec()));
    assert_eq!(values["responder"], Term::Binary(responder.0.to_vec()));
    assert!(startup.is_current());
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let importer = node.importer().unwrap();
    let mut held = vec![];
    while let Ok(permit) = importer.service_work(1) {
        held.push(permit);
        assert!(held.len() < 1024);
    }
    assert!(!held.is_empty());
    // Existing-channel lookup happens before minimum-depth validation. Saturated
    // real importer work must remain an operational failure, not a client error.
    let invalid = params(&(existing(channel) + "&minimum_depth=bad"));
    assert!(matches!(
        node.prepare_channel_startup(&invalid, || accepted(&count), deadline())
            .await,
        Err(Error::Context(Fault::Importer(ae_sync::chain::Error::Busy)))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    drop(startup);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    let credit = importer
        .service_work(1)
        .expect("startup retained a read slot until drop");
    drop((credit, held));
    assert!(
        matches!(node.prepare_channel_startup(&invalid, || accepted(&count), deadline()).await,
        Err(Error::Native(Failure::Rejected(ae_channels::jsonrpc::Error::Field { name, .. }))) if name == "minimum_depth")
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    let startup = node
        .prepare_channel_startup(&fresh(), || accepted(&count), deadline())
        .await
        .unwrap();
    assert!(matches!(startup.target(), Target::Fresh));
    assert_eq!(startup.parsed().handler.port, Term::integer(-1));
    node.request_shutdown();
    assert!(!startup.is_current());
    drop(startup);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(running.wait().await.unwrap().status().joined);
}

#[tokio::test]
async fn runtime_startup_cancellation_deadlines_and_node_shutdown_release_admission_owners() {
    let lab = Lab::new();
    let running = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()))
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut node = running.handle();
    ready(&mut node).await;
    let count = Arc::new(AtomicUsize::new(0));
    let query = fresh();
    assert!(matches!(
        node.prepare_channel_startup(&params("protocol=bad"), || accepted(&count), deadline())
            .await,
        Err(Error::Native(Failure::InvalidProtocol))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(
        matches!(node.prepare_channel_startup(&query, || async {Ok::<Option<Lease>, &str>(None)},deadline()).await,
        Err(Error::Native(Failure::Rejected(ae_channels::jsonrpc::Error::Atom(s)))) if s == "too_many_ws_sockets")
    );
    assert!(matches!(
        node.prepare_channel_startup(
            &query,
            || async { Err::<Option<Lease>, _>("gate stopped") },
            deadline()
        )
        .await,
        Err(Error::Context(Fault::Admission("gate stopped")))
    ));
    let pending = || async {
        let _lease = Lease::new(&count);
        std::future::pending::<Result<Option<Lease>, &'static str>>().await
    };
    assert!(matches!(
        node.prepare_channel_startup(
            &query,
            pending,
            tokio::time::Instant::now() + Duration::from_millis(10)
        )
        .await,
        Err(Error::Context(Fault::Timeout))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    for shutdown in [false, true] {
        let (started, seen) = tokio::sync::oneshot::channel();
        let mut pending = Box::pin(node.prepare_channel_startup(
            &query,
            || async {
                let _lease = Lease::new(&count);
                started.send(()).unwrap();
                std::future::pending::<Result<Option<Lease>, &'static str>>().await
            },
            deadline(),
        ));
        tokio::select! { _=seen=>(), result=&mut pending=>panic!("unexpected result: {result:?}") }
        assert_eq!(count.load(Ordering::SeqCst), 1);
        if shutdown {
            node.request_shutdown();
            assert!(matches!(
                pending.await,
                Err(Error::Context(Fault::Unavailable))
            ));
        } else {
            drop(pending);
        }
        assert_eq!(count.load(Ordering::SeqCst), 0);
    }
    assert!(running.wait().await.unwrap().status().joined);
}
