use super::super::super::node_info::{Failure, Peers};
use super::*;
use crate::{
    jobs,
    observe::{
        registry::{
            self,
            queues::{self, Outcome, Queue},
        },
        reporter::Points,
    },
    routing::Part,
};
use std::sync::atomic::AtomicUsize;
use tokio::sync::Semaphore;

struct Replies {
    seen: AtomicUsize,
    gate: Semaphore,
    refuse: bool,
}
impl Replies {
    fn new(permits: usize, refuse: bool) -> Arc<Self> {
        Arc::new(Self {
            seen: AtomicUsize::new(0),
            gate: Semaphore::new(permits),
            refuse,
        })
    }
}
fn regulation() -> (
    jobs::Owner,
    Arc<registry::Store>,
    registry::Owner,
    Regulator,
) {
    let owner = jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            ..default_regulator_policy()
        },
        Default::default(),
    )
    .unwrap();
    let store = Arc::new(registry::Store::new(Default::default()).unwrap());
    let metrics = registry::Owner::spawn(store.clone()).unwrap();
    for outcome in [Outcome::Accepted, Outcome::Rejected] {
        for wait in [false, true] {
            let name = queues::name(Queue::SyncTasks, outcome, wait);
            if wait {
                store.create_histogram(&name, &Default::default()).unwrap();
            } else {
                store.ensure(&name, registry::Kind::Counter, true).unwrap();
            }
        }
    }
    let regulator = Regulator::new(owner.handle())
        .with_registry(metrics.client())
        .unwrap();
    (owner, store, metrics, regulator)
}
fn no_outcomes(store: &registry::Store) {
    for outcome in [Outcome::Accepted, Outcome::Rejected] {
        for wait in [false, true] {
            let points = if wait {
                Points::One(Part::atom("n"))
            } else {
                Points::One(Part::atom("value"))
            };
            let registry::Reading::Values(values) = store
                .get_value(&queues::name(Queue::SyncTasks, outcome, wait), &points)
                .unwrap()
            else {
                panic!("metric reading");
            };
            assert_eq!(values.len(), 1);
            assert_eq!(values[0].1, registry::Value::Integer(0.into()));
        }
    }
}
async fn spin(condition: impl Fn() -> bool) {
    within(async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
fn config() -> Config {
    Config {
        concurrent: 1,
        read_bytes: 3 * WEIGHT,
        ..Default::default()
    }
}
async fn connect(running: &mut Running, node: &Node, n: u8, replies: Arc<Replies>) {
    let id = noise::Identity::from_secret([n + 19; 32]);
    let binding = node.db.view().unwrap().identity().clone();
    let network = noise::Network::new(1, binding.genesis, &binding.network).unwrap();
    let socket = TcpStream::connect(running.network.status().listening.unwrap())
        .await
        .unwrap();
    let (client, mut events, driver) = net::establish(
        socket,
        &id,
        &network,
        noise::Role::Initiator(running.identity.public_key()),
        Default::default(),
    )
    .await
    .unwrap();
    let driver = tokio::spawn(driver.run());
    let remote = client.clone();
    let db = node.db.clone();
    let server = tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if let net::Event::Message(received) = event {
                let reply = if received.message().kind() == Kind::GetNodeInfo {
                    replies.seen.fetch_add(1, Ordering::SeqCst);
                    let monitor = remote.monitor();
                    let permit = tokio::select! {
                        _ = monitor.wait() => break,
                        permit = replies.gate.acquire() => permit.unwrap(),
                    };
                    permit.forget();
                    Some(if replies.refuse {
                        Message::response_error(
                            Kind::NodeInfo,
                            b"unsupported".to_vec(),
                            Default::default(),
                        )
                        .unwrap()
                    } else {
                        let body = Message::new(
                            Kind::NodeInfo,
                            1,
                            BTreeMap::from([
                                ("version".into(), Value::Binary(b"native-version".to_vec())),
                                ("revision".into(), Value::Binary(b"rev".to_vec())),
                                ("vendor".into(), Value::Binary(b"vendor".to_vec())),
                                ("os".into(), Value::Binary(b"os".to_vec())),
                                ("network_id".into(), Value::Binary(b"ae_mainnet".to_vec())),
                                (
                                    "verified_peers".into(),
                                    Value::Integer(u64::from(n + 1).into()),
                                ),
                                ("unverified_peers".into(), Value::Integer(7.into())),
                            ]),
                            Default::default(),
                        )
                        .unwrap();
                        Message::response_ok(&body, Default::default()).unwrap()
                    })
                } else {
                    peer::snapshot::serve(
                        &db.pool_view().unwrap(),
                        received.message(),
                        Default::default(),
                    )
                    .unwrap()
                };
                if let Some(reply) = reply {
                    let Ok(ticket) = remote.send(&reply) else {
                        break;
                    };
                    if ticket.await.is_err() {
                        break;
                    }
                }
            }
        }
    });
    let local = peer::snapshot::local(&node.db.view().unwrap(), false).unwrap();
    let ping = ping::encode(
        &local,
        vec![],
        &[],
        ping::Encoding {
            version: 1,
            minimum_version: 1,
            port: 4100 + u16::from(n),
            share: 0.into(),
            limits: Default::default(),
        },
    )
    .unwrap();
    within(client.request(&ping, None).unwrap()).await.unwrap();
    within(async {
        loop {
            let snapshot = running
                .network
                .peers()
                .peers()
                .unwrap()
                .wait()
                .await
                .unwrap();
            if snapshot.iter().any(|p| p.peer() == id.public_key()) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    running.peers.push((client, driver, server));
}

#[tokio::test]
async fn raw_node_info_batch_snapshots_after_admission_and_replies_before_lease_release() {
    let node = Node::new();
    let (queue, store, mut metrics, regulator) = regulation();
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let mut running = Running::empty(&node, importer(&node), config(), Some(regulator)).await;
    assert!(matches!(
        running
            .handle
            .ask_all_for_node_info_with_timeout(Duration::from_secs(3)),
        Err(Error::Configuration)
    ));
    let abandoned = running.handle.ask_all_for_node_info().unwrap();
    spin(|| handle.status().waiting == 1).await;
    drop(abandoned);
    assert_eq!(handle.status().waiting, 1);
    // Peers added after the raw waiter must be in its eventual snapshot.
    let replies = Replies::new(4, false);
    connect(&mut running, &node, 0, replies.clone()).await;
    connect(&mut running, &node, 1, replies.clone()).await;
    spin(|| running.network.peers().status().peers == 2).await;
    assert_eq!(replies.seen.load(Ordering::SeqCst), 0);
    drop(held);
    spin(|| replies.seen.load(Ordering::SeqCst) == 2 && handle.status().active == 0).await;
    no_outcomes(&store);
    let snapshot = running
        .network
        .peers()
        .peers()
        .unwrap()
        .wait()
        .await
        .unwrap();
    let expected: Vec<_> = snapshot
        .iter()
        .map(|p| {
            let n = if p.peer() == noise::Identity::from_secret([19; 32]).public_key() {
                1
            } else {
                2
            };
            Peers {
                verified: n.into(),
                unverified: 7.into(),
            }
        })
        .collect();
    let ticket = running.handle.ask_all_for_node_info().unwrap();
    spin(|| replies.seen.load(Ordering::SeqCst) == 4 && handle.status().active == 0).await;
    // Callback/lease complete even though this reply has never been polled.
    assert!(matches!(
        running.handle.ask_all_for_node_info(),
        Err(Error::Busy)
    ));
    let report = within(ticket.wait()).await.unwrap();
    assert_eq!(
        report.versions.as_ref().unwrap(),
        &BTreeMap::from([(b"native-version".to_vec(), 2)])
    );
    assert_eq!(
        report.revisions.as_ref().unwrap(),
        &BTreeMap::from([(b"rev".to_vec(), 2)])
    );
    assert_eq!(
        report.vendors.as_ref().unwrap(),
        &BTreeMap::from([(b"vendor".to_vec(), 2)])
    );
    assert_eq!(
        report.os.as_ref().unwrap(),
        &BTreeMap::from([(b"os".to_vec(), 2)])
    );
    assert_eq!(report.peers, expected);
    assert!(report.failed.is_none());
    assert_eq!(handle.status().active, 0);
    no_outcomes(&store);
    drop(report);
    let late = running.handle.clone();
    assert!(running.stop().await.joined);
    let empty = late.ask_all_for_node_info().unwrap().wait().await.unwrap();
    assert!(
        empty.versions.is_none()
            && empty.revisions.is_none()
            && empty.vendors.is_none()
            && empty.os.is_none()
            && empty.failed.is_none()
            && empty.peers.is_empty()
    );
    assert!(!handle.status().closed);
    queue.finish().await;
    metrics.finish().await;
    assert!(metrics.client().info().joined);
}

#[tokio::test]
async fn raw_node_info_observer_timeout_retains_owned_waiter_until_shutdown_and_rebind() {
    let node = Node::new();
    let (queue, store, mut metrics, regulator) = regulation();
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let running = Running::empty(&node, importer(&node), config(), Some(regulator.clone())).await;
    tokio::time::pause();
    let ticket = running
        .handle
        .ask_all_for_node_info_with_timeout(Duration::from_millis(3100))
        .unwrap();
    spin(|| handle.status().waiting == 1).await;
    tokio::time::advance(Duration::from_millis(3102)).await;
    assert!(matches!(ticket.wait().await, Err(Error::Timeout)));
    assert_eq!(handle.status().waiting, 1);
    tokio::time::resume();
    no_outcomes(&store);
    assert!(running.stop().await.joined);
    assert_eq!((handle.status().active, handle.status().waiting), (1, 0));
    assert!(!handle.status().closed);
    let replacement = Running::empty(&node, importer(&node), config(), Some(regulator)).await;
    let ticket = replacement.handle.ask_all_for_node_info().unwrap();
    spin(|| handle.status().waiting == 1).await;
    drop(held);
    let report = within(ticket.wait()).await.unwrap();
    assert!(report.versions.is_none() && report.failed.is_none() && report.peers.is_empty());
    spin(|| handle.status().active == 0).await;
    drop(report);
    assert!(replacement.stop().await.joined);
    no_outcomes(&store);
    queue.finish().await;
    metrics.finish().await;
    assert!(metrics.client().info().joined);
}

#[tokio::test]
async fn raw_node_info_shutdown_joins_pending_transports_and_native_timeouts_aggregate() {
    let node = Node::new();
    let (queue, store, mut metrics, regulator) = regulation();
    let handle = queue.handle();
    let mut running =
        Running::empty(&node, importer(&node), config(), Some(regulator.clone())).await;
    let silent = Replies::new(0, false);
    connect(&mut running, &node, 0, silent.clone()).await;
    connect(&mut running, &node, 1, Replies::new(1, false)).await;
    connect(&mut running, &node, 2, Replies::new(1, true)).await;
    let ticket = running
        .handle
        .ask_all_for_node_info_with_timeout(Duration::from_millis(3500))
        .unwrap();
    spin(|| silent.seen.load(Ordering::SeqCst) == 1).await;
    let report = within(ticket.wait()).await.unwrap();
    let failures = report.failed.as_ref().unwrap();
    assert_eq!(failures.len(), 2);
    assert!(failures.contains(&(Failure::RequestTimeout, 1)));
    assert!(failures.contains(&(Failure::Refused(b"unsupported".to_vec()), 1)));
    assert_eq!(
        report.versions.as_ref().unwrap(),
        &BTreeMap::from([(b"native-version".to_vec(), 1)])
    );
    assert_eq!(
        report.peers,
        vec![Peers {
            verified: 2.into(),
            unverified: 7.into()
        }]
    );
    drop(report);
    // The original wire timeout retires the connection; the owner already
    // waited for its exact terminal monitor before sending this report.
    let peers = running
        .network
        .peers()
        .peers()
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        peers
            .iter()
            .all(|p| p.peer() != noise::Identity::from_secret([19; 32]).public_key())
    );
    assert!(running.stop().await.joined);
    no_outcomes(&store);
    let mut replacement = Running::empty(&node, importer(&node), config(), Some(regulator)).await;
    let held = Replies::new(0, false);
    connect(&mut replacement, &node, 1, held.clone()).await;
    let local = replacement
        .network
        .peers()
        .peers()
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(local.len(), 1);
    let monitor = local[0].monitor();
    let ticket = replacement.handle.ask_all_for_node_info().unwrap();
    spin(|| held.seen.load(Ordering::SeqCst) == 1).await;
    assert_eq!(handle.status().active, 1);
    assert!(replacement.stop().await.joined);
    assert!(monitor.exit().is_some());
    assert!(matches!(ticket.wait().await, Err(Error::Closed)));
    assert_eq!((handle.status().active, handle.status().waiting), (0, 0));
    assert!(!handle.status().closed);
    no_outcomes(&store);
    queue.finish().await;
    metrics.finish().await;
    assert!(metrics.client().info().joined);
}
