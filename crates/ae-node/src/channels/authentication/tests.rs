use super::*;
use crate::channels::supervision::tests::{Node, deadline};
use ae_chain::repository::rollback::Target;
use ae_codec::headers::Header;
use ae_state::Trees;
use ae_sync::chain::on_demand::control::{Command, Kind};
use ae_trie::{Nibbles, Trie, Value};
use ae_tx::{CanonicalTransaction, Transaction};
use ae_types::Hash256;
use serde_json::Value as J;
use std::{
    future::{Future, poll_fn},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    task::Poll,
    time::Duration,
};
use tokio::sync::oneshot;

mod websocket;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Point {
    BeforeSnapshot,
    AfterSnapshot,
}
struct Gate {
    point: Point,
    panic: bool,
    entered: oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
}
#[derive(Default)]
pub(super) struct Probes(Mutex<Option<Gate>>);
impl Probes {
    fn arm(&self, point: Point, panic: bool) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (entered, receive) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let old = self.0.lock().unwrap().replace(Gate {
            point,
            panic,
            entered,
            release: wait,
        });
        assert!(old.is_none());
        (receive, release)
    }
    pub(super) fn hit(&self, point: Point) {
        let gate = {
            let mut armed = self.0.lock().unwrap();
            if armed.as_ref().is_some_and(|g| g.point == point) {
                armed.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            gate.release.recv_timeout(Duration::from_secs(15)).unwrap();
            assert!(
                !gate.panic,
                "isolated authentication read fault at {point:?}"
            );
        }
    }
}
struct Clock(AtomicU64);
impl ae_sync::chain::pow::generator::Clock for Clock {
    fn unix_millis(&self) -> i128 {
        self.0.load(Ordering::Acquire) as i128
    }
}
fn bytes(v: &J) -> Vec<u8> {
    assert_eq!(v[0], "binary");
    hex::decode(v[1].as_str().unwrap()).unwrap()
}
fn field<'a>(v: &'a J, name: &str) -> &'a J {
    &v[1]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r[0][1] == name)
        .unwrap()[1]
}
fn tree(v: &J) -> Trie {
    let mut tree = Trie::default();
    for row in v[1].as_array().unwrap() {
        tree.put(
            &Nibbles::from_bytes(&bytes(&row[1][0])),
            Value::Bytes(bytes(&row[1][1])),
        )
        .unwrap();
    }
    tree
}
struct Fixture {
    node: Node,
    clock: Arc<Clock>,
    signed: Arc<Signed>,
    channel: [u8; 32],
    creation: bool,
    key: Hash256,
}
impl Fixture {
    async fn new(abi: u64, creation: bool) -> Self {
        let native: J = serde_json::from_str(include_str!(
            "../../../../ae-chain/tests/fixtures/erlang_channel_auth_environment.json"
        ))
        .unwrap();
        let row = native["runs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["abi"] == abi
                    && r["protocol"] == 6
                    && r["field"] == "time"
                    && r["type"] == if creation { "create" } else { "offchain" }
            })
            .unwrap();
        Self::from_row(row, creation).await
    }
    fn initial(row: &J) -> Trees {
        let accounts = tree(field(&row["before"], "accounts"));
        let contracts = tree(field(&row["before"], "contracts"));
        let channels = tree(field(&row["before"], "channels"));
        let trees = Trees {
            accounts: ae_state::accounts::Accounts::from_root(
                accounts.root_hash(),
                accounts.store().clone(),
            )
            .unwrap(),
            contracts: ae_state::contracts::Contracts::from_root(
                contracts.root_hash(),
                contracts.store().clone(),
            )
            .unwrap(),
            channels: ae_state::channels::Channels::from_root(
                channels.root_hash(),
                channels.store().clone(),
            )
            .unwrap(),
            calls: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        assert_eq!(
            ae_chain::repository::Roots::of(&trees)
                .state
                .hash()
                .0
                .as_slice(),
            bytes(field(&row["before"], "root"))
        );
        trees
    }
    async fn from_row(row: &J, creation: bool) -> Self {
        let trees = Self::initial(row);
        // These are native contract/state fixtures on a synthetic dev genesis,
        // not an historical mainnet state or a GA attach transaction replay.
        let clock = Arc::new(Clock(AtomicU64::new(12344)));
        let node = Node::with_initial(serde_json::json!({}), trees, clock.clone()).await;
        let native = Signed::decode(&bytes(&row["signed"])).unwrap();
        let signed = if creation {
            native
        } else {
            // Keep every captured GA wrapper. Only a basic responder needs a
            // replacement signature for the isolated network's inner payload.
            let mut seed = [0; 32];
            seed[31] = 2;
            let responder = ae_crypto::Ed25519SecretKey::from_seed(&seed);
            let mut inner = Transaction::new(native.transaction().leaf().clone());
            let mut payload = node.handle.information.network.signing_prefix(false);
            payload.extend(inner.encode());
            let generalized = native.transaction().layers().iter().any(|layer| {
                matches!(layer.wrapper(), ae_tx::Wrapper::GaMeta(meta) if meta.account == responder.public_key())
            });
            let mut signatures = if generalized {
                vec![]
            } else {
                vec![responder.sign(&payload)]
            };
            for layer in native.transaction().layers().iter().rev() {
                inner = inner.wrap(layer.wrapper().clone(), std::mem::take(&mut signatures));
            }
            Signed::new(inner, vec![])
        };
        let mut fixture = Self {
            node,
            clock,
            signed: Arc::new(signed),
            channel: bytes(&row["channel_key"]).try_into().unwrap(),
            creation,
            key: Hash256::ZERO,
        };
        fixture.mine(Kind::Key).await;
        fixture.key = fixture.top();
        let Header::Key(header) = fixture
            .database()
            .view()
            .unwrap()
            .require_header(fixture.key)
            .unwrap()
        else {
            panic!("expected admitted key")
        };
        assert_eq!(header.time, 12344);
        assert_eq!(header.common.height, 1);
        assert_eq!(header.common.version, 6);
        fixture.accepted(fixture.verify(deadline()).await, fixture.key);
        fixture
    }
    fn database(&self) -> Arc<ae_storage::Database> {
        self.node
            .handle
            .information
            .channel_watches
            .database
            .upgrade()
            .unwrap()
    }
    fn top(&self) -> Hash256 {
        self.database().view().unwrap().status().tip.unwrap()
    }
    fn record(&self) -> Vec<u8> {
        self.database()
            .view()
            .unwrap()
            .require_record(self.top())
            .unwrap()
            .encode()
    }
    fn probes(&self) -> &Probes {
        &self.node.handle.information.channel_authentication.probes
    }
    async fn verify(&self, until: Instant) -> Result<Verified, Error> {
        let genesis = self.node.key_preparation.identity.genesis.0;
        if self.creation {
            self.node
                .handle
                .authenticate_channel_create(
                    genesis,
                    self.signed.clone(),
                    Check::Created {
                        hash: Some(genesis),
                        bounds: pin::Bounds {
                            not_newer_than: 0.into(),
                            not_older_than: 10.into(),
                        },
                    },
                    Default::default(),
                    until,
                )
                .await
        } else {
            self.node
                .handle
                .verify_channel_update(
                    genesis,
                    self.channel,
                    self.signed.clone(),
                    chain::UpdateSigners::Both,
                    Default::default(),
                    until,
                )
                .await
        }
    }
    fn accepted(&self, result: Result<Verified, Error>, top: Hash256) {
        let verified = result.unwrap();
        assert_eq!(verified.top, top);
        assert_eq!(verified.height, 1);
        assert_eq!(verified.protocol, ae_protocol::Protocol::Ceres);
    }
    async fn mine(&self, kind: Kind) {
        timeout_at(deadline(), async {
            loop {
                while self.node.handle.try_output().is_some() {}
                match self
                    .node
                    .handle
                    .commands()
                    .unwrap()
                    .client
                    .submit(Command::Blocks {
                        count: 1,
                        kind: kind.clone(),
                    }) {
                    Ok(ticket) => {
                        let done = ticket.wait().await.unwrap();
                        let report = done.result.as_ref().unwrap();
                        if matches!(
                            &report.command.result,
                            Err(ae_sync::chain::on_demand::control::Error::Host(
                                ae_sync::chain::on_demand::runtime::Error::AdmissionStart(
                                    ae_sync::chain::Error::Busy
                                )
                            ))
                        ) {
                            assert!(report.command.produced.is_empty());
                            tokio::task::yield_now().await;
                            continue;
                        }
                        assert!(report.command.result.is_ok(), "{done:?}");
                        break;
                    }
                    Err(rejected)
                        if rejected.error == ae_sync::chain::on_demand::service::Error::Busy =>
                    {
                        tokio::task::yield_now().await
                    }
                    Err(rejected) => panic!("{rejected:?}"),
                }
            }
        })
        .await
        .unwrap();
    }
    async fn micro(&self) -> Hash256 {
        self.clock.0.store(22344, Ordering::Release);
        self.mine(Kind::Micro).await;
        let top = self.top();
        let Header::Micro(header) = self.database().view().unwrap().require_header(top).unwrap()
        else {
            panic!("expected admitted microblock")
        };
        assert_eq!(header.time, 22344);
        top
    }
}
fn rejected(result: Result<Verified, Error>) {
    assert!(
        matches!(result, Err(Error::Verification(chain::Error::Rejected(_)))),
        "{result:?}"
    );
}
async fn pending_once<F: Future>(future: std::pin::Pin<&mut F>) {
    let mut future = future;
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn native_ga_time_checks_capture_after_admission_and_retain_running_snapshots() {
    for abi in [1, 3] {
        for creation in [false, true] {
            let f = Fixture::new(abi, creation).await;
            let signed = f.signed.encode();
            f.micro().await;
            rejected(f.verify(deadline()).await);
            let importer = f.node.handle.importer().unwrap();
            let held = importer.service_work_wait(128 << 20).await.unwrap();
            let mut queued = Box::pin(f.verify(deadline()));
            pending_once(queued.as_mut()).await;
            // Rollback is real storage publication while the read cannot acquire
            // capacity. The queued authentication must not retain the old top.
            f.database()
                .rollback(Target::Key(f.key), Default::default())
                .unwrap();
            let record = f.record();
            drop(held);
            f.accepted(queued.await, f.key);
            assert_eq!(f.record(), record);

            for point in [Point::BeforeSnapshot, Point::AfterSnapshot] {
                let micro = f.micro().await;
                let (entered, release) = f.probes().arm(point, false);
                let mut running = Box::pin(f.verify(deadline()));
                pending_once(running.as_mut()).await;
                timeout_at(deadline(), entered).await.unwrap().unwrap();
                f.database()
                    .rollback(Target::Key(f.key), Default::default())
                    .unwrap();
                assert!(
                    f.database()
                        .view()
                        .unwrap()
                        .header(micro)
                        .unwrap()
                        .is_none()
                );
                let record = f.record();
                release.send(()).unwrap();
                if point == Point::BeforeSnapshot {
                    f.accepted(running.await, f.key);
                } else {
                    // The captured read still sees the removed microblock and
                    // rejects its time, even though the live top is valid again.
                    rejected(running.await);
                }
                f.accepted(f.verify(deadline()).await, f.key);
                assert_eq!(f.top(), f.key);
                assert_eq!(f.record(), record);
                assert_eq!(f.signed.encode(), signed);
            }
            f.node.stop().await;
        }
    }
}

#[tokio::test]
async fn authentication_worker_panics_reach_the_caller_and_release_read_capacity() {
    for abi in [1, 3] {
        for creation in [false, true] {
            let f = Fixture::new(abi, creation).await;
            let record = f.record();
            let signed = f.signed.encode();
            for point in [Point::BeforeSnapshot, Point::AfterSnapshot] {
                let (entered, release) = f.probes().arm(point, true);
                let mut running = Box::pin(f.verify(deadline()));
                pending_once(running.as_mut()).await;
                timeout_at(deadline(), entered).await.unwrap().unwrap();
                release.send(()).unwrap();
                let result = running.await;
                assert!(
                    matches!(
                        result,
                        Err(Error::Node(watch::Error::Importer(
                            ae_sync::chain::Error::WorkerPanicked
                        )))
                    ),
                    "{result:?}"
                );
                let importer = f.node.handle.importer().unwrap();
                drop(
                    timeout_at(deadline(), importer.service_work_wait(128 << 20))
                        .await
                        .unwrap()
                        .unwrap(),
                );
                assert!(f.node.handle.status().ready);
                f.accepted(f.verify(deadline()).await, f.key);
                assert_eq!(f.record(), record);
                assert_eq!(f.signed.encode(), signed);
            }
            f.node.stop().await;
        }
    }
}

#[tokio::test]
async fn cancellation_and_timeout_retain_capacity_until_authentication_work_exits() {
    for abi in [1, 3] {
        for creation in [false, true] {
            let f = Fixture::new(abi, creation).await;
            let importer = f.node.handle.importer().unwrap();
            let record = f.record();
            let signed = f.signed.encode();
            for expire in [false, true] {
                let (entered, release) = f.probes().arm(Point::AfterSnapshot, false);
                let until = if expire {
                    Instant::now() + Duration::from_millis(250)
                } else {
                    deadline()
                };
                let mut running = Box::pin(f.verify(until));
                pending_once(running.as_mut()).await;
                timeout_at(deadline(), entered).await.unwrap().unwrap();
                if expire {
                    assert!(matches!(running.await, Err(Error::Timeout)));
                } else {
                    drop(running);
                }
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
                f.accepted(f.verify(deadline()).await, f.key);
                assert_eq!(f.record(), record);
                assert_eq!(f.signed.encode(), signed);
            }
            f.node.stop().await;
        }
    }
}
