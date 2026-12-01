use super::*;
use crate::test_support::consensus_switch::Fixture;
use ae_protocol::ConsensusAlgorithm::{Cuckoo, OnDemand};
use ae_types::Hash256;

const WALL: u64 = u64::MAX - 600_000;

mod commands;
mod stratum;

fn native_module(kind: &str, switch: u64, height: u64) -> ae_protocol::ConsensusAlgorithm {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/erlang_active_consensus.json"
    ))
    .unwrap();
    let row = native[kind]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["switch"] == switch && r["height"] == height)
        .unwrap();
    match row["active"].as_str().unwrap() {
        "cuckoo" => Cuckoo,
        "on_demand" => OnDemand,
        _ => panic!(),
    }
}

struct Mixed {
    fixture: Fixture,
    importer: chain::Importer,
    worker: Option<producer::Worker>,
    generator: Option<generator::Worker<Otp26>>,
    pool: Option<pool::worker::Worker>,
    keys: Option<keys::Worker>,
    _snapshots: snapshots::Owner,
    _directory: Temporary,
}
impl Mixed {
    async fn new(index: usize, before: usize) -> Self {
        let fixture = Fixture::new(index);
        let importer = fixture.importer();
        for block in &fixture.blocks[1..=before] {
            importer
                .import_synced_block(block.encode().unwrap(), WALL)
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
        let directory = Temporary(std::env::temp_dir().join(format!(
            "ae-mixed-conductor-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )));
        let keys = keys::Worker::spawn(keys::Config::new(
            directory.0.join("keys"),
            b"isolated mixed conductor".to_vec(),
        ))
        .unwrap();
        let pool = pool::worker::Worker::spawn(
            fixture.db.clone(),
            fixture.network.clone(),
            Default::default(),
            pool::worker::Settings {
                origins_interval: None,
                ..Default::default()
            },
        )
        .unwrap();
        let snapshots = snapshots::Owner::start(fixture.db.clone(), Default::default()).unwrap();
        let generator = generator::Worker::spawn(
            fixture.db.clone(),
            snapshots.clone(),
            pool.client(),
            configuration(&fixture.db, &fixture.network, 3000),
            Arc::new(generator::SystemClock),
        )
        .unwrap();
        let mut result = Self {
            fixture,
            importer,
            worker: None,
            generator: Some(generator),
            pool: Some(pool),
            keys: Some(keys),
            _snapshots: snapshots,
            _directory: directory,
        };
        result.start();
        result
    }
    async fn read_consensus(&self) -> ae_protocol::ConsensusAlgorithm {
        self.importer
            .current_header(1024, |header| header.algorithm)
            .unwrap()
            .wait()
            .await
            .unwrap()
    }
    fn start(&mut self) {
        assert!(self.worker.is_none());
        self.worker = Some(
            producer::Worker::spawn(
                &self.importer,
                self.generator.as_ref().unwrap().client(),
                self.keys.as_ref().unwrap().client(),
                producer::Config::default(),
                producer::SystemClock,
            )
            .unwrap(),
        );
        self.caught_up();
        let view = self.fixture.db.view().unwrap();
        let height = view
            .require_header(view.status().tip.unwrap())
            .unwrap()
            .common()
            .height;
        assert_eq!(
            self.client().status().active_consensus,
            native_module("startup", self.fixture.switch, height)
        );
    }
    fn stop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none(), "{:?}", report.status);
        }
    }
    fn client(&self) -> producer::Client {
        self.worker.as_ref().unwrap().client()
    }
    fn caught_up(&self) {
        let revision = self.fixture.db.view().unwrap().status().revision;
        until(|| {
            let client = self.client();
            drop(outputs(&client));
            assert!(client.status().failure.is_none(), "{:?}", client.status());
            client.observed(revision).unwrap()
        });
    }
    async fn import(&self, index: usize) -> Result<chain::Report, chain::Failure> {
        self.importer
            .import_synced_block(self.fixture.blocks[index].encode().unwrap(), WALL)
            .unwrap()
            .wait()
            .await
    }
}
impl Drop for Mixed {
    fn drop(&mut self) {
        self.stop();
        drop(self.generator.take().unwrap().shutdown().unwrap());
        self.importer.stop();
        self.pool.take().unwrap().shutdown().unwrap();
        self.keys.take().unwrap().shutdown().unwrap();
    }
}

#[tokio::test]
async fn native_chains_switch_active_module_before_next_block_and_reject_late_known_blocks() {
    for index in 0..2 {
        let node = Mixed::new(index, 0).await;
        assert_eq!(node.client().status().active_consensus, Cuckoo);
        let switch = node.fixture.switch as usize;
        for i in 1..switch {
            node.import(i).await.unwrap();
            assert_eq!(
                node.client().status().active_consensus,
                if i + 1 == switch { OnDemand } else { Cuckoo }
            );
        }
        let before = node.fixture.db.view().unwrap().status();
        let failure = node.import(switch - 1).await.unwrap_err();
        assert_eq!(failure.error, chain::Error::SpecialConsensusActive);
        assert_eq!(failure.progress, Some(chain::Report::default()));
        assert_eq!(node.fixture.db.view().unwrap().status(), before);
        let Block::Key(old) = &node.fixture.blocks[switch - 1] else {
            panic!()
        };
        let created = node
            .importer
            .import_created_key(old.clone(), WALL, Some(Hash256(old.common.previous_hash)))
            .unwrap()
            .wait()
            .await
            .unwrap_err();
        assert_eq!(created.error, chain::Error::SpecialConsensusActive);
        // External validation still precedes the operational conductor gate.
        let mut invalid = old.clone();
        invalid.common.version = 999;
        let error = node
            .importer
            .import_synced_block(Block::Key(invalid).encode().unwrap(), WALL)
            .unwrap()
            .wait()
            .await
            .unwrap_err();
        assert!(matches!(error.error, chain::Error::Validation { .. }));
        for i in switch..node.fixture.blocks.len() {
            node.import(i).await.unwrap();
        }
        assert_eq!(node.client().status().active_consensus, OnDemand);
        let view = node.fixture.db.view().unwrap();
        assert_eq!(view.status().tip, Some(node.fixture.manifest.anchor));
        assert_eq!(
            view.require_record(node.fixture.manifest.anchor)
                .unwrap()
                .roots,
            node.fixture.manifest.roots
        );
    }
}

#[tokio::test]
async fn startup_and_rollback_use_current_height_and_known_blocks_do_not_switch_consensus() {
    for index in 0..2 {
        let switch = if index == 0 { 2 } else { 4 };
        let mut node = Mixed::new(index, switch - 1).await;
        assert_eq!(node.client().status().active_consensus, Cuckoo);
        assert_eq!(node.read_consensus().await, Cuckoo);
        assert_eq!(
            node.import(switch - 1).await.unwrap().accepted[0].outcome,
            chain::Outcome::Present
        );
        assert_eq!(node.client().status().active_consensus, Cuckoo);
        node.import(switch).await.unwrap();
        assert_eq!(node.client().status().active_consensus, OnDemand);
        assert_eq!(node.read_consensus().await, OnDemand);
        node.stop();
        node.start();
        assert_eq!(node.client().status().active_consensus, OnDemand);
        node.fixture
            .db
            .rollback(
                repo::rollback::Target::Height((switch - 1) as u64),
                Default::default(),
            )
            .unwrap();
        node.caught_up();
        assert_eq!(node.read_consensus().await, Cuckoo);
        assert_eq!(
            node.client().status().active_consensus,
            native_module("rollback", node.fixture.switch, (switch - 1) as u64)
        );
        assert_eq!(
            node.import(switch - 1).await.unwrap().accepted[0].outcome,
            chain::Outcome::Present
        );
        assert_eq!(node.client().status().active_consensus, Cuckoo);
        node.import(switch).await.unwrap();
        assert_eq!(node.client().status().active_consensus, OnDemand);
    }
}

#[test]
fn newly_inserted_non_selected_fork_switches_module_before_next_queued_intake() {
    struct Paused(Arc<PreparationGate>);
    impl producer::Clock for Paused {
        fn now(&self) -> Result<(u64, Instant), producer::Error> {
            generator::Clock::unix_millis(self.0.as_ref());
            producer::SystemClock.now()
        }
    }
    let node = Node::with_schedule(
        true,
        chain::Config {
            messages: ae_p2p::message::Limits {
                body_bytes: 1 << 20,
                work_bytes: 4 << 20,
                ..Default::default()
            },
            ..Default::default()
        },
        Default::default(),
        Some(3),
    );
    let a = solution(
        &node.importer,
        node._snapshots.clone(),
        node.keys().info().keys.candidate,
        node.payer.public_key(),
    );
    let b = solution(
        &node.importer,
        node._snapshots.clone(),
        node.keys().info().keys.candidate,
        AccountPublicKey([31; 32]),
    );
    let first = Block::Key(a.header().clone());
    let fork = Block::Key(b.header().clone());
    assert_ne!(first.hash().unwrap(), fork.hash().unwrap());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            node.importer
                .import_synced_block(first.encode().unwrap(), WALL)
                .unwrap()
                .wait()
                .await
                .unwrap();
            let gate = Arc::new(PreparationGate(
                std::sync::Mutex::new(false),
                std::sync::Condvar::new(),
            ));
            let worker = producer::Worker::spawn(
                &node.importer,
                node.generator(),
                node.keys(),
                producer::Config {
                    micro_cycle_ms: node.cycle,
                    ..Default::default()
                },
                Paused(gate.clone()),
            )
            .unwrap();
            let release = OpenPreparation(gate);
            let client = worker.client();
            assert_eq!(client.status().active_consensus, Cuckoo);
            let tip = node.db.view().unwrap().status().tip;
            let accepted = node
                .importer
                .import_synced_block(fork.encode().unwrap(), WALL)
                .unwrap();
            let late = node
                .importer
                .import_synced_block(first.encode().unwrap(), WALL)
                .unwrap();
            until(|| client.status().controls_pending == 3);
            assert_eq!(node.db.view().unwrap().status().tip, tip);
            drop(release);
            let accepted = accepted.wait().await.unwrap();
            assert!(matches!(
                accepted.accepted[0].outcome,
                chain::Outcome::Committed { .. }
            ));
            assert_eq!(node.db.view().unwrap().status().tip, tip);
            assert_eq!(client.status().active_consensus, OnDemand);
            let identity = client.candidate_identity(tip.unwrap()).unwrap();
            assert!(!identity.stratum_eligible);
            assert!(identity.key.is_none());
            // Startup at S-1 had already disabled Stratum work. Changing
            // the active module does not create another candidate lifetime.
            assert_eq!(identity.revision, 0);
            assert_eq!(
                late.wait().await.unwrap_err().error,
                chain::Error::SpecialConsensusActive
            );
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none());
        });
}
