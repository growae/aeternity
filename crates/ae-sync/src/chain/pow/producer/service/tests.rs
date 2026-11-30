use ae_chain::{
    block::Block,
    hyperchain::candidate,
    repository::{self as repo, ledger, pow},
};
use ae_codec::headers::Header;
use ae_crypto::{Ed25519SecretKey, blake2b_256};
use ae_protocol::{Activation, NetworkProfile, Protocol};
use ae_state::{Trees, accounts::Account};
use ae_storage::{Database, pool, snapshots};
use ae_sync::{
    chain::{
        self,
        pow::{generator, packing, producer},
    },
    keys,
};
use ae_tx::{CanonicalTransaction, SignedTransaction, Spend, Transaction};
use ae_types::{AccountPublicKey, Id, IdTag};
use ae_vm_fate::maps::order::Otp26;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
mod consensus_switch;
mod local;
mod stratum;
mod sustained;
use stratum::solution;

static NEXT: AtomicU64 = AtomicU64::new(1);
struct Temporary(PathBuf);
impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
struct Node {
    importer: chain::Importer<Otp26>,
    generator: Option<generator::Worker<Otp26>>,
    pool: Option<pool::worker::Worker>,
    keys: Option<keys::Worker>,
    _snapshots: snapshots::Owner,
    db: Arc<Database>,
    network: NetworkProfile,
    payer: Ed25519SecretKey,
    cycle: u64,
    _directory: Temporary,
}
impl Node {
    fn new() -> Self {
        Self::with_cuckoo(false)
    }
    fn with_cuckoo(cuckoo: bool) -> Self {
        Self::with_cuckoo_config(cuckoo, Default::default())
    }
    fn with_cuckoo_config(cuckoo: bool, importer_config: chain::Config) -> Self {
        Self::with_cuckoo_rate(cuckoo, importer_config, Default::default())
    }
    fn with_cuckoo_rate(
        cuckoo: bool,
        importer_config: chain::Config,
        mine_rate: ae_consensus::target::MineRate,
    ) -> Self {
        Self::with_schedule(cuckoo, importer_config, mine_rate, None)
    }
    fn with_schedule(
        cuckoo: bool,
        importer_config: chain::Config,
        mine_rate: ae_consensus::target::MineRate,
        switch: Option<u64>,
    ) -> Self {
        let protocol = 1;
        let directory = Temporary(std::env::temp_dir().join(format!(
            "ae-micro-scheduling-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )));
        let keys = keys::Worker::spawn(keys::Config::new(
            directory.0.join("keys"),
            b"isolated test".to_vec(),
        ))
        .unwrap();
        let payer = Ed25519SecretKey::from_seed(&[19; 32]);
        let mut trees = Trees {
            accounts: Default::default(),
            contracts: Default::default(),
            channels: Default::default(),
            calls: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        trees
            .accounts
            .enter(&Account::new(
                payer.public_key(),
                1_000_000_000_000_000_000u64.into(),
            ))
            .unwrap();
        let Header::Key(mut genesis) =
            ae_state::genesis::header(ae_state::genesis::Network::Mainnet).unwrap()
        else {
            panic!()
        };
        genesis.common.version = protocol;
        genesis.common.state_hash = trees.roots().hash().0;
        genesis.miner = [0; 32];
        genesis.beneficiary = [0; 32];
        genesis.time = 0;
        if cuckoo {
            genesis.target = ae_consensus::target::HIGHEST_TARGET.0;
        } else {
            genesis.target = ae_consensus::on_demand::TAG;
        }
        let network = NetworkProfile::custom(
            b"ae_micro_scheduling".to_vec(),
            vec![Activation {
                height: 0,
                protocol: Protocol::try_from(protocol).unwrap(),
            }],
        )
        .unwrap();
        let hash = Header::Key(genesis.clone()).hash().unwrap();
        let mut identity = repo::Identity::for_algorithm(
            &network,
            hash,
            blake2b_256(b"isolated micro scheduling profile"),
            if cuckoo {
                ae_protocol::ConsensusAlgorithm::Cuckoo
            } else {
                ae_protocol::ConsensusAlgorithm::OnDemand
            },
        );
        if let Some(height) = switch {
            identity = identity
                .with_consensus_schedule(vec![
                    (0.into(), ae_protocol::ConsensusAlgorithm::Cuckoo),
                    (height.into(), ae_protocol::ConsensusAlgorithm::OnDemand),
                ])
                .unwrap();
        }
        let db = Database::open(directory.0.join("chain"), identity.clone()).unwrap();
        let update = ledger::bootstrap(
            &db.view().unwrap(),
            &network,
            &genesis,
            &trees,
            Default::default(),
        )
        .unwrap();
        db.commit(update).unwrap();
        let db = Arc::new(db);
        let cycle = 30;
        let mut rules = crate::test_support::ledger_fixtures::rules(hash);
        rules.expected_mine_rate = mine_rate;
        rules.admission.micro_cycle_ms = cycle;
        if cuckoo {
            rules.admission.edge_bits = ae_consensus::cuckoo::EdgeBits::new(15).unwrap();
        }
        let importer = chain::Importer::new(
            db.clone(),
            crate::test_support::ledger_fixtures::execution(&network),
            rules,
            importer_config,
        )
        .unwrap();
        let pool = pool::worker::Worker::spawn(
            db.clone(),
            network.clone(),
            pool::Config {
                policy: ae_mempool::pool::Config {
                    minimum_miner_gas_price: 1.into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            pool::worker::Settings {
                origins_interval: None,
                ..Default::default()
            },
        )
        .unwrap();
        let snapshots = snapshots::Owner::start(db.clone(), Default::default()).unwrap();
        if cuckoo {
            let solution = solution(
                &importer,
                snapshots.clone(),
                keys.info().keys.candidate,
                payer.public_key(),
            );
            let mut admitted = importer
                .import_stratum(&solution, u64::MAX - 600_000, true)
                .unwrap();
            until(|| admitted.poll().is_some());
            assert!(
                admitted.result().unwrap().is_ok(),
                "{:?}",
                admitted.result()
            );
        } else {
            let mut controller = chain::on_demand::runtime::Controller::new(
                &importer,
                snapshots.clone(),
                pool.client(),
                keys.client(),
                Arc::new(generator::SystemClock),
                chain::on_demand::runtime::Config::new(payer.public_key()),
            )
            .unwrap();
            let first = controller.execute(chain::on_demand::control::Command::Key);
            assert!(first.command.result.is_ok(), "{:?}", first.command.result);
            let retired = controller.retire();
            assert!(!retired.pending_pool());
            drop(retired);
        }
        let view = db.view().unwrap();
        let Block::Key(parent) = view.require_block(view.status().tip.unwrap()).unwrap() else {
            panic!()
        };
        let miner = AccountPublicKey(parent.miner);
        drop(view);
        if keys.info().keys.signing != miner {
            keys.client()
                .promote_candidate(miner)
                .unwrap()
                .blocking_wait()
                .unwrap();
        }
        let config = configuration(&db, &network, cycle);
        let generator = generator::Worker::spawn(
            db.clone(),
            snapshots.clone(),
            pool.client(),
            config,
            Arc::new(generator::SystemClock),
        )
        .unwrap();
        Self {
            importer,
            generator: Some(generator),
            pool: Some(pool),
            keys: Some(keys),
            _snapshots: snapshots,
            db,
            network,
            payer,
            cycle,
            _directory: directory,
        }
    }
    fn generator(&self) -> generator::Client<Otp26> {
        self.generator.as_ref().unwrap().client()
    }
    fn keys(&self) -> keys::Client {
        self.keys.as_ref().unwrap().client()
    }
    fn config(&self) -> producer::Config {
        producer::Config {
            enabled: true,
            resume_current: true,
            strictly_follow_top: true,
            micro_cycle_ms: self.cycle,
            poll: Duration::from_millis(2),
            ..Default::default()
        }
    }
    fn transaction(&self, nonce: u64) -> candidate::Signed {
        let mut spend =
            Spend::new(self.payer.public_key(), Id::new(IdTag::Account, [21; 32])).unwrap();
        spend.set_nonce(nonce.into());
        spend.set_amount(17u64.into());
        spend.set_fee(100_000_000_000_000u64.into());
        let mut message = self.network.signing_prefix(false);
        message.extend_from_slice(&spend.encode());
        SignedTransaction::new(
            Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
            vec![self.payer.sign(&message)],
        )
    }
    fn push(&self, nonce: u64) {
        self.pool
            .as_ref()
            .unwrap()
            .client()
            .push(
                Arc::new(self.transaction(nonce)),
                ae_mempool::pool::Event::Created,
                false,
            )
            .unwrap()
            .wait_timeout(Duration::from_secs(5))
            .unwrap();
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        if let Some(generator) = self.generator.take() {
            drop(generator.shutdown().unwrap());
        }
        self.importer.stop();
        if let Some(pool) = self.pool.take() {
            pool.shutdown().unwrap();
        }
        if let Some(keys) = self.keys.take() {
            keys.shutdown().unwrap();
        }
    }
}
fn configuration(
    db: &Arc<Database>,
    network: &NetworkProfile,
    cycle: u64,
) -> generator::Config<Otp26> {
    let preparation = crate::test_support::ledger_fixtures::execution(network).with_config(|c| {
        let fate = c.fate.unwrap();
        pow::Config {
            identity: db.view().unwrap().identity().clone(),
            profile: Arc::new(pow::Profile {
                contracts: ae_hyperchain::consensus_contract::Contracts {
                    owner: AccountPublicKey([0; 32]),
                    election: [0; 32],
                    staking: [0; 32],
                    rewards: [0; 32],
                },
                network: c.network.clone(),
                context: fate.context.clone(),
                order: fate.order.clone(),
                overrides: fate.overrides.clone(),
                diagnostic: fate.diagnostic_profile,
                limits: c.fate_limits,
                maximum_steps: c.maximum_fate_steps,
                maximum_history_reads: 1024,
            }),
            execution: pow::Execution {
                aevm: c.aevm.cloned(),
                ..Default::default()
            },
            micro_cycle_ms: cycle,
        }
    });
    generator::Config {
        preparation,
        candidate: Default::default(),
        packing: packing::Config {
            timeout: candidate::Timeout::Disabled,
            window_ms: cycle as i64,
        },
        controls: 8,
        publications: 4,
        queued_transactions: 1000,
        queued_bytes: 1 << 20,
        feed_batch: 16,
        poll_interval: Duration::from_millis(2),
    }
}
#[track_caller]
fn until(mut condition: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < end, "bounded producer wait");
        std::thread::sleep(Duration::from_millis(2));
    }
}

struct PreparationGate(std::sync::Mutex<bool>, std::sync::Condvar);
impl PreparationGate {
    fn open(&self) {
        *self.0.lock().unwrap() = true;
        self.1.notify_all();
    }
}
impl generator::Clock for PreparationGate {
    fn unix_millis(&self) -> i128 {
        let open = self.0.lock().unwrap();
        drop(self.1.wait_while(open, |open| !*open).unwrap());
        generator::SystemClock.unix_millis()
    }
}
struct OpenPreparation(Arc<PreparationGate>);
impl Drop for OpenPreparation {
    fn drop(&mut self) {
        self.0.open();
    }
}
struct ReleaseSigner(Option<std::sync::mpsc::SyncSender<()>>);
impl ReleaseSigner {
    fn open(&mut self) {
        if let Some(s) = self.0.take() {
            let _ = s.send(());
        }
    }
}
impl Drop for ReleaseSigner {
    fn drop(&mut self) {
        self.open();
    }
}
struct Ticks(Arc<AtomicU64>);
impl producer::Clock for Ticks {
    fn now(&self) -> Result<(u64, Instant), producer::Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        producer::SystemClock.now()
    }
}
fn outputs(client: &producer::Client) -> Vec<Arc<producer::Output>> {
    let mut out = Vec::new();
    while let Some(o) = client.front() {
        assert!(client.acknowledge(&o));
        out.push(o);
    }
    out
}
fn boundary(phase: &str) {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/erlang_micro_scheduling.json"
    ))
    .unwrap();
    for strict in [false, true] {
        for action in ["local", "start", "stop"] {
            let expected = native["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["gate"] == phase && r["action"] == action && r["strict"] == strict)
                .unwrap();
            assert_eq!(expected["queued_while_blocked"], true);
            assert_eq!(expected["early_reply"], false);
            let effects = expected["effects"].as_array().unwrap();
            let inserted = effects
                .iter()
                .position(|e| *e == serde_json::json!(["micro_insert", "exit"]))
                .unwrap();
            if action != "start" {
                let next = if action == "local" {
                    "key_insert"
                } else {
                    "stop_generator"
                };
                assert!(inserted < effects.iter().position(|e| *e == next).unwrap());
            }
            let mut node = Node::new();
            let insertion_gate = Arc::new(PreparationGate(
                std::sync::Mutex::new(false),
                std::sync::Condvar::new(),
            ));
            let insertions = Arc::new(AtomicU64::new(0));
            if phase == "micro_insert" {
                let gate = insertion_gate.clone();
                let entered = insertions.clone();
                Arc::get_mut(&mut node.importer.context)
                    .unwrap()
                    .commit_hook = Some(Arc::new(move |db, update| {
                    entered.fetch_add(1, Ordering::SeqCst);
                    generator::Clock::unix_millis(gate.as_ref());
                    db.commit(update)
                }));
            }
            let gate = Arc::new(PreparationGate(
                std::sync::Mutex::new(false),
                std::sync::Condvar::new(),
            ));
            let ticks = Arc::new(AtomicU64::new(0));
            let mut cfg = node.config();
            cfg.strictly_follow_top = strict;
            let solving = Arc::new(AtomicU64::new(0));
            let entered = solving.clone();
            let pause = gate.clone();
            producer::mining::Mining::<Otp26>::on_next_worker_created(move |worker| {
                let mut used = false;
                worker.on_start(move || {
                    if !used {
                        used = true;
                        entered.fetch_add(1, Ordering::SeqCst);
                        generator::Clock::unix_millis(pause.as_ref());
                    }
                });
            });
            let worker = producer::Worker::spawn_with_mining(
                &node.importer,
                node.generator(),
                node.keys(),
                cfg,
                Ticks(ticks.clone()),
                producer::mining::Inputs {
                    snapshots: node._snapshots.clone(),
                    config: producer::mining::Config::new(node.payer.public_key()),
                    clock: Arc::new(generator::SystemClock),
                },
            )
            .unwrap();
            let _open_miner = OpenPreparation(gate.clone());
            let _open_insertion = OpenPreparation(insertion_gate.clone());
            let client = worker.client();
            until(|| client.status().leader && client.status().controls_pending == 0);
            // The native fixture queues a reply from an already running
            // miner. Hold an accepted job, not preparation of a future job.
            until(|| {
                drop(outputs(&client));
                solving.load(Ordering::SeqCst) == 1
            });
            let mut release = if phase == "sign" {
                let (entered, release) = keys::pause(&node.keys());
                let guard = ReleaseSigner(Some(release));
                entered.recv_timeout(Duration::from_secs(5)).unwrap();
                guard
            } else {
                ReleaseSigner(None)
            };
            node.push(1);
            until(|| {
                drop(outputs(&client));
                assert!(client.status().failure.is_none(), "{:?}", client.status());
                client.status().signatures == 1
                    && client.status().pending
                    && (phase == "sign" || insertions.load(Ordering::SeqCst) == 1)
            });
            gate.open();
            let mut proof = None;
            until(|| {
                for o in outputs(&client) {
                    if matches!(&o.completion, producer::Completion::Mining(c) if matches!(c.as_ref(), producer::mining::Completion::Searched { selected: true, .. }))
                    {
                        proof = Some(o);
                    }
                }
                assert!(client.status().failure.is_none(), "{:?}", client.status());
                proof.is_some()
            });
            let ticket = match action {
                "start" => Some(
                    client
                        .control(producer::control::Command::Start(
                            producer::control::Options {
                                strictly_follow_top: Some(!strict),
                            },
                        ))
                        .unwrap(),
                ),
                "stop" => Some(client.control(producer::control::Command::Stop).unwrap()),
                _ => None,
            };
            let observed = ticks.load(Ordering::SeqCst);
            until(|| {
                drop(outputs(&client));
                ticks.load(Ordering::SeqCst) >= observed + 8
            });
            assert!(
                node.db.view().unwrap().canonical_key(2).unwrap().is_none(),
                "key admission crossed accepted micro signature: strict={strict}, action={action}"
            );
            assert!(
                ticket
                    .as_ref()
                    .is_none_or(|t| t.try_result().unwrap().is_none())
            );
            assert!(client.status().micro_active);
            assert!(!client.status().mining.unwrap().pending_admission);
            assert_eq!(client.control_options().unwrap(), None);
            assert_eq!(client.candidate_key(client.status().top).unwrap(), None);
            release.open();
            insertion_gate.open();
            let mut micro = None;
            until(|| {
                for o in outputs(&client) {
                    if let producer::Completion::Admitted { hash, result, .. } = &o.completion {
                        assert!(result.is_ok(), "{result:?}");
                        let revision = match result.as_ref().unwrap().accepted[0].outcome {
                            chain::Outcome::Committed { revision } => revision,
                            _ => panic!("fresh micro commit"),
                        };
                        micro = Some((*hash, revision));
                    }
                }
                assert!(client.status().failure.is_none(), "{:?}", client.status());
                micro.is_some()
            });
            let (hash, revision) = micro.unwrap();
            let Block::Micro(block) = node.db.view().unwrap().require_block(hash).unwrap() else {
                panic!()
            };
            assert_eq!(block.transactions, vec![node.transaction(1)]);
            if let Some(ticket) = ticket {
                until(|| {
                    drop(outputs(&client));
                    ticket.try_result().unwrap().is_some()
                });
                let done = ticket.try_result().unwrap().unwrap();
                let applied = done.result.as_ref().unwrap();
                assert_eq!(applied.enabled, expected["producing"] == "running");
                assert_eq!(applied.leader, expected["leader"].as_bool().unwrap());
                assert_eq!(applied.options.strict(), strict);
                assert!(applied.observed_revision >= revision);
            }
            client.request_shutdown();
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none(), "{:?}", report.status);
            assert!(report.status.signatures >= 1);
            assert!(proof.is_some());
        }
    }
}

#[test]
fn accepted_micro_signature_finishes_before_local_key_and_explicit_control() {
    boundary("sign");
}
#[test]
fn accepted_micro_insertion_finishes_before_local_key_and_explicit_control() {
    boundary("micro_insert");
}

#[test]
fn shutdown_retains_the_original_blocked_micro_receipt_without_replay() {
    for insertion in [false, true] {
        let mut node = Node::new();
        let gate = Arc::new(PreparationGate(
            std::sync::Mutex::new(false),
            std::sync::Condvar::new(),
        ));
        let entered = Arc::new(AtomicU64::new(0));
        if insertion {
            let gate = gate.clone();
            let entered = entered.clone();
            Arc::get_mut(&mut node.importer.context)
                .unwrap()
                .commit_hook = Some(Arc::new(move |db, update| {
                entered.fetch_add(1, Ordering::SeqCst);
                generator::Clock::unix_millis(gate.as_ref());
                db.commit(update)
            }));
        }
        let worker = producer::Worker::spawn(
            &node.importer,
            node.generator(),
            node.keys(),
            producer::Config {
                enabled: false,
                ..node.config()
            },
            producer::SystemClock,
        )
        .unwrap();
        let _open = OpenPreparation(gate.clone());
        let client = worker.client();
        until(|| client.status().leader && client.status().controls_pending == 0);
        let mut release = if !insertion {
            let (entered, release) = keys::pause(&node.keys());
            let guard = ReleaseSigner(Some(release));
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            guard
        } else {
            ReleaseSigner(None)
        };
        node.push(1);
        until(|| {
            client.status().signatures == 1
                && client.status().pending
                && (!insertion || entered.load(Ordering::SeqCst) == 1)
        });
        client.request_shutdown();
        let mut report = worker.shutdown().unwrap();
        assert!(!report.poll());
        assert_eq!(report.status.signatures, 1);
        assert_eq!(report.status.admissions, u64::from(insertion));
        assert!(report.status.failure.is_none());
        release.open();
        gate.open();
        until(|| report.poll());
        assert_eq!(report.completions.len(), 1);
        if insertion {
            let producer::Completion::Admitted {
                hash,
                result: Ok(result),
                ..
            } = &report.completions[0]
            else {
                panic!("{:?}", report.completions)
            };
            assert_eq!(result.accepted.len(), 1);
            assert_eq!(node.db.view().unwrap().status().tip, Some(*hash));
            assert!(
                node.db
                    .view()
                    .unwrap()
                    .location(node.transaction(1).hash())
                    .unwrap()
                    .is_some()
            );
        } else {
            assert!(matches!(
                &report.completions[0],
                producer::Completion::Discarded { result: Ok(_), .. }
            ));
            assert!(
                node.db
                    .view()
                    .unwrap()
                    .location(node.transaction(1).hash())
                    .unwrap()
                    .is_none()
            );
        }
        for _ in 0..4 {
            assert!(report.poll());
        }
        assert_eq!(report.completions.len(), 1);
    }
}
