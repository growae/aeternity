use super::*;
use ae_chain::{
    block::Block,
    publication::{Effect, Kind as BlockKind, Origin, Propagation},
    repository::{self, pow as candidate},
};
use ae_execution::transactions::owned::Owned;
use ae_node::operational_log::{Handle as Log, Limits, Owner as Logger, Settings, Sink};
use ae_tx::{SignedTransaction, Transaction};
use std::convert::Infallible;

// Match the configured generator's execution inputs. Candidate preparation
// reads the actual database; only the ordinary importer may commit its result.
struct Candidates {
    identity: repository::Identity,
    execution: Arc<Owned>,
    rules: ae_chain::key::Rules,
    micro: candidate::Config<ae_vm_fate::maps::order::Otp26>,
    keys: ae_hyperchain::signing::Keys,
    miner: AccountPublicKey,
}
impl Candidates {
    fn new(prepared: &node::Prepared) -> Self {
        let open = prepared.configured();
        let identity = open.chain().identity().clone();
        let execution = Arc::new(open.execution().execution().clone());
        let rules = prepared.pow().unwrap().rules().clone();
        let limits = candidate::key::Limits::default();
        let micro = execution.with_config(|base| {
            let fate = base.fate.unwrap();
            candidate::Config {
                identity: identity.clone(),
                profile: Arc::new(candidate::Profile {
                    contracts: ae_hyperchain::consensus_contract::Contracts {
                        owner: AccountPublicKey([0; 32]),
                        election: [0; 32],
                        staking: [0; 32],
                        rewards: [0; 32],
                    },
                    network: base.network.clone(),
                    context: fate.context.clone(),
                    order: fate.order.clone(),
                    overrides: fate.overrides.clone(),
                    diagnostic: fate.diagnostic_profile,
                    limits: base.fate_limits,
                    maximum_steps: base.maximum_fate_steps,
                    maximum_history_reads: limits.history,
                }),
                execution: candidate::Execution {
                    overlays: limits.overlay,
                    maximum_history_headers: limits.history,
                    configured_block_gas_limit: open.execution().effective_gas_limit().clone(),
                    aevm: base.aevm.cloned(),
                },
                micro_cycle_ms: rules.admission.micro_cycle_ms,
            }
        });
        let secret = Ed25519SecretKey::from_seed(&[77; 32]);
        let miner = secret.public_key();
        Self {
            identity,
            execution,
            rules,
            micro,
            keys: ae_hyperchain::signing::Keys::new([secret]),
            miner,
        }
    }
    fn key(&self, database: &ae_storage::Database) -> Block {
        let view = database.view().unwrap();
        let parent = view.status().tip.unwrap();
        let prepared = self.execution.with_config(|execution| {
            candidate::key::prepare(
                &view,
                &self.identity,
                execution,
                &self.rules,
                candidate::key::Input {
                    parent,
                    production: ae_chain::key::candidate::Input {
                        miner: self.miner,
                        beneficiary: AccountPublicKey([42; 32]),
                        calculation_time: wall_time(),
                        release_info: 0,
                    },
                },
                Default::default(),
            )
            .unwrap()
        });
        let mut header = prepared.finish(wall_time()).unwrap();
        ae_consensus::on_demand::seal(&mut header);
        Block::Key(header)
    }
    fn micro(&self, database: &ae_storage::Database, tx: &SignedTransaction<Transaction>) -> Block {
        let view = database.view().unwrap();
        let mut prepared = candidate::micro(
            &view,
            &self.micro,
            candidate::Input {
                parent: view.status().tip.unwrap(),
                now: wall_time().into(),
                limits: Default::default(),
            },
        )
        .unwrap();
        prepared.reader = prepared.reader.with_owned_execution(self.execution.clone());
        let applied = prepared
            .candidate
            .update::<Infallible, _, _>(std::slice::from_ref(tx), &prepared.reader)
            .unwrap();
        assert_eq!(applied.accepted, [0]);
        assert!(applied.rejected.is_empty());
        Block::Micro(
            prepared
                .candidate
                .signed::<Infallible>(&self.keys, self.miner)
                .unwrap(),
        )
    }
}

fn wall_time() -> u64 {
    u64::try_from(generator::Clock::unix_millis(&Clock)).unwrap()
}
fn logger(lab: &Lab) -> Logger {
    Logger::open(
        Settings {
            root: lab.0.join("imported-top-log"),
            level: None,
            hwm: None,
            history_layout: None,
        },
        Limits {
            console: false,
            ..Limits::default()
        },
    )
    .unwrap()
}
fn messages(log: &Log) -> Vec<String> {
    std::fs::read_to_string(log.settings().root.join(Sink::General.filename()))
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            assert_eq!(row["level"], "info");
            assert_eq!(row["sink"], Sink::General.filename());
            row["message"].as_str().unwrap().to_owned()
        })
        .collect()
}
async fn import(
    h: &node::Handle,
    database: &ae_storage::Database,
    block: &Block,
    origin: Origin,
) -> u64 {
    let reader = database.events();
    let cursor = reader.cursor();
    let old_tip = database.view().unwrap().status().tip;
    let hash = block.hash().unwrap();
    let kind = match block {
        Block::Key(_) => BlockKind::Key,
        Block::Micro(_) => BlockKind::Micro,
    };
    let wire = block.encode().unwrap();
    let now = ae_consensus::headers::timestamp(&block.header());
    let importer = h.importer().unwrap();
    let ticket = match origin {
        Origin::Synced => importer.import_synced_block(wire.clone(), now),
        Origin::Received => importer.import_block(wire.clone(), now),
        _ => unreachable!(),
    }
    .unwrap();
    // Retain this one admitted receipt until its real terminal result.
    let report = within(async {
        let waiting = ticket.wait();
        tokio::pin!(waiting);
        loop {
            tokio::select! {
                result = &mut waiting => break result.unwrap(),
                _ = tokio::time::sleep(Duration::from_millis(2)) => {
                    while h.try_output().is_some() {}
                }
            }
        }
    })
    .await;
    assert_eq!(report.accepted.len(), 1);
    assert_eq!(report.accepted[0].hash, hash);
    let ae_sync::chain::Outcome::Committed { revision } = &report.accepted[0].outcome else {
        panic!("new imported block must commit: {report:?}")
    };
    let revision = *revision;
    let view = database.view().unwrap();
    assert_eq!(view.status().revision, revision);
    assert_eq!(view.status().tip, Some(hash));
    assert_eq!(view.require_block(hash).unwrap().encode().unwrap(), wire);
    let batch = reader.after(&cursor, 8).unwrap();
    assert_eq!(batch.records.len(), 1);
    assert_eq!(batch.cursor.revision(), revision);
    let event = &batch.records[0];
    assert_eq!(event.change().old_tip, old_tip);
    assert_eq!(event.change().new_tip, hash);
    assert_eq!(event.context().origin, origin);
    let info = event.context().block.unwrap();
    assert_eq!((info.hash, info.kind), (hash, kind));
    assert_eq!(Some(info.previous), old_tip);
    assert_eq!(info.height, block.header().common().height);
    assert_eq!(
        event
            .effects()
            .filter(|effect| matches!(effect, Effect::TopChanged(top) if *top == info))
            .count(),
        1
    );
    assert_eq!(
        event
            .effects()
            .filter(|effect| matches!(effect, Effect::BlockCreated(_)))
            .count(),
        0
    );
    assert_eq!(
        event
            .effects()
            .filter(|effect| matches!(effect, Effect::BlockToPublish { block, origin: Propagation::Received } if *block == info))
            .count(),
        usize::from(origin == Origin::Received)
    );
    assert_eq!(event.body().is_some(), origin == Origin::Received);
    revision
}

#[tokio::test]
async fn synced_and_received_canonical_tops_reset_development_deadlines_and_log_actual_blocks() {
    for origin in [Origin::Synced, Origin::Received] {
        let lab = Lab::new();
        let clock = ManualClock::new();
        let mut prepared = prepared(
            &lab,
            false,
            json!({"keyblock_interval":10,"microblock_interval":20,"auto_emit_microblocks":false}),
            clock.clone(),
        );
        let tx = transfer_with_nonce(prepared.configured(), 1);
        let database = prepared.configured().chain().database().clone();
        let candidates = Candidates::new(&prepared);
        let owner = logger(&lab);
        let log = owner.handle();
        prepared.configure_development_logging(Some(log.clone()));
        let running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let e = h.development_emitter().unwrap();
        observe(&h, &e, |s| s.completed_commands == 1 && s.top_events == 1).await;
        // Arm the micro timer too, through an actual empty command/commit.
        let Reply::Command(done) = reply(&h, e.emit_microblock().unwrap()).await else {
            panic!("actual micro receipt")
        };
        assert!(done.result.as_ref().unwrap().command.result.is_ok());
        drop(done);
        observe(&h, &e, |s| {
            s.completed_commands == 2
                && s.top_events == 2
                && s.key_deadline == Some(clock.base + Duration::from_secs(10))
                && s.micro_deadline == Some(clock.base + Duration::from_secs(20))
        })
        .await;
        assert_eq!(height(&database), 1);

        clock.advance(2);
        let key = candidates.key(&database);
        let key_revision = import(&h, &database, &key, origin).await;
        observe(&h, &e, |s| {
            s.revision == Some(key_revision)
                && s.top_events == 3
                && s.key_deadline == Some(clock.base + Duration::from_secs(12))
                && s.micro_deadline == Some(clock.base + Duration::from_secs(20))
        })
        .await;
        assert_eq!(height(&database), 2);

        clock.advance(2);
        let micro = candidates.micro(&database, &tx);
        let micro_revision = import(&h, &database, &micro, origin).await;
        observe(&h, &e, |s| {
            s.revision == Some(micro_revision)
                && s.top_events == 4
                && s.key_deadline == Some(clock.base + Duration::from_secs(12))
                && s.micro_deadline == Some(clock.base + Duration::from_secs(24))
        })
        .await;
        {
            let view = database.view().unwrap();
            let hash = micro.hash().unwrap();
            assert_eq!(view.location(tx.hash()).unwrap(), Some(hash));
            assert_eq!(
                view.transaction(tx.hash()).unwrap().unwrap().encode(),
                tx.encode()
            );
            let Block::Micro(stored) = view.require_block(hash).unwrap() else {
                panic!("actual imported micro")
            };
            assert_eq!(stored.transactions.len(), 1);
            assert_eq!(stored.transactions[0].encode(), tx.encode());
        }
        let status = e.status();
        assert_eq!(
            (status.admitted_commands, status.completed_commands),
            (2, 2)
        );
        assert_eq!(status.bootstrap_commands, 1);
        assert_eq!(
            (
                status.timer_commands,
                status.transaction_commands,
                status.pool_events
            ),
            (0, 0, 0)
        );
        within(log.flush()).await.unwrap();
        assert_eq!(
            messages(&log),
            [
                "New key block - height: 1",
                "New micro block - height: 1, 0 txs",
                "New key block - height: 2",
                "New micro block - height: 2, 1 txs",
            ]
        );

        // The original key deadline (10) has passed, but the imported key
        // reset it to 12. The owner consumes at most one control per active
        // loop. Two sequential acknowledgements force a fresh timer-delivery
        // pass after this advance, even if the first read meets an older pass.
        clock.advance(7);
        for _ in 0..2 {
            assert!(matches!(
                reply(&h, e.settings().unwrap()).await,
                Reply::Settings(_)
            ));
        }
        assert_eq!(
            database.view().unwrap().status().tip,
            Some(micro.hash().unwrap())
        );
        assert_eq!(e.status().admitted_commands, 2);
        clock.advance(1);
        observe(&h, &e, |s| {
            s.completed_commands == 3
                && s.top_events == 5
                && s.key_deadline == Some(clock.base + Duration::from_secs(22))
                && s.micro_deadline == Some(clock.base + Duration::from_secs(24))
        })
        .await;
        assert_eq!(height(&database), 3);
        let status = e.status();
        assert_eq!((status.admitted_commands, status.timer_commands), (3, 1));
        assert_eq!(
            (
                status.transaction_commands,
                status.enable_commands,
                status.pool_peeks
            ),
            (0, 0, 0)
        );
        close(running, e).await;
        let done = within(owner.shutdown()).await.unwrap();
        assert!(done.joined && done.failure.is_none());
        assert_eq!((done.accepted, done.written), (5, 5));
        assert_eq!(
            messages(&log),
            [
                "New key block - height: 1",
                "New micro block - height: 1, 0 txs",
                "New key block - height: 2",
                "New micro block - height: 2, 1 txs",
                "New key block - height: 3",
            ]
        );
    }
}
