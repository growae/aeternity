use super::*;
use crate::chain::hyperchain::{self as hc, scoped};
use std::sync::atomic::AtomicUsize;

type HcConfig = ae_storage::hyperchain::Config<Otp26>;

#[derive(Clone)]
struct ScopedInputs(fixture::Inputs);
impl scoped::ParentInputs for ScopedInputs {
    type State = fixture::Parent;
    type Error = &'static str;
    type HostError = ();
    type Host<'db> = fixture::Parent;
    fn check(&self) -> Result<(), Self::Error> {
        Ok(())
    }
    fn capture<'db>(
        &self,
        view: &repository::View<ae_storage::Snapshot<'db>>,
        _: &Block,
        _: &Self::State,
    ) -> Result<Self::Host<'db>, Self::Error> {
        hc::ParentInputs::capture(&self.0, view)
    }
    fn detach(host: Self::Host<'_>) -> Self::State {
        host
    }
}
#[derive(Debug, PartialEq, Eq)]
struct Durable {
    status: repository::Status,
    record: repository::Record,
    checkpoint: repository::hyperchain::journal::Checkpoint,
    event: Option<repository::hyperchain::journal::Record>,
}
fn durable(db: &Database) -> Durable {
    let view = db.view().unwrap();
    let status = view.status();
    Durable {
        status,
        record: view.require_record(status.tip.unwrap()).unwrap(),
        checkpoint: view.hyperchain_checkpoint().unwrap(),
        event: view.hyperchain_event(status.revision).unwrap(),
    }
}
fn commit(db: &Database, config: &HcConfig, block: &Block) {
    let view = db.view().unwrap();
    let mut state = view.hyperchain_checkpoint().unwrap().state;
    let mut host = fixture::Parent::default();
    let update =
        repository::prepare_hyperchain(&view, block, config, HC_NOW, &mut state, &mut host)
            .unwrap();
    db.commit(update).unwrap();
}
fn setup(
    key: bool,
    scoped: bool,
    conflicts: usize,
) -> (fixture::Node, Importer, fixture::Inputs, Block) {
    let node = fixture::Node::new(0);
    let blocks = node.blocks();
    if key {
        commit(&node.db, &node.config, &blocks[0]);
    }
    let block = blocks[usize::from(key)].clone();
    let inputs = fixture::Inputs::default();
    let config = Config {
        conflicts,
        ..Default::default()
    };
    let importer = if scoped {
        Importer::new_hyperchain_scoped(
            node.db.clone(),
            node.config.clone(),
            ScopedInputs(inputs.clone()),
            config,
        )
        .unwrap()
        .0
    } else {
        importer(&node, inputs.clone(), config)
    };
    (node, importer, inputs, block)
}
fn before_engine(importer: &mut Importer, action: impl FnOnce() + Send + 'static) {
    let context = Arc::get_mut(&mut importer.context).unwrap();
    let strategy::Strategy::Hyperchain(hc) = &mut context.strategy else {
        panic!()
    };
    let inner = std::mem::replace(&mut hc.engine, Box::new(Empty));
    hc.engine = Box::new(BeforeInsert {
        inner,
        action: Mutex::new(Some(Box::new(action))),
    });
}
fn concurrent_commit(
    node: &fixture::Node,
    block: &Block,
    writes: &Arc<AtomicUsize>,
    observed: &Arc<Mutex<Option<Durable>>>,
) -> impl FnOnce() + Send + 'static {
    let (db, config, block, writes, observed) = (
        node.db.clone(),
        node.config.clone(),
        block.clone(),
        writes.clone(),
        observed.clone(),
    );
    move || {
        // A real second writer commits while the import worker is between its
        // reads. No mocked Conflict or fabricated publication is returned.
        std::thread::spawn(move || {
            commit(&db, &config, &block);
            writes.fetch_add(1, Ordering::SeqCst);
            *observed.lock().unwrap() = Some(durable(&db));
        })
        .join()
        .unwrap();
    }
}
fn stale(failure: Failure) {
    assert_eq!(failure.error, Error::Stale);
    assert!(failure.progress.unwrap().accepted.is_empty());
}

#[tokio::test]
async fn strict_hc_micro_and_key_accept_current_parent_and_reject_mismatch_or_stale_duplicate() {
    for scoped in [false, true] {
        for key in [false, true] {
            let (node, importer, inputs, block) = setup(key, scoped, 1);
            let before = durable(&node.db);
            let parent = Hash256(block.header().common().previous_hash);
            let captures = inputs.reads.lock().unwrap().len();
            stale(
                within(
                    importer
                        .import_created_block_at(block.encode().unwrap(), HC_NOW, Hash256([93; 32]))
                        .unwrap()
                        .wait(),
                )
                .await
                .unwrap_err(),
            );
            assert_eq!(inputs.reads.lock().unwrap().len(), captures);
            assert_eq!(durable(&node.db), before);
            let report = within(
                importer
                    .import_created_block_at(block.encode().unwrap(), HC_NOW, parent)
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
            assert_eq!(report.accepted.len(), 1);
            assert_eq!(report.accepted[0].hash, block.hash().unwrap());
            assert_eq!(
                report.accepted[0].outcome,
                Outcome::Committed {
                    revision: before.status.revision + 1
                }
            );
            node.check(usize::from(key));
            assert_eq!(inputs.reads.lock().unwrap().len(), captures + 1);
            let accepted = durable(&node.db);
            assert_eq!(
                accepted.event.as_ref().unwrap().context.origin,
                ae_chain::publication::Origin::Created
            );
            stale(
                within(
                    importer
                        .import_created_block_at(block.encode().unwrap(), HC_NOW, parent)
                        .unwrap()
                        .wait(),
                )
                .await
                .unwrap_err(),
            );
            let duplicate = within(
                importer
                    .import_created_block(block.encode().unwrap(), HC_NOW)
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
            assert_eq!(duplicate.accepted[0].outcome, Outcome::Present);
            assert_eq!(inputs.reads.lock().unwrap().len(), captures + 1);
            assert_eq!(durable(&node.db), accepted);
            assert!(!importer.recovery_required());
            importer.stop();
            importer.join().await;
        }
    }
}

#[tokio::test]
async fn strict_hc_rechecks_engine_snapshot_before_capturing_parent_inputs() {
    for scoped in [false, true] {
        for key in [false, true] {
            for strict in [false, true] {
                let (node, mut importer, inputs, block) = setup(key, scoped, 1);
                let before = durable(&node.db);
                let captures = inputs.reads.lock().unwrap().len();
                let writes = Arc::new(AtomicUsize::new(0));
                let observed = Arc::new(Mutex::new(None));
                before_engine(
                    &mut importer,
                    concurrent_commit(&node, &block, &writes, &observed),
                );
                let ticket = if strict {
                    importer.import_created_block_at(
                        block.encode().unwrap(),
                        HC_NOW,
                        Hash256(block.header().common().previous_hash),
                    )
                } else {
                    importer.import_created_block(block.encode().unwrap(), HC_NOW)
                }
                .unwrap();
                let result = within(ticket.wait()).await;
                if strict {
                    stale(result.unwrap_err());
                } else {
                    assert_eq!(result.unwrap().accepted[0].outcome, Outcome::Present);
                }
                assert_eq!(writes.load(Ordering::SeqCst), 1);
                assert_eq!(
                    inputs.reads.lock().unwrap().len(),
                    captures + usize::from(!strict)
                );
                let current = durable(&node.db);
                assert_eq!(current.status.revision, before.status.revision + 1);
                assert_eq!(Some(&current), observed.lock().unwrap().as_ref());
                node.check(usize::from(key));
                assert!(!importer.recovery_required());
                importer.stop();
                importer.join().await;
            }
        }
    }
}

#[tokio::test]
async fn strict_hc_rechecks_parent_after_real_commit_conflict_and_unrestricted_returns_present() {
    for scoped in [false, true] {
        for key in [false, true] {
            for strict in [false, true] {
                let (node, importer, inputs, block) = setup(key, scoped, 1);
                let before = durable(&node.db);
                let captures = inputs.reads.lock().unwrap().len();
                let writes = Arc::new(AtomicUsize::new(0));
                let observed = Arc::new(Mutex::new(None));
                inputs.hook(concurrent_commit(&node, &block, &writes, &observed));
                let ticket = if strict {
                    importer.import_created_block_at(
                        block.encode().unwrap(),
                        HC_NOW,
                        Hash256(block.header().common().previous_hash),
                    )
                } else {
                    importer.import_created_block(block.encode().unwrap(), HC_NOW)
                }
                .unwrap();
                let result = within(ticket.wait()).await;
                if strict {
                    stale(result.unwrap_err());
                } else {
                    assert_eq!(result.unwrap().accepted[0].outcome, Outcome::Present);
                }
                assert_eq!(writes.load(Ordering::SeqCst), 1);
                let reads = inputs.reads.lock().unwrap().clone();
                assert_eq!(reads.len(), captures + 1);
                assert_eq!(reads[captures].0, before.status.revision);
                let current = durable(&node.db);
                assert_eq!(current.status.revision, before.status.revision + 1);
                assert_eq!(Some(&current), observed.lock().unwrap().as_ref());
                node.check(usize::from(key));
                assert!(!importer.recovery_required());
                importer.stop();
                importer.join().await;
            }
        }
    }
}

#[tokio::test]
async fn strict_hc_policy_conflict_retries_same_parent_with_fresh_capture_and_one_publication() {
    for scoped in [false, true] {
        for key in [false, true] {
            let (node, importer, inputs, block) = setup(key, scoped, 1);
            let before = durable(&node.db);
            let captures = inputs.reads.lock().unwrap().len();
            let generation = node.db.view().unwrap().resilience().generation;
            let db = node.db.clone();
            inputs.hook(move || {
                std::thread::spawn(move || {
                    db.update_resilience(
                        ae_chain::resilience::Event::Start,
                        ae_chain::resilience::Config {
                            depth: 1,
                            from_start: true,
                        },
                    )
                    .unwrap();
                })
                .join()
                .unwrap();
            });
            let report = within(
                importer
                    .import_created_block_at(
                        block.encode().unwrap(),
                        HC_NOW,
                        Hash256(block.header().common().previous_hash),
                    )
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
            assert_eq!(report.accepted.len(), 1);
            assert_eq!(
                report.accepted[0].outcome,
                Outcome::Committed {
                    revision: before.status.revision + 1
                }
            );
            let reads = inputs.reads.lock().unwrap().clone();
            assert_eq!(reads.len(), captures + 2);
            assert_eq!(reads[captures], (before.status.revision, generation));
            assert_eq!(
                reads[captures + 1],
                (before.status.revision, generation + 1)
            );
            assert_eq!(
                durable(&node.db).status.revision,
                before.status.revision + 1
            );
            node.check(usize::from(key));
            assert!(!importer.recovery_required());
            importer.stop();
            importer.join().await;
        }
    }
}
