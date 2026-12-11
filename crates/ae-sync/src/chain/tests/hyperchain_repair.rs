use super::{HC_NOW, fixture};
use ae_chain::repository::hyperchain::inputs::{Captured, InputError};
use ae_chain::{
    block::Block,
    repository::{self as repo, Read, repair},
};
use ae_hyperchain::{
    block::State,
    parent_cache::{Cache, ChildTop, Config},
};
use ae_types::Hash256;
use std::sync::Arc;

fn seed(node: &fixture::Node) {
    let (mut state, mut host) = (State::default(), fixture::Parent::default());
    for (i, block) in node.blocks().iter().enumerate() {
        let update = repo::prepare_hyperchain(
            &node.db.view().unwrap(),
            block,
            &node.config,
            HC_NOW,
            &mut state,
            &mut host,
        )
        .unwrap();
        node.db.commit(update).unwrap();
        node.check(i);
    }
}
fn inputs<S: Read>(view: &repo::View<S>, entropy: bool) -> Captured<S> {
    let cache = Cache::new(
        Config {
            child_start_height: 0.into(),
            max_size: 20.into(),
            retry_interval: 1000.into(),
            finality: 0.into(),
        },
        ChildTop {
            height: 0.into(),
            hash: view.identity().genesis,
        },
    );
    let mut inputs = Captured::new(
        view.clone(),
        Arc::new(cache),
        Default::default(),
        1.into(),
        5.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    inputs.require_entropy();
    if entropy {
        for height in [1, 6, 11, 16] {
            inputs
                .capture_entropy(
                    height.into(),
                    Some(fixture::parents::parent(height, height + 1000)),
                )
                .unwrap();
        }
    }
    inputs
}
fn prepare<S: Read>(
    node: &fixture::Node,
    view: &repo::View<S>,
    target: Hash256,
    entropy: bool,
) -> Result<repair::Plan, repair::hyperchain::Failure<S>> {
    let mut host = inputs(view, entropy);
    let mut config = node.config.clone();
    // Stored execution is independent of the current incoming-header clock.
    config.rules.now_ms = 0;
    config.rules.micro_cycle_ms = u64::MAX;
    for _ in 0..16 {
        let result = repair::hyperchain::prepare(view, target, &config, &host, Default::default());
        assert!(host.effects().entries().is_empty());
        let missing = match &result {
            Err(repair::hyperchain::Failure::Execution(error)) => match error.host_error() {
                Some(InputError::PinNotCaptured(hash)) => Some(hash.clone()),
                _ => None,
            },
            _ => None,
        };
        if let Some(hash) = missing {
            // The immutable native fixture's parent provider returns no pin.
            host.capture_pin(hash, None).unwrap();
        } else {
            return result;
        }
    }
    panic!("bounded fixture pin capture");
}

#[test]
fn historical_native_chains_repair_key_micro_and_eoe_without_publication() {
    let mut repaired = [0usize; 3];
    for profile in ["profile", "repeat_profile"] {
        for index in 0..7 {
            let mut node = fixture::Node::from_profile(&fixture::DATA, index, profile);
            seed(&node);
            let blocks = node.blocks();
            let initial = node.db.view().unwrap();
            let status = initial.status();
            let bytes = initial.source().prefix(&[], 100_000).unwrap();
            let checkpoint = initial.hyperchain_checkpoint().unwrap();
            let chain_events = format!("{:?}", node.db.events().info());
            let gc_events = format!("{:?}", node.db.gc_events().info());
            drop(initial);
            for block in &blocks {
                let target = block.hash().unwrap();
                let (plan, record) = {
                    let view = node.db.view().unwrap();
                    let record = view.require_record(target).unwrap();
                    let plan = prepare(&node, &view, target, true).unwrap();
                    assert_eq!(plan.record_after(), &record);
                    (plan, record)
                };
                let receipt = Arc::get_mut(&mut node.db)
                    .unwrap()
                    .commit_repair(plan)
                    .unwrap();
                assert_eq!(receipt.status, status);
                assert_eq!(receipt.roots, record.roots);
                repaired[match block {
                    Block::Micro(_) => 0,
                    Block::Key(key) if key.end_of_epoch => 2,
                    Block::Key(_) => 1,
                }] += 1;
            }
            let final_view = node.db.view().unwrap();
            assert_eq!(final_view.status(), status);
            assert_eq!(final_view.source().prefix(&[], 100_000).unwrap(), bytes);
            assert_eq!(final_view.hyperchain_checkpoint().unwrap(), checkpoint);
            assert_eq!(format!("{:?}", node.db.events().info()), chain_events);
            assert_eq!(format!("{:?}", node.db.gc_events().info()), gc_events);
            final_view.verify_tip().unwrap();
        }
    }
    assert_eq!(repaired.iter().sum::<usize>(), 182);
    assert!(repaired.iter().all(|count| *count > 0), "{repaired:?}");
}

#[test]
fn repair_requires_captured_historical_entropy_and_same_child_snapshot() {
    let node = fixture::Node::new(0);
    seed(&node);
    let blocks = node.blocks();
    let target = blocks
        .iter()
        .rev()
        .find(|block| matches!(block, Block::Key(key) if key.end_of_epoch))
        .unwrap()
        .hash()
        .unwrap();
    let before = node.db.view().unwrap();
    let bytes = before.source().prefix(&[], 100_000).unwrap();
    let error = prepare(&node, &before, target, false).unwrap_err();
    assert!(
        matches!(error, repair::hyperchain::Failure::Execution(error)
        if matches!(error.host_error(), Some(InputError::EntropyNotCaptured(_))))
    );
    let host = inputs(&before, true);
    node.db
        .update_resilience(
            ae_chain::resilience::Event::Synced,
            ae_chain::resilience::Config::default(),
        )
        .unwrap();
    let after = node.db.view().unwrap();
    assert!(after.resilience().generation > before.resilience().generation);
    assert_eq!(after.status(), before.status());
    assert!(matches!(
        repair::hyperchain::prepare(&after, target, &node.config, &host, Default::default()),
        Err(repair::hyperchain::Failure::Repository(
            repo::Error::Identity
        ))
    ));
    assert_eq!(before.source().prefix(&[], 100_000).unwrap(), bytes);
    assert!(host.effects().entries().is_empty());
}

#[derive(Debug, Clone)]
struct Altered<S> {
    source: S,
    rows: std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
}
impl<S: Read> ae_trie::NodeReader for Altered<S> {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        self.source.node(hash)
    }
}
impl<S: Read> Read for Altered<S> {
    fn source_id(&self) -> u64 {
        self.source.source_id()
    }
    fn resilience(&self) -> ae_chain::resilience::Snapshot {
        self.source.resilience()
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        match self.rows.get(key) {
            Some(value) => Ok(Some(value.clone())),
            None => self.source.get(key),
        }
    }
    fn prefix(&self, prefix: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        let mut rows: std::collections::BTreeMap<_, _> =
            self.source.prefix(prefix, limit)?.into_iter().collect();
        rows.extend(
            self.rows
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        if rows.len() > limit {
            Err(repo::Error::ResourceLimit)
        } else {
            Ok(rows.into_iter().collect())
        }
    }
    fn range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        let mut rows: std::collections::BTreeMap<_, _> =
            self.source.range(start, end, limit)?.into_iter().collect();
        rows.extend(
            self.rows
                .range(start.to_vec()..end.to_vec())
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        if rows.len() > limit {
            Err(repo::Error::ResourceLimit)
        } else {
            Ok(rows.into_iter().collect())
        }
    }
    fn visit_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: usize,
        visit: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        for (key, value) in self.range(start, end, limit)? {
            visit(&key, &value)?;
        }
        Ok(())
    }
}

#[test]
fn hc_key_repair_rebuilds_target_roots_from_parent_below_retained_floor() {
    let node = fixture::Node::new(0);
    seed(&node);
    let original = node.db.view().unwrap();
    let target = original.canonical_key(5).unwrap().unwrap();
    let parent = Hash256(
        original
            .require_header(target)
            .unwrap()
            .common()
            .previous_hash,
    );
    assert!(
        matches!(original.require_header(parent).unwrap(), ae_codec::headers::Header::Key(key) if key.common.height == 4)
    );
    let expected = original.require_record(target).unwrap();
    let mut damaged = expected.clone();
    damaged.roots.state.accounts = Some(Hash256([77; 32]));
    damaged.roots.names = Some(Hash256([78; 32]));
    assert_ne!(damaged.roots, expected.roots);
    let mut retention = original.retention().unwrap();
    retention.epoch = 1;
    retention.phase = repo::retention::Phase::Complete;
    retention.height = 5;
    retention.floors = [5; 8];
    let rows = std::collections::BTreeMap::from([
        (repo::key(repo::RECORDS, target.0), damaged.encode()),
        (repo::GC_STATE.to_vec(), retention.encode()),
    ]);
    let view = repo::View::load_with_config(
        Altered {
            source: original.source().clone(),
            rows,
        },
        original.config().clone(),
    )
    .unwrap();
    assert!(matches!(
        view.trees(parent, Default::default()),
        Err(repo::Error::Pruned {
            height: 4,
            floor: 5
        })
    ));
    let plan = prepare(&node, &view, target, true).unwrap();
    plan.validate_against(&view).unwrap();
    assert_eq!(plan.record_after(), &expected);
    assert_eq!(view.require_record(target).unwrap(), damaged);
    assert_eq!(view.retention().unwrap(), retention);
    assert!(
        plan.writes()
            .keys()
            .all(|key| key.first() == Some(&repo::NODES)
                || *key == repo::key(repo::RECORDS, target.0))
    );
}
