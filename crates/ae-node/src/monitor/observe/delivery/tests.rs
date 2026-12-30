use super::*;
use crate::monitor::ttl::Queue;
use ae_protocol::{Activation, ConsensusAlgorithm, NetworkProfile, Protocol};
use ae_trie::NodeReader;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Default)]
struct Reads {
    values: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    fail: Arc<Mutex<Option<Vec<u8>>>>,
    failures: Arc<Mutex<usize>>,
    reads: Arc<Mutex<BTreeMap<Vec<u8>, usize>>>,
}
impl Reads {
    fn fail_once(&self, key: Vec<u8>) {
        assert!(self.fail.lock().unwrap().replace(key).is_none());
    }
}
impl NodeReader for Reads {
    fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        Ok(None)
    }
}
impl repo::Read for Reads {
    fn source_id(&self) -> u64 {
        41
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        *self.reads.lock().unwrap().entry(key.to_vec()).or_default() += 1;
        let mut failure = self.fail.lock().unwrap();
        if failure.as_deref() == Some(key) {
            failure.take();
            *self.failures.lock().unwrap() += 1;
            return Err(repo::Error::Backend(
                "one unavailable repository read".into(),
            ));
        }
        Ok(self.values.get(key).cloned())
    }
    fn prefix(&self, prefix: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        let entries: Vec<_> = self
            .values
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if entries.len() > limit {
            Err(repo::Error::ResourceLimit)
        } else {
            Ok(entries)
        }
    }
    fn range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        let entries: Vec<_> = self
            .values
            .range(start.to_vec()..end.to_vec())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if entries.len() > limit {
            Err(repo::Error::ResourceLimit)
        } else {
            Ok(entries)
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
fn fixture() -> (repo::View<Reads>, BTreeMap<String, Block>) {
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_monitor_generations.json"
    )))
    .unwrap();
    let config = repo::ReadConfig::default();
    let mut values = BTreeMap::new();
    let mut blocks = BTreeMap::new();
    for row in fixture["extra"]["fixture"]["blocks"].as_array().unwrap() {
        let bytes = hex::decode(row["wire"].as_str().unwrap()).unwrap();
        let block = Block::decode(&bytes, config.block()).unwrap();
        let hash = block.hash().unwrap();
        assert_eq!(hex::encode(hash.0), row["hash"]);
        assert_eq!(block.encode().unwrap(), bytes);
        // Legacy block records still use the genuine transaction-record reader.
        if let Block::Micro(micro) = &block {
            for signed in &micro.transactions {
                values.insert(
                    repo::key(repo::TRANSACTIONS, signed.hash().0),
                    ae_tx::storage::encode(signed, config.transaction_record()).unwrap(),
                );
            }
        }
        values.insert(repo::key(repo::BLOCKS, hash.0), bytes);
        let mut index = block.header().common().height.to_be_bytes().to_vec();
        index.extend(hash.0);
        values.insert(repo::key(repo::HEIGHTS, index), vec![]);
        blocks.insert(row["id"].as_str().unwrap().to_owned(), block);
    }
    for id in ["key9", "key10", "key11"] {
        let block = &blocks[id];
        values.insert(
            repo::key(repo::KEYS, block.header().common().height.to_be_bytes()),
            block.hash().unwrap().0.to_vec(),
        );
    }
    let network = NetworkProfile::custom(
        b"ae_monitor_delivery".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Ceres,
        }],
    )
    .unwrap();
    values.insert(
        repo::IDENTITY.to_vec(),
        repo::Identity::for_algorithm(
            &network,
            blocks["key9"].hash().unwrap(),
            Hash256::ZERO,
            ConsensusAlgorithm::OnDemand,
        )
        .encode(),
    );
    values.insert(
        repo::STATUS.to_vec(),
        repo::Status {
            revision: 12,
            tip: Some(blocks["key11"].hash().unwrap()),
        }
        .encode(),
    );
    // These are unchanged original callback fixture blocks and supplied indexes,
    // not a claimed consensus-admitted height-jump history.
    (
        repo::View::load_with_config(
            Reads {
                values: Arc::new(values),
                ..Default::default()
            },
            config,
        )
        .unwrap(),
        blocks,
    )
}
fn public() -> AccountPublicKey {
    let mut key = [0; 32];
    key[31] = 1;
    AccountPublicKey(key)
}
fn native_queued(id: u64) -> (Hash256, ae_types::Unsigned) {
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_monitor_ttl.json"
    )))
    .unwrap();
    let row = fixture["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == id)
        .unwrap();
    let signed = ae_tx::SignedTransaction::<ae_tx::Transaction>::decode(
        &hex::decode(row["signed"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(hex::encode(signed.hash().0), row["hash"]);
    let ae_tx::TransactionLeaf::Spend(spend) = signed.transaction().leaf() else {
        unreachable!()
    };
    assert_eq!(spend.ttl().to_u64().unwrap(), row["ttl"].as_u64().unwrap());
    (signed.hash(), spend.ttl().clone())
}
#[derive(Default)]
struct Output {
    queue: Queue,
    effects: Vec<calculations::Effect>,
    generations: usize,
    expired: usize,
    confirmed: usize,
}
impl Effects for Output {
    fn emit(&mut self, effect: calculations::Effect) {
        match &effect {
            calculations::Effect::Confirm(hash) => {
                self.confirmed += usize::from(self.queue.confirm(hash))
            }
            calculations::Effect::Expire(height) => self.expired += self.queue.expire(*height),
            _ => (),
        }
        self.effects.push(effect);
    }
    fn generation_done(&mut self) {
        self.generations += 1;
    }
}
fn finish(
    delivery: &mut Delivery,
    view: &repo::View<Reads>,
    block: &Block,
    seen: &mut Vec<Hash256>,
    out: &mut Output,
) -> Result<(), Error> {
    delivery.resume(view, block, seen, public(), || Ok(100_000), |_| Ok(()), out)
}

fn is_watcher_effect(effect: &calculations::Effect) -> bool {
    matches!(
        effect,
        calculations::Effect::Metric(
            "block.propagation_time.key"
                | "block.propagation_time.micro"
                | "chain.top.difficulty"
                | "block.time_since_prev.key"
                | "block.time_since_prev.micro",
            _
        )
    )
}
fn is_statistics_effect(effect: &calculations::Effect) -> bool {
    matches!(
        effect,
        calculations::Effect::Metric(
            "gen_stats.tx.total" | "gen_stats.tx.monitoring" | "gen_stats.microblocks.total",
            _
        )
    )
}
fn lane_effects(out: &Output, lane: u8) -> Vec<&calculations::Effect> {
    out.effects
        .iter()
        .filter(|effect| {
            let actual = if is_watcher_effect(effect) {
                0
            } else if is_statistics_effect(effect) {
                1
            } else {
                2
            };
            actual == lane
        })
        .collect()
}
fn same_lane_effects(actual: &Output, baseline: &Output) {
    // Native independent workers have no global completion-order guarantee.
    // Compare exact ordered effects within each lane, not a sorted multiset.
    for lane in 0..3 {
        assert_eq!(lane_effects(actual, lane), lane_effects(baseline, lane));
    }
}

#[test]
fn repository_read_retry_preserves_top_metric_prefix_once() {
    let (view, blocks) = fixture();
    let block = &blocks["key11"];
    let hash = block.hash().unwrap();
    let mut delivery = Delivery::new(12, hash, 10, 11);
    let mut out = Output::default();
    let (expired, ttl) = native_queued(1);
    out.queue.insert(1, expired, ttl);
    let Block::Micro(micro) = &blocks["micro1"] else {
        unreachable!()
    };
    let confirmed = micro.transactions[0].hash();
    let ae_tx::TransactionLeaf::Spend(spend) = micro.transactions[0].transaction().leaf() else {
        unreachable!()
    };
    out.queue.insert(1, confirmed, spend.ttl().clone());
    let mut seen = vec![];
    let mut arm = true;
    let result = delivery.resume(
        &view,
        block,
        &mut seen,
        public(),
        || Ok(100_000),
        |query| {
            if arm && query == Query::PreviousTime {
                arm = false;
                view.source()
                    .fail_once(repo::key(repo::KEYS, 10u64.to_be_bytes()));
            }
            Ok(())
        },
        &mut out,
    );
    assert_eq!(result, Err(Error::Data("monitor chain query")));
    assert_eq!(delivery.progress.stage, Stage::PreviousTime);
    assert_eq!(*view.source().failures.lock().unwrap(), 1);
    assert_eq!(delivery.progress.watcher_stage, Stage::PreviousTime);
    assert_eq!(delivery.progress.on_chain_stage, Stage::Complete);
    assert_eq!(
        (out.generations, out.expired, out.confirmed, out.queue.len()),
        (1, 1, 1, 0)
    );
    assert_eq!(
        out.effects.iter().filter(|e| is_watcher_effect(e)).count(),
        2
    );
    let prefix = out.effects.len();
    view.source()
        .fail_once(repo::key(repo::KEYS, 10u64.to_be_bytes()));
    assert_eq!(
        finish(&mut delivery, &view, block, &mut seen, &mut out),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(out.effects.len(), prefix);
    assert_eq!((out.generations, out.expired, out.confirmed), (1, 1, 1));
    assert_eq!(*view.source().failures.lock().unwrap(), 2);
    finish(&mut delivery, &view, block, &mut seen, &mut out).unwrap();
    let mut baseline = Output::default();
    finish(
        &mut Delivery::new(12, hash, 10, 11),
        &view,
        block,
        &mut vec![],
        &mut baseline,
    )
    .unwrap();
    same_lane_effects(&out, &baseline);
    assert_eq!(out.generations, 1);
    assert_eq!(delivery.progress.stage, Stage::Complete);
}

#[test]
fn later_generation_read_failure_never_reapplies_completed_ttl_or_statistics() {
    let (view, blocks) = fixture();
    let block = &blocks["key11"];
    let hash = block.hash().unwrap();
    let mut delivery = Delivery::new(12, hash, 9, 11);
    let mut out = Output::default();
    let (expired, ttl) = native_queued(1);
    out.queue.insert(1, expired, ttl);
    let Block::Micro(micro) = &blocks["micro1"] else {
        unreachable!()
    };
    let confirmed = micro.transactions[0].hash();
    let ae_tx::TransactionLeaf::Spend(spend) = micro.transactions[0].transaction().leaf() else {
        unreachable!()
    };
    out.queue.insert(1, confirmed, spend.ttl().clone());
    let mut arm = true;
    assert_eq!(
        delivery.resume(
            &view,
            block,
            &mut vec![],
            public(),
            || Ok(100_000),
            |query| {
                if arm && query == Query::Generation(10) {
                    arm = false;
                    view.source()
                        .fail_once(repo::key(repo::KEYS, 10u64.to_be_bytes()));
                }
                Ok(())
            },
            &mut out
        ),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(delivery.progress.stage, Stage::Generation(10));
    assert_eq!(
        (out.generations, out.expired, out.confirmed, out.queue.len()),
        (1, 1, 0, 1)
    );
    let prefix = out.effects.len();
    // Model a later publication transfer using an actual decoded native TTL
    // fixture transaction. Reapplying Expire(9) would consume it prematurely.
    let (late, ttl) = native_queued(2);
    out.queue.insert(1, late, ttl);
    view.source()
        .fail_once(repo::key(repo::KEYS, 10u64.to_be_bytes()));
    assert_eq!(
        finish(&mut delivery, &view, block, &mut vec![], &mut out),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(out.effects.len(), prefix);
    assert_eq!(
        (out.generations, out.expired, out.confirmed, out.queue.len()),
        (1, 1, 0, 2)
    );
    finish(&mut delivery, &view, block, &mut vec![], &mut out).unwrap();
    assert_eq!(
        (out.generations, out.expired, out.confirmed, out.queue.len()),
        (2, 2, 1, 0)
    );
    let expire_heights: Vec<_> = out
        .effects
        .iter()
        .filter_map(|e| match e {
            calculations::Effect::Expire(height) => Some(*height),
            _ => None,
        })
        .collect();
    assert_eq!(expire_heights, [9, 10]);
    let confirm_at = out
        .effects
        .iter()
        .position(|e| *e == calculations::Effect::Confirm(confirmed))
        .unwrap();
    let expire_at = out
        .effects
        .iter()
        .position(|e| *e == calculations::Effect::Expire(10))
        .unwrap();
    assert!(confirm_at < expire_at);
    let mut baseline = Output::default();
    finish(
        &mut Delivery::new(12, hash, 9, 11),
        &view,
        block,
        &mut vec![],
        &mut baseline,
    )
    .unwrap();
    same_lane_effects(&out, &baseline);
}

#[test]
fn clock_failure_after_block_callback_does_not_repeat_fork_effects() {
    let (view, blocks) = fixture();
    let block = &blocks["key11"];
    let mut delivery = Delivery::new(12, block.hash().unwrap(), 10, 11);
    let mut seen = vec![blocks["micro_fork"].hash().unwrap()];
    let mut out = Output::default();
    assert_eq!(
        delivery.resume(
            &view,
            block,
            &mut seen,
            public(),
            || Err(Error::Data("clock")),
            |_| Ok(()),
            &mut out
        ),
        Err(Error::Data("clock"))
    );
    assert_eq!(delivery.progress.stage, Stage::TopMetrics);
    assert!(seen.is_empty());
    assert_eq!(
        &out.effects[..2],
        &[
            calculations::Effect::Metric("forks.micro.count", 1.into()),
            calculations::Effect::Metric("forks.micro.height", 1.into())
        ]
    );
    assert_eq!(delivery.progress.on_chain_stage, Stage::Complete);
    assert_eq!(out.generations, 1);
    assert!(!out.effects.iter().any(is_watcher_effect));
    let prefix = out.effects.len();
    assert_eq!(
        delivery.resume(
            &view,
            block,
            &mut seen,
            public(),
            || Err(Error::Data("clock")),
            |_| Ok(()),
            &mut out
        ),
        Err(Error::Data("clock"))
    );
    assert_eq!(out.effects.len(), prefix);
    finish(&mut delivery, &view, block, &mut seen, &mut out).unwrap();
    assert_eq!(out.generations, 1);
    assert_eq!(delivery.progress.watcher_stage, Stage::Complete);
    assert_eq!(
        out.effects
            .iter()
            .filter(|e| matches!(e, calculations::Effect::Metric("forks.micro.count", _)))
            .count(),
        1
    );
}

#[test]
fn invalid_micro_protocol_does_not_mutate_seen_before_validation() {
    let (view, blocks) = fixture();
    let mut block = blocks["micro1"].clone();
    let Block::Micro(micro) = &mut block else {
        unreachable!()
    };
    micro.header.common.version = u32::MAX;
    let mut delivery = Delivery::new(12, Hash256([73; 32]), 10, 10);
    let mut seen = vec![];
    let mut out = Output::default();
    for _ in 0..2 {
        assert_eq!(
            finish(&mut delivery, &view, &block, &mut seen, &mut out),
            Err(Error::Data("monitor protocol"))
        );
        assert_eq!(delivery.progress.stage, Stage::Block);
        assert!(seen.is_empty() && out.effects.is_empty());
    }
}

#[test]
fn pending_watcher_completes_while_generation_read_still_refuses() {
    let (view, blocks) = fixture();
    let block = &blocks["key11"];
    let hash = block.hash().unwrap();
    let mut delivery = Delivery::new(12, hash, 10, 11);
    let mut out = Output::default();
    let mut seen = vec![];
    // Both callbacks fail independently in the same pass. These are genuine
    // repository reads, armed at the existing callback boundary.
    let refuse = |query| {
        if matches!(query, Query::PreviousTime | Query::Generation(10)) {
            view.source()
                .fail_once(repo::key(repo::KEYS, 10u64.to_be_bytes()));
        }
        Ok(())
    };
    assert_eq!(
        delivery.resume(
            &view,
            block,
            &mut seen,
            public(),
            || Ok(100_000),
            refuse,
            &mut out
        ),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(*view.source().failures.lock().unwrap(), 2);
    assert_eq!(delivery.progress.watcher_stage, Stage::PreviousTime);
    assert_eq!(delivery.progress.on_chain_stage, Stage::Generation(10));
    assert_eq!(out.generations, 0);
    // Only the generation read remains unavailable; watcher must finish now.
    assert_eq!(
        delivery.resume(
            &view,
            block,
            &mut seen,
            public(),
            || Ok(100_000),
            |query| {
                if query == Query::Generation(10) {
                    view.source()
                        .fail_once(repo::key(repo::KEYS, 10u64.to_be_bytes()));
                }
                Ok(())
            },
            &mut out
        ),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(*view.source().failures.lock().unwrap(), 3);
    assert_eq!(delivery.progress.watcher_stage, Stage::Complete);
    assert_eq!(delivery.progress.stage, Stage::Generation(10));
    assert_eq!(
        out.effects.iter().filter(|e| is_watcher_effect(e)).count(),
        3
    );
    assert_eq!(out.generations, 0);
    finish(&mut delivery, &view, block, &mut seen, &mut out).unwrap();
    let mut baseline = Output::default();
    finish(
        &mut Delivery::new(12, hash, 10, 11),
        &view,
        block,
        &mut vec![],
        &mut baseline,
    )
    .unwrap();
    same_lane_effects(&out, &baseline);
    assert_eq!(out.generations, 1);
    assert_eq!(delivery.progress.stage, Stage::Complete);
}

#[test]
fn watcher_progress_marks_partial_delivery_when_block_read_refuses() {
    let (view, blocks) = fixture();
    let block = &blocks["key11"];
    let hash = block.hash().unwrap();
    let mut delivery = Delivery::new(12, hash, 10, 11);
    let fork = blocks["micro_fork"].hash().unwrap();
    let mut seen = vec![fork];
    let mut out = Output::default();
    // The on_chain fork lookup fails before any of its effects. The watcher
    // has its own successful reads; neither success erases the other's work.
    view.source()
        .fail_once(repo::key(repo::KEYS, 10u64.to_be_bytes()));
    assert_eq!(
        finish(&mut delivery, &view, block, &mut seen, &mut out),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(*view.source().failures.lock().unwrap(), 1);
    assert_eq!(delivery.progress.stage, Stage::Block);
    assert_eq!(delivery.progress.on_chain_stage, Stage::Block);
    assert_eq!(delivery.progress.watcher_stage, Stage::Complete);
    assert!(delivery.started());
    assert_eq!(seen, [fork]);
    assert_eq!(out.generations, 0);
    assert_eq!(out.effects.len(), 6);
    assert_eq!(
        out.effects.iter().filter(|e| is_watcher_effect(e)).count(),
        3
    );
    assert_eq!(
        out.effects
            .iter()
            .filter(|e| is_statistics_effect(e))
            .count(),
        3
    );
    assert_eq!(delivery.progress.statistics_stage, Stage::Complete);
    finish(&mut delivery, &view, block, &mut seen, &mut out).unwrap();
    let mut baseline = Output::default();
    finish(
        &mut Delivery::new(12, hash, 10, 11),
        &view,
        block,
        &mut vec![fork],
        &mut baseline,
    )
    .unwrap();
    same_lane_effects(&out, &baseline);
    assert_eq!(out.generations, 1);
    assert_eq!(delivery.progress.stage, Stage::Complete);
    assert!(seen.is_empty());
}

fn reads(view: &repo::View<Reads>, key: &[u8]) -> usize {
    view.source()
        .reads
        .lock()
        .unwrap()
        .get(key)
        .copied()
        .unwrap_or(0)
}

#[test]
fn successful_same_view_generation_is_shared_but_failed_reads_are_not() {
    let (view, blocks) = fixture();
    let block = &blocks["key11"];
    let hash = block.hash().unwrap();
    let key = repo::key(repo::KEYS, 10u64.to_be_bytes());
    let mut normal = Delivery::new(12, hash, 10, 11);
    let mut baseline = Output::default();
    normal
        .resume_block(&view, block, &mut vec![], &mut baseline)
        .unwrap();
    view.source().reads.lock().unwrap().clear();
    normal
        .resume_generations(&view, block, public(), true, &mut |_| Ok(()), &mut baseline)
        .unwrap();
    assert_eq!(reads(&view, &key), 1); // one successful body traversal, two callbacks
    assert_eq!(
        (
            normal.on_chain_completed,
            normal.statistics_completed,
            baseline.generations
        ),
        (1, 1, 1)
    );

    let mut delivery = Delivery::new(12, hash, 10, 11);
    let mut out = Output::default();
    delivery
        .resume_block(&view, block, &mut vec![], &mut out)
        .unwrap();
    view.source().reads.lock().unwrap().clear();
    assert_eq!(
        delivery.resume_generations(
            &view,
            block,
            public(),
            true,
            &mut |query| {
                if query == Query::Generation(10) {
                    view.source().fail_once(key.clone());
                }
                Ok(())
            },
            &mut out
        ),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(reads(&view, &key), 2); // one failed on-chain read, a distinct successful statistics read
    assert_eq!(
        (
            delivery.on_chain_completed,
            delivery.statistics_completed,
            out.generations
        ),
        (0, 1, 0)
    );
    assert_eq!(
        out.effects
            .iter()
            .filter(|e| is_statistics_effect(e))
            .count(),
        3
    );
    assert!(!out.effects.iter().any(|e| matches!(
        e,
        calculations::Effect::Confirm(_) | calculations::Effect::Expire(_)
    )));
    let prefix = out.effects.len();
    view.source().reads.lock().unwrap().clear();
    assert_eq!(
        delivery.resume_generations(
            &view,
            block,
            public(),
            true,
            &mut |query| {
                assert_eq!(query, Query::Generation(10));
                view.source().fail_once(key.clone());
                Ok(())
            },
            &mut out
        ),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(reads(&view, &key), 1);
    assert_eq!(out.effects.len(), prefix);
    delivery
        .resume_generations(&view, block, public(), true, &mut |_| Ok(()), &mut out)
        .unwrap();
    assert_eq!(out.generations, 1);
    same_lane_effects(&out, &baseline);
}

#[test]
fn diverged_statistics_cursor_refuses_actual_backend_read_then_resumes_fresh_view() {
    let (view, blocks) = fixture();
    let block = &blocks["key11"];
    let mut delivery = Delivery::new(12, block.hash().unwrap(), 9, 11);
    let mut out = Output::default();
    let (hash, ttl) = native_queued(1);
    out.queue.insert(1, hash, ttl);
    // This first refusal is deliberately a callback gate over shared successful
    // data, not a claimed statistics backend failure. On-chain advances twice.
    assert_eq!(
        delivery.resume(
            &view,
            block,
            &mut vec![],
            public(),
            || Ok(100_000),
            |query| {
                if query == Query::StatisticsGeneration(9) {
                    Err(Error::Unavailable)
                } else {
                    Ok(())
                }
            },
            &mut out
        ),
        Err(Error::Unavailable)
    );
    assert_eq!(
        (
            delivery.on_chain_completed,
            delivery.statistics_completed,
            out.generations
        ),
        (2, 0, 0)
    );
    assert_eq!(out.expired, 1);
    assert_eq!(
        out.effects
            .iter()
            .filter(|e| is_statistics_effect(e))
            .count(),
        0
    );
    let prefix = out.effects.len();
    let key = repo::key(repo::KEYS, 9u64.to_be_bytes());
    view.source().reads.lock().unwrap().clear();
    // A later resume has no shared bundle: this is a genuine independently
    // attempted repository read, failing before any statistics effect.
    assert_eq!(
        delivery.resume(
            &view,
            block,
            &mut vec![],
            public(),
            || Ok(100_000),
            |query| {
                assert_eq!(query, Query::StatisticsGeneration(9));
                view.source().fail_once(key.clone());
                Ok(())
            },
            &mut out
        ),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(reads(&view, &key), 1);
    assert_eq!(*view.source().failures.lock().unwrap(), 1);
    assert_eq!(out.effects.len(), prefix);
    assert_eq!((out.expired, out.generations), (1, 0));
    let mut values = (*view.source().values).clone();
    values.insert(
        repo::STATUS.to_vec(),
        repo::Status {
            revision: 13,
            tip: Some(block.hash().unwrap()),
        }
        .encode(),
    );
    let fresh = repo::View::load_with_config(
        Reads {
            values: Arc::new(values),
            ..view.source().clone()
        },
        view.config().clone(),
    )
    .unwrap();
    fresh.source().reads.lock().unwrap().clear();
    finish(&mut delivery, &fresh, block, &mut vec![], &mut out).unwrap();
    assert_eq!(reads(&fresh, &key), 1);
    assert_eq!(delivery.progress.resumed_snapshots, 1);
    assert_eq!(delivery.progress.last_snapshot_revision, Some(13));
    assert_eq!((out.expired, out.generations), (1, 2));
    assert_eq!(
        out.effects
            .iter()
            .filter(|e| is_statistics_effect(e))
            .count(),
        6
    );
    let mut baseline = Output::default();
    finish(
        &mut Delivery::new(12, block.hash().unwrap(), 9, 11),
        &view,
        block,
        &mut vec![],
        &mut baseline,
    )
    .unwrap();
    same_lane_effects(&out, &baseline);
    let prefix = out.effects.len();
    finish(&mut delivery, &fresh, block, &mut vec![], &mut out).unwrap();
    assert_eq!((out.effects.len(), out.generations), (prefix, 2));
}

#[test]
fn statistics_only_effects_mark_started_without_replaying_block_or_clock() {
    let (view, blocks) = fixture();
    let block = &blocks["key11"];
    let mut delivery = Delivery::new(12, block.hash().unwrap(), 10, 11);
    let mut out = Output::default();
    let fork = blocks["micro_fork"].hash().unwrap();
    let mut seen = vec![fork];
    view.source()
        .fail_once(repo::key(repo::KEYS, 10u64.to_be_bytes()));
    assert_eq!(
        delivery.resume(
            &view,
            block,
            &mut seen,
            public(),
            || Err(Error::Data("clock")),
            |_| Ok(()),
            &mut out
        ),
        Err(Error::Data("monitor chain query"))
    );
    assert_eq!(delivery.progress.on_chain_stage, Stage::Block);
    assert_eq!(delivery.progress.watcher_stage, Stage::TopMetrics);
    assert_eq!(delivery.progress.statistics_stage, Stage::Complete);
    assert_eq!(out.effects.len(), 3);
    assert!(out.effects.iter().all(is_statistics_effect));
    assert_eq!(out.generations, 0);
    assert_eq!(seen, [fork]);
    assert!(delivery.started());
    finish(&mut delivery, &view, block, &mut seen, &mut out).unwrap();
    assert_eq!(out.generations, 1);
    assert_eq!(
        out.effects
            .iter()
            .filter(|e| is_statistics_effect(e))
            .count(),
        3
    );
}

#[test]
fn ignored_or_zero_generation_statistics_are_not_progress_but_empty_pos_key_is() {
    let (view, blocks) = fixture();
    for (block, from, height) in [(&blocks["key11"], 11, 11), (&blocks["micro_empty"], 10, 10)] {
        let mut delivery = Delivery::new(12, block.hash().unwrap(), from, height);
        let mut out = Output::default();
        // Isolate only the statistics callback while the other callbacks have
        // not run. Neither native zero-generation nor non-key notifications emit.
        delivery
            .resume_generations(
                &view,
                block,
                public(),
                false,
                &mut |_| panic!("no generation read"),
                &mut out,
            )
            .unwrap();
        assert_eq!(delivery.progress.statistics_stage, Stage::Complete);
        assert_eq!((delivery.statistics_completed, out.generations), (0, 0));
        assert!(!delivery.started());
        assert!(out.effects.is_empty());
    }
    let mut values = (*view.source().values).clone();
    let network = NetworkProfile::custom(
        b"ae_monitor_delivery".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Ceres,
        }],
    )
    .unwrap();
    values.insert(
        repo::IDENTITY.to_vec(),
        repo::Identity::for_algorithm(
            &network,
            blocks["key9"].hash().unwrap(),
            Hash256::ZERO,
            ConsensusAlgorithm::Hyperchain,
        )
        .encode(),
    );
    let pos = repo::View::load_with_config(
        Reads {
            values: Arc::new(values),
            ..Default::default()
        },
        repo::ReadConfig {
            mode: HeaderMode::Hyperchain,
            ..Default::default()
        },
    )
    .unwrap();
    // Unchanged original pos_empty callback input, not an admitted HC history.
    let block = &blocks["key11_empty"];
    assert_eq!(calculations::pos_previous_micro(&block.header()), None);
    let mut delivery = Delivery::new(12, block.hash().unwrap(), 10, 11);
    let mut out = Output::default();
    delivery
        .resume_generations(&pos, block, public(), false, &mut |_| Ok(()), &mut out)
        .unwrap();
    assert_eq!(delivery.statistics_completed, 1);
    assert!(delivery.started());
    assert_eq!(out.generations, 0);
    assert_eq!(
        out.effects,
        vec![
            calculations::Effect::Metric("gen_stats.tx.total", 0.into()),
            calculations::Effect::Metric("gen_stats.tx.monitoring", 0.into()),
            calculations::Effect::Metric("gen_stats.microblocks.total", 0.into()),
        ]
    );
    // Completing the separate on-chain callback acknowledges this one ordinal.
    delivery
        .resume_generations(&pos, block, public(), true, &mut |_| Ok(()), &mut out)
        .unwrap();
    assert_eq!(out.generations, 1);
    assert_eq!(out.effects.last(), Some(&calculations::Effect::Expire(10)));
}

// Cross-event scheduling uses the same original decoded callback fixtures and
// real repository encodings/read paths. These supplied journal records are not
// consensus-admitted chain evidence; the runtime tests below that boundary use
// actual commits and owned receipts instead.
use crate::monitor::observe::window::{WINDOW_CAPACITY, WORK_QUANTUM, Window, Work};

fn journal_view(ids: &[&str]) -> (repo::View<Reads>, BTreeMap<String, Block>) {
    let (view, blocks) = fixture();
    let mut values = (*view.source().values).clone();
    let mut previous = blocks["key9"].hash().unwrap();
    for (i, id) in ids.iter().enumerate() {
        let hash = blocks[*id].hash().unwrap();
        let change = repo::Change {
            revision: i as u64 + 1,
            inserted: Some(hash),
            removed: vec![],
            discarded: vec![],
            old_tip: Some(previous),
            new_tip: hash,
            ancestor: Some(previous),
            detached: vec![],
            attached: vec![hash],
            requeue: vec![],
            confirm: vec![],
        };
        assert_eq!(repo::Change::decode(&change.encode()).unwrap(), change);
        values.insert(
            repo::key(repo::EVENTS, change.revision.to_be_bytes()),
            change.encode(),
        );
        previous = hash;
    }
    values.insert(
        repo::STATUS.to_vec(),
        repo::Status {
            revision: ids.len() as u64,
            tip: Some(previous),
        }
        .encode(),
    );
    (
        repo::View::load_with_config(
            Reads {
                values: Arc::new(values),
                ..view.source().clone()
            },
            view.config().clone(),
        )
        .unwrap(),
        blocks,
    )
}
struct Observing {
    window: Window,
    revision: Option<u64>,
    height: Option<u64>,
    seen: Vec<Hash256>,
    output: Output,
}
impl Default for Observing {
    fn default() -> Self {
        Self {
            window: Window::default(),
            revision: Some(0),
            height: Some(9),
            seen: vec![],
            output: Output::default(),
        }
    }
}
impl Observing {
    fn poll(
        &mut self,
        view: &repo::View<Reads>,
        mut query: impl FnMut(Query) -> Result<(), Error>,
        budget: usize,
    ) -> super::super::window::Outcome {
        self.window.poll_with_budget(
            view,
            &mut self.revision,
            &mut self.height,
            &mut self.seen,
            public(),
            &mut || Ok(100_000),
            &mut query,
            &mut self.output,
            budget,
        )
    }
    fn finish(&mut self, view: &repo::View<Reads>) {
        for _ in 0..64 {
            assert!(self.poll(view, |_| Ok(()), WORK_QUANTUM).error.is_none());
            assert!(self.window.status(self.revision).last_work_units <= WORK_QUANTUM);
            if self.window.status(self.revision).work == Work::Idle {
                return;
            }
        }
        panic!("bounded fixture did not drain");
    }
}

// A synthetic canonical key range, exposed to the monitor by one tip event.
// Exercise repository codecs and the real per-poll scheduler without mining.
#[test]
fn long_pow_jump_drains_both_generation_cursors_and_retries_only_the_last_statistic() {
    const FROM: u64 = 11;
    const END: u64 = FROM + 4097;
    let (initial, blocks) = journal_view(&["key11"]);
    let Block::Key(template) = &blocks["key11"] else {
        unreachable!()
    };
    let event = repo::key(repo::EVENTS, 1u64.to_be_bytes());
    let view = revised_view(&initial, |values| {
        let mut change = repo::Change::decode(&values[&event]).unwrap();
        let mut previous = blocks["key11"].hash().unwrap();
        change.old_tip = Some(previous);
        change.ancestor = Some(previous);
        change.attached.clear();
        for height in FROM + 1..=END {
            let mut key = template.clone();
            key.common.height = height;
            key.common.previous_hash = previous.0;
            key.common.previous_key_hash = previous.0;
            key.time += height - FROM;
            let block = Block::Key(key);
            previous = block.hash().unwrap();
            values.insert(repo::key(repo::BLOCKS, previous.0), block.encode().unwrap());
            values.insert(
                repo::key(repo::KEYS, height.to_be_bytes()),
                previous.0.to_vec(),
            );
            let mut index = height.to_be_bytes().to_vec();
            index.extend(previous.0);
            values.insert(repo::key(repo::HEIGHTS, index), vec![]);
            change.attached.push(previous);
        }
        change.new_tip = previous;
        change.inserted = Some(previous);
        values.insert(event.clone(), change.encode());
        values.insert(
            repo::STATUS.to_vec(),
            repo::Status {
                revision: 1,
                tip: Some(previous),
            }
            .encode(),
        );
    });
    let mut actual = Observing {
        height: Some(FROM),
        ..Default::default()
    };
    actual
        .output
        .queue
        .insert(FROM, Hash256([1; 32]), (END - 2).into());
    actual
        .output
        .queue
        .insert(FROM, Hash256([2; 32]), (END - 1).into());
    let mut statistics = FROM;
    for poll in 1..=256 {
        let result = actual.poll(
            &view,
            |q| {
                if let Query::StatisticsGeneration(height) = q {
                    assert_eq!(height, statistics);
                    statistics += 1;
                    if height == END - 1 {
                        return Err(Error::Unavailable);
                    }
                }
                Ok(())
            },
            WORK_QUANTUM,
        );
        let status = actual.window.status(actual.revision);
        assert_eq!(
            result.error,
            (statistics == END).then_some(Error::Unavailable)
        );
        assert_eq!(status.work, Work::Pending);
        assert_eq!(status.occupancy, 1);
        assert!((1..=WORK_QUANTUM).contains(&status.last_work_units));
        // One read at ingestion and one callback validation per immutable poll.
        assert_eq!(reads(&view, &event), poll + 1);
        if statistics == END {
            assert_eq!(status.frontiers[0].completed_revision, Some(1));
            assert_eq!(
                status.frontiers[2].pending.unwrap().statistics_stage,
                Stage::Generation(END - 1)
            );
            break;
        }
    }
    assert_eq!(statistics, END);
    assert_eq!(actual.output.generations, 4096);
    assert_eq!((actual.output.expired, actual.output.queue.len()), (1, 1));
    let mut retry = Vec::new();
    assert_eq!(
        actual
            .poll(
                &view,
                |q| {
                    retry.push(q);
                    Ok(())
                },
                1
            )
            .error,
        None
    );
    assert_eq!(retry, [Query::StatisticsGeneration(END - 1)]);
    assert_eq!(actual.window.status(actual.revision).work, Work::Idle);
    assert_eq!((actual.revision, actual.height), (Some(1), Some(END)));
    assert_eq!(actual.output.generations, 4097);
    assert!(
        actual
            .output
            .effects
            .iter()
            .filter_map(|effect| match effect {
                calculations::Effect::Expire(height) => Some(*height),
                _ => None,
            })
            .eq(FROM..END)
    );
    let rows = lane_effects(&actual.output, 1);
    assert_eq!(rows.len(), 3 * 4097);
    for row in rows.chunks_exact(3) {
        assert_eq!(
            row,
            [
                &calculations::Effect::Metric("gen_stats.tx.total", 0.into()),
                &calculations::Effect::Metric("gen_stats.tx.monitoring", 0.into()),
                &calculations::Effect::Metric("gen_stats.microblocks.total", 0.into()),
            ]
        );
    }
}

#[test]
fn pending_key_event_is_revalidated_after_yield_even_at_the_same_revision() {
    let (view, blocks) = journal_view(&["key11"]);
    let event = repo::key(repo::EVENTS, 1u64.to_be_bytes());
    let mut actual = Observing::default();
    // Ingest, on-chain block and watcher. Both generation lanes remain pending.
    assert_eq!(actual.poll(&view, |_| Ok(()), 3).error, None);
    assert_eq!(reads(&view, &event), 2);
    let emitted = actual.output.effects.len();
    let edited = revised_view(&view, |values| {
        let mut changed = repo::Change::decode(&values[&event]).unwrap();
        changed.new_tip = blocks["key10"].hash().unwrap();
        values.insert(event.clone(), changed.encode());
    });
    assert_eq!(
        actual.poll(&edited, |_| Ok(()), WORK_QUANTUM).error,
        Some(Error::Data("monitor pending event changed"))
    );
    assert_eq!(actual.output.effects.len(), emitted);
    assert_eq!(actual.revision, Some(0));
    // A failed validation must not satisfy the next subscriber's read.
    view.source().fail_once(event.clone());
    let before = reads(&view, &event);
    assert_eq!(
        actual.poll(&view, |_| Ok(()), WORK_QUANTUM).error,
        Some(Error::Data("monitor chain query"))
    );
    assert_eq!(reads(&view, &event), before + 2);
    assert!(actual.output.effects.len() > emitted);
    actual.finish(&view);
    let mut control = Observing::default();
    control.finish(&view);
    same_lane_effects(&actual.output, &control.output);
    assert_eq!(actual.output.generations, 2);
}

#[test]
fn maximum_pow_jump_advances_only_one_paired_generation_per_step() {
    let (view, blocks) = fixture();
    let mut tip = blocks["key11"].clone();
    let Block::Key(key) = &mut tip else {
        unreachable!()
    };
    key.common.height = u64::MAX;
    let mut delivery = Delivery::new(12, tip.hash().unwrap(), 9, u64::MAX);
    let mut out = Output::default();
    let mut seen = vec![];
    delivery
        .resume_block(&view, &tip, &mut seen, &mut out)
        .unwrap();
    let mut queries = vec![];
    let step = delivery.step(
        Subscriber::OnChain,
        true,
        &view,
        &tip,
        &mut seen,
        public(),
        &mut || Ok(100_000),
        &mut |q| {
            queries.push(q);
            Ok(())
        },
        &mut out,
        &mut crate::monitor::statistics_owner::Inline,
    );
    assert_eq!(step.errors, [None, None, None]);
    assert_eq!(step.units, 2);
    assert_eq!(
        queries,
        [Query::Generation(9), Query::StatisticsGeneration(9)]
    );
    assert_eq!(out.generations, 1);
    assert_eq!(delivery.progress.on_chain_stage, Stage::Generation(10));
    assert_eq!(delivery.progress.statistics_stage, Stage::Generation(10));
}

#[test]
fn cross_event_failed_subscriber_preserves_other_frontiers_and_exact_lane_order() {
    let (view, blocks) = journal_view(&["key10", "micro1", "micro2", "key11"]);
    let mut baseline = Output::default();
    let mut seen = vec![];
    let mut from = 9;
    for (i, id) in ["key10", "micro1", "micro2", "key11"]
        .into_iter()
        .enumerate()
    {
        let block = &blocks[id];
        let height = block.header().common().height;
        let mut delivery = Delivery::new(i as u64 + 1, block.hash().unwrap(), from, height);
        finish(&mut delivery, &view, block, &mut seen, &mut baseline).unwrap();
        from = height;
    }
    for (lane, refused) in [
        (Subscriber::Watcher, Query::PreviousTime),
        (Subscriber::OnChain, Query::Generation(9)),
        (Subscriber::Statistics, Query::StatisticsGeneration(9)),
    ] {
        let mut actual = Observing::default();
        assert_eq!(
            actual
                .poll(
                    &view,
                    |q| if q == refused {
                        Err(Error::Unavailable)
                    } else {
                        Ok(())
                    },
                    WORK_QUANTUM
                )
                .error,
            Some(Error::Unavailable)
        );
        let status = actual.window.status(actual.revision);
        assert_eq!(status.snapshot_revision, Some(4));
        assert_eq!(status.dispatched_revision, Some(4));
        assert_eq!(status.retired_revision, Some(0));
        assert_eq!(status.retired_lag, Some(4));
        assert_eq!(status.occupancy, 4);
        assert_eq!(status.work, Work::Pending);
        for frontier in &status.frontiers {
            if frontier.subscriber == lane {
                assert_eq!(frontier.pending.unwrap().revision, 1);
                assert_eq!(frontier.completed_revision, Some(0));
                assert_eq!(frontier.error, Some(Error::Unavailable));
            } else {
                assert_eq!(frontier.completed_revision, Some(4));
                assert!(frontier.pending.is_none() && frontier.error.is_none());
            }
            assert_eq!(frontier.last_snapshot_revision, Some(4));
        }
        if lane == Subscriber::OnChain {
            // No later micro Block/seen mutation can overtake key10's failed
            // generation, despite completed watcher/statistics callbacks.
            assert!(actual.seen.is_empty());
            assert_eq!(actual.output.generations, 0);
            assert!(lane_effects(&actual.output, 2).is_empty()); // no later Block or generation effects
        }
        actual.finish(&view);
        assert_eq!(actual.revision, Some(4));
        assert_eq!(actual.output.generations, baseline.generations);
        same_lane_effects(&actual.output, &baseline);
        assert_eq!(actual.seen, seen);
        let completed = actual.output.effects.len();
        actual.finish(&view);
        assert_eq!(actual.output.effects.len(), completed);
    }
}

#[test]
fn cross_event_diverged_statistics_backend_refusal_preserves_later_confirmations() {
    let (view, _) = journal_view(&["key10", "micro1", "micro2", "key11"]);
    let mut actual = Observing::default();
    assert!(
        actual
            .poll(
                &view,
                |q| if q == Query::StatisticsGeneration(9) {
                    Err(Error::Unavailable)
                } else {
                    Ok(())
                },
                WORK_QUANTUM
            )
            .error
            .is_some()
    );
    assert_eq!(
        actual.window.status(actual.revision).frontiers[0].completed_revision,
        Some(4)
    );
    let effects = actual.output.effects.len();
    let key = repo::key(repo::KEYS, 9u64.to_be_bytes());
    view.source().reads.lock().unwrap().clear();
    view.source().fail_once(key.clone());
    // This is an actual separately attempted canonical-key read after the
    // on_chain subscriber already finished later events, not a shared-bundle gate.
    assert_eq!(
        actual.poll(&view, |_| Ok(()), WORK_QUANTUM).error,
        Some(Error::Data("monitor chain query"))
    );
    assert_eq!(*view.source().failures.lock().unwrap(), 1);
    assert_eq!(view.source().reads.lock().unwrap().get(&key), Some(&1));
    assert_eq!(
        actual.window.status(actual.revision).frontiers[2]
            .pending
            .unwrap()
            .revision,
        1
    );
    assert_eq!(actual.output.effects.len(), effects);
    actual.finish(&view);
    let mut baseline = Observing::default();
    baseline.finish(&view);
    same_lane_effects(&actual.output, &baseline.output);
    assert_eq!(actual.output.generations, baseline.output.generations);
}

#[test]
fn cross_event_window_backpressure_and_saved_fair_quantum_never_evict_work() {
    // Alternating callback records keep on_chain micro effects observable; no
    // consensus admission is claimed for this constructed scheduling workload.
    let ids: Vec<_> = (0..80)
        .map(|i| if i % 2 == 0 { "micro1" } else { "micro2" })
        .collect();
    let (view, _) = journal_view(&ids);
    let mut actual = Observing::default();
    for _ in 0..128 {
        let outcome = actual.poll(
            &view,
            |q| {
                if q == Query::PreviousTime {
                    Err(Error::Unavailable)
                } else {
                    Ok(())
                }
            },
            WORK_QUANTUM,
        );
        let status = actual.window.status(actual.revision);
        assert!(status.occupancy <= WINDOW_CAPACITY);
        assert!(status.last_work_units <= WORK_QUANTUM);
        assert_eq!(outcome.error, Some(Error::Unavailable));
        if status.backpressured
            && status.frontiers[0].completed_revision == Some(64)
            && status.frontiers[2].completed_revision == Some(64)
        {
            break;
        }
    }
    let full = actual.window.status(actual.revision);
    assert_eq!((full.occupancy, full.capacity), (64, 64));
    assert!(full.backpressured);
    assert_eq!(
        (full.dispatched_revision, full.retired_revision),
        (Some(64), Some(0))
    );
    assert_eq!(full.frontiers[1].pending.unwrap().revision, 1);
    assert_eq!(full.frontiers[0].completed_revision, Some(64));
    assert_eq!(full.frontiers[2].completed_revision, Some(64));
    assert_eq!(actual.seen.len(), 64);
    assert_eq!(full.dispatch_lag, Some(16));
    // One unit per turn still makes progress because the next scheduling turn
    // is owned state. Pending returns no error and no fabricated generation.
    let mut attempts = 0;
    while actual.window.status(actual.revision).work != Work::Idle {
        assert!(actual.poll(&view, |_| Ok(()), 1).error.is_none());
        let status = actual.window.status(actual.revision);
        assert_eq!(status.last_work_units, 1);
        assert_eq!(actual.output.generations, 0);
        attempts += 1;
        assert!(attempts < 400);
    }
    assert_eq!(actual.revision, Some(80));
    assert_eq!(actual.seen.len(), 80);
    let mut baseline = Observing::default();
    baseline.finish(&view);
    same_lane_effects(&actual.output, &baseline.output);
}

#[test]
fn cross_event_aligned_generations_share_only_successful_current_view_reads() {
    let (view, _) = journal_view(&["key11"]);
    let mut actual = Observing::default();
    // Ingestion, Block and watcher are real distinct units. Starting again at
    // statistics pairs the aligned two generation callbacks within two units.
    assert!(actual.poll(&view, |_| Ok(()), 3).error.is_none());
    let pending = actual.window.status(actual.revision);
    assert_eq!(pending.last_work_units, 3);
    assert_eq!(pending.work, Work::Pending);
    assert_eq!(
        pending.frontiers[0].pending.unwrap().on_chain_stage,
        Stage::Generation(9)
    );
    view.source().reads.lock().unwrap().clear();
    assert!(actual.poll(&view, |_| Ok(()), 2).error.is_none());
    assert_eq!(actual.output.generations, 1);
    let key = repo::key(repo::KEYS, 9u64.to_be_bytes());
    assert_eq!(view.source().reads.lock().unwrap().get(&key), Some(&1));
    assert_eq!(
        actual.window.status(actual.revision).last_units_by_kind,
        [0, 1, 0, 1, 0]
    );
    assert_eq!(actual.window.status(actual.revision).work, Work::Pending);
    actual.finish(&view);
    assert_eq!(actual.output.generations, 2);
    let mut baseline = Observing::default();
    baseline.finish(&view);
    same_lane_effects(&actual.output, &baseline.output);
}

fn revised_view(
    view: &repo::View<Reads>,
    edit: impl FnOnce(&mut BTreeMap<Vec<u8>, Vec<u8>>),
) -> repo::View<Reads> {
    let mut values = (*view.source().values).clone();
    edit(&mut values);
    repo::View::load_with_config(
        Reads {
            values: Arc::new(values),
            ..view.source().clone()
        },
        view.config().clone(),
    )
    .unwrap()
}
fn removal_event(revision: u64, current: Hash256, removed: Hash256) -> repo::Change {
    let change = repo::Change {
        revision,
        inserted: None,
        removed: vec![removed],
        discarded: vec![],
        old_tip: Some(current),
        new_tip: current,
        ancestor: Some(current),
        detached: vec![],
        attached: vec![],
        requeue: vec![],
        confirm: vec![],
    };
    assert_eq!(repo::Change::decode(&change.encode()).unwrap(), change);
    change
}

#[test]
fn cross_event_removed_envelope_keeps_seen_and_retained_branch_callbacks() {
    let (view, blocks) = journal_view(&["micro_fork", "micro1"]);
    let fork = blocks["micro_fork"].hash().unwrap();
    let live = blocks["micro1"].hash().unwrap();
    let mut actual = Observing::default();
    assert!(
        actual
            .poll(
                &view,
                |q| if q == Query::PreviousTime {
                    Err(Error::Unavailable)
                } else {
                    Ok(())
                },
                WORK_QUANTUM
            )
            .error
            .is_some()
    );
    assert_eq!(actual.seen, [fork, live]);
    let event = removal_event(3, live, fork);
    let fresh = revised_view(&view, |values| {
        values.remove(&repo::key(repo::BLOCKS, fork.0));
        values.insert(repo::key(repo::EVENTS, 3u64.to_be_bytes()), event.encode());
        values.insert(
            repo::STATUS.to_vec(),
            repo::Status {
                revision: 3,
                tip: Some(live),
            }
            .encode(),
        );
    });
    let result = actual.poll(&fresh, |_| Ok(()), WORK_QUANTUM);
    assert!(result.error.is_none());
    assert_eq!(
        (result.removed, result.partial, result.rebased),
        (1, 1, None)
    );
    let removed = result.last_removed.unwrap();
    assert_eq!(
        (removed.revision, removed.block, removed.witness),
        (1, fork, 3)
    );
    assert_eq!(removed.unfinished_subscribers, [false, true, false]);
    // Discovering the missing body blocks this subscriber for this poll even
    // when its exact Removed witness is found later in that same poll. The
    // retained next envelope and no-op journal entry await the next poll.
    let pending = actual.window.status(actual.revision);
    assert_eq!(pending.retired_revision, Some(1));
    assert_eq!(pending.dispatched_revision, Some(3));
    assert_eq!(pending.work, Work::Pending);
    assert_eq!(pending.occupancy, 2);
    assert!(!pending.recovery_pending);
    assert_eq!(pending.frontiers[1].completed_revision, Some(1));
    assert_eq!(pending.frontiers[1].pending.unwrap().revision, 2);
    assert_eq!(pending.frontiers[0].completed_revision, Some(3));
    assert_eq!(pending.frontiers[2].completed_revision, Some(3));
    assert_eq!(actual.seen, [fork, live]);
    let resumed = actual.poll(&fresh, |_| Ok(()), WORK_QUANTUM);
    assert!(resumed.error.is_none());
    assert_eq!(
        (resumed.removed, resumed.partial, resumed.rebased),
        (0, 0, None)
    );
    assert!(resumed.last_removed.is_none());
    assert_eq!(actual.window.status(actual.revision).work, Work::Idle);
    assert_eq!(actual.revision, Some(3));
    assert_eq!(actual.seen, [fork, live]); // no global seen reset for queued removal
    assert_eq!(actual.output.generations, 0);
    let after = actual.output.effects.len();
    let key = blocks["key11"].hash().unwrap();
    let fourth = revised_view(&fresh, |values| {
        let event = repo::Change {
            revision: 4,
            inserted: Some(key),
            removed: vec![],
            discarded: vec![],
            old_tip: Some(live),
            new_tip: key,
            ancestor: Some(live),
            detached: vec![],
            attached: vec![key],
            requeue: vec![],
            confirm: vec![],
        };
        values.insert(repo::key(repo::EVENTS, 4u64.to_be_bytes()), event.encode());
        values.insert(
            repo::STATUS.to_vec(),
            repo::Status {
                revision: 4,
                tip: Some(key),
            }
            .encode(),
        );
    });
    actual.finish(&fourth);
    let forks: Vec<_> = actual.output.effects[after..]
        .iter()
        .filter(|e| {
            matches!(
                e,
                calculations::Effect::Metric("forks.micro.count" | "forks.micro.height", _)
            )
        })
        .collect();
    assert_eq!(
        forks,
        vec![
            &calculations::Effect::Metric("forks.micro.count", 1.into()),
            &calculations::Effect::Metric("forks.micro.height", 1.into())
        ]
    );
    assert!(actual.seen.is_empty());
    assert_eq!(actual.output.generations, 1);
}

#[test]
fn cross_event_dispatch_gap_requires_readable_exact_witness_and_drained_window() {
    let (view, blocks) = journal_view(&["micro_fork", "micro1", "key11"]);
    let missing = blocks["micro1"].hash().unwrap();
    let tip = blocks["key11"].hash().unwrap();
    let mut actual = Observing::default();
    assert!(actual.poll(&view, |_| Ok(()), 1).error.is_none()); // first envelope admitted, no callback
    let unavailable = revised_view(&view, |values| {
        values.remove(&repo::key(repo::BLOCKS, missing.0));
    });
    let refused = repo::key(repo::EVENTS, 3u64.to_be_bytes());
    unavailable.source().fail_once(refused.clone());
    let first = actual.poll(
        &unavailable,
        |q| {
            if q == Query::PreviousTime {
                Err(Error::Unavailable)
            } else {
                Ok(())
            }
        },
        WORK_QUANTUM,
    );
    assert!(first.error.is_some());
    assert_eq!(*unavailable.source().failures.lock().unwrap(), 1);
    let state = actual.window.status(actual.revision);
    assert_eq!(
        (
            state.dispatched_revision,
            state.retired_revision,
            state.occupancy
        ),
        (Some(1), Some(0), 1)
    );
    assert!(state.recovery_pending);
    // A readable suffix without the exact Removed hash is not authorization.
    let second = actual.poll(&unavailable, |_| Ok(()), WORK_QUANTUM);
    assert_eq!(
        second.error,
        Some(Error::Data(
            "missing monitor block without rollback witness"
        ))
    );
    assert_eq!(actual.revision, Some(1));
    assert_eq!(actual.window.status(actual.revision).occupancy, 0);
    assert!(!actual.seen.is_empty());
    let witnessed = revised_view(&unavailable, |values| {
        values.insert(
            repo::key(repo::EVENTS, 4u64.to_be_bytes()),
            removal_event(4, tip, missing).encode(),
        );
        values.insert(
            repo::STATUS.to_vec(),
            repo::Status {
                revision: 4,
                tip: Some(tip),
            }
            .encode(),
        );
    });
    let repaired = actual.poll(&witnessed, |_| Ok(()), WORK_QUANTUM);
    assert!(repaired.error.is_none());
    assert_eq!(repaired.rebased, Some((3, 4)));
    assert_eq!(repaired.removed, 0); // undispatched metadata, not a queued delivery
    assert_eq!(actual.revision, Some(4));
    assert!(actual.seen.is_empty()); // only this explicit rebaseline clears seen
    assert_eq!(actual.output.generations, 0); // skipped events are not delivered
    assert_eq!(actual.window.status(actual.revision).work, Work::Idle);
}

#[test]
fn cross_event_gap_limit_retains_state_without_unbounded_journal_scan() {
    let (view, blocks) = journal_view(&["micro1"]);
    let missing = blocks["micro1"].hash().unwrap();
    let far = revised_view(&view, |values| {
        values.remove(&repo::key(repo::BLOCKS, missing.0));
        values.insert(
            repo::STATUS.to_vec(),
            repo::Status {
                revision: 4097,
                tip: Some(blocks["key11"].hash().unwrap()),
            }
            .encode(),
        );
    });
    far.source().reads.lock().unwrap().clear();
    let mut actual = Observing::default();
    let result = actual.poll(&far, |_| Ok(()), WORK_QUANTUM);
    assert_eq!(result.error, Some(Error::Capacity));
    let state = actual.window.status(actual.revision);
    assert_eq!(
        (
            state.dispatched_revision,
            state.retired_revision,
            state.occupancy
        ),
        (Some(0), Some(0), 0)
    );
    assert!(state.recovery_pending);
    assert_eq!(state.work, Work::Pending);
    assert_eq!(state.last_units_by_kind, [1, 0, 0, 0, 1]);
    assert!(actual.output.effects.is_empty());
    assert_eq!(reads(&far, &repo::key(repo::EVENTS, 2u64.to_be_bytes())), 0);
    assert_eq!(result.rebased, None);
}

#[cfg(feature = "test-support")]
mod statistics_child {
    use super::*;
    use crate::monitor::{
        continuity,
        publisher_owner::RestartBudget,
        statistics_owner::{self, Generation, Query as Request},
        test_support::{StatisticsPoint, StatisticsProbe},
    };
    use std::{
        sync::atomic::{AtomicBool, Ordering},
        time::Instant,
    };
    struct Child {
        owner: statistics_owner::Owner<Reads>,
        budget: RestartBudget,
        probe: StatisticsProbe,
        closing: Arc<AtomicBool>,
        status: Arc<Mutex<statistics_owner::Status>>,
    }
    impl Default for Child {
        fn default() -> Self {
            let probe = StatisticsProbe::default();
            let closing = Arc::new(AtomicBool::new(false));
            let status = Arc::new(Mutex::new(Default::default()));
            Self {
                owner: statistics_owner::Owner::new(
                    closing.clone(),
                    Arc::new(Mutex::new(())),
                    status.clone(),
                    probe.clone(),
                ),
                budget: Default::default(),
                probe,
                closing,
                status,
            }
        }
    }
    struct Synchronous<'a> {
        owner: &'a mut statistics_owner::Owner<Reads>,
        budget: &'a mut RestartBudget,
    }
    impl statistics_owner::Acquisition<Reads> for Synchronous<'_> {
        fn acquire(
            &mut self,
            view: &repo::View<Reads>,
            query: Request,
            shared: Option<Vec<ae_chain::block::MicroBlock>>,
        ) -> std::task::Poll<Result<calculations::Counts, Error>> {
            std::task::Poll::Ready(
                self.owner
                    .query(view, query, shared, self.budget, Instant::now),
            )
        }
    }
    impl Child {
        fn poll(
            &mut self,
            state: &mut Observing,
            view: &repo::View<Reads>,
            mut gate: impl FnMut(Query) -> Result<(), Error>,
            units: usize,
        ) -> super::super::super::window::Outcome {
            let mut adapter = Synchronous {
                owner: &mut self.owner,
                budget: &mut self.budget,
            };
            state.window.poll_with_budget_and_statistics(
                view,
                &mut state.revision,
                &mut state.height,
                &mut state.seen,
                public(),
                &mut || Ok(100_000),
                &mut gate,
                &mut state.output,
                &mut adapter,
                units,
            )
        }
        fn query(
            &mut self,
            view: &repo::View<Reads>,
            now: Instant,
        ) -> Result<calculations::Counts, Error> {
            self.owner
                .query(view, request(), None, &mut self.budget, || now)
        }
    }
    fn request() -> Request {
        Request {
            event_revision: 12,
            event: Hash256::ZERO,
            ordinal: 0,
            generation: Generation::Pow(9),
            public_key: Some(public()),
        }
    }
    #[test]
    fn statistics_acquisition_keeps_success_sharing_and_actual_backend_refusal_distinct() {
        fn send<T: Send>() {}
        send::<repo::View<ae_storage::snapshots::Reader>>();
        send::<calculations::Counts>();
        let (view, _) = journal_view(&["key11"]);
        let mut child = Child::default();
        let mut actual = Observing::default();
        assert!(
            child
                .poll(&mut actual, &view, |_| Ok(()), 3)
                .error
                .is_none()
        );
        assert_eq!(child.owner.status().requests, 0);
        view.source().reads.lock().unwrap().clear();
        assert!(
            child
                .poll(&mut actual, &view, |_| Ok(()), 2)
                .error
                .is_none()
        );
        let key9 = repo::key(repo::KEYS, 9u64.to_be_bytes());
        assert_eq!(reads(&view, &key9), 3); // acquisition plus child/fresh selection metadata
        let key9_hash = view.canonical_key(9).unwrap().unwrap();
        // One empty-generation walk reads its opening key and terminal key.
        // Sharing prevents a second walk, which would add two more body reads.
        assert_eq!(reads(&view, &repo::key(repo::BLOCKS, key9_hash.0)), 2);
        assert_eq!(actual.output.generations, 1);
        assert_eq!(
            (
                child.owner.status().requests,
                child.owner.status().completed
            ),
            (1, 1)
        );
        assert!(
            child
                .poll(&mut actual, &view, |_| Ok(()), WORK_QUANTUM)
                .error
                .is_none()
        );
        let mut baseline = Observing::default();
        baseline.finish(&view);
        same_lane_effects(&actual.output, &baseline.output);
        child.owner.finish();
        assert!(child.owner.status().joined);

        let (view, _) = journal_view(&["key11"]);
        let mut child = Child::default();
        let mut actual = Observing::default();
        assert!(
            child
                .poll(&mut actual, &view, |_| Ok(()), 3)
                .error
                .is_none()
        );
        view.source().reads.lock().unwrap().clear();
        view.source().fail_once(key9.clone());
        assert_eq!(
            child.poll(&mut actual, &view, |_| Ok(()), 2).error,
            Some(Error::Data("monitor chain query"))
        );
        // Refused on_chain acquisition, child retry, then two scalar witness reads.
        assert_eq!(reads(&view, &key9), 4);
        let key9_hash = view.canonical_key(9).unwrap().unwrap();
        // The refused on_chain lookup read no body; the child walks once.
        assert_eq!(reads(&view, &repo::key(repo::BLOCKS, key9_hash.0)), 2);
        assert_eq!(*view.source().failures.lock().unwrap(), 1);
        assert_eq!(child.owner.status().completed, 1);
        assert_eq!(child.owner.status().restarts, 0);
        assert_eq!(actual.output.generations, 0);
        assert_eq!(
            actual
                .output
                .effects
                .iter()
                .filter(|e| is_statistics_effect(e))
                .count(),
            3
        );
        assert!(
            child
                .poll(&mut actual, &view, |_| Ok(()), WORK_QUANTUM)
                .error
                .is_none()
        );
        let mut baseline = Observing::default();
        baseline.finish(&view);
        same_lane_effects(&actual.output, &baseline.output);
        assert_eq!(actual.output.generations, baseline.output.generations);

        let (view, _) = journal_view(&["key10", "micro1", "micro2", "key11"]);
        let mut child = Child::default();
        let mut actual = Observing::default();
        assert_eq!(
            child
                .poll(
                    &mut actual,
                    &view,
                    |q| if q == Query::StatisticsGeneration(9) {
                        Err(Error::Unavailable)
                    } else {
                        Ok(())
                    },
                    WORK_QUANTUM
                )
                .error,
            Some(Error::Unavailable)
        );
        assert_eq!(child.owner.status().requests, 0); // callback refusal, not a child/backend request
        assert_eq!(
            actual.window.status(actual.revision).frontiers[0].completed_revision,
            Some(4)
        );
        let prefix = actual.output.effects.len();
        view.source().reads.lock().unwrap().clear();
        view.source().fail_once(key9.clone());
        assert_eq!(
            child
                .poll(&mut actual, &view, |_| Ok(()), WORK_QUANTUM)
                .error,
            Some(Error::Data("monitor chain query"))
        );
        assert_eq!(reads(&view, &key9), 1);
        assert_eq!(*view.source().failures.lock().unwrap(), 1);
        assert_eq!(actual.output.effects.len(), prefix);
        assert_eq!(
            (
                child.owner.status().generation,
                child.owner.status().restarts
            ),
            (1, 0)
        );
        assert!(child.owner.status().running);
        let fresh =
            repo::View::load_with_config(view.source().clone(), view.config().clone()).unwrap();
        assert!(
            child
                .poll(&mut actual, &fresh, |_| Ok(()), WORK_QUANTUM)
                .error
                .is_none()
        );
        assert_eq!(actual.revision, Some(4));
        let mut baseline = Observing::default();
        baseline.finish(&fresh);
        same_lane_effects(&actual.output, &baseline.output);
        assert_eq!(actual.output.generations, baseline.output.generations);
        assert_eq!(child.owner.status().restarts, 0);
    }
    #[test]
    fn statistics_clean_exits_preserve_window_prefix_and_completed_reply_without_replay() {
        let (view, _) = journal_view(&["key10", "micro1", "micro2", "key11"]);
        let mut child = Child::default();
        let mut actual = Observing::default();
        child.probe.retire_next(StatisticsPoint::BeforeAcquisition);
        assert_eq!(
            child
                .poll(&mut actual, &view, |_| Ok(()), WORK_QUANTUM)
                .error,
            Some(Error::StatisticsChildExited)
        );
        let pending = actual.window.status(actual.revision);
        assert_eq!(pending.frontiers[0].completed_revision, Some(4));
        assert_eq!(pending.frontiers[1].completed_revision, Some(4));
        assert_eq!(pending.frontiers[2].pending.unwrap().revision, 1);
        assert_eq!(
            actual
                .output
                .effects
                .iter()
                .filter(|e| is_statistics_effect(e))
                .count(),
            0
        );
        assert_eq!(
            (
                child.owner.status().restarts,
                child.owner.status().completed
            ),
            (1, 0)
        );
        assert!(child.owner.status().joined);
        child.probe.retire_next(StatisticsPoint::AfterReply);
        assert_eq!(
            child
                .poll(&mut actual, &view, |_| Ok(()), WORK_QUANTUM)
                .error,
            Some(Error::StatisticsChildExited)
        );
        assert_eq!(actual.output.generations, 1);
        assert_eq!(
            actual
                .output
                .effects
                .iter()
                .filter(|e| is_statistics_effect(e))
                .count(),
            3
        );
        assert_eq!(
            (
                child.owner.status().restarts,
                child.owner.status().completed
            ),
            (2, 1)
        );
        assert!(
            child
                .poll(&mut actual, &view, |_| Ok(()), WORK_QUANTUM)
                .error
                .is_none()
        );
        assert_eq!(actual.revision, Some(4));
        assert_eq!(
            (
                child.owner.status().generation,
                child.owner.status().completed
            ),
            (3, 2)
        );
        let mut baseline = Observing::default();
        baseline.finish(&view);
        same_lane_effects(&actual.output, &baseline.output);
        assert_eq!(actual.output.generations, baseline.output.generations);
        let completed = child.owner.status();
        let prefix = actual.output.effects.len();
        assert!(
            child
                .poll(&mut actual, &view, |_| Ok(()), WORK_QUANTUM)
                .error
                .is_none()
        );
        assert_eq!(child.owner.status(), completed);
        assert_eq!(actual.output.effects.len(), prefix);
    }
    #[test]
    fn statistics_noop_window_never_starts_a_child_or_consumes_allowance() {
        let (view, _) = journal_view(&["micro1", "micro2"]);
        let mut child = Child::default();
        let mut actual = Observing::default();
        assert!(
            child
                .poll(&mut actual, &view, |_| Ok(()), WORK_QUANTUM)
                .error
                .is_none()
        );
        assert_eq!(actual.revision, Some(2));
        assert_eq!(actual.output.generations, 0);
        assert_eq!(
            actual
                .output
                .effects
                .iter()
                .filter(|e| is_statistics_effect(e))
                .count(),
            0
        );
        assert_eq!(
            child.owner.status(),
            statistics_owner::Status {
                joined: true,
                ..Default::default()
            }
        );
        let now = Instant::now();
        for _ in 0..5 {
            assert!(child.budget.allow(now));
        }
        assert!(!child.budget.allow(now));
    }
    #[test]
    fn statistics_finish_counts_an_unpolled_reply_exactly_once() {
        use statistics_owner::{Acquisition, Adapter};

        let (view, _) = fixture();
        let count = Arc::strong_count(&view.source().values);
        let mut child = Child::default();
        let mut adapter = Adapter {
            owner: &mut child.owner,
        };
        assert!(adapter.acquire(&view, request(), None).is_pending());
        assert!(child.owner.status().in_flight);

        // Close after dispatch without another coordinator poll.
        child.closing.store(true, Ordering::Release);
        child.owner.finish();
        child.owner.finish();
        let status = child.status.lock().unwrap().clone();
        assert!(status.joined && !status.running && !status.in_flight);
        assert_eq!(
            (status.requests, status.completed, status.restarts),
            (1, 1, 0)
        );
        assert_eq!(status.validation_snapshot, None);
        assert!(child.owner.joined() && child.owner.failure().is_none());
        assert_eq!(Arc::strong_count(&view.source().values), count);
    }

    #[tokio::test]
    async fn statistics_close_waits_for_held_real_acquisition_and_suppresses_parent_effect_result()
    {
        let (view, _) = fixture();
        let mut child = Child::default();
        let count = Arc::strong_count(&view.source().values);
        let mut held = child.probe.hold_next(StatisticsPoint::BeforeAcquisition);
        let closing = child.closing.clone();
        let status = child.status.clone();
        let moved = view.clone();
        let parent = std::thread::spawn(move || {
            let result = child.query(&moved, Instant::now());
            child.owner.finish();
            (result, child.owner.status(), child.budget)
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), held.entered())
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !status.lock().unwrap().in_flight {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        closing.store(true, Ordering::Release);
        held.release().unwrap();
        let (result, status, mut budget) = parent.join().unwrap();
        assert_eq!(result, Err(Error::Closed));
        assert!(status.joined && !status.running && !status.in_flight);
        assert_eq!(
            (status.requests, status.completed, status.restarts),
            (1, 1, 0)
        );
        assert_eq!(Arc::strong_count(&view.source().values), count);
        let now = Instant::now();
        for _ in 0..5 {
            assert!(budget.allow(now));
        }
    }
    #[test]
    fn statistics_recovery_allowance_crosses_actual_joined_custody_and_enabled_rekey() {
        // Shared publisher allowance at zero, then four actual statistics child
        // exits at seconds one through four. Joined replacement must retain all
        // five at equality; a separate logical owner permits the attempt at eleven.
        for (second, allowed) in [(10, false), (11, true)] {
            let parent = continuity::Parent::default();
            let now = Instant::now();
            let (lease, worker) = parent
                .reserve()
                .unwrap()
                .spawn(|start| {
                    std::thread::Builder::new().spawn(move || {
                        let (mut checkpoint, _) = start.begin(public()).unwrap();
                        let (view, _) = fixture();
                        let mut child = Child::default();
                        // Same method as the publisher's allowance; no publisher panic injected.
                        assert!(checkpoint.restarts.allow(now));
                        for second in 1..5 {
                            child.probe.retire_next(StatisticsPoint::BeforeAcquisition);
                            assert_eq!(
                                child.owner.query(
                                    &view,
                                    request(),
                                    None,
                                    &mut checkpoint.restarts,
                                    || now + std::time::Duration::from_secs(second)
                                ),
                                Err(Error::StatisticsChildExited)
                            );
                            assert!(child.owner.status().joined);
                        }
                        child.owner.finish();
                        checkpoint
                    })
                })
                .unwrap_or_else(|_| panic!("owned checkpoint thread"));
            let checkpoint = worker.join().unwrap();
            assert!(matches!(parent.reserve(), Err(Error::Busy)));
            lease.joined(Ok(Some(checkpoint)));
            assert!(matches!(
                parent
                    .reserve()
                    .unwrap()
                    .spawn::<()>(|_| Err(std::io::Error::other("ordinary spawn refusal"))),
                Err(Error::Unavailable)
            ));
            let (lease, worker) = parent
                .reserve()
                .unwrap()
                .spawn(|start| {
                    std::thread::Builder::new().spawn(move || {
                        let (mut checkpoint, disposition) =
                            start.begin(AccountPublicKey([2; 32])).unwrap();
                        assert!(matches!(
                            disposition,
                            continuity::Disposition::ResetIdentity { discarded: 0 }
                        ));
                        let (view, _) = fixture();
                        let mut child = Child::default();
                        child.probe.retire_next(StatisticsPoint::BeforeAcquisition);
                        let result = child.owner.query(
                            &view,
                            request(),
                            None,
                            &mut checkpoint.restarts,
                            || now + std::time::Duration::from_secs(second),
                        );
                        assert_eq!(
                            result,
                            Err(if allowed {
                                Error::StatisticsChildExited
                            } else {
                                Error::RestartExhausted
                            })
                        );
                        assert!(child.owner.status().joined);
                        assert_eq!(child.owner.status().restarts, u64::from(allowed));
                        if allowed {
                            assert!(child.owner.failure().is_none());
                            child.owner.finish();
                            Ok(Some(checkpoint))
                        } else {
                            assert_eq!(child.owner.failure(), Some(&Error::RestartExhausted));
                            child.owner.finish();
                            Err(Error::RestartExhausted)
                        }
                    })
                })
                .unwrap_or_else(|_| panic!("owned checkpoint thread"));
            lease.joined(worker.join().unwrap());
            if allowed {
                assert!(parent.reserve().is_ok());
            } else {
                assert!(matches!(parent.reserve(), Err(Error::UncertainState)));
            }
        }
    }
    #[test]
    fn fractional_statistics_restart_window_survives_joined_rekey_and_spawn_refusal() {
        // Same shared allowance as publication, followed by actual child exits.
        // Every fractional refusal ends its own joined logical lifetime.
        for (first_ms, final_ms, allowed) in [
            (100, 10_600, false),
            (900, 10_999, false),
            (900, 11_000, true),
        ] {
            let parent = continuity::Parent::default();
            let now = Instant::now() + std::time::Duration::from_secs(60);
            let (lease, worker) = parent
                .reserve()
                .unwrap()
                .spawn(|start| {
                    std::thread::Builder::new().spawn(move || {
                        let (mut checkpoint, _) = start.begin(public()).unwrap();
                        let (view, _) = fixture();
                        let mut child = Child::default();
                        checkpoint.restarts = RestartBudget::with_origin(now);
                        // The production publisher charges this same retained budget.
                        assert!(
                            checkpoint
                                .restarts
                                .allow(now + std::time::Duration::from_millis(first_ms))
                        );
                        for second in 1..5 {
                            child.probe.retire_next(StatisticsPoint::BeforeAcquisition);
                            assert_eq!(
                                child.owner.query(
                                    &view,
                                    request(),
                                    None,
                                    &mut checkpoint.restarts,
                                    || now
                                        + std::time::Duration::from_millis(
                                            first_ms + second * 1000
                                        )
                                ),
                                Err(Error::StatisticsChildExited)
                            );
                            assert!(child.owner.status().joined);
                        }
                        child.owner.finish();
                        checkpoint
                    })
                })
                .unwrap_or_else(|_| panic!("owned checkpoint thread"));
            let checkpoint = worker.join().unwrap();
            assert!(matches!(parent.reserve(), Err(Error::Busy)));
            lease.joined(Ok(Some(checkpoint)));
            assert!(matches!(
                parent
                    .reserve()
                    .unwrap()
                    .spawn::<()>(|_| Err(std::io::Error::other("ordinary spawn refusal"))),
                Err(Error::Unavailable)
            ));
            let (lease, worker) = parent
                .reserve()
                .unwrap()
                .spawn(|start| {
                    std::thread::Builder::new().spawn(move || {
                        let (mut checkpoint, disposition) =
                            start.begin(AccountPublicKey([2; 32])).unwrap();
                        assert!(matches!(
                            disposition,
                            continuity::Disposition::ResetIdentity { discarded: 0 }
                        ));
                        let (view, _) = fixture();
                        let mut child = Child::default();
                        child.probe.retire_next(StatisticsPoint::BeforeAcquisition);
                        let result = child.owner.query(
                            &view,
                            request(),
                            None,
                            &mut checkpoint.restarts,
                            || now + std::time::Duration::from_millis(final_ms),
                        );
                        assert_eq!(
                            result,
                            Err(if allowed {
                                Error::StatisticsChildExited
                            } else {
                                Error::RestartExhausted
                            })
                        );
                        assert!(child.owner.status().joined);
                        assert_eq!(child.owner.status().restarts, u64::from(allowed));
                        if allowed {
                            assert!(child.owner.failure().is_none());
                            child.owner.finish();
                            Ok(Some(checkpoint))
                        } else {
                            assert_eq!(child.owner.failure(), Some(&Error::RestartExhausted));
                            child.owner.finish();
                            Err(Error::RestartExhausted)
                        }
                    })
                })
                .unwrap_or_else(|_| panic!("owned checkpoint thread"));
            lease.joined(worker.join().unwrap());
            if allowed {
                assert!(parent.reserve().is_ok());
            } else {
                assert!(matches!(parent.reserve(), Err(Error::UncertainState)));
            }
        }
    }
}

#[cfg(feature = "test-support")]
#[path = "tests/nonblocking.rs"]
mod nonblocking;
