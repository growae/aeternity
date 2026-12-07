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
