use super::*;
use ae_chain::repository::{self as repo, Read, Record, Roots, Status, View, repair};
use ae_protocol::ConsensusAlgorithm;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default)]
struct Memory {
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
    generation: u64,
}
impl NodeReader for Memory {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        Ok(self.rows.get(&repo::key(repo::NODES, hash.0)).cloned())
    }
}
impl Read for Memory {
    fn source_id(&self) -> u64 {
        73
    }
    fn resilience(&self) -> ae_chain::resilience::Snapshot {
        ae_chain::resilience::Snapshot {
            generation: self.generation,
            ..Default::default()
        }
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        Ok(self.rows.get(key).cloned())
    }
    fn prefix(&self, prefix: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        let rows: Vec<_> = self
            .rows
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .take(limit.saturating_add(1))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if rows.len() > limit {
            Err(repo::Error::ResourceLimit)
        } else {
            Ok(rows)
        }
    }
    fn range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        let rows: Vec<_> = self
            .rows
            .range(start.to_vec()..end.to_vec())
            .take(limit.saturating_add(1))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if rows.len() > limit {
            Err(repo::Error::ResourceLimit)
        } else {
            Ok(rows)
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
impl Memory {
    fn view(&self) -> View<Self> {
        View::load(self.clone()).unwrap()
    }
    fn nodes(&mut self, trees: &Trees) {
        for store in [
            trees.accounts.tree().store(),
            trees.calls.tree().store(),
            trees.contracts.tree().store(),
            trees.channels.tree().store(),
            trees.names.tree().store(),
            trees.names.cache().store(),
            trees.oracles.tree().store(),
            trees.oracles.cache().store(),
        ] {
            for (hash, bytes) in store.nodes() {
                self.rows
                    .insert(repo::key(repo::NODES, hash.0), bytes.clone());
            }
        }
    }
    fn block(&mut self, block: &Block, record: &Record) -> Hash256 {
        let hash = block.hash().unwrap();
        self.rows
            .insert(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
        self.rows
            .insert(repo::key(repo::RECORDS, hash.0), record.encode());
        self.rows.insert(repo::key(repo::CANONICAL, hash.0), vec![]);
        if let Block::Key(key) = block {
            self.rows.insert(
                repo::key(repo::KEYS, key.common.height.to_be_bytes()),
                hash.0.to_vec(),
            );
        } else if let Block::Micro(micro) = block {
            for tx in &micro.transactions {
                self.rows.insert(
                    repo::key(repo::TRANSACTIONS, tx.hash().0),
                    ae_tx::storage::encode(tx, repo::ReadConfig::default().transaction_record())
                        .unwrap(),
                );
            }
        }
        hash
    }
    fn header(&mut self, header: &Header, record: &Record) -> Hash256 {
        let block = match header {
            Header::Key(key) => Block::Key(key.clone()),
            Header::Micro(header) => Block::Micro(ae_chain::block::MicroBlock {
                header: header.clone(),
                transactions: vec![],
                proof: None,
            }),
        };
        self.block(&block, record)
    }
    fn apply(&mut self, plan: &repair::Plan) {
        for (key, value) in plan.writes() {
            self.rows.insert(
                key.clone(),
                value.clone().expect("repair only writes values"),
            );
        }
    }
}
fn record(roots: Roots) -> Record {
    Record {
        roots,
        difficulty: 987.into(),
        fees: 654.into(),
        fraud: true,
        fork: Hash256([45; 32]),
    }
}
fn initialize(network: &NetworkProfile, genesis: Hash256, algorithm: ConsensusAlgorithm) -> Memory {
    let mut memory = Memory::default();
    memory.rows.insert(
        repo::IDENTITY.to_vec(),
        repo::Identity::for_algorithm(network, genesis, Hash256::ZERO, algorithm).encode(),
    );
    memory
}
fn select(memory: &mut Memory, target: Hash256) {
    memory.rows.insert(
        repo::STATUS.to_vec(),
        Status {
            revision: 42,
            tip: Some(target),
        }
        .encode(),
    );
}
fn key_memory(
    row: &J,
    network: &NetworkProfile,
    algorithm: ConsensusAlgorithm,
) -> (Memory, Hash256, Trees) {
    let before = trees(&row["before"]);
    let after = trees(field(&row["result"]["value"], "state"));
    let settings = settings(row);
    let mut memory = initialize(network, settings.genesis_hash, algorithm);
    let mut input = record(Roots::of(&before));
    input.fees = 123.into();
    input.fraud = row["second_fraud"].as_bool().unwrap();
    for historical in history(row).values() {
        let mut stored = input.clone();
        stored.fees = historical.fees.clone().unwrap();
        stored.fraud = historical.reported_fraud.unwrap();
        memory.block(&Block::Key(historical.header.clone()), &stored);
    }
    if !row["previous_key"].is_null() {
        memory.block(&Block::Key(key_header(&row["previous_key"])), &input);
    }
    let previous = Header::decode(&bytes(&row["previous"]), HeaderMode::ProofOfWork).unwrap();
    let parent = memory.header(&previous, &input);
    let mut key = key_header(&row["header"]);
    assert_eq!(key.common.previous_hash, parent.0);
    key.common.state_hash = after.roots().hash().0;
    memory.nodes(&before);
    memory.nodes(&after);
    // Deliberately wrong target descriptors; existing accounting must survive.
    let target = memory.block(&Block::Key(key), &record(Roots::of(&before)));
    select(&mut memory, target);
    (memory, target, after)
}
fn micro_memory(
    row: &J,
    expected: &J,
    network: &NetworkProfile,
    algorithm: ConsensusAlgorithm,
) -> (Memory, Hash256, Trees) {
    let before = trees(&row["before"]);
    let after = trees(field(&expected["result"]["value"], "state"));
    let older = key_header(&row["older_key"]);
    let genesis = Header::Key(older.clone()).hash().unwrap();
    let mut memory = initialize(network, genesis, algorithm);
    let mut input = record(Roots::of(&before));
    input.fees = 123.into();
    input.fraud = row["mode"] == "double_report";
    memory.block(&Block::Key(older), &input);
    memory.block(&Block::Key(key_header(&row["previous_key"])), &input);
    let previous = Header::decode(&bytes(&row["previous"]), HeaderMode::ProofOfWork).unwrap();
    let parent = memory.header(&previous, &input);
    let block = Block::Micro(super::super::block(row));
    assert_eq!(block.header().common().previous_hash, parent.0);
    assert_eq!(block.header().common().state_hash, after.roots().hash().0);
    memory.nodes(&before);
    memory.nodes(&after);
    let target = memory.block(&block, &record(Roots::of(&before)));
    select(&mut memory, target);
    (memory, target, after)
}
fn check_plan(memory: &Memory, target: Hash256, after: &Trees, plan: &repair::Plan) {
    let view = memory.view();
    plan.validate_against(&view).unwrap();
    assert_eq!(plan.target(), target);
    let mut expected = view.require_record(target).unwrap();
    expected.roots = Roots::of(after);
    assert_eq!(plan.record_after(), &expected);
    assert!(
        plan.writes()
            .keys()
            .all(|key| key.first() == Some(&repo::NODES)
                || *key == repo::key(repo::RECORDS, target.0))
    );
    let mut repaired = memory.clone();
    repaired.apply(plan);
    for (key, value) in &memory.rows {
        if key.first() != Some(&repo::NODES) && *key != repo::key(repo::RECORDS, target.0) {
            assert_eq!(repaired.rows.get(key), Some(value));
        }
    }
    let current = repaired.view();
    assert_eq!(current.status(), view.status());
    let mut scan = current.scan_state(target, Default::default()).unwrap();
    while !scan.is_complete() {
        scan.next_page(Default::default()).unwrap();
    }
    assert_eq!(
        current.require_record(target).unwrap().roots,
        Roots::of(after)
    );
}

#[test]
fn repair_native_key_expiry_reward_and_custom_transition_roots_without_accounting_changes() {
    let demand = unpack_fixture(include_str!(
        "../../fixtures/erlang_on_demand_transition.json"
    ));
    let mut cases = 0;
    for (data, algorithm) in [
        (&*KEY, ConsensusAlgorithm::Cuckoo),
        (&demand, ConsensusAlgorithm::OnDemand),
    ] {
        for protocol in 1..=6 {
            let row = data["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| {
                    r["protocol"] == protocol
                        && r["mode"] == "rich"
                        && r["height"].as_u64().unwrap() > r["delay"].as_u64().unwrap()
                        && r["first_fraud"] == false
                        && r["second_fraud"] == false
                })
                .unwrap();
            with_context(row, |_, config| {
                config.fate = None;
                config.aevm = None;
                let (memory, target, after) = key_memory(row, config.network, algorithm);
                let mut rules = settings(row);
                rules.admission.now_ms = 0; // Historical repair does not read today's admission time.
                let view = memory.view();
                assert!(matches!(
                    repo::prepare(
                        &view,
                        &view.require_block(target).unwrap(),
                        config,
                        &rules,
                        Default::default()
                    ),
                    Err(repo::InsertError::Repository(repo::Error::AlreadyPresent))
                ));
                let plan =
                    repair::prepare(&view, target, config, &rules, Default::default()).unwrap();
                check_plan(&memory, target, &after, &plan);
                cases += 1;
            });
        }
    }
    for protocol in [2, 3] {
        let row = KEY["custom"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["protocol"] == protocol
                    && r["mode"] == "rich"
                    && r["parent_kind"] == "micro"
                    && r["advance"] == false
            })
            .unwrap();
        with_context(row, |_, config| {
            config.fate = None;
            config.aevm = None;
            let (memory, target, after) =
                key_memory(row, config.network, ConsensusAlgorithm::Cuckoo);
            let plan = repair::prepare(
                &memory.view(),
                target,
                config,
                &settings(row),
                Default::default(),
            )
            .unwrap();
            check_plan(&memory, target, &after, &plan);
            cases += 1;
        });
    }
    assert_eq!(cases, 14);
}

#[test]
fn repair_with_vm_history_matches_uncached_delayed_rewards_and_limits() {
    // The complete histories here reach genesis. Shorter fixture fragments
    // can settle the award but cannot supply all the VM's previous keys.
    for (height, delay, second_fraud) in [(3u64, 2u64, false), (181, 180, false), (181, 180, true)]
    {
        let case = KEY["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["protocol"] == 6
                    && r["height"] == height
                    && r["delay"] == delay
                    && r["mode"] == "rich"
                    && r["first_fraud"] == false
                    && r["second_fraud"] == second_fraud
                    && r["same_beneficiary"] == false
            })
            .unwrap();
        with_context(case, |_, config| {
            assert!(config.fate.is_some() && config.aevm.is_some());
            let (memory, target, after) =
                key_memory(case, config.network, ConsensusAlgorithm::Cuckoo);
            let view = memory.view();
            let mut rules = settings(case);
            let ancestors = case["history"].as_array().unwrap().len();
            assert_eq!(ancestors as u64, delay + 1);
            rules.max_reward_history = ancestors;
            let limits = repair::Limits {
                history: ancestors + 1, // VM history also counts the target.
                ..Default::default()
            };
            let cached = repair::prepare(&view, target, config, &rules, limits).unwrap();
            check_plan(&memory, target, &after, &cached);

            let mut short = limits;
            short.history -= 1;
            assert!(matches!(
                repair::prepare(&view, target, config, &rules, short),
                Err(repair::Failure::Repository(repo::Error::ResourceLimit))
            ));
            rules.max_reward_history -= 1;
            assert!(matches!(
                repair::prepare(&view, target, config, &rules, limits),
                Err(repair::Failure::Key(e))
                    if matches!(*e, transition::Error::Rewards(rewards::Error::ResourceLimit))
            ));
            rules.max_reward_history = ancestors;

            // The closing key's VM header remains readable. Its fee record
            // must still be fetched from this view for the delayed award.
            let closing = view.canonical_key(1).unwrap().unwrap();
            let mut missing = memory.clone();
            missing
                .rows
                .remove(&repo::key(repo::RECORDS, closing.0))
                .unwrap();
            let incomplete = missing.view();
            assert!(matches!(
                repair::prepare(&incomplete, target, config, &rules, limits),
                Err(repair::Failure::Repository(repo::Error::Missing(h))) if h == closing
            ));

            config.fate = None;
            config.aevm = None;
            let plain = repair::prepare(&view, target, config, &rules, short).unwrap();
            check_plan(&memory, target, &after, &plain);
            assert_eq!(cached.identity(), plain.identity());
            assert_eq!(cached.source_id(), plain.source_id());
            assert_eq!(cached.policy_generation(), plain.policy_generation());
            assert_eq!(cached.expected(), plain.expected());
            assert_eq!(cached.retention(), plain.retention());
            assert_eq!(cached.target(), plain.target());
            assert_eq!(cached.record_before(), plain.record_before());
            assert_eq!(cached.record_after(), plain.record_after());
            assert_eq!(cached.writes(), plain.writes());
            assert_eq!(cached.commit_bytes_limit(), plain.commit_bytes_limit());
            assert!(matches!(
                repair::prepare(&incomplete, target, config, &rules, short),
                Err(repair::Failure::Repository(repo::Error::Missing(h))) if h == closing
            ));
        });
    }
}

#[test]
fn repair_native_micro_roots_restore_missing_nodes_and_skip_insertion_only_admission() {
    let mut cases = 0;
    for protocol in 1..=6 {
        for algorithm in [ConsensusAlgorithm::Cuckoo, ConsensusAlgorithm::OnDemand] {
            let row = super::super::fixture(protocol, "spends", "key", "normal");
            super::super::configured(row, |config| {
                config.fate = None;
                config.aevm = None;
                let (mut memory, target, after) = micro_memory(row, row, config.network, algorithm);
                let lost = after.accounts.root_hash().unwrap();
                let node_key = repo::key(repo::NODES, lost.0);
                let original = memory.rows.remove(&node_key).unwrap();
                assert_ne!(trees(&row["before"]).accounts.root_hash(), Some(lost));
                let view = memory.view();
                let mut rules =
                    transition::Rules::new(super::super::rules(), view.identity().genesis);
                rules.admission.now_ms = 0;
                let plan =
                    repair::prepare(&view, target, config, &rules, Default::default()).unwrap();
                assert_eq!(plan.writes().get(&node_key), Some(&Some(original)));
                assert_eq!(view.source().node(&lost).unwrap(), None);
                check_plan(&memory, target, &after, &plan);
                cases += 1;
            });
        }
    }
    assert_eq!(cases, 12);
    for mode in ["bad_signature", "double_report"] {
        let parent = if mode == "double_report" {
            "micro"
        } else {
            "key"
        };
        let row = super::super::fixture(6, "spends", parent, mode);
        let expected = super::super::fixture(
            6,
            "spends",
            parent,
            if mode == "double_report" {
                "proof"
            } else {
                "normal"
            },
        );
        super::super::configured(row, |config| {
            config.fate = None;
            config.aevm = None;
            let (memory, target, after) =
                micro_memory(row, expected, config.network, ConsensusAlgorithm::Cuckoo);
            let rules =
                transition::Rules::new(super::super::rules(), memory.view().identity().genesis);
            let plan = repair::prepare(&memory.view(), target, config, &rules, Default::default())
                .unwrap();
            check_plan(&memory, target, &after, &plan);
            let mut original = trees(&row["before"]);
            super::super::with_parent(row, |parent| {
                let error = ex::pow_micro(
                    &super::super::block(row),
                    &mut original,
                    parent,
                    config,
                    &rules.admission,
                )
                .unwrap_err();
                if mode == "double_report" {
                    assert!(matches!(error, ex::Error::DoubleReportedFraud));
                } else {
                    assert!(matches!(error, ex::Error::Header(_)));
                }
            });
        });
    }
}

#[test]
fn repair_preconditions_limits_and_same_revision_changes_leave_the_snapshot_unchanged() {
    let row = super::super::fixture(6, "spends", "key", "normal");
    super::super::configured(row, |config| {
        config.fate = None;
        config.aevm = None;
        let (memory, target, _) =
            micro_memory(row, row, config.network, ConsensusAlgorithm::Cuckoo);
        let view = memory.view();
        let rules = transition::Rules::new(super::super::rules(), view.identity().genesis);
        let plan = repair::prepare(&view, target, config, &rules, Default::default()).unwrap();
        for mode in 0..7 {
            let mut changed = memory.clone();
            match mode {
                0 => {
                    changed.rows.remove(&repo::key(repo::CANONICAL, target.0));
                }
                1 => {
                    changed.rows.remove(&repo::key(repo::RECORDS, target.0));
                }
                2 => {
                    changed.rows.remove(&repo::key(
                        repo::RECORDS,
                        view.require_header(target).unwrap().common().previous_hash,
                    ));
                }
                3 => {
                    changed.generation += 1;
                }
                4 => {
                    let mut before = view.require_record(target).unwrap();
                    before.fees = 999.into();
                    changed
                        .rows
                        .insert(repo::key(repo::RECORDS, target.0), before.encode());
                }
                5 => {
                    changed.rows.insert(
                        repo::GC_STATE.to_vec(),
                        repo::retention::State {
                            epoch: 1,
                            height: 1,
                            floors: [1; 8],
                            phase: repo::retention::Phase::Complete,
                            ..Default::default()
                        }
                        .encode(),
                    );
                }
                _ => {
                    changed.rows.insert(
                        repo::STATUS.to_vec(),
                        Status {
                            revision: 43,
                            ..view.status()
                        }
                        .encode(),
                    );
                }
            }
            let snapshot = changed.rows.clone();
            if mode != 2 {
                assert!(plan.validate_against(&changed.view()).is_err());
            }
            if mode <= 2 {
                assert!(
                    repair::prepare(&changed.view(), target, config, &rules, Default::default())
                        .is_err()
                );
            }
            assert_eq!(changed.rows, snapshot);
        }
        for mode in 0..3 {
            let mut limits = repair::Limits::default();
            match mode {
                0 => limits.commit_bytes = 0,
                1 => limits.closure.nodes = 0,
                _ => limits.overlay.nodes = 0,
            }
            assert!(repair::prepare(&view, target, config, &rules, limits).is_err());
        }
        assert!(matches!(
            repair::prepare(
                &view,
                view.identity().genesis,
                config,
                &rules,
                Default::default()
            ),
            Err(repair::Failure::Genesis)
        ));
        assert!(matches!(
            repair::prepare(
                &view,
                Hash256([254; 32]),
                config,
                &rules,
                Default::default()
            ),
            Err(repair::Failure::Repository(repo::Error::Missing(_)))
        ));
        assert_eq!(view.source().rows, memory.rows);
    });
}

#[test]
fn repair_key_retention_boundary_uses_preceding_generation_without_lowering_the_floor() {
    let row = KEY["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["protocol"] == 6
                && r["mode"] == "rich"
                && r["height"] == 2
                && r["second_fraud"] == false
        })
        .unwrap();
    with_context(row, |_, config| {
        config.fate = None;
        config.aevm = None;
        let (mut memory, target, after) =
            key_memory(row, config.network, ConsensusAlgorithm::Cuckoo);
        let height = memory
            .view()
            .require_header(target)
            .unwrap()
            .common()
            .height;
        let retention = repo::retention::State {
            epoch: 1,
            height,
            floors: [height; 8],
            phase: repo::retention::Phase::Complete,
            ..Default::default()
        };
        memory
            .rows
            .insert(repo::GC_STATE.to_vec(), retention.encode());
        let view = memory.view();
        let parent = Hash256(view.require_header(target).unwrap().common().previous_hash);
        assert!(matches!(
            view.trees(parent, Default::default()),
            Err(repo::Error::Pruned { .. })
        ));
        let plan =
            repair::prepare(&view, target, config, &settings(row), Default::default()).unwrap();
        check_plan(&memory, target, &after, &plan);
        assert_eq!(plan.retention(), &retention);
    });
}

#[test]
fn repair_checks_output_hash_and_untouched_expiry_cache_descendants() {
    let row = super::super::fixture(6, "spends", "key", "normal");
    super::super::configured(row, |config| {
        config.fate = None;
        config.aevm = None;
        let (memory, target, mut after) =
            micro_memory(row, row, config.network, ConsensusAlgorithm::Cuckoo);
        let view = memory.view();
        let rules = transition::Rules::new(super::super::rules(), view.identity().genesis);
        let mut wrong = memory.clone();
        let Block::Micro(mut block) = view.require_block(target).unwrap() else {
            panic!()
        };
        block.header.common.state_hash = [19; 32];
        let bad = wrong.block(&Block::Micro(block), &view.require_record(target).unwrap());
        select(&mut wrong, bad);
        let original = wrong.rows.clone();
        assert!(
            matches!(repair::prepare(&wrong.view(), bad, config, &rules, Default::default()),
            Err(repair::Failure::Micro(error)) if matches!(*error, ex::Error::StateHash { .. }))
        );
        assert_eq!(wrong.rows, original);

        // Expiry roots are stored beside the six header roots. An untouched
        // descendant must be checked even when transaction execution succeeds.
        let mut cache = Trie::default();
        for index in 0u8..8 {
            cache
                .put(
                    &ae_trie::Nibbles::from_bytes(&[index, 0]),
                    ae_trie::Value::Bytes(vec![index; 64]),
                )
                .unwrap();
        }
        let cache_root = cache.root_hash().unwrap();
        let mut cursor = ae_trie::scan::Cursor::new([cache_root], Default::default()).unwrap();
        let mut reachable = None;
        while !cursor.is_complete() {
            let page = cursor.page(cache.store(), Default::default()).unwrap();
            if let Some(node) = page.nodes.into_iter().find(|node| node.hash != cache_root) {
                reachable = Some((node.hash, node.bytes));
                break;
            }
            cursor = page.next;
        }
        let (lost, bytes) = reachable.expect("cache has a reachable non-root descendant");
        let mut damaged = memory.clone();
        for (hash, bytes) in cache.store().nodes() {
            damaged
                .rows
                .insert(repo::key(repo::NODES, hash.0), bytes.clone());
        }
        let parent = Hash256(view.require_header(target).unwrap().common().previous_hash);
        let mut parent_record = view.require_record(parent).unwrap();
        parent_record.roots.names = Some(cache_root);
        damaged
            .rows
            .insert(repo::key(repo::RECORDS, parent.0), parent_record.encode());
        damaged.rows.remove(&repo::key(repo::NODES, lost.0));
        let before = damaged.rows.clone();
        assert!(
            matches!(repair::prepare(&damaged.view(), target, config, &rules, Default::default()),
            Err(repair::Failure::Repository(repo::Error::Trie(ae_trie::Error::MissingNode(hash)))) if hash == lost)
        );
        assert_eq!(damaged.rows, before);
        damaged.rows.insert(repo::key(repo::NODES, lost.0), bytes);
        after.names = Names::from_roots(
            after.names.root_hash(),
            Some(cache_root),
            after.names.tree().store().clone(),
            cache.into_store(),
        )
        .unwrap();
        let plan =
            repair::prepare(&damaged.view(), target, config, &rules, Default::default()).unwrap();
        check_plan(&damaged, target, &after, &plan);
    });
}
