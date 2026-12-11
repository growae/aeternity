use super::*;
use ae_hyperchain::chain::{self, LookupError, RunEnv};

#[derive(Debug, Clone, Copy)]
enum Fault {
    MissingRecord,
    Backend,
    Budget,
    CorruptRecord,
    WrongRoots,
    MissingTrie,
    Pruned,
}
#[derive(Debug, Clone)]
struct Source<S> {
    inner: Probe<S>,
    record: Vec<u8>,
    fault: Fault,
    retention: Vec<u8>,
}
impl<S: Read> Source<S> {
    fn read(&self, key: &[u8], bytes: Option<usize>) -> Result<Option<Vec<u8>>, repo::Error> {
        if key == repo::GC_STATE && matches!(self.fault, Fault::Pruned) {
            return Ok(Some(self.retention.clone()));
        }
        if key != self.record {
            return match bytes {
                Some(bytes) => self.inner.get_bounded(key, bytes),
                None => self.inner.get(key),
            };
        }
        self.inner.record(key)?;
        let value = match self.fault {
            Fault::MissingRecord => None,
            Fault::Backend => return Err(repo::Error::Backend("EOE state fixture".into())),
            Fault::Budget => return Err(repo::Error::ResourceLimit),
            Fault::CorruptRecord => Some(vec![0]),
            Fault::WrongRoots => {
                let bytes = self.inner.inner.get(key)?.unwrap();
                let mut record = repo::Record::decode(&bytes)?;
                assert!(record.roots.state.accounts.is_some());
                record.roots.state.accounts = None;
                Some(record.encode())
            }
            Fault::MissingTrie | Fault::Pruned => self.inner.inner.get(key)?,
        };
        if bytes.is_some_and(|limit| value.as_ref().is_some_and(|v| v.len() > limit)) {
            return Err(repo::Error::ResourceLimit);
        }
        Ok(value)
    }
}
impl<S: Read> NodeReader for Source<S> {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        if matches!(self.fault, Fault::MissingTrie) {
            self.inner.trace.lock().unwrap().push(Access::Trie(*hash));
            return Ok(None);
        }
        self.inner.node(hash)
    }
    fn verify_node_hashes(&self) -> bool {
        self.inner.verify_node_hashes()
    }
    fn decode_limits(&self) -> ae_codec::rlp::DecodeLimits {
        self.inner.decode_limits()
    }
}
impl<S: Read> Read for Source<S> {
    fn source_id(&self) -> u64 {
        self.inner.source_id()
    }
    fn resilience(&self) -> ae_chain::resilience::Snapshot {
        self.inner.resilience()
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        self.read(key, None)
    }
    fn get_bounded(&self, key: &[u8], bytes: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        self.read(key, Some(bytes))
    }
    fn prefix(&self, key: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        self.inner.prefix(key, limit)
    }
    fn range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        self.inner.range(start, end, limit)
    }
    fn visit_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: usize,
        visit: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        self.inner.visit_range(start, end, limit, visit)
    }
}
fn fault_view<'a>(
    view: &repo::View<Snapshot<'a>>,
    block: &Block,
    fault: Fault,
    trace: &Trace,
) -> repo::View<Source<Snapshot<'a>>> {
    let observed = probe(view, block, Deny::None, trace);
    let retention = view
        .retention()
        .unwrap()
        .start(block.header().common().height, Default::default())
        .unwrap()
        .encode();
    repo::View::load_with_config(
        Source {
            inner: observed.source().clone(),
            record: repo::key(repo::RECORDS, block.header().common().previous_hash),
            fault,
            retention,
        },
        view.config().clone(),
    )
    .unwrap()
}
fn invalid_eoe<S>(error: &repo::HyperchainError<(), S>) -> bool {
    matches!(error, repo::HyperchainError::Execution(error) if matches!(**error, hyperchain::Error::InvalidEndOfEpoch))
}
fn record_reads(trace: &Trace, hash: Hash256) -> usize {
    let key = repo::key(repo::RECORDS, hash.0);
    trace
        .lock()
        .unwrap()
        .iter()
        .filter(|access| **access == Access::Record(key.clone()))
        .count()
}

#[test]
fn eoe_absent_parent_record_rejects_once_before_height_without_changing_dry_run() {
    let node = fixture::Node::new(0);
    let (mut state, mut host) = seed(&node, 5);
    let block = node.blocks()[5].clone();
    assert!(matches!(&block, Block::Key(key) if key.end_of_epoch));
    let parent = Hash256(block.header().common().previous_hash);
    let view = node.db.view().unwrap();
    let checkpoint = view.hyperchain_checkpoint().unwrap();
    let record = view.require_record(parent).unwrap();
    let before = (state.clone(), host.clone());
    for origin in [Origin::Sync, Origin::Created, Origin::Gossip] {
        let trace = Trace::default();
        let missing = fault_view(&view, &block, Fault::MissingRecord, &trace);
        assert!(missing.header(parent).unwrap().is_some());
        let mut config = node.config.clone();
        config.limits.policy.origin = origin;
        let error = attempt(
            &missing,
            &block,
            &config,
            &mut state,
            &mut host,
            &source(&trace, true),
        )
        .unwrap_err();
        assert!(invalid_eoe(&error), "{origin:?}: {error:?}");
        assert!(!error.is_operational::<fixture::Parent>());
        assert_eq!(record_reads(&trace, parent), 1);
        assert!(!trace.lock().unwrap().contains(&Access::Height));
        assert!(
            !trace
                .lock()
                .unwrap()
                .iter()
                .any(|a| matches!(a, Access::Trie(_)))
        );
        assert_eq!((&state, &host), (&before.0, &before.1));

        // The same absent row retains the established public contract-query
        // and direct tree-read behavior; only the EOE caller sees absence.
        trace.lock().unwrap().clear();
        let reader = config
            .reader(missing.clone(), config.profile.clone())
            .unwrap();
        assert!(matches!(
            reader.view(&RunEnv::Hash(parent.0.to_vec())),
            Err(chain::Error::Lookup(LookupError::StateGarbageCollected))
        ));
        assert_eq!(record_reads(&trace, parent), 1);
        assert!(matches!(
            missing.trees(parent, config.limits.overlay),
            Err(repo::Error::Missing(hash)) if hash == parent
        ));
        assert_eq!(node.db.view().unwrap().status(), view.status());
        assert_eq!(
            node.db.view().unwrap().hyperchain_checkpoint().unwrap(),
            checkpoint
        );
        assert_eq!(
            node.db.view().unwrap().require_record(parent).unwrap(),
            record
        );
    }
}

#[test]
fn eoe_wrong_target_still_precedes_absent_or_failed_parent_state() {
    let node = fixture::Node::new(0);
    let (mut state, mut host) = seed(&node, 5);
    let original = node.blocks()[5].clone();
    let mut block = original.clone();
    let Block::Key(key) = &mut block else {
        panic!()
    };
    key.target += 1;
    resign(&mut block, &original);
    let view = node.db.view().unwrap();
    let before = (state.clone(), host.clone());
    for fault in [
        Fault::MissingRecord,
        Fault::Backend,
        Fault::Budget,
        Fault::CorruptRecord,
    ] {
        let trace = Trace::default();
        let selected = fault_view(&view, &block, fault, &trace);
        let error = attempt(
            &selected,
            &block,
            &node.config,
            &mut state,
            &mut host,
            &source(&trace, true),
        )
        .unwrap_err();
        assert!(invalid_eoe(&error), "{fault:?}: {error:?}");
        assert!(!error.is_operational::<fixture::Parent>());
        let reads = trace.lock().unwrap().clone();
        assert!(reads.is_empty(), "{fault:?}: {reads:?}");
        assert_eq!((&state, &host), (&before.0, &before.1));
        assert_eq!(node.db.view().unwrap().status(), view.status());
    }
}

#[test]
fn eoe_pruned_corrupt_backend_budget_and_missing_trie_remain_operational() {
    let node = fixture::Node::new(0);
    let (mut state, mut host) = seed(&node, 5);
    let original = node.blocks()[5].clone();
    let view = node.db.view().unwrap();
    let checkpoint = view.hyperchain_checkpoint().unwrap();
    let before = (state.clone(), host.clone());
    for fault in [
        Fault::Backend,
        Fault::Budget,
        Fault::CorruptRecord,
        Fault::WrongRoots,
        Fault::MissingTrie,
        Fault::Pruned,
    ] {
        let mut block = original.clone();
        if matches!(fault, Fault::Pruned) {
            // Use the stored key predecessor at H-1 so candidate H passes its
            // floor check but selected state acquisition observes the floor.
            let Block::Key(key) = &mut block else {
                panic!()
            };
            key.common.previous_hash = key.common.previous_key_hash;
            resign(&mut block, &original);
            let parent = view
                .require_header(Hash256(block.header().common().previous_hash))
                .unwrap();
            assert!(parent.common().height < block.header().common().height);
        }
        for origin in [Origin::Created, Origin::Gossip] {
            let trace = Trace::default();
            let selected = fault_view(&view, &block, fault, &trace);
            let mut config = node.config.clone();
            config.limits.policy.origin = origin;
            let error = attempt(
                &selected,
                &block,
                &config,
                &mut state,
                &mut host,
                &source(&trace, true),
            )
            .unwrap_err();
            assert!(!invalid_eoe(&error), "{fault:?}: {error:?}");
            assert!(
                error.is_operational::<fixture::Parent>(),
                "{fault:?}: {error:?}"
            );
            match fault {
                Fault::Pruned => assert!(
                    matches!(
                        error,
                        repo::HyperchainError::Query(chain::Error::Lookup(
                            LookupError::StateGarbageCollected
                        ))
                    ),
                    "{error:?}"
                ),
                Fault::Budget => assert!(
                    matches!(
                        error,
                        repo::HyperchainError::Query(chain::Error::ResourceLimit)
                    ),
                    "{error:?}"
                ),
                _ => assert!(
                    matches!(
                        error,
                        repo::HyperchainError::Query(chain::Error::Lookup(LookupError::Backend(_)))
                    ),
                    "{fault:?}: {error:?}"
                ),
            }
            assert!(!trace.lock().unwrap().contains(&Access::Height));
            assert_eq!((&state, &host), (&before.0, &before.1));
            assert_eq!(node.db.view().unwrap().status(), view.status());
            assert_eq!(
                node.db.view().unwrap().hyperchain_checkpoint().unwrap(),
                checkpoint
            );
        }
    }
}

#[test]
fn eoe_absence_is_checked_at_candidate_parent_even_when_selected_tip_has_state() {
    let node = fixture::Node::new(0);
    let (mut state, mut host) = seed(&node, 5);
    let closing = node.blocks()[5].clone();
    let normal_parent = Hash256(closing.header().common().previous_hash);
    let alternate =
        fixture::block(&node.corpus["rows"][node.index]["rows"][4]["fork_probe"]["micro"]);
    let mut config = node.config.clone();
    config.limits.policy.origin = Origin::Sync;
    let update = repo::prepare_hyperchain(
        &node.db.view().unwrap(),
        &alternate,
        &config,
        HC_NOW,
        &mut state,
        &mut host,
    )
    .unwrap();
    node.db.commit(update).unwrap();
    let view = node.db.view().unwrap();
    let tip = view.status().tip.unwrap();
    assert_eq!(tip, alternate.hash().unwrap());
    assert_ne!(tip, normal_parent);
    let checkpoint = view.hyperchain_checkpoint().unwrap();
    let before = (state.clone(), host.clone());
    let trace = Trace::default();
    let missing = fault_view(&view, &closing, Fault::MissingRecord, &trace);
    assert!(missing.record(tip).unwrap().is_some());
    trace.lock().unwrap().clear();
    config.limits.policy.origin = Origin::Gossip;
    let error = attempt(
        &missing,
        &closing,
        &config,
        &mut state,
        &mut host,
        &source(&trace, true),
    )
    .unwrap_err();
    assert!(invalid_eoe(&error), "{error:?}");
    assert_eq!(record_reads(&trace, normal_parent), 1);
    assert_eq!(record_reads(&trace, tip), 0);
    assert!(!trace.lock().unwrap().contains(&Access::Height));
    assert_eq!((&state, &host), (&before.0, &before.1));
    assert_eq!(node.db.view().unwrap().status(), view.status());
    assert_eq!(
        node.db.view().unwrap().hyperchain_checkpoint().unwrap(),
        checkpoint
    );
}
