use super::{HC_NOW, fixture};
use ae_chain::{
    block::Block,
    gossip::height::{Binding, ReadError},
    hyperchain,
    repository::{self as repo, Read, ledger::Origin},
};
use ae_hyperchain::{block::State, signing};
use ae_storage::Snapshot;
use ae_trie::NodeReader;
use ae_types::Hash256;
use ae_vm_fate::{maps::order::Otp26, value::ObjectPayload};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

type HcConfig = ae_storage::hyperchain::Config<Otp26>;
type Trace = Arc<Mutex<Vec<Access>>>;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Access {
    Record(Vec<u8>),
    Trie(Hash256),
    History(Vec<u8>),
    Height,
}
#[derive(Debug, Clone, Copy)]
enum Deny {
    State,
    Record,
    Trie,
    None,
}
#[derive(Debug, Clone)]
struct Probe<S> {
    inner: S,
    headers: BTreeSet<Vec<u8>>,
    trace: Trace,
    deny: Deny,
}
impl<S: Read> Probe<S> {
    fn record(&self, key: &[u8]) -> Result<(), repo::Error> {
        let access = match key.first() {
            Some(&repo::RECORDS) => Some(Access::Record(key.to_vec())),
            Some(&repo::KEYS) | Some(&repo::CANONICAL) => Some(Access::History(key.to_vec())),
            Some(&repo::BLOCKS) if !self.headers.contains(key) => {
                Some(Access::History(key.to_vec()))
            }
            _ => None,
        };
        if let Some(access) = access {
            let denied = matches!(self.deny, Deny::State)
                || matches!((&access, self.deny), (Access::Record(_), Deny::Record));
            self.trace.lock().unwrap().push(access);
            if denied {
                return Err(repo::Error::Backend(
                    "context-order denied state read".into(),
                ));
            }
        }
        Ok(())
    }
}
impl<S: Read> NodeReader for Probe<S> {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        self.trace.lock().unwrap().push(Access::Trie(*hash));
        if matches!(self.deny, Deny::State | Deny::Trie) {
            return Err(ae_trie::Error::Backend(
                "context-order denied trie read".into(),
            ));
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
impl<S: Read> Read for Probe<S> {
    fn source_id(&self) -> u64 {
        self.inner.source_id()
    }
    fn resilience(&self) -> ae_chain::resilience::Snapshot {
        self.inner.resilience()
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        self.record(key)?;
        self.inner.get(key)
    }
    fn get_bounded(&self, key: &[u8], bytes: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        self.record(key)?;
        self.inner.get_bounded(key, bytes)
    }
    fn prefix(&self, prefix: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        self.record(prefix)?;
        self.inner.prefix(prefix, limit)
    }
    fn range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<repo::Entries, repo::Error> {
        self.record(start)?;
        self.inner.range(start, end, limit)
    }
    fn visit_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: usize,
        visit: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        self.record(start)?;
        self.inner.visit_range(start, end, limit, visit)
    }
}
fn probe<'a>(
    view: &repo::View<Snapshot<'a>>,
    candidate: &Block,
    deny: Deny,
    trace: &Trace,
) -> repo::View<Probe<Snapshot<'a>>> {
    // These are the direct insertion headers. Any older branch/selected
    // header, canonical index, accounting record or trie node is observable.
    let headers = [
        candidate.hash().unwrap(),
        view.status().tip.unwrap(),
        Hash256(candidate.header().common().previous_hash),
        Hash256(candidate.header().common().previous_key_hash),
    ]
    .into_iter()
    .map(|h| repo::key(repo::BLOCKS, h.0))
    .collect();
    repo::View::load_with_config(
        Probe {
            inner: view.source().clone(),
            headers,
            trace: trace.clone(),
            deny,
        },
        view.config().clone(),
    )
    .unwrap()
}
fn source(trace: &Trace, fail: bool) -> Binding {
    let trace = trace.clone();
    Binding::new(Arc::new(move || {
        trace.lock().unwrap().push(Access::Height);
        if fail {
            Err(ReadError::Arithmetic)
        } else {
            Ok(5u64.into())
        }
    }))
}
fn attempt<S: Read>(
    view: &repo::View<S>,
    block: &Block,
    config: &HcConfig,
    state: &mut State,
    host: &mut fixture::Parent,
    height: &Binding,
) -> Result<repo::Update, repo::HyperchainError<(), S>> {
    repo::prepare_hyperchain_observed_with_height(
        view,
        block,
        config,
        HC_NOW,
        state,
        host,
        None,
        Some(height),
    )
}
fn seed(node: &fixture::Node, count: usize) -> (State, fixture::Parent) {
    let (mut state, mut host) = (State::default(), fixture::Parent::default());
    let mut config = node.config.clone();
    config.limits.policy.origin = Origin::Sync;
    for block in node.blocks().iter().take(count) {
        let update = repo::prepare_hyperchain(
            &node.db.view().unwrap(),
            block,
            &config,
            HC_NOW,
            &mut state,
            &mut host,
        )
        .unwrap();
        node.db.commit(update).unwrap();
    }
    if count != 0 {
        node.check(count - 1);
    }
    (state, host)
}
fn signer(block: &Block) -> ae_crypto::Ed25519SecretKey {
    let bytes = block.header().signature_bytes().unwrap();
    (12..=14)
        .map(fixture::conductor::signer)
        .find(|key| {
            let signature = key.sign(&bytes).0;
            match block {
                Block::Micro(m) => m.header.signature == signature,
                Block::Key(k) => k.seal[..16]
                    .iter()
                    .flat_map(|n| n.to_be_bytes())
                    .eq(signature),
            }
        })
        .unwrap()
}
fn resign(block: &mut Block, original: &Block) {
    let signature = signer(original)
        .sign(&block.header().signature_bytes().unwrap())
        .0;
    match block {
        Block::Micro(m) => m.header.signature = signature,
        Block::Key(k) => {
            for (word, bytes) in k.seal[..16].iter_mut().zip(signature.chunks_exact(4)) {
                *word = u32::from_be_bytes(bytes.try_into().unwrap());
            }
        }
    }
}
fn cached(block: &Block) -> State {
    let mut state = State::default();
    let key = signer(block).public_key();
    state
        .leaders
        .insert(
            1.into(),
            block.header().common().height.into(),
            1.into(),
            vec![ObjectPayload::Bytes(key.0.to_vec())],
            Default::default(),
        )
        .unwrap();
    state
}
fn height_error<S>(error: &repo::HyperchainError<(), S>) -> bool {
    matches!(
        error,
        repo::HyperchainError::Common(repo::InsertError::GossipHeight(ReadError::Arithmetic))
    )
}

#[test]
fn header_target_eoe_count_and_time_reject_without_parent_state_or_history() {
    for case in 0..4 {
        let node = fixture::Node::new(0);
        let count = usize::from(case != 3);
        let (mut state, mut host) = seed(&node, count);
        let original = node.blocks()[count].clone();
        let mut bad = original.clone();
        match &mut bad {
            Block::Key(k) => match case {
                0 => k.target += 19,
                1 => {
                    k.end_of_epoch = true;
                    k.target = k.common.height as u32 + 1;
                }
                2 => k.time = HC_NOW + 540_000,
                _ => unreachable!(),
            },
            Block::Micro(m) => {
                let previous = node
                    .db
                    .view()
                    .unwrap()
                    .require_header(Hash256(m.header.common.previous_hash))
                    .unwrap();
                m.header.time = ae_consensus::headers::timestamp(&previous);
            }
        }
        resign(&mut bad, &original);
        let before = (state.clone(), host.clone());
        let view = node.db.view().unwrap();
        let status = view.status();
        let checkpoint = view.hyperchain_checkpoint().unwrap();
        for origin in [Origin::Sync, Origin::Created, Origin::Gossip] {
            let trace = Trace::default();
            let restricted = probe(&view, &bad, Deny::State, &trace);
            let mut config = node.config.clone();
            config.limits.policy.origin = origin;
            let error = attempt(
                &restricted,
                &bad,
                &config,
                &mut state,
                &mut host,
                &source(&trace, true),
            )
            .unwrap_err();
            let expected = matches!(&error, repo::HyperchainError::Execution(e) if match case {
                0 => matches!(**e, hyperchain::Error::WrongTarget),
                1 => matches!(**e, hyperchain::Error::InvalidEndOfEpoch),
                2 => matches!(**e, hyperchain::Error::FutureTimestamp),
                3 => matches!(**e, hyperchain::Error::MicroInterval),
                _ => false,
            });
            assert!(expected, "case {case}, {origin:?}: {error:?}");
            assert!(!error.is_operational::<fixture::Parent>());
            let reads = trace.lock().unwrap().clone();
            assert!(reads.is_empty(), "{reads:?}");
            assert_eq!((&state, &host), (&before.0, &before.1));
            assert_eq!(node.db.view().unwrap().status(), status);
            assert_eq!(
                node.db.view().unwrap().hyperchain_checkpoint().unwrap(),
                checkpoint
            );
        }
    }
}

#[test]
fn cached_micro_signature_rejects_without_parent_state_or_height_reads() {
    let node = fixture::Node::new(0);
    let original = node.blocks()[0].clone();
    let mut bad = original.clone();
    let Block::Micro(m) = &mut bad else { panic!() };
    m.header.signature[0] ^= 1;
    let mut state = cached(&original);
    let mut host = fixture::Parent {
        unavailable: true,
        ..Default::default()
    };
    let before = (state.clone(), host.clone());
    let view = node.db.view().unwrap();
    let checkpoint = view.hyperchain_checkpoint().unwrap();
    for origin in [Origin::Sync, Origin::Created, Origin::Gossip] {
        let trace = Trace::default();
        let restricted = probe(&view, &bad, Deny::State, &trace);
        let mut config = node.config.clone();
        config.limits.policy.origin = origin;
        let error = attempt(
            &restricted,
            &bad,
            &config,
            &mut state,
            &mut host,
            &source(&trace, true),
        )
        .unwrap_err();
        assert!(
            matches!(&error, repo::HyperchainError::Execution(e)
            if matches!(**e, hyperchain::Error::Micro(signing::MicroError::Signing(signing::Error::Signature)))),
            "{origin:?}: {error:?}"
        );
        assert!(!error.is_operational::<fixture::Parent>());
        assert!(trace.lock().unwrap().is_empty());
        assert_eq!((&state, &host), (&before.0, &before.1));
        assert_eq!(node.db.view().unwrap().status(), view.status());
        assert_eq!(
            node.db.view().unwrap().hyperchain_checkpoint().unwrap(),
            checkpoint
        );
    }
}

#[test]
fn normal_key_and_cached_micro_read_captured_height_before_parent_accounting() {
    for key in [false, true] {
        let node = fixture::Node::new(0);
        let index = usize::from(key);
        let (mut state, mut host) = seed(&node, index);
        let block = node.blocks()[index].clone();
        if !key {
            state = cached(&block);
        }
        host.unavailable = true;
        let before = (state.clone(), host.clone());
        let view = node.db.view().unwrap();
        let checkpoint = view.hyperchain_checkpoint().unwrap();
        let record = Access::Record(repo::key(
            repo::RECORDS,
            block.header().common().previous_hash,
        ));
        for origin in [Origin::Sync, Origin::Created, Origin::Gossip] {
            let trace = Trace::default();
            let restricted = probe(&view, &block, Deny::State, &trace);
            let mut config = node.config.clone();
            config.limits.policy.origin = origin;
            let error = attempt(
                &restricted,
                &block,
                &config,
                &mut state,
                &mut host,
                &source(&trace, true),
            )
            .unwrap_err();
            if matches!(origin, Origin::Sync) {
                assert!(
                    matches!(&error, repo::HyperchainError::Repository(repo::Error::Backend(message)) if message == "context-order denied state read"),
                    "{error:?}"
                );
                assert_eq!(*trace.lock().unwrap(), vec![record.clone()]);
            } else {
                assert!(height_error(&error), "{error:?}");
                assert_eq!(*trace.lock().unwrap(), vec![Access::Height]);
                // Reuse the exact immutable repository/cache/host after the
                // failed getter. Acceptance must reveal the deferred record.
                trace.lock().unwrap().clear();
                let error = attempt(
                    &restricted,
                    &block,
                    &config,
                    &mut state,
                    &mut host,
                    &source(&trace, false),
                )
                .unwrap_err();
                assert!(
                    matches!(&error, repo::HyperchainError::Repository(repo::Error::Backend(message)) if message == "context-order denied state read"),
                    "{error:?}"
                );
                assert_eq!(*trace.lock().unwrap(), vec![Access::Height, record.clone()]);
            }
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
fn uncached_micro_and_valid_eoe_keep_selected_state_reads_before_captured_height() {
    for eoe in [false, true] {
        let node = fixture::Node::new(0);
        let index = if eoe { 5 } else { 0 };
        let (mut state, mut host) = seed(&node, index);
        let block = node.blocks()[index].clone();
        assert_eq!(matches!(&block, Block::Key(k) if k.end_of_epoch), eoe);
        if !eoe {
            assert_eq!(state, State::default());
        }
        let before = (state.clone(), host.clone());
        let view = node.db.view().unwrap();
        let checkpoint = view.hyperchain_checkpoint().unwrap();
        for origin in [Origin::Created, Origin::Gossip] {
            let mut config = node.config.clone();
            config.limits.policy.origin = origin;
            for deny in [Deny::Record, Deny::Trie, Deny::None] {
                let trace = Trace::default();
                let restricted = probe(&view, &block, deny, &trace);
                let error = attempt(
                    &restricted,
                    &block,
                    &config,
                    &mut state,
                    &mut host,
                    &source(&trace, true),
                )
                .unwrap_err();
                let reads = trace.lock().unwrap().clone();
                assert!(
                    matches!(reads.first(), Some(Access::Record(_))),
                    "{eoe} {deny:?}: {reads:?}"
                );
                match deny {
                    Deny::Record => assert_eq!(reads.len(), 1, "{reads:?}"),
                    Deny::Trie => {
                        assert!(
                            reads.iter().any(|r| matches!(r, Access::Trie(_))),
                            "{reads:?}"
                        );
                        assert!(!reads.contains(&Access::Height));
                    }
                    Deny::None => {
                        assert!(height_error(&error), "{eoe}: {error:?}");
                        assert!(
                            reads.iter().any(|r| matches!(r, Access::Trie(_))),
                            "{reads:?}"
                        );
                        assert_eq!(reads.last(), Some(&Access::Height));
                        assert_eq!(reads.iter().filter(|r| **r == Access::Height).count(), 1);
                    }
                    Deny::State => unreachable!(),
                }
                if !matches!(deny, Deny::None) {
                    assert!(error.is_operational::<fixture::Parent>(), "{error:?}");
                    if eoe {
                        assert!(
                            matches!(&error, repo::HyperchainError::Query(_)),
                            "{error:?}"
                        );
                    } else {
                        assert!(
                            matches!(&error, repo::HyperchainError::Execution(e) if matches!(**e, hyperchain::Error::Micro(signing::MicroError::Leader(_)))),
                            "{error:?}"
                        );
                    }
                }
                assert_eq!((&state, &host), (&before.0, &before.1));
                assert_eq!(node.db.view().unwrap().status(), view.status());
                assert_eq!(
                    node.db.view().unwrap().hyperchain_checkpoint().unwrap(),
                    checkpoint
                );
            }
        }
    }
}

#[test]
fn cold_signature_failure_retains_native_cache_prefix_without_durable_publication() {
    let node = fixture::Node::new(0);
    let original = node.blocks()[0].clone();
    let mut bad = original.clone();
    let Block::Micro(m) = &mut bad else { panic!() };
    m.header.signature[0] ^= 1;
    let view = node.db.view().unwrap();
    let checkpoint = view.hyperchain_checkpoint().unwrap();
    for origin in [Origin::Sync, Origin::Created, Origin::Gossip] {
        let (mut state, mut host) = (State::default(), fixture::Parent::default());
        let trace = Trace::default();
        let unrestricted = probe(&view, &bad, Deny::None, &trace);
        let mut config = node.config.clone();
        config.limits.policy.origin = origin;
        let error = attempt(
            &unrestricted,
            &bad,
            &config,
            &mut state,
            &mut host,
            &source(&trace, true),
        )
        .unwrap_err();
        assert!(
            matches!(&error, repo::HyperchainError::Execution(e)
            if matches!(**e, hyperchain::Error::Micro(signing::MicroError::Signing(signing::Error::Signature)))),
            "{origin:?}: {error:?}"
        );
        assert!(!error.is_operational::<fixture::Parent>());
        let reads = trace.lock().unwrap().clone();
        assert!(reads.iter().any(|r| matches!(r, Access::Record(_))));
        assert!(reads.iter().any(|r| matches!(r, Access::Trie(_))));
        assert!(!reads.contains(&Access::Height));
        assert_eq!(
            state
                .leaders
                .leader(&bad.header().common().height.into())
                .unwrap(),
            &ObjectPayload::Bytes(signer(&original).public_key().0.to_vec())
        );
        assert_ne!(state, State::default());
        // Native signature failure retains the transient leader prefix. A
        // second attempt can reject from it with all selected state denied.
        let before = (state.clone(), host.clone());
        trace.lock().unwrap().clear();
        let restricted = probe(&view, &bad, Deny::State, &trace);
        let error = attempt(
            &restricted,
            &bad,
            &config,
            &mut state,
            &mut host,
            &source(&trace, true),
        )
        .unwrap_err();
        assert!(
            matches!(&error, repo::HyperchainError::Execution(e)
            if matches!(**e, hyperchain::Error::Micro(signing::MicroError::Signing(signing::Error::Signature)))),
            "{error:?}"
        );
        assert!(trace.lock().unwrap().is_empty());
        assert_eq!((&state, &host), (&before.0, &before.1));
        assert_eq!(node.db.view().unwrap().status(), view.status());
        assert_eq!(
            node.db.view().unwrap().hyperchain_checkpoint().unwrap(),
            checkpoint
        );
    }
}

#[test]
fn off_tip_eoe_uses_its_parent_finalization_state_instead_of_selected_tip() {
    use ae_hyperchain::chain::RunEnv;
    let node = fixture::Node::new(0);
    let (mut state, mut host) = seed(&node, 5);
    let closing = node.blocks()[5].clone();
    let normal_parent = Hash256(closing.header().common().previous_hash);
    let fixture = &node.corpus["rows"][node.index]["rows"][4]["fork_probe"];
    assert!(!fixture.is_null());
    let alternate = fixture::block(&fixture["micro"]);
    let view = node.db.view().unwrap();
    let wrong = Block::decode(
        &hex::decode(fixture["key_block"].as_str().unwrap()).unwrap(),
        view.config().block(),
    )
    .unwrap();
    drop(view);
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
    let alternate_hash = alternate.hash().unwrap();
    assert_eq!(view.status().tip, Some(alternate_hash));
    assert_ne!(alternate_hash, normal_parent);
    assert_eq!(wrong.header().common().previous_hash, alternate_hash.0);
    assert_ne!(
        view.require_record(normal_parent).unwrap().roots,
        view.require_record(alternate_hash).unwrap().roots
    );
    // The two stored contract values actually differ. Merely asserting two
    // hashes would not detect a mistaken RunEnv::Top finalization query.
    let reader = config.reader(view.clone(), config.profile.clone()).unwrap();
    let normal = reader
        .finalize_info(&RunEnv::Hash(normal_parent.0.to_vec()))
        .unwrap()
        .unwrap();
    let selected = reader
        .finalize_info(&RunEnv::Hash(alternate_hash.0.to_vec()))
        .unwrap()
        .unwrap();
    assert_eq!(
        normal.fork.as_deref(),
        Some(closing.header().common().previous_key_hash.as_slice())
    );
    assert_ne!(selected.fork, normal.fork);
    let before = (state.clone(), host.clone());
    let checkpoint = view.hyperchain_checkpoint().unwrap();
    for origin in [Origin::Created, Origin::Gossip] {
        config.limits.policy.origin = origin;
        for (block, valid) in [(&closing, true), (&wrong, false)] {
            let trace = Trace::default();
            let observed = probe(&view, block, Deny::None, &trace);
            let error = attempt(
                &observed,
                block,
                &config,
                &mut state,
                &mut host,
                &source(&trace, true),
            )
            .unwrap_err();
            let reads = trace.lock().unwrap().clone();
            assert_eq!(
                reads.first(),
                Some(&Access::Record(repo::key(
                    repo::RECORDS,
                    block.header().common().previous_hash
                )))
            );
            if valid {
                assert!(height_error(&error), "{origin:?}: {error:?}");
                assert_eq!(reads.last(), Some(&Access::Height));
                assert_eq!(reads.iter().filter(|r| **r == Access::Height).count(), 1);
            } else {
                assert!(
                    matches!(&error, repo::HyperchainError::Execution(e) if matches!(**e, hyperchain::Error::InvalidEndOfEpoch)),
                    "{error:?}"
                );
                assert!(!reads.contains(&Access::Height));
            }
            assert_eq!((&state, &host), (&before.0, &before.1));
            assert_eq!(node.db.view().unwrap().status(), view.status());
            assert_eq!(
                node.db.view().unwrap().hyperchain_checkpoint().unwrap(),
                checkpoint
            );
        }
    }
}

#[path = "hyperchain_eoe_missing_state.rs"]
mod missing_state;
