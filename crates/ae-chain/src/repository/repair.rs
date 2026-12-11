// Stored-block tree repair, aec_chain_state:repair_block_state at fa2a6d7.
// This maintenance plan cannot admit a block or publish a chain event.
use super::*;
use crate::{execution as micro, key as key_execution, rewards};
use ae_codec::headers::Header;
use ae_execution::transactions;
use ae_trie::{MemoryStore, scan};
use ae_vm_fate::maps::MapOrder;

pub mod hyperchain;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub history: usize,
    pub overlay: OverlayLimits,
    pub closure: scan::Limits,
    pub closure_page: scan::PageLimits,
    pub commit_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            history: 100_000,
            overlay: Default::default(),
            closure: scan::Limits {
                pending: 65_536,
                nodes: 1_000_000,
                bytes: 512 * 1024 * 1024,
            },
            closure_page: scan::PageLimits {
                nodes: 64,
                bytes: 8 * 1024 * 1024,
            },
            commit_bytes: 512 * 1024 * 1024,
        }
    }
}

#[derive(Debug)]
pub enum Failure<S = MemoryStore> {
    Repository(Error),
    UnsupportedConsensus,
    Genesis,
    NotCanonical,
    StateHash { actual: Hash256, expected: Hash256 },
    Micro(Box<micro::Error<Overlay<S>, Overlay<S>>>),
    Key(Box<key_execution::Error<Overlay<S>, Overlay<S>>>),
}
impl<S> From<Error> for Failure<S> {
    fn from(error: Error) -> Self {
        Self::Repository(error)
    }
}

#[derive(Debug)]
pub struct Plan {
    identity: Identity,
    source_id: u64,
    policy_generation: u64,
    expected: Status,
    retention: retention::State,
    target: Hash256,
    record_before: Vec<u8>,
    record_after: Record,
    writes: Writes,
    commit_bytes: usize,
}
impl Plan {
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    pub fn source_id(&self) -> u64 {
        self.source_id
    }
    pub fn policy_generation(&self) -> u64 {
        self.policy_generation
    }
    pub fn expected(&self) -> Status {
        self.expected
    }
    pub fn retention(&self) -> &retention::State {
        &self.retention
    }
    pub fn target(&self) -> Hash256 {
        self.target
    }
    pub fn record_before(&self) -> &[u8] {
        &self.record_before
    }
    pub fn record_after(&self) -> &Record {
        &self.record_after
    }
    pub fn writes(&self) -> &Writes {
        &self.writes
    }
    pub fn commit_bytes_limit(&self) -> usize {
        self.commit_bytes
    }
    // The storage writer calls this under its exclusive commit guard. A repair
    // leaves Status unchanged, so the writer generation must also advance.
    pub fn validate_against<S: Read>(&self, view: &View<S>) -> Result<(), Error> {
        if view.identity() != &self.identity || view.source().source_id() != self.source_id {
            return Err(Error::Identity);
        }
        if view.status() != self.expected
            || view.resilience().generation != self.policy_generation
            || view.retention()? != self.retention
            || !view.is_canonical(self.target)?
            || view
                .source()
                .get_bounded(&key(RECORDS, self.target.0), self.commit_bytes)?
                .as_deref()
                != Some(self.record_before.as_slice())
        {
            return Err(Error::Conflict);
        }
        if self.retention.has_work() || self.retention.scans.is_some() {
            return Err(Error::GcActive);
        }
        if view.require_header(self.target)?.common().state_hash
            != self.record_after.roots.state.hash().0
        {
            return Err(Error::Corrupt("repair target root"));
        }
        Ok(())
    }
}

struct Input {
    block: Block,
    record_before: Vec<u8>,
    record: Record,
    retention: retention::State,
}
fn capture<S: Read>(
    view: &View<S>,
    target: Hash256,
    commit_bytes: usize,
) -> Result<Input, Failure<S>> {
    view.status().tip.ok_or(Error::Uninitialized)?;
    let block = view.require_block(target)?;
    if target == view.identity().genesis || block.header().common().height == 0 {
        return Err(Failure::Genesis);
    }
    if !view.is_canonical(target)? {
        return Err(Failure::NotCanonical);
    }
    let retention = view.retention()?;
    // Logical scopes bind roots even after the worker completes. Their rebinding
    // needs a separate maintenance protocol; this slice refuses that domain.
    if retention.has_work() || retention.scans.is_some() {
        return Err(Error::GcActive.into());
    }
    view.require_retained(block.header().common().height)?;
    let record_before = view
        .source()
        .get_bounded(
            &key(RECORDS, target.0),
            commit_bytes.min(view.config().body.max_input_bytes),
        )?
        .ok_or(Error::Missing(target))?;
    let record = Record::decode(&record_before)?;
    Ok(Input {
        block,
        record_before,
        record,
        retention,
    })
}

// Only stored canonical Cuckoo/on-demand blocks use this entry. Historical
// execution is independent of current gossip, seal, timing and target policy.
pub fn prepare<S: Read, O: MapOrder>(
    view: &View<S>,
    target: Hash256,
    config: &transactions::Config<'_, O>,
    rules: &key_execution::Rules,
    limits: Limits,
) -> Result<Plan, Failure<S>> {
    if config.consensus != ConsensusType::Pow || view.identity().consensus != ConsensusType::Pow {
        return Err(Failure::UnsupportedConsensus);
    }
    if !view.identity().matches(config.network) || view.identity().genesis != rules.genesis_hash {
        return Err(Error::Identity.into());
    }
    let input = capture(view, target, limits.commit_bytes)?;
    let header = input.block.header();
    let on_demand = match view.identity().algorithm_at(header.common().height) {
        ConsensusAlgorithm::Cuckoo => false,
        ConsensusAlgorithm::OnDemand => true,
        ConsensusAlgorithm::Hyperchain => return Err(Failure::UnsupportedConsensus),
    };
    let parent_hash = Hash256(header.common().previous_hash);
    let previous = view.require_header(parent_hash)?;
    let previous_key = ledger::require_key(view, Hash256(header.common().previous_key_hash))?;
    let record = view.require_record(parent_hash)?;
    let (fees, fraud) = if matches!(previous, Header::Key(_)) {
        (0.into(), false)
    } else {
        (rewards::number(&record.fees), record.fraud)
    };
    let parent = micro::Parent {
        headers: ae_consensus::headers::Context {
            previous: &previous,
            previous_key: &previous_key,
            recent_keys: &[],
        },
        previous_generation: micro::PreviousGeneration::Unavailable,
        fees,
        reported_fraud: fraud,
    };
    let state = view.insertion_trees(
        parent_hash,
        matches!(input.block, Block::Key(_)),
        limits.overlay,
    )?;
    let network = view.protocol_profile(config.network, header.common().height, limits.history)?;
    let vm_key = match &input.block {
        Block::Key(key) => key,
        Block::Micro(_) => &previous_key,
    };
    let history = if config.fate.is_some() || config.aevm.is_some() {
        std::sync::Arc::new(vm_history(view, vm_key, limits.history)?)
    } else {
        Default::default()
    };
    let state =
        super::history::with_history(config, history, &network, |config| match &input.block {
            Block::Micro(block) => micro::micro_state(
                block,
                &state,
                &parent,
                config,
                &rules.admission,
                on_demand,
                None,
            )
            .map(|result| result.trees)
            .map_err(|error| Failure::Micro(Box::new(error))),
            Block::Key(key) => {
                if state.roots().hash().0 != previous.common().state_hash {
                    return Err(Failure::Key(Box::new(key_execution::Error::ParentState)));
                }
                let history = ledger::reward_history(
                    view,
                    Hash256(key.common.previous_key_hash),
                    key.common.height,
                    rules.reward_delay,
                    limits.history,
                )?;
                let execute = if on_demand {
                    key_execution::prepare_on_demand
                } else {
                    key_execution::prepare
                };
                execute(&state, key, &parent, &history, config, rules)
                    .map(|result| result.into_trees())
                    .map_err(|error| Failure::Key(Box::new(error)))
            }
        })?;
    finish(view, target, input, state, limits)
}

struct Staged<'a, S> {
    source: &'a S,
    writes: &'a Writes,
}
impl<S: NodeReader> NodeReader for Staged<'_, S> {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        match self.writes.get(&key(NODES, hash.0)) {
            Some(value) => Ok(value.clone()),
            None => self.source.node(hash),
        }
    }
    fn decode_limits(&self) -> ae_codec::rlp::DecodeLimits {
        self.source.decode_limits()
    }
}
fn finish<S: Read>(
    view: &View<S>,
    target: Hash256,
    input: Input,
    state: Trees<Overlay<S>, Overlay<S>>,
    limits: Limits,
) -> Result<Plan, Failure<S>> {
    let roots = Roots::of(&state);
    let expected = Hash256(input.block.header().common().state_hash);
    let actual = roots.state.hash();
    if actual != expected {
        return Err(Failure::StateHash { actual, expected });
    }
    let stores = [
        state.accounts.tree().store(),
        state.calls.tree().store(),
        state.contracts.tree().store(),
        state.channels.tree().store(),
        state.names.tree().store(),
        state.names.cache().store(),
        state.oracles.tree().store(),
        state.oracles.cache().store(),
    ];
    let mut writes = Writes::new();
    let mut bytes = 0usize;
    for store in stores {
        for (hash, value) in store.pending() {
            if blake2b_256(value) != *hash {
                return Err(Error::Corrupt("repair node hash").into());
            }
            let key = key(NODES, hash.0);
            if let std::collections::btree_map::Entry::Vacant(entry) = writes.entry(key) {
                bytes = bytes
                    .checked_add(entry.key().len())
                    .and_then(|n| n.checked_add(value.len()))
                    .filter(|n| *n <= limits.commit_bytes)
                    .ok_or(Error::ResourceLimit)?;
                entry.insert(Some(value.clone()));
            }
        }
    }
    // Matching the six-root header is insufficient: an unchanged subtree or
    // an expiry-cache descendant may still be absent from the backing store.
    let staged = Staged {
        source: view.source(),
        writes: &writes,
    };
    let mut cursor = scan::Cursor::new(roots.array().into_iter().flatten(), limits.closure)
        .map_err(Error::Trie)?;
    while !cursor.is_complete() {
        cursor = cursor
            .page(&staged, limits.closure_page)
            .map_err(Error::Trie)?
            .next;
    }
    let mut record_after = input.record;
    record_after.roots = roots;
    let key = key(RECORDS, target.0);
    let encoded = record_after.encode();
    bytes
        .checked_add(key.len())
        .and_then(|n| n.checked_add(encoded.len()))
        .filter(|n| *n <= limits.commit_bytes)
        .ok_or(Error::ResourceLimit)?;
    writes.insert(key, Some(encoded));
    Ok(Plan {
        identity: view.identity().clone(),
        source_id: view.source().source_id(),
        policy_generation: view.resilience().generation,
        expected: view.status(),
        retention: input.retention,
        target,
        record_before: input.record_before,
        record_after,
        writes,
        commit_bytes: limits.commit_bytes,
    })
}
