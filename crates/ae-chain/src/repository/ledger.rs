// aec_chain_state insertion, generation metadata and PoW chain selection,
// fa2a6d7. Copyright (c) 2017, Aeternity Anstalt. ISC: repository LICENSE.
use super::*;
use crate::{execution, key as key_execution, rewards};
use ae_codec::headers::{Header, KeyHeader};
use ae_consensus::target::Target;
use ae_execution::transactions::{self, batch};
use ae_protocol::{ConsensusAlgorithm, ConsensusType};
use ae_trie::MemoryStore;
use ae_vm_fate::maps::MapOrder;
#[path = "ledger/hyperchain.rs"]
mod hyperchain_insert;
pub use hyperchain_insert::{
    HyperchainConfig, HyperchainError, PinRequestError, hyperchain_pin_request, prepare_hyperchain,
    prepare_hyperchain_observed, prepare_hyperchain_observed_with_height,
};

#[derive(Debug, Clone, Copy)]
pub enum Origin {
    Gossip,
    Sync,
    Created,
}
#[derive(Debug, Clone, Copy)]
pub struct Policy {
    pub origin: Origin,
    pub gossip_depth: u64,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            origin: Origin::Gossip,
            gossip_depth: 5,
        }
    }
}
impl Policy {
    pub fn allows(
        self,
        height: u64,
        top: u64,
        state: crate::resilience::State,
        finalized: Option<u64>,
    ) -> bool {
        match self.origin {
            Origin::Gossip | Origin::Created => height >= top.saturating_sub(self.gossip_depth),
            Origin::Sync => state.allows_sync(height, top, finalized),
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub overlay: OverlayLimits,
    pub history: usize,
    pub ancestry: usize,
    pub siblings: usize,
    pub commit_bytes: usize,
    pub policy: Policy,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            overlay: Default::default(),
            history: 100_000,
            ancestry: 100_000,
            siblings: 10_000,
            commit_bytes: 512 * 1024 * 1024,
            policy: Default::default(),
        }
    }
}
#[derive(Debug)]
pub enum InsertError<S = MemoryStore> {
    Repository(Error),
    Key(Box<key_execution::Error<Overlay<S>, Overlay<S>>>),
    Micro(Box<execution::Error<Overlay<S>, Overlay<S>>>),
    Encoding,
    WrongConsensus,
    WrongGenesis,
    GenesisMicro,
    Policy { height: u64, top: u64 },
    GossipHeight(crate::gossip::height::ReadError),
    InvalidHistory,
}
impl<S> From<Error> for InsertError<S> {
    fn from(e: Error) -> Self {
        Self::Repository(e)
    }
}
impl<S> InsertError<S> {
    pub fn is_operational(&self) -> bool {
        match self {
            Self::Key(e) => e.is_operational(),
            Self::Micro(e) => e.is_operational(),
            Self::Repository(_)
            | Self::WrongConsensus
            | Self::InvalidHistory
            | Self::Policy { .. }
            | Self::GossipHeight(_) => true,
            _ => false,
        }
    }
}
#[derive(Debug)]
pub struct Update {
    identity: Identity,
    source_id: u64,
    policy_generation: u64,
    commit_bytes: usize,
    expected: Status,
    change: Change,
    writes: Writes,
    events: Vec<batch::Event>,
    consensus_events: Vec<ae_hyperchain::block::Event>,
    publication: crate::publication::Context,
    publication_body: Option<std::sync::Arc<[u8]>>,
    key_info: Option<u32>,
    key_fraud: Option<(KeyHeader, KeyHeader)>,
    proof: Option<fraud::Proof>,
}
impl Update {
    pub(super) fn rollback<S: Read>(
        view: &View<S>,
        change: Change,
        writes: Writes,
        limit: usize,
    ) -> Result<Self, Error> {
        publish_consensus(
            Self {
                identity: view.identity.clone(),
                source_id: view.source.source_id(),
                policy_generation: view.resilience().generation,
                commit_bytes: 0,
                expected: view.status,
                change,
                writes,
                events: vec![],
                consensus_events: vec![],
                publication_body: None,
                key_info: None,
                publication: crate::publication::Context {
                    origin: crate::publication::Origin::Rollback,
                    block: None,
                },
                key_fraud: None,
                proof: None,
            },
            view,
            None,
            limit,
        )
    }
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    // Ephemeral observation data, excluded from canonical and journal bytes.
    pub fn key_info(&self) -> Option<u32> {
        self.key_info
    }
    pub fn source_id(&self) -> u64 {
        self.source_id
    }
    pub fn policy_generation(&self) -> u64 {
        self.policy_generation
    }
    pub fn commit_bytes_limit(&self) -> usize {
        self.commit_bytes
    }
    pub fn expected(&self) -> Status {
        self.expected
    }
    pub fn change(&self) -> &Change {
        &self.change
    }
    pub fn writes(&self) -> &Writes {
        &self.writes
    }
    // The creator supplies information lost by canonical wire decoding. Store
    // it in the same admission transaction; received duplicates never rewrite it.
    pub fn with_created_key_seal(
        mut self,
        header: &KeyHeader,
        config: &ReadConfig,
    ) -> Result<Self, Error> {
        let block = Block::Key(header.clone());
        let hash = block.hash().map_err(|_| Error::UnsupportedBlock)?;
        if self.change.inserted != Some(hash)
            || !matches!(self.publication.origin, crate::publication::Origin::Created)
        {
            return Err(Error::Conflict);
        }
        let record_key = key(BLOCKS, hash.0);
        if self.writes.get(&record_key).and_then(Option::as_ref)
            != Some(&blocks::encode(&block, config)?)
        {
            return Err(Error::Conflict);
        }
        put(
            &mut self.writes,
            record_key,
            blocks::encode_with_presence(&block, config, true)?,
        );
        let limit = self.commit_bytes;
        publish(self, limit)
    }
    // Resolve the admitted insertion with its staged transaction records,
    // before durable publication. The supplied view must be this plan's base.
    pub fn inserted_block<S: Read>(&self, view: &View<S>) -> Result<Option<Block>, Error> {
        if self.identity != *view.identity()
            || self.source_id != view.source().source_id()
            || self.expected != view.status()
            || self.policy_generation != view.resilience().generation
        {
            return Err(Error::Conflict);
        }
        let Some(hash) = self.change.inserted else {
            return Ok(None);
        };
        let raw = self
            .writes
            .get(&key(BLOCKS, hash.0))
            .and_then(Option::as_ref)
            .ok_or(Error::Corrupt("missing staged block"))?;
        let (block, _) = blocks::decode_with_transactions(view, raw, |h| {
            match self.writes.get(&key(TRANSACTIONS, h.0)) {
                Some(Some(raw)) => {
                    let tx = ae_tx::storage::decode(raw, view.config().transaction_record())?;
                    if tx.hash() != h {
                        return Err(Error::Corrupt("staged transaction hash"));
                    }
                    Ok(Some(tx))
                }
                Some(None) => Ok(None),
                None => view.transaction(h),
            }
        })?;
        if block
            .hash()
            .map_err(|_| Error::Corrupt("staged block hash"))?
            != hash
        {
            return Err(Error::Corrupt("staged block identity"));
        }
        Ok(Some(block))
    }
    pub fn events(&self) -> &[batch::Event] {
        &self.events
    }
    pub fn consensus_events(&self) -> &[ae_hyperchain::block::Event] {
        &self.consensus_events
    }
    pub fn publication_body(&self) -> Option<&std::sync::Arc<[u8]>> {
        self.publication_body.as_ref()
    }
    pub fn publication(&self) -> crate::publication::Context {
        self.publication
    }
    pub fn discovered_proof(&self) -> Option<&fraud::Proof> {
        self.proof.as_ref()
    }
    pub fn key_fraud(&self) -> Option<&(KeyHeader, KeyHeader)> {
        self.key_fraud.as_ref()
    }
}
fn put(w: &mut Writes, k: Vec<u8>, v: Vec<u8>) {
    w.insert(k, Some(v));
}
fn publish(mut u: Update, limit: usize) -> Result<Update, Error> {
    u.commit_bytes = limit;
    put(
        &mut u.writes,
        STATUS.to_vec(),
        Status {
            revision: u.change.revision,
            tip: Some(u.change.new_tip),
        }
        .encode(),
    );
    put(
        &mut u.writes,
        key(EVENTS, u.change.revision.to_be_bytes()),
        u.change.encode(),
    );
    let mut total = 0usize;
    for (k, v) in &u.writes {
        total = total
            .checked_add(k.len())
            .and_then(|n| n.checked_add(v.as_ref().map_or(0, Vec::len)))
            .ok_or(Error::ResourceLimit)?;
        if total > limit {
            return Err(Error::ResourceLimit);
        }
    }
    Ok(u)
}
fn publish_consensus<S: Read>(
    mut update: Update,
    view: &View<S>,
    state: Option<ae_hyperchain::block::State>,
    limit: usize,
) -> Result<Update, Error> {
    if view.identity.consensus == ConsensusType::Pos {
        let state = match state {
            Some(s) => s,
            None if matches!(
                update.publication.origin,
                crate::publication::Origin::Bootstrap | crate::publication::Origin::Rollback
            ) =>
            {
                Default::default()
            }
            None => return Err(Error::Corrupt("missing HC execution state")),
        };
        let old = view.hyperchain_checkpoint()?;
        let checkpoint = super::hyperchain::journal::Checkpoint {
            revision: update.change.revision,
            first_revision: old.first_revision,
            state,
        };
        let record = super::hyperchain::journal::Record {
            revision: update.change.revision,
            context: update.publication,
            events: update.consensus_events.clone(),
        };
        put(
            &mut update.writes,
            HC_STATE.to_vec(),
            checkpoint.encode(view.config.hyperchain_metadata)?,
        );
        put(
            &mut update.writes,
            key(HC_EVENTS, update.change.revision.to_be_bytes()),
            record.encode(view.config.hyperchain_metadata)?,
        );
    } else if state.is_some() || !update.consensus_events.is_empty() {
        return Err(Error::Identity);
    }
    publish(update, limit)
}
fn state_trees<S: NodeReader>(t: &Trees<S, S>) -> [&ae_trie::Trie<S>; 8] {
    [
        t.accounts.tree(),
        t.calls.tree(),
        t.contracts.tree(),
        t.channels.tree(),
        t.names.tree(),
        t.names.cache(),
        t.oracles.tree(),
        t.oracles.cache(),
    ]
}
fn memory_node<'a>(store: &'a MemoryStore, hash: &Hash256) -> Option<&'a [u8]> {
    store.nodes().get(hash).map(Vec::as_slice)
}

// aeu_mp_trees:commit_reachable_to_db/1 walks only cached paths below
// the final roots. A cache miss stops at the existing database subtree.
pub(super) fn staged_nodes<S: NodeReader>(
    writes: &mut Writes,
    trees: &Trees<S, S>,
    cached: for<'a> fn(&'a S, &Hash256) -> Option<&'a [u8]>,
    limit: usize,
) -> Result<usize, Error> {
    let mut bytes = 0usize;
    for tree in state_trees(trees) {
        let Some(root) = tree.root_hash() else {
            continue;
        };
        // Each tree has its own cache. Only the physical writes are shared.
        let mut seen = std::collections::BTreeSet::new();
        let mut pending = vec![root];
        while let Some(hash) = pending.pop() {
            let Some(raw) = cached(tree.store(), &hash) else {
                continue;
            };
            if !seen.insert(hash) {
                continue;
            }
            pending.extend(ae_trie::scan::inspect_node(
                hash,
                raw,
                tree.store().decode_limits(),
            )?);
            if let std::collections::btree_map::Entry::Vacant(entry) =
                writes.entry(key(NODES, hash.0))
            {
                bytes = bytes
                    .checked_add(entry.key().len())
                    .and_then(|n| n.checked_add(raw.len()))
                    .filter(|n| *n <= limit)
                    .ok_or(Error::ResourceLimit)?;
                entry.insert(Some(raw.to_vec()));
            }
        }
    }
    Ok(bytes)
}
pub fn bootstrap<S: Read>(
    view: &View<S>,
    network: &NetworkProfile,
    header: &KeyHeader,
    trees: &Trees,
    limits: Limits,
) -> Result<Update, InsertError<S>> {
    if view.status.tip.is_some() {
        return Err(Error::NotEmpty.into());
    }
    let block = Block::Key(header.clone());
    let hash = block.hash().map_err(|_| InsertError::Encoding)?;
    if !view.identity.matches(network)
        || hash != view.identity.genesis
        || header.common.height != 0
        || header.hole
        || header.end_of_epoch
        || network.validate_version(0, header.common.version).is_err()
        || trees.roots().hash().0 != header.common.state_hash
    {
        return Err(InsertError::WrongGenesis);
    }
    let expected_public = match network.network_id() {
        b"ae_mainnet" => Some(ae_state::genesis::Network::Mainnet),
        b"ae_uat" => Some(ae_state::genesis::Network::Uat),
        _ => None,
    };
    if let Some(n) = expected_public
        && (ae_state::genesis::header(n).map_err(|_| InsertError::WrongGenesis)?
            != Header::Key(header.clone())
            || trees.names.cache_root_hash().is_some()
            || trees.oracles.cache_root_hash().is_some())
    {
        return Err(InsertError::WrongGenesis);
    }
    // Root equality alone cannot prove that the supplied genesis is complete.
    // Traverse all trees before making a publishable update.
    for tree in state_trees(trees) {
        for entry in tree.iter() {
            entry.map_err(Error::from)?;
        }
    }
    let difficulty = match view.identity.algorithm {
        ConsensusAlgorithm::Cuckoo => Target(header.target)
            .difficulty()
            .map_err(|_| InsertError::WrongGenesis)?,
        ConsensusAlgorithm::Hyperchain => {
            if header.target != 0
                || header.miner != [0; 32]
                || header.beneficiary != [0; 32]
                || header.seal != [0; 42]
                || header.nonce != 0
                || header.info.is_some()
                || header.common.previous_key_hash != [0; 32]
                || header.common.previous_hash != ae_state::genesis::CONTRIBUTORS_MESSAGES_HASH
            {
                return Err(InsertError::WrongGenesis);
            }
            0.into()
        }
        ConsensusAlgorithm::OnDemand => {
            if header.target != ae_consensus::on_demand::TAG
                || header.common.version != 1
                || header.miner != [0; 32]
                || header.beneficiary != [0; 32]
                || header.seal != [0; 42]
                || header.nonce != 0
                || header.time != 0
                || header.info.is_some()
                || header.common.previous_key_hash != [0; 32]
                || header.common.previous_hash != ae_state::genesis::CONTRIBUTORS_MESSAGES_HASH
            {
                return Err(InsertError::WrongGenesis);
            }
            // Original genesis insertion adds genesis_difficulty(0) to the
            // on-demand header difficulty, which is TAG even at height zero.
            u64::from(ae_consensus::on_demand::TAG).into()
        }
    };
    let record = Record {
        roots: Roots::of(trees),
        difficulty,
        fees: 0.into(),
        fraud: false,
        fork: hash,
    };
    let mut writes = Writes::new();
    staged_nodes(&mut writes, trees, memory_node, limits.commit_bytes)?;
    store_block(&mut writes, &block, &record, &view.config)?;
    put(&mut writes, key(CANONICAL, hash.0), vec![]);
    put(&mut writes, key(KEYS, 0u64.to_be_bytes()), hash.0.to_vec());
    put(&mut writes, key(ENDS, hash.0), vec![]);
    let change = Change {
        revision: 1,
        inserted: Some(hash),
        removed: vec![],
        discarded: vec![],
        old_tip: None,
        new_tip: hash,
        ancestor: None,
        detached: vec![],
        attached: vec![hash],
        requeue: vec![],
        confirm: vec![],
    };
    Ok(publish_consensus(
        Update {
            identity: view.identity.clone(),
            source_id: view.source.source_id(),
            policy_generation: view.resilience().generation,
            commit_bytes: 0,
            expected: view.status,
            change,
            writes,
            events: vec![],
            consensus_events: vec![],
            publication_body: None,
            key_info: None,
            publication: crate::publication::Context {
                origin: crate::publication::Origin::Bootstrap,
                block: Some(crate::publication::BlockInfo::of(&block, hash)),
            },
            key_fraud: None,
            proof: None,
        },
        view,
        None,
        limits.commit_bytes,
    )?)
}
fn store_block(w: &mut Writes, b: &Block, r: &Record, config: &ReadConfig) -> Result<(), Error> {
    let hash = b.hash().map_err(|_| Error::Corrupt("block hash"))?;
    let h = b.header();
    let encoded = blocks::encode(b, config)?;
    let mut transaction_records = Vec::new();
    if let Block::Micro(original) = b {
        for tx in &original.transactions {
            let record = ae_tx::storage::encode(tx, config.transaction_record())?;
            if ae_tx::storage::decode(&record, config.transaction_record())? != *tx {
                return Err(Error::UnsupportedBlock);
            }
            transaction_records.push((tx.hash(), record));
        }
    }
    put(w, key(BLOCKS, hash.0), encoded);
    put(w, key(RECORDS, hash.0), r.encode());
    let mut child = h.common().previous_hash.to_vec();
    child.extend(hash.0);
    put(w, key(CHILDREN, child), vec![]);
    let mut height = h.common().height.to_be_bytes().to_vec();
    height.extend(hash.0);
    put(w, key(HEIGHTS, height), vec![]);
    for (hash, record) in transaction_records {
        put(w, key(TRANSACTIONS, hash.0), record);
    }
    Ok(())
}
pub(super) fn require_key<S: Read>(v: &View<S>, h: Hash256) -> Result<KeyHeader, Error> {
    match v.require_block(h)? {
        Block::Key(k) => Ok(k),
        _ => Err(Error::Corrupt("expected key ancestor")),
    }
}
pub(super) fn reward_history<S: Read>(
    view: &View<S>,
    key_hash: Hash256,
    height: u64,
    delay: u64,
    limit: usize,
) -> Result<rewards::History, Error> {
    RewardHistory::new(view, key_hash, height, delay, limit).load()
}

// Keep a verified prefix of the candidate's own ancestry for one transition.
// A selected-chain header at the same height can belong to a different fork.
pub(super) struct RewardHistory<'a, S> {
    view: &'a View<S>,
    start: Hash256,
    height: u64,
    delay: u64,
    limit: usize,
    prefix: Vec<(Hash256, KeyHeader)>,
}

impl<'a, S: Read> RewardHistory<'a, S> {
    fn new(view: &'a View<S>, start: Hash256, height: u64, delay: u64, limit: usize) -> Self {
        Self {
            view,
            start,
            height,
            delay,
            limit,
            prefix: Vec::new(),
        }
    }

    pub(super) fn for_execution<O: MapOrder>(
        input: impl Into<super::history::TipView<'a, S>>,
        block: &Block,
        previous_key: &KeyHeader,
        config: &transactions::Config<'_, O>,
        delay: u64,
        limit: usize,
    ) -> Result<(std::sync::Arc<ae_execution::chain_history::Snapshot>, Self), Error> {
        let input = input.into();
        let view = input.view();
        let branch = match block {
            Block::Key(k) => k,
            Block::Micro(_) => previous_key,
        };
        let height = branch.common.height;
        let mut next = Hash256(branch.common.previous_key_hash);
        let mut rewards = Self::new(view, next, height, delay, limit);
        // A key can deploy contracts only during a protocol migration.
        // Its reward history remains mandatory, even with an empty VM
        // window. Keep the original walk for forks and tight budgets.
        let needs_no_vm = || {
            if limit <= height.min(super::history::VM_KEY_WINDOW) as usize {
                return false;
            }
            match block {
                Block::Key(k) => input.extends_checked_tip_without_upgrade(k),
                Block::Micro(m) => {
                    // A wrapper can run a contract even for a spend.
                    view.status().tip == Some(Hash256(m.header.common.previous_hash))
                        && m.transactions.iter().all(|signed| {
                            use ae_tx::TransactionLeaf;
                            let tx = signed.transaction();
                            tx.layers().is_empty()
                                && matches!(
                                    tx.leaf(),
                                    TransactionLeaf::Spend(_)
                                        | TransactionLeaf::Name(_)
                                        | TransactionLeaf::Oracle(_)
                                )
                        })
                }
            }
        };
        let vm = if (config.fate.is_none() && config.aevm.is_none()) || needs_no_vm() {
            Default::default()
        } else if matches!(block, Block::Key(_)) && height > delay {
            // The fork walk can run deeper than the VM window. Bound
            // retained headers even when the configured delay is larger.
            let retain = (delay + 1).min(super::history::VM_KEY_WINDOW) as usize;
            super::history::vm_history_with_keys(input, branch, limit, |hash, key| {
                if hash == next && rewards.prefix.len() < retain {
                    next = Hash256(key.common.previous_key_hash);
                    rewards.prefix.push((hash, key));
                }
            })?
        } else {
            super::history::vm_history_with_keys(input, branch, limit, |_, _| {})?
        };
        Ok((std::sync::Arc::new(vm), rewards))
    }

    // Read fee and fraud metadata here, after the VM walk and any repair
    // parent check. Neither the VM limit nor its selected index replaces
    // the reward walk's independent bound and linkage checks.
    pub(super) fn load(self) -> Result<rewards::History, Error> {
        self.load_with_parent(None)
    }

    pub(super) fn load_with_parent(
        self,
        parent: Option<(Hash256, &Record)>,
    ) -> Result<rewards::History, Error> {
        let mut history = rewards::History::new();
        if self.height <= self.delay {
            return Ok(history);
        }
        let count = self.delay + 1;
        if count > self.limit as u64 {
            return Err(Error::ResourceLimit);
        }
        let mut next = self.start;
        let mut prefix = self.prefix.into_iter();
        for _ in 0..count {
            let header = match prefix.next() {
                Some((hash, header)) if hash == next => header,
                _ => require_key(self.view, next)?,
            };
            // When the immediate parent is a key, the first reward input
            // can use its accounting record. A micro parent must never
            // supply the previous key's fees or fraud marker.
            let (fees, fraud) = match parent {
                Some((hash, r)) if next == hash => (r.fees.clone(), r.fraud),
                _ => {
                    let r = self.view.require_record(next)?;
                    (r.fees, r.fraud)
                }
            };
            let prev = Hash256(header.common.previous_key_hash);
            let genesis = next == self.view.identity.genesis;
            history.insert(
                next,
                rewards::Record {
                    header,
                    fees: Some(fees),
                    reported_fraud: Some(fraud),
                },
            );
            if genesis {
                break;
            }
            next = prev;
        }
        Ok(history)
    }
}
fn keep_pow_tip(old: &Unsigned, new: &Unsigned) -> bool {
    old >= new
}
fn incoming(previous: &Header, record: &Record) -> (num_bigint::BigInt, bool) {
    if matches!(previous, Header::Key(_)) {
        (0.into(), false)
    } else {
        (rewards::number(&record.fees), record.fraud)
    }
}
fn selection<S: Read>(
    v: &View<S>,
    block: &Block,
    record: &Record,
    limit: usize,
) -> Result<Change, Error> {
    let old = v.status.tip.ok_or(Error::Uninitialized)?;
    let inserted = block.hash().map_err(|_| Error::Corrupt("candidate hash"))?;
    let revision = v
        .status
        .revision
        .checked_add(1)
        .ok_or(Error::ResourceLimit)?;
    let parent = Hash256(block.header().common().previous_hash);
    if parent == old {
        return Ok(Change {
            revision,
            inserted: Some(inserted),
            removed: vec![],
            discarded: vec![],
            old_tip: Some(old),
            new_tip: inserted,
            ancestor: Some(old),
            detached: vec![],
            attached: vec![inserted],
            requeue: vec![],
            confirm: vec![],
        });
    }
    let old_record = v.require_record(old)?;
    let keep = match v.identity.consensus {
        ConsensusType::Pow => keep_pow_tip(&old_record.difficulty, &record.difficulty),
        ConsensusType::Pos => crate::hyperchain::keep_tip(
            &old_record.difficulty,
            &record.difficulty,
            v.require_block(old)?.header().common().height,
            block.header().common().height,
        ),
    };
    if keep {
        return Ok(Change {
            revision,
            inserted: Some(inserted),
            removed: vec![],
            discarded: vec![],
            old_tip: Some(old),
            new_tip: old,
            ancestor: None,
            detached: vec![],
            attached: vec![],
            requeue: vec![],
            confirm: vec![],
        });
    }
    let mut paths = [vec![], vec![inserted]];
    let mut positions = [BTreeMap::new(), BTreeMap::from([(inserted, 0usize)])];
    let mut next = [Some(old), Some(parent)];
    let (ancestor, indices) = 'walk: loop {
        for side in 0..2 {
            let Some(h) = next[side] else { continue };
            if paths[side].len() >= limit {
                return Err(Error::ResourceLimit);
            }
            let i = paths[side].len();
            if positions[side].insert(h, i).is_some() {
                return Err(Error::Corrupt("ancestry cycle"));
            }
            paths[side].push(h);
            if let Some(j) = positions[1 - side].get(&h) {
                break 'walk (h, if side == 0 { [i, *j] } else { [*j, i] });
            }
            if h == v.identity.genesis {
                next[side] = None;
            } else {
                let b = v.require_block(h)?;
                if b.header().common().height == 0 {
                    return Err(Error::Corrupt("foreign genesis"));
                }
                next[side] = Some(Hash256(b.header().common().previous_hash));
            }
        }
        if next.iter().all(Option::is_none) {
            return Err(Error::Corrupt("disconnected branches"));
        }
    };
    let detached = paths[0][..indices[0]].to_vec();
    let mut attached = paths[1][..indices[1]].to_vec();
    attached.reverse();
    Ok(Change {
        revision,
        inserted: Some(inserted),
        removed: vec![],
        discarded: vec![],
        old_tip: Some(old),
        new_tip: inserted,
        ancestor: Some(ancestor),
        detached,
        attached,
        requeue: vec![],
        confirm: vec![],
    })
}
fn canonical<S: Read>(
    v: &View<S>,
    block: &Block,
    change: &mut Change,
    w: &mut Writes,
) -> Result<(), Error> {
    let candidate = block.hash().map_err(|_| Error::Corrupt("candidate hash"))?;
    for h in &change.detached {
        let b = v.require_block(*h)?;
        w.insert(key(CANONICAL, h.0), None);
        match b {
            Block::Key(k) => {
                w.insert(key(KEYS, k.common.height.to_be_bytes()), None);
            }
            Block::Micro(m) => {
                for t in m.transactions {
                    w.insert(key(LOCATIONS, t.hash().0), None);
                    change.requeue.push(t.hash());
                }
            }
        }
    }
    // Original add_locations walks backward from the new tip. Preserve its
    // last-write behavior even if a transaction occurs on both branches.
    for h in change.attached.iter().rev() {
        let stored = if *h == candidate {
            None
        } else {
            Some(v.require_block(*h)?)
        };
        let b = stored.as_ref().unwrap_or(block);
        put(w, key(CANONICAL, h.0), vec![]);
        match b {
            Block::Key(k) => put(w, key(KEYS, k.common.height.to_be_bytes()), h.0.to_vec()),
            Block::Micro(m) => {
                for t in &m.transactions {
                    // Reattaching a retained micro or confirming the same
                    // transaction elsewhere supersedes its rollback location.
                    let tx = t.hash();
                    if v.retained_location(tx)?.is_some() {
                        w.insert(key(RETAINED_LOCATIONS, tx.0), None);
                    }
                    put(w, key(LOCATIONS, tx.0), h.0.to_vec());
                    change.confirm.push((tx, *h));
                }
            }
        }
    }
    Ok(())
}
fn check_policy(
    height: u64,
    top: u64,
    p: Policy,
    state: crate::resilience::State,
    finalized: Option<u64>,
) -> Result<(), (u64, u64)> {
    let accepted = p.allows(height, top, state, finalized);
    if accepted { Ok(()) } else { Err((height, top)) }
}
fn check_policy_with_height<S>(
    height: u64,
    top: u64,
    policy: Policy,
    state: crate::resilience::State,
    finalized: Option<u64>,
    source: Option<&crate::gossip::height::Binding>,
) -> Result<(), InsertError<S>> {
    if !matches!(policy.origin, Origin::Sync)
        && let Some(source) = source
    {
        return if source
            .allows(height, top)
            .map_err(InsertError::GossipHeight)?
        {
            Ok(())
        } else {
            Err(InsertError::Policy { height, top })
        };
    }
    check_policy(height, top, policy, state, finalized)
        .map_err(|(height, top)| InsertError::Policy { height, top })
}
fn insertion_context<S: Read>(
    view: &View<S>,
    header: &Header,
    history_limit: usize,
    observation: Option<&crate::instrumentation::Insertion>,
) -> Result<ae_consensus::insertion::Context, ae_consensus::insertion::Error<Error>> {
    ae_consensus::insertion::build(
        header,
        view.identity.algorithm_at(header.common().height),
        history_limit,
        |hash| crate::instrumentation::context(observation, view.require_header(hash)),
    )
}

pub fn prepare<S: Read, O: MapOrder>(
    view: &View<S>,
    block: &Block,
    config: &transactions::Config<'_, O>,
    rules: &key_execution::Rules,
    limits: Limits,
) -> Result<Update, InsertError<S>> {
    prepare_observed(view, block, config, rules, limits, None)
}
pub fn prepare_observed<S: Read, O: MapOrder>(
    view: &View<S>,
    block: &Block,
    config: &transactions::Config<'_, O>,
    rules: &key_execution::Rules,
    limits: Limits,
    observation: Option<&crate::instrumentation::Insertion>,
) -> Result<Update, InsertError<S>> {
    prepare_observed_with_height(view, block, config, rules, limits, observation, None)
}
pub fn prepare_observed_with_height<S: Read, O: MapOrder>(
    view: &View<S>,
    block: &Block,
    config: &transactions::Config<'_, O>,
    rules: &key_execution::Rules,
    limits: Limits,
    observation: Option<&crate::instrumentation::Insertion>,
    source: Option<&crate::gossip::height::Binding>,
) -> Result<Update, InsertError<S>> {
    if config.consensus != ConsensusType::Pow || view.identity.consensus != ConsensusType::Pow {
        return Err(InsertError::WrongConsensus);
    }
    let on_demand = match view.identity.algorithm_at(block.header().common().height) {
        ConsensusAlgorithm::OnDemand => true,
        ConsensusAlgorithm::Cuckoo => false,
        ConsensusAlgorithm::Hyperchain => return Err(InsertError::WrongConsensus),
    };
    if !view.identity.matches(config.network) || view.identity.genesis != rules.genesis_hash {
        return Err(Error::Identity.into());
    }
    let current = block.hash().map_err(|_| InsertError::Encoding)?;
    if view.block(current)?.is_some() {
        return Err(Error::AlreadyPresent.into());
    }
    let top = view.status.tip.ok_or(Error::Uninitialized)?;
    let header = block.header();
    if header.common().height == 0 {
        return Err(if matches!(block, Block::Micro(_)) {
            InsertError::GenesisMicro
        } else {
            InsertError::WrongGenesis
        });
    }
    let mut input = super::history::TipView::from(view);
    let top_height = input.tip_header()?.common().height;
    view.require_retained(header.common().height)?;
    let captured = source.filter(|_| !matches!(limits.policy.origin, Origin::Sync));
    if captured.is_none() {
        check_policy_with_height(
            header.common().height,
            top_height,
            limits.policy,
            view.resilience().state,
            view.finalized_height()?,
            None,
        )?;
    }
    let (network, mut writes) =
        view.resolve_protocol(config.network, header.common().height, limits.history)?;
    if let (Block::Key(k), Some(fork)) = (block, network.community_fork()) {
        view.insert_signal(k, fork, limits.history, &mut writes)?;
    }
    let parent_hash = Hash256(header.common().previous_hash);
    let context = insertion_context(view, &header, limits.history, observation).map_err(|e| {
        use ae_consensus::insertion::Error as ContextError;
        match e {
            ContextError::Read(e) => InsertError::Repository(e),
            ContextError::ResourceLimit => InsertError::Repository(Error::ResourceLimit),
            ContextError::InvalidStoredKey(_) => {
                InsertError::Repository(Error::Corrupt("insertion key header"))
            }
            ContextError::Linkage(e) => match block {
                Block::Key(_) => InsertError::Key(Box::new(key_execution::Error::Header(e))),
                Block::Micro(_) => InsertError::Micro(Box::new(execution::Error::Header(e))),
            },
        }
    })?;
    let ae_consensus::insertion::Context {
        previous,
        previous_key,
        recent_keys: recent,
    } = context;
    let headers = ae_consensus::headers::Context {
        previous: &previous,
        previous_key: &previous_key,
        recent_keys: &recent,
    };
    // Consensus callbacks precede parent state and fee reads in native insertion.
    // Keep the exact checked headers in a token for the execution suffix.
    let (checked_micro, checked_key) = match block {
        Block::Micro(m) => {
            let checked = execution::micro_header_context::<Overlay<S>, Overlay<S>>(
                m,
                headers,
                &network,
                config.consensus,
                &rules.admission,
                on_demand,
            )
            .map_err(|e| InsertError::Micro(Box::new(e)))?;
            // The original checks timing/signature before the optional previous
            // generation lookup used to validate a fraud proof's public key.
            let older = if !on_demand
                && m.proof.is_some()
                && matches!(previous, Header::Key(_))
                && previous_key.common.height > 0
            {
                Some(require_key(
                    view,
                    Hash256(previous_key.common.previous_key_hash),
                )?)
            } else {
                None
            };
            let checked = execution::micro_proof_context::<Overlay<S>, Overlay<S>>(
                checked,
                older.as_ref().map_or(
                    execution::PreviousGeneration::Missing,
                    execution::PreviousGeneration::Found,
                ),
            )
            .map_err(|e| InsertError::Micro(Box::new(e)))?;
            (Some(checked), None)
        }
        Block::Key(k) => (
            None,
            Some(
                key_execution::key_context::<Overlay<S>, Overlay<S>>(
                    k,
                    headers,
                    &network,
                    config.consensus,
                    rules,
                    on_demand,
                )
                .map_err(|e| InsertError::Key(Box::new(e)))?,
            ),
        ),
    };
    if let Some(source) = captured {
        check_policy_with_height(
            header.common().height,
            top_height,
            limits.policy,
            view.resilience().state,
            None,
            Some(source),
        )?;
    }
    let input_record = view.require_record(parent_hash)?;
    let (incoming_fees, incoming_fraud) = incoming(&previous, &input_record);
    let accounting = execution::Accounting {
        fees: incoming_fees,
        reported_fraud: incoming_fraud,
    };
    let mut state = input.insertion_trees(
        parent_hash,
        matches!(block, Block::Key(_)),
        limits.overlay,
        Some(&input_record),
    )?;
    let (vm_history, reward_inputs) = RewardHistory::for_execution(
        input,
        block,
        &previous_key,
        config,
        rules.reward_delay,
        limits.history,
    )?;
    let (fees, fraud, events) = super::history::with_history(
        config,
        vm_history,
        &network,
        |config| -> Result<_, InsertError<S>> {
            Ok(match block {
                Block::Micro(_) => {
                    let r = execution::micro_validated(
                        checked_micro.expect("micro context for micro block"),
                        &mut state,
                        &accounting,
                        config,
                        &rules.admission,
                        observation,
                    )
                    .map_err(|e| InsertError::Micro(Box::new(e)))?;
                    (
                        rewards::unsigned(r.fees().clone()),
                        r.reported_fraud(),
                        r.events().to_vec(),
                    )
                }
                Block::Key(_) => {
                    let history =
                        reward_inputs.load_with_parent(Some((parent_hash, &input_record)))?;
                    let r = key_execution::key_validated(
                        checked_key.expect("key context for key block"),
                        &mut state,
                        &history,
                        &accounting,
                        config,
                        rules,
                    )
                    .map_err(|e| InsertError::Key(Box::new(e)))?;
                    (
                        r.closed_generation_fees().clone(),
                        accounting.reported_fraud,
                        vec![],
                    )
                }
            })
        },
    )?;
    let difficulty = match block {
        Block::Key(_) if on_demand => input_record
            .difficulty
            .add(&u64::from(ae_consensus::on_demand::TAG).into()),
        Block::Key(k) => input_record.difficulty.add(
            &Target(k.target)
                .difficulty()
                .map_err(|_| InsertError::Encoding)?,
        ),
        Block::Micro(_) => input_record.difficulty,
    };
    let mut record = Record {
        roots: Roots::of(&state),
        difficulty,
        fees,
        fraud,
        fork: input_record.fork,
    };
    let siblings = if parent_hash == top {
        vec![]
    } else {
        view.children(parent_hash, limits.siblings)?
    };
    let mut proof = None;
    let mut key_fraud = None;
    if !siblings.is_empty() {
        record.fork = current;
    }
    for h in siblings {
        match (block, view.require_block(h)?) {
            (Block::Micro(m), Block::Micro(other)) if proof.is_none() => {
                proof = Some(fraud::Proof {
                    first: Header::Micro(m.header.clone()),
                    second: Header::Micro(other.header),
                    public_key: previous_key.miner.to_vec(),
                });
            }
            (Block::Key(k), Block::Key(other)) if key_fraud.is_none() && k.miner == other.miner => {
                key_fraud = Some((k.clone(), other));
            }
            _ => {}
        }
    }
    finish(
        view,
        block,
        Applied {
            state,
            record,
            writes,
            events,
            consensus_events: vec![],
            consensus_state: None,
            key_fraud,
            proof,
        },
        limits,
    )
}
struct Applied<S> {
    state: Trees<Overlay<S>, Overlay<S>>,
    record: Record,
    writes: Writes,
    events: Vec<batch::Event>,
    consensus_events: Vec<ae_hyperchain::block::Event>,
    consensus_state: Option<ae_hyperchain::block::State>,
    key_fraud: Option<(KeyHeader, KeyHeader)>,
    proof: Option<fraud::Proof>,
}
fn finish<S: Read>(
    view: &View<S>,
    block: &Block,
    applied: Applied<S>,
    limits: Limits,
) -> Result<Update, InsertError<S>> {
    let Applied {
        state,
        record,
        mut writes,
        events,
        consensus_events,
        consensus_state,
        key_fraud,
        proof,
    } = applied;
    let current = block.hash().map_err(|_| InsertError::Encoding)?;
    let header = block.header();
    let mut change = selection(view, block, &record, limits.ancestry)?;
    staged_nodes(
        &mut writes,
        &state,
        Overlay::pending_node,
        limits.commit_bytes,
    )?;
    store_block(&mut writes, block, &record, &view.config)?;
    if matches!(block, Block::Micro(_)) {
        put(
            &mut writes,
            key(CHANNEL_EVENTS, current.0),
            super::channel_events::encode(&events),
        );
    }
    canonical(view, block, &mut change, &mut writes)?;
    if change.new_tip == current
        && matches!(block, Block::Key(_))
        && let Some(height) = view
            .resilience()
            .state
            .key_top_finalized(header.common().height)
    {
        put(&mut writes, FINALIZED.to_vec(), encode_finalized(height)?);
    }
    if matches!(block, Block::Key(_)) {
        view.insert_key_ends(
            &mut writes,
            current,
            Hash256(header.common().previous_key_hash),
        )?;
    }
    if let Some(p) = &proof {
        let generation = Hash256(header.common().previous_key_hash);
        if view.discovered_proof(generation)?.is_none() {
            put(
                &mut writes,
                key(PROOFS, generation.0),
                p.encode().map_err(|_| InsertError::Encoding)?,
            );
        }
    }
    let origin = match limits.policy.origin {
        Origin::Gossip => crate::publication::Origin::Received,
        Origin::Sync => crate::publication::Origin::Synced,
        Origin::Created => crate::publication::Origin::Created,
    };
    let publication_body = crate::publication::wire(block, origin, &change);
    Ok(publish_consensus(
        Update {
            identity: view.identity.clone(),
            source_id: view.source.source_id(),
            policy_generation: view.resilience().generation,
            commit_bytes: 0,
            expected: view.status,
            change,
            writes,
            events,
            consensus_events,
            publication_body,
            key_info: match block {
                Block::Key(header) => Some(header.info.map(u32::from_be_bytes).unwrap_or(0)),
                Block::Micro(_) => None,
            },
            publication: crate::publication::Context {
                origin,
                block: Some(crate::publication::BlockInfo::of(block, current)),
            },
            key_fraud,
            proof,
        },
        view,
        consensus_state,
        limits.commit_bytes,
    )?)
}

#[cfg(test)]
#[path = "ledger_tests.rs"]
mod tests;
