// aesc_chain_watcher:get_txs_since/verify_stop_cond/stop_cond, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{
    block::Block,
    repository::{self as repo, Read, View, point},
};
use ae_execution::channels::{self, NativeFailure};
use ae_tx::{TransactionLeaf, Wrapper, channels::Operation};
use ae_types::Hash256;

pub mod index;
mod latest;
pub use latest::{LatestCursor, LatestPage};

#[derive(Debug, Clone, Copy)]
pub enum Stop {
    // Exclude this block. None is the watcher's initial/audit lookup: walk back
    // through the channel's creation block, retaining all transactions in it.
    Block(Option<Hash256>),
    // Exclude this transaction. It must be on the selected chain, but native
    // lookup does not require it to belong to the requested channel.
    Transaction(Hash256),
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub blocks: usize,
    pub transactions: usize,
    pub results: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            reads: point::Limits::default(),
            blocks: 4096,
            transactions: 32_768,
            results: 4096,
        }
    }
}
#[derive(Debug)]
pub enum Error {
    BadStopCondition,
    SnapshotChanged,
    InvalidPageLimits,
    Completed,
    ResourceLimit,
    Repository(repo::Error),
    Channel(Box<channels::Error>),
    Index(index::Error),
}
impl From<repo::Error> for Error {
    fn from(error: repo::Error) -> Self {
        match error {
            repo::Error::ResourceLimit
            | repo::Error::TransactionStorage(ae_tx::storage::Error::ResourceLimit) => {
                Self::ResourceLimit
            }
            error => Self::Repository(error),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    pub block: Hash256,
    pub transaction: Hash256,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct History {
    pub revision: u64,
    pub tip: Hash256,
    // Oldest block first, preserving transaction order within each block.
    pub entries: Vec<Entry>,
}

// Pages traverse newest blocks first. Each page is chronological internally;
// prepend successive pages (or reverse page order) to obtain native history.
// An empty page can still advance across key blocks or unrelated transactions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub revision: u64,
    pub tip: Hash256,
    pub entries: Vec<Entry>,
    pub complete: bool,
}
#[derive(Debug, Clone)]
pub struct Cursor {
    identity: repo::Identity,
    source: u64,
    revision: u64,
    tip: Hash256,
    channel: [u8; 32],
    stop: Stop,
    next: Option<Hash256>,
    remaining: Option<usize>,
    strict_boundary: bool,
    committed: bool,
}
impl Cursor {
    pub fn new<S: Read>(
        view: &View<S>,
        channel: [u8; 32],
        stop: Stop,
        reads: point::Limits,
    ) -> Result<Self, Error> {
        let view = point::view(view, reads)?;
        let cursor = Self::begin(&view, channel, stop)?;
        if !view.is_canonical(cursor.tip)? {
            return Err(Error::SnapshotChanged);
        }
        Ok(cursor)
    }
    // Runtime history prefers actual committed effects. Native reconstruction
    // remains available through new/read/latest for reference comparisons.
    pub fn committed<S: Read>(
        view: &View<S>,
        channel: [u8; 32],
        stop: Stop,
        reads: point::Limits,
    ) -> Result<Self, Error> {
        let mut cursor = Self::new(view, channel, stop, reads)?;
        cursor.committed = true;
        Ok(cursor)
    }
    fn begin<S: Read>(view: &View<S>, channel: [u8; 32], stop: Stop) -> Result<Self, Error> {
        let status = view.status();
        let tip = status.tip.ok_or(repo::Error::Uninitialized)?;
        if let Stop::Transaction(hash) = stop {
            let location = view.location(hash)?.ok_or(Error::BadStopCondition)?;
            if !view.is_canonical(location)? {
                return Err(repo::Error::Corrupt("noncanonical transaction location").into());
            }
        }
        Ok(Self {
            identity: view.identity().clone(),
            source: view.source().source_id(),
            revision: status.revision,
            tip,
            channel,
            stop,
            next: Some(tip),
            remaining: None,
            strict_boundary: false,
            committed: false,
        })
    }
    // Reconnect catch-up has an exclusive earlier commit and an inclusive
    // registration fence. Authenticate both revision/hash pairs against the
    // repository, then page only that suffix even when the live tip advances.
    pub fn between<S: Read>(
        view: &View<S>,
        channel: [u8; 32],
        after: repo::Status,
        through: repo::Status,
        reads: point::Limits,
    ) -> Result<Self, Error> {
        let view = point::view(view, reads)?;
        if after.revision > through.revision || through.revision > view.status().revision {
            return Err(Error::BadStopCondition);
        }
        let mut anchors = Vec::with_capacity(2);
        for status in [after, through] {
            let hash = status.tip.ok_or(Error::BadStopCondition)?;
            if view
                .event(status.revision)?
                .is_none_or(|change| change.new_tip != hash)
            {
                return Err(Error::BadStopCondition);
            }
            if !view.is_canonical(hash)? {
                return Err(Error::SnapshotChanged);
            }
            anchors.push(hash);
        }
        if view.require_header(anchors[0])?.common().height
            > view.require_header(anchors[1])?.common().height
        {
            return Err(Error::BadStopCondition);
        }
        Ok(Self {
            identity: view.identity().clone(),
            source: view.source().source_id(),
            revision: through.revision,
            tip: anchors[1],
            channel,
            stop: Stop::Block(Some(anchors[0])),
            next: Some(anchors[1]),
            remaining: None,
            strict_boundary: true,
            committed: true,
        })
    }
    pub fn is_complete(&self) -> bool {
        self.next.is_none()
    }
    pub fn tip(&self) -> Hash256 {
        self.tip
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn next_page<S: Read>(&mut self, view: &View<S>, limits: Limits) -> Result<Page, Error> {
        if self.is_complete() {
            return Err(Error::Completed);
        }
        let view = point::view(view, limits.reads)?;
        self.page_in(&view, limits)
    }
    fn page_in<S: Read>(&mut self, view: &View<S>, limits: Limits) -> Result<Page, Error> {
        if self.is_complete() {
            return Err(Error::Completed);
        }
        if limits.blocks == 0 || limits.transactions == 0 || limits.results == 0 {
            return Err(Error::InvalidPageLimits);
        }
        // A growing chain may have a newer revision. Immutable block identities
        // still describe precisely the original history, provided its anchor
        // remains canonical in this page's snapshot. No live-location rebinding.
        if view.identity() != &self.identity
            || view.source().source_id() != self.source
            || !view.is_canonical(self.tip)?
        {
            return Err(Error::SnapshotChanged);
        }
        if self.strict_boundary
            && matches!(self.stop, Stop::Block(Some(hash)) if !view.is_canonical(hash)?)
        {
            return Err(Error::SnapshotChanged);
        }
        let mut next = self.clone();
        let mut entries = Vec::new();
        let mut blocks = 0usize;
        let mut transactions = 0usize;
        while let Some(current) = next.next {
            if matches!(next.stop, Stop::Block(Some(hash)) if hash == current) {
                next.next = None;
                break;
            }
            if blocks == limits.blocks || entries.len() == limits.results {
                break;
            }
            let chunk = match chunk(
                view,
                current,
                next.channel,
                next.stop,
                limits.transactions - transactions,
                next.committed,
            ) {
                Ok(chunk) => chunk,
                Err(Error::ResourceLimit) if blocks > 0 => break,
                Err(error) => return Err(error),
            };
            let count = transactions
                .checked_add(chunk.examined)
                .ok_or(Error::ResourceLimit)?;
            if count > limits.transactions {
                if blocks > 0 {
                    break;
                }
                return Err(Error::ResourceLimit);
            }
            transactions = count;
            blocks += 1;
            let remaining = next.remaining.unwrap_or(chunk.entries.len());
            if remaining > chunk.entries.len() {
                return Err(repo::Error::Corrupt("history cursor offset").into());
            }
            let take = remaining.min(limits.results - entries.len());
            entries.extend(
                chunk.entries[remaining - take..remaining]
                    .iter()
                    .rev()
                    .copied(),
            );
            if take < remaining {
                next.remaining = Some(remaining - take);
                break;
            }
            next.remaining = None;
            if next.strict_boundary {
                if chunk.genesis {
                    return Err(Error::BadStopCondition);
                }
                next.next = Some(chunk.previous);
            } else {
                next.next = (!chunk.done).then_some(chunk.previous);
            }
        }
        entries.reverse();
        let page = Page {
            revision: next.revision,
            tip: next.tip,
            entries,
            complete: next.is_complete(),
        };
        // Reads and budget failures leave the caller's cursor untouched.
        *self = next;
        Ok(page)
    }
}
struct Chunk {
    height: u64,
    previous: Hash256,
    done: bool,
    examined: usize,
    genesis: bool,
    entries: Vec<Entry>,
    committed: bool,
}
fn chunk<S: Read>(
    view: &View<S>,
    current: Hash256,
    channel: [u8; 32],
    stop: Stop,
    transaction_budget: usize,
    committed: bool,
) -> Result<Chunk, Error> {
    let block = view.block(current)?.ok_or(repo::Error::Missing(current))?;
    let header = block.header();
    let height = header.common().height;
    let previous = Hash256(header.common().previous_hash);
    let genesis = header.common().height == 0 && matches!(block, Block::Key(_));
    let mut entries = vec![];
    let mut first_is_create = false;
    let mut examined = 0;
    let mut journaled = false;
    if let Block::Micro(block) = block {
        examined = block.transactions.len();
        if examined > transaction_budget {
            return Err(Error::ResourceLimit);
        }
        let journal = if committed {
            view.channel_events(current)?
        } else {
            None
        };
        journaled = journal.is_some();
        let mut effects = journal.as_deref().unwrap_or_default().iter().peekable();
        for tx in block.transactions {
            if journaled {
                // Journal order is execution order, with at most one channel
                // effect per outer transaction. Failed GA inner operations do
                // not appear, even though their outer envelope was accepted.
                let Some(event) = effects
                    .peek()
                    .filter(|event| event.transaction == tx.hash())
                else {
                    continue;
                };
                let matches = event.channel == channel;
                effects.next();
                if !matches {
                    continue;
                }
                if entries.is_empty() {
                    first_is_create = matches!(tx.transaction().leaf(), TransactionLeaf::Channel(tx) if matches!(tx.operation(), Operation::Create { .. }));
                }
                entries.push(Entry {
                    block: current,
                    transaction: tx.hash(),
                });
                continue;
            }
            match channels::channel_key(&tx) {
                Ok(key) if key == channel => {}
                Ok(_)
                | Err(channels::Error::Native(NativeFailure::ChannelKey("not_channel_tx"))) => {
                    continue;
                }
                Err(error) => return Err(Error::Channel(Box::new(error))),
            }
            if entries.is_empty() {
                let mut inner = tx.transaction().view();
                while matches!(inner.layer().map(|l| l.wrapper()), Some(Wrapper::GaMeta(_))) {
                    inner = inner.inner().expect("GA inner transaction");
                }
                first_is_create = inner.layer().is_none()
                    && matches!(inner.leaf(), TransactionLeaf::Channel(tx) if matches!(tx.operation(), Operation::Create { .. }));
            }
            entries.push(Entry {
                block: current,
                transaction: tx.hash(),
            });
        }
        if effects.next().is_some() {
            return Err(repo::Error::Corrupt("channel event block binding").into());
        }
    }
    let done = match stop {
        Stop::Transaction(hash) => match entries.iter().position(|entry| entry.transaction == hash)
        {
            Some(index) => {
                entries.drain(..=index);
                true
            }
            None => false,
        },
        Stop::Block(boundary) => boundary == Some(previous) || first_is_create,
    };
    Ok(Chunk {
        height,
        previous,
        done: done || genesis,
        examined,
        genesis,
        entries,
        committed: journaled,
    })
}

// Native get_latest_tx uses an ordered ETS key (channel, height, block hash),
// not chain position. Inspect the complete bounded suffix: an earlier
// microblock at the same height may have the greater hash. Each block's final
// matching transaction is the value left by native log_tx_histories.
pub fn latest<S: Read>(
    view: &View<S>,
    channel: [u8; 32],
    limits: Limits,
) -> Result<Option<index::Latest>, Error> {
    let view = point::view(view, limits.reads)?;
    let mut current = view.status().tip.ok_or(repo::Error::Uninitialized)?;
    let mut blocks = 0;
    let mut transactions = 0;
    let mut selected: Option<index::Latest> = None;
    loop {
        if blocks == limits.blocks {
            return Err(Error::ResourceLimit);
        }
        let chunk = chunk(
            &view,
            current,
            channel,
            Stop::Block(None),
            limits.transactions - transactions,
            false,
        )?;
        blocks += 1;
        transactions += chunk.examined;
        if let Some(entry) = chunk.entries.last() {
            if limits.results == 0 {
                return Err(Error::ResourceLimit);
            }
            let height = chunk.height.into();
            if selected
                .as_ref()
                .is_none_or(|old| (&height, entry.block) > (&old.height, old.entry.block))
            {
                selected = Some(index::Latest {
                    height,
                    entry: *entry,
                });
            }
        }
        if chunk.done {
            return Ok(selected);
        }
        current = chunk.previous;
    }
}

// Runtime reports follow the ancestry of the observed block. The first
// matching block is latest regardless of hash order or retained side branches.
// The durable journal takes precedence over the cache. Cached events augment
// only legacy blocks without a journal, where native fallback omits wrappers.
pub fn latest_at<S: Read>(
    view: &View<S>,
    tip: Hash256,
    channel: [u8; 32],
    index: Option<&index::Index>,
    limits: Limits,
) -> Result<Option<index::Latest>, Error> {
    let view = point::view(view, limits.reads)?;
    let mut current = tip;
    let mut transactions = 0;
    for _ in 0..limits.blocks {
        let chunk = chunk(
            &view,
            current,
            channel,
            Stop::Block(None),
            limits.transactions - transactions,
            true,
        )?;
        transactions += chunk.examined;
        let height = chunk.height.into();
        let cached = index
            .filter(|_| !chunk.committed)
            .map(|index| index.at_block(channel, &height, current))
            .transpose()
            .map_err(Error::Index)?
            .flatten();
        if let Some(entry) = cached.or_else(|| chunk.entries.last().copied()) {
            if limits.results == 0 {
                return Err(Error::ResourceLimit);
            }
            return Ok(Some(index::Latest { height, entry }));
        }
        if chunk.done {
            return Ok(None);
        }
        current = chunk.previous;
    }
    Err(Error::ResourceLimit)
}

pub fn read<S: Read>(
    view: &View<S>,
    channel: [u8; 32],
    stop: Stop,
    limits: Limits,
) -> Result<History, Error> {
    let view = point::view(view, limits.reads)?;
    let cursor = Cursor::begin(&view, channel, stop)?;
    read_in(&view, cursor.tip, channel, stop, limits, false)
}

pub fn read_committed<S: Read>(
    view: &View<S>,
    channel: [u8; 32],
    stop: Stop,
    limits: Limits,
) -> Result<History, Error> {
    let view = point::view(view, limits.reads)?;
    let cursor = Cursor::begin(&view, channel, stop)?;
    read_in(&view, cursor.tip, channel, stop, limits, true)
}

// Read an explicitly anchored block suffix for committed event replay. This
// does not assert present-day canonical membership: the event's historical
// branch may now be a retained side branch. Every stored block is authenticated.
pub fn read_from_block<S: Read>(
    view: &View<S>,
    tip: Hash256,
    channel: [u8; 32],
    after: Option<Hash256>,
    limits: Limits,
) -> Result<History, Error> {
    let view = point::view(view, limits.reads)?;
    read_in(&view, tip, channel, Stop::Block(after), limits, true)
}

fn read_in<S: Read>(
    view: &View<S>,
    tip: Hash256,
    channel: [u8; 32],
    stop: Stop,
    limits: Limits,
    committed: bool,
) -> Result<History, Error> {
    let mut current = tip;
    let mut groups = vec![];
    let mut blocks = 0usize;
    let mut transactions = 0usize;
    let mut results = 0usize;
    loop {
        if matches!(stop, Stop::Block(Some(hash)) if hash == current) {
            break;
        }
        blocks = blocks
            .checked_add(1)
            .filter(|n| *n <= limits.blocks)
            .ok_or(Error::ResourceLimit)?;
        let chunk = chunk(
            view,
            current,
            channel,
            stop,
            limits.transactions - transactions,
            committed,
        )?;
        transactions = transactions
            .checked_add(chunk.examined)
            .filter(|n| *n <= limits.transactions)
            .ok_or(Error::ResourceLimit)?;
        results = results
            .checked_add(chunk.entries.len())
            .filter(|n| *n <= limits.results)
            .ok_or(Error::ResourceLimit)?;
        if !chunk.entries.is_empty() {
            groups.push(chunk.entries);
        }
        if chunk.done {
            break;
        }
        current = chunk.previous;
    }
    Ok(History {
        revision: view.status().revision,
        tip,
        entries: groups.into_iter().rev().flatten().collect(),
    })
}
