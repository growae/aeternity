use crate::repository::retention::Reachability;
// aec_chain:sum_tokens_at_height, aeternity fa2a6d7. ISC: repository LICENSE.
use crate::repository::{self as repo, Read, Record, View, point};
use ae_codec::{headers::Header, rlp};
use ae_protocol::{ConsensusType, coinbase};
use ae_state::{Trees, supply::Supply};
use ae_trie::NodeReader;
use ae_types::{Hash256, Unsigned};
use std::cell::{Cell, RefCell};

#[derive(Debug, Clone)]
pub struct Rules<G = bool> {
    pub gc_enabled: G,
    pub reward_delay: u64,
    // None selects the native PoW schedule. Some selects the active
    // Hyperchain's fixed reward, including when inspecting older headers.
    pub fixed_coinbase: Option<Unsigned>,
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub steps: usize,
    pub reward_headers: usize,
    pub integer_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            // Cumulative I/O work is distinct from resident memory. No full
            // state or visited-node set is collected while scanning the tries.
            reads: point::Limits {
                read_bytes: usize::try_from(64u64 << 30).unwrap_or(usize::MAX),
                reads: 100_000_000,
                node_bytes: 1 << 20,
                value_bytes: 1 << 20,
                rlp: rlp::DecodeLimits {
                    max_input_bytes: 1 << 20,
                    max_items: 8192,
                    max_depth: 64,
                },
            },
            steps: 20_000_000,
            reward_headers: 100_000,
            integer_bytes: 4096,
        }
    }
}
impl Limits {
    // Peak query-owned memory, not cumulative I/O. The 128-nibble traversal
    // bound in tree supply caps both live iterator stacks (account + queries).
    // Include overlapping node/object/record buffers, borrowed and owned RLP
    // metadata, partial large integers, headers and fixed traversal overhead.
    // Rendering/transport credit is supplied separately by the service caller.
    pub fn retained_weight(&self, config: &repo::ReadConfig) -> Result<usize, Error> {
        let integer = self
            .reads
            .node_bytes
            .max(self.reads.value_bytes)
            .max(self.integer_bytes)
            .checked_add(16)
            .ok_or(Error::ResourceLimit)?;
        [
            (1usize, config.header_read_weight()?),
            (16, self.reads.node_bytes),
            (16, self.reads.value_bytes),
            (512, self.reads.rlp.max_items),
            (24, integer),
            (1, 8 << 20),
        ]
        .into_iter()
        .try_fold(0usize, |n, (count, bytes)| {
            n.checked_add(count.checked_mul(bytes).ok_or(Error::ResourceLimit)?)
                .ok_or(Error::ResourceLimit)
        })
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub key: Hash256,
    pub height: u64,
    pub state: Supply,
    pub pending_rewards: Unsigned,
    pub total: Unsigned,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    GarbageCollected,
    HeightNotAvailable,
    MissingState,
    InvalidObject,
    InvalidRewardDelay,
    ResourceLimit,
    Interrupted,
    Timeout,
    Backend(repo::Error),
}
impl From<repo::Error> for Error {
    fn from(error: repo::Error) -> Self {
        match error {
            repo::Error::ResourceLimit
            | repo::Error::Trie(ae_trie::Error::ResourceLimit)
            | repo::Error::Trie(ae_trie::Error::Decode(rlp::DecodeError::ResourceLimit)) => {
                Self::ResourceLimit
            }
            error => Self::Backend(error),
        }
    }
}
fn tree_error(error: ae_state::supply::Error<Error>) -> Error {
    use ae_state::supply::Error as E;
    match error {
        E::Interrupted(error) => error,
        E::Tree(error) => repo::Error::Trie(error).into(),
        // Encoded objects are bounded before their ordinary decoders run.
        _ => Error::InvalidObject,
    }
}
fn bounded(value: &Unsigned, limits: Limits) -> Result<(), Error> {
    if value.as_bytes().len() > limits.integer_bytes {
        Err(Error::ResourceLimit)
    } else {
        Ok(())
    }
}

// No snapshot fallback or live-tip rebinding. The caller retains the supplied
// view and runs this work on its bounded worker, with a deadline/cancel check.
pub fn at_height<S: Read>(
    source: &View<S>,
    height: u128,
    rules: &Rules<impl Into<Reachability> + Copy>,
    limits: Limits,
    check: impl FnMut() -> Result<(), Error>,
) -> Result<Reply, Error> {
    let check = RefCell::new(check);
    let steps = Cell::new(limits.steps);
    let failure = RefCell::new(None::<Error>);
    let tick = || {
        if let Some(error) = failure.borrow().as_ref() {
            return Err(error.clone());
        }
        let result = (check.borrow_mut())().and_then(|()| {
            steps.set(steps.get().checked_sub(1).ok_or(Error::ResourceLimit)?);
            Ok(())
        });
        if let Err(error) = &result {
            *failure.borrow_mut() = Some(error.clone());
        }
        result
    };
    let result = (|| {
        tick()?;
        let guarded = Guard {
            source: source.source().clone(),
            tick: &tick,
            rlp: limits.reads.rlp,
        };
        let view = View::load_with_config(
            point::source(guarded, limits.reads),
            source.config().clone(),
        )?;
        if !rules.gc_enabled.into().allows(&view, height)? {
            return Err(Error::GarbageCollected);
        }
        let height = u64::try_from(height).map_err(|_| Error::HeightNotAvailable)?;
        let hash = match view.canonical_key(height)? {
            Some(hash) => hash,
            None => {
                // The original lookup distinguishes a future height or HC
                // gap from a broken PoW canonical index below the current top.
                if view.identity().consensus == ConsensusType::Pow
                    && let Some(top) = view.status().tip
                    && view.require_header(top)?.common().height >= height
                {
                    return Err(repo::Error::MissingCanonicalKey(height).into());
                }
                return Err(Error::HeightNotAvailable);
            }
        };
        let state_record = record(&view, hash, limits)?.ok_or(Error::MissingState)?;
        let header = view.require_header(hash)?;
        if !matches!(&header, Header::Key(_))
            || header.common().height != height
            || state_record.roots.state.hash().0 != header.common().state_hash
        {
            return Err(repo::Error::Corrupt("token supply state binding").into());
        }
        let trees = Trees::from_roots_lazy(
            &state_record.roots.state,
            state_record.roots.names,
            state_record.roots.oracles,
            view.source().clone(),
        );
        let state = trees
            .sum_total_coin_with_limits(limits.reads.rlp, &tick)
            .map_err(tree_error)?;
        for (_, value) in state.fields() {
            bounded(value, limits)?;
        }
        let mut pending_rewards = Unsigned::from(0);
        if height > 0 {
            if rules.reward_delay < coinbase::FRAUD_REPORT_DELAY {
                return Err(Error::InvalidRewardDelay);
            }
            if let Some(fixed) = &rules.fixed_coinbase {
                bounded(fixed, limits)?;
            }
            // Delay is validated above, so this equivalent expression avoids
            // overflow even at u64::MAX while retaining the inclusive window.
            let stop = height.saturating_sub(rules.reward_delay - 1).max(1);
            // Reuse the already checked header and fees for the selected
            // key. It still counts against the inclusive reward window.
            let mut remaining = limits.reward_headers;
            let mut charge = || -> Result<(), Error> {
                tick()?;
                remaining = remaining.checked_sub(1).ok_or(Error::ResourceLimit)?;
                Ok(())
            };
            charge()?;
            let mut current = header;
            let mut fees = state_record.fees;
            loop {
                bounded(&fees, limits)?;
                let at = current.common().height;
                let coinbase = match &rules.fixed_coinbase {
                    Some(value) => value.clone(),
                    None => coinbase::mining_reward(&at.into()),
                };
                pending_rewards = pending_rewards.add(&fees).add(&coinbase);
                bounded(&pending_rewards, limits)?;
                if at <= stop {
                    break;
                }
                charge()?;
                let next = Hash256(current.common().previous_key_hash);
                current = view.require_header(next)?;
                if !matches!(current, Header::Key(_)) {
                    return Err(repo::Error::Corrupt("token supply reward header").into());
                }
                if current.common().height >= at {
                    return Err(repo::Error::Corrupt("token supply reward ancestry").into());
                }
                fees = record(&view, next, limits)?
                    .ok_or(repo::Error::Missing(next))?
                    .fees;
            }
        }
        let mut total = pending_rewards.clone();
        for (_, value) in state.fields() {
            total = total.add(value);
        }
        bounded(&total, limits)?;
        tick()?;
        Ok(Reply {
            key: hash,
            height,
            state,
            pending_rewards,
            total,
        })
    })();
    if let Some(error) = failure.into_inner() {
        Err(error)
    } else {
        result
    }
}
fn record<S: Read>(view: &View<S>, hash: Hash256, limits: Limits) -> Result<Option<Record>, Error> {
    view.source()
        .get(&repo::key(repo::RECORDS, hash.0))?
        .map(|bytes| {
            rlp::decode_with_limits(&bytes, limits.reads.rlp)
                .map_err(|e| Error::from(repo::Error::Trie(e.into())))?;
            Record::decode(&bytes).map_err(Error::from)
        })
        .transpose()
}

struct Guard<'a, S> {
    source: S,
    tick: &'a dyn Fn() -> Result<(), Error>,
    rlp: rlp::DecodeLimits,
}
impl<S: Clone> Clone for Guard<'_, S> {
    fn clone(&self) -> Self {
        Self {
            source: self.source.clone(),
            tick: self.tick,
            rlp: self.rlp,
        }
    }
}
impl<S: Read> NodeReader for Guard<'_, S> {
    fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        // All node access must pass through the outer point meter.
        Err(ae_trie::Error::ResourceLimit)
    }
}
impl<S: Read> Read for Guard<'_, S> {
    fn source_id(&self) -> u64 {
        self.source.source_id()
    }
    fn resilience(&self) -> crate::resilience::Snapshot {
        self.source.resilience()
    }
    fn get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        Err(repo::Error::ResourceLimit)
    }
    fn get_bounded(&self, key: &[u8], bytes: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        (self.tick)().map_err(|_| repo::Error::ResourceLimit)?;
        let value = self.source.get_bounded(key, bytes)?;
        if matches!(key, repo::IDENTITY | repo::STATUS | repo::GC_STATE)
            && let Some(raw) = &value
        {
            // Metadata decoders use their ordinary schema routines. Enforce
            // this query's RLP work budget before those routines allocate.
            rlp::decode_with_limits(raw, self.rlp).map_err(|e| repo::Error::Trie(e.into()))?;
        }
        Ok(value)
    }
    fn prefix(&self, _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        Err(repo::Error::ResourceLimit)
    }
    fn range(&self, _: &[u8], _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        Err(repo::Error::ResourceLimit)
    }
    fn visit_range(
        &self,
        _: &[u8],
        _: &[u8],
        _: usize,
        _: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        Err(repo::Error::ResourceLimit)
    }
}

#[cfg(test)]
mod tests;
