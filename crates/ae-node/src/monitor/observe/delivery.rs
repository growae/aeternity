use super::{calculations, data, limits, time};
use crate::monitor::Error;
use ae_chain::{block::Block, repository as repo};
use ae_codec::headers::HeaderMode;
use ae_types::{AccountPublicKey, Hash256};
use num_bigint::BigInt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Block,
    TopMetrics,
    PreviousTime,
    Generation(u64),
    Complete,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    pub revision: u64,
    pub block: Hash256,
    pub stage: Stage,
    pub watcher_stage: Stage,
    pub on_chain_stage: Stage,
    pub last_snapshot_revision: Option<u64>,
    pub resumed_snapshots: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Query {
    PreviousTime,
    Generation(u64),
}
pub(super) trait Effects {
    fn emit(&mut self, effect: calculations::Effect);
    fn generation_done(&mut self);
}

// One current journal event, no retained view, block body or effect vector.
// Each lane advances only after its entire non-fallible effect prefix returns.
// The event cursor is still shared: later events wait for both lanes. No native
// cross-worker scheduling or full subscriber independence is claimed.
// Unwinding during an effect is deliberately left to the terminal owner path.
pub(in crate::monitor) struct Delivery {
    pub progress: Progress,
    from: u64,
    height: u64,
}
impl Delivery {
    pub(super) fn new(revision: u64, hash: Hash256, from: u64, height: u64) -> Self {
        Self {
            progress: Progress {
                revision,
                block: hash,
                stage: Stage::Block,
                watcher_stage: Stage::TopMetrics,
                on_chain_stage: Stage::Block,
                last_snapshot_revision: None,
                resumed_snapshots: 0,
            },
            from,
            height,
        }
    }
    pub(super) fn matches(&self, revision: u64, hash: Hash256, height: u64) -> bool {
        self.progress.revision == revision && self.progress.block == hash && self.height == height
    }
    pub(super) fn started(&self) -> bool {
        self.progress.on_chain_stage != Stage::Block
            || self.progress.watcher_stage != Stage::TopMetrics
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn resume<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        block: &Block,
        seen: &mut Vec<Hash256>,
        public_key: AccountPublicKey,
        mut clock: impl FnMut() -> Result<u128, Error>,
        mut before_query: impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
    ) -> Result<(), Error> {
        let snapshot_revision = view.status().revision;
        if self
            .progress
            .last_snapshot_revision
            .is_some_and(|revision| revision > snapshot_revision)
        {
            return Err(Error::Data("monitor snapshot revision regressed"));
        }
        if self
            .progress
            .last_snapshot_revision
            .is_some_and(|revision| revision != snapshot_revision)
        {
            self.progress.resumed_snapshots = self.progress.resumed_snapshots.saturating_add(1);
        }
        // Each still-pending callback resolves against this fresh immutable
        // view. Earlier callbacks retain the actual effects they already made;
        // this is not a transaction spanning snapshots or a replay of history.
        self.progress.last_snapshot_revision = Some(snapshot_revision);
        // Protocol validation precedes either lane's first effect. This is
        // shared immutable input validation, not a watcher query dependency.
        if let Block::Micro(micro) = block {
            ae_protocol::Protocol::try_from(micro.header.common.version)
                .map_err(|_| Error::Data("monitor protocol"))?;
        }
        let on_chain_block = self.resume_block(view, block, seen, effects);
        let watcher = self.resume_watcher(view, block, &mut clock, &mut before_query, effects);
        let generation = if on_chain_block.is_ok() {
            self.resume_generation(view, block, public_key, &mut before_query, effects)
        } else {
            // Native on_chain receives its block callback before generation.
            // Its independent gen_stats worker is outside this bounded slice.
            Ok(())
        };
        self.progress.stage = if self.progress.on_chain_stage == Stage::Block {
            Stage::Block
        } else if self.progress.watcher_stage != Stage::Complete {
            self.progress.watcher_stage
        } else {
            self.progress.on_chain_stage
        };
        // All eligible work above was attempted. Deterministic error selection
        // retains the former block/watcher/generation precedence; it does not
        // suppress the other lane. Panics still unwind to the terminal owner.
        on_chain_block.and(watcher).and(generation)
    }
    fn resume_block<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        block: &Block,
        seen: &mut Vec<Hash256>,
        effects: &mut impl Effects,
    ) -> Result<(), Error> {
        match self.progress.on_chain_stage {
            Stage::Block => {
                match block {
                    Block::Micro(micro) => {
                        if seen.len() >= 4096 {
                            return Err(Error::Capacity);
                        }
                        // Protocol validation is before the first effect.
                        // Native also records the observed hash only after
                        // micro-block metric calculation succeeds.
                        calculations::micro(micro, |effect| effects.emit(effect))?;
                        seen.push(self.progress.block);
                    }
                    Block::Key(_) => {
                        if let Some(previous) = view.canonical_key(self.from).map_err(data)?
                            && let Some(generation) =
                                repo::serving::generation_summary(view, previous, true, limits())
                                    .map_err(data)?
                        {
                            for effect in calculations::micro_fork(seen, &generation.micros) {
                                effects.emit(effect);
                            }
                        }
                        seen.clear();
                    }
                }
                self.progress.on_chain_stage = Stage::Generation(self.from);
            }
            Stage::Generation(_) | Stage::Complete => (),
            Stage::TopMetrics | Stage::PreviousTime => unreachable!("on-chain progress"),
        }
        Ok(())
    }
    fn resume_watcher<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        block: &Block,
        clock: &mut impl FnMut() -> Result<u128, Error>,
        before_query: &mut impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
    ) -> Result<(), Error> {
        let header = block.header();
        loop {
            match self.progress.watcher_stage {
                Stage::TopMetrics => {
                    let difficulty = if let Block::Key(key) = block {
                        Some(match view.identity().algorithm_at(self.height) {
                            ae_protocol::ConsensusAlgorithm::OnDemand => {
                                ae_consensus::on_demand::TAG.into()
                            }
                            ae_protocol::ConsensusAlgorithm::Hyperchain => key.target.into(),
                            ae_protocol::ConsensusAlgorithm::Cuckoo => {
                                let value = ae_consensus::target::Target(key.target)
                                    .difficulty()
                                    .map_err(|_| Error::Data("monitor difficulty"))?;
                                BigInt::from_bytes_be(num_bigint::Sign::Plus, value.as_bytes())
                            }
                        })
                    } else {
                        None
                    };
                    calculations::top_metrics(&header, clock()?, difficulty, |effect| {
                        effects.emit(effect)
                    });
                    self.progress.watcher_stage = Stage::PreviousTime;
                }
                Stage::PreviousTime => {
                    before_query(Query::PreviousTime)?;
                    let previous = match block {
                        Block::Micro(_) => Some(Hash256(header.common().previous_hash)),
                        Block::Key(_) => self
                            .height
                            .checked_sub(1)
                            .map(|h| view.canonical_key(h))
                            .transpose()
                            .map_err(data)?
                            .flatten(),
                    };
                    // Absence retains the original no-sample behavior. A read
                    // failure is an incomplete callback, not successful absence.
                    let previous = previous
                        .map(|hash| view.header(hash))
                        .transpose()
                        .map_err(data)?
                        .flatten()
                        .map(|header| time(&header));
                    calculations::previous_time_metric(&header, previous, |effect| {
                        effects.emit(effect)
                    });
                    self.progress.watcher_stage = Stage::Complete;
                }
                Stage::Complete => return Ok(()),
                Stage::Block | Stage::Generation(_) => unreachable!("watcher progress"),
            }
        }
    }
    fn resume_generation<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        block: &Block,
        public_key: AccountPublicKey,
        before_query: &mut impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
    ) -> Result<(), Error> {
        let header = block.header();
        loop {
            match self.progress.on_chain_stage {
                Stage::Generation(completed) => {
                    if !matches!(block, Block::Key(_)) {
                        // Deliberate robustness difference: do not emulate the
                        // original on_chain non-key function_clause/reset.
                        self.progress.on_chain_stage = Stage::Complete;
                        continue;
                    }
                    if view.config().mode == HeaderMode::Hyperchain {
                        before_query(Query::Generation(completed))?;
                        let micros = match calculations::pos_previous_micro(&header) {
                            Some(previous) => match view.require_block(previous).map_err(data)? {
                                Block::Micro(micro) => vec![micro],
                                _ => return Err(Error::Data("hyperchain generation")),
                            },
                            None => vec![],
                        };
                        calculations::generation(completed, &micros, public_key, |effect| {
                            effects.emit(effect)
                        });
                        effects.generation_done();
                        self.progress.on_chain_stage = Stage::Complete;
                    } else {
                        if self.height.saturating_sub(self.from) > 4096 {
                            return Err(Error::Capacity);
                        }
                        if completed >= self.height {
                            self.progress.on_chain_stage = Stage::Complete;
                            continue;
                        }
                        before_query(Query::Generation(completed))?;
                        let key = view
                            .canonical_key(completed)
                            .map_err(data)?
                            .ok_or(Error::Data("canonical monitor generation"))?;
                        let generation = repo::serving::generation(view, key, true, limits())
                            .map_err(data)?
                            .ok_or(Error::Data("monitor generation"))?;
                        let micros = generation
                            .micros
                            .into_iter()
                            .map(|block| match block {
                                Block::Micro(micro) => Ok(micro),
                                _ => Err(Error::Data("generation microblock")),
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        calculations::generation(completed, &micros, public_key, |effect| {
                            effects.emit(effect)
                        });
                        effects.generation_done();
                        // completed < height, so this cannot overflow.
                        self.progress.on_chain_stage = Stage::Generation(completed + 1);
                    }
                }
                Stage::Complete => return Ok(()),
                Stage::Block | Stage::TopMetrics | Stage::PreviousTime => {
                    unreachable!("generation follows block callback")
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
