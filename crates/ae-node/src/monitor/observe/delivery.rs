use super::{calculations, data, limits, time};
use crate::monitor::Error;
use crate::monitor::statistics_owner::{Acquisition, Generation, Query as StatisticsQuery};
use ae_chain::{block::Block, repository as repo};
use ae_codec::headers::HeaderMode;
#[cfg(test)]
use ae_types::AccountPublicKey;
use ae_types::Hash256;
use num_bigint::BigInt;
use std::task::Poll;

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
    pub statistics_stage: Stage,
    pub last_snapshot_revision: Option<u64>,
    pub resumed_snapshots: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Query {
    PreviousTime,
    Generation(u64),
    StatisticsGeneration(u64),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subscriber {
    OnChain,
    Watcher,
    Statistics,
}
impl Subscriber {
    pub(super) const ALL: [Self; 3] = [Self::OnChain, Self::Watcher, Self::Statistics];
    pub(super) fn index(self) -> usize {
        match self {
            Self::OnChain => 0,
            Self::Watcher => 1,
            Self::Statistics => 2,
        }
    }
}
pub(super) struct Step {
    pub units: usize,
    pub errors: [Option<Error>; 3],
    pub attempted: [bool; 3],
    pub pending: bool,
}
impl Step {
    fn one(lane: Subscriber, result: Result<(), Error>) -> Self {
        let mut errors = [None, None, None];
        errors[lane.index()] = result.err();
        let mut attempted = [false; 3];
        attempted[lane.index()] = true;
        Self {
            units: 1,
            errors,
            attempted,
            pending: false,
        }
    }
}
pub(super) trait Effects {
    fn emit(&mut self, effect: calculations::Effect);
    fn generation_done(&mut self);
}

// One current journal event, no retained view, block body or effect vector.
// Each lane advances only after its entire non-fallible effect prefix returns.
// The bounded window schedules independently ordered subscriber frontiers.
// Native mailbox topology and unbounded scheduling are not reproduced.
// Unwinding during an effect is deliberately left to the terminal owner path.
pub(in crate::monitor) struct Delivery {
    pub progress: Progress,
    from: u64,
    height: u64,
    on_chain_completed: u64,
    statistics_completed: u64,
    pub(super) interrupted_statistics: bool,
    acknowledged_generations: u64,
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
                statistics_stage: Stage::Generation(from),
                last_snapshot_revision: None,
                resumed_snapshots: 0,
            },
            from,
            height,
            on_chain_completed: 0,
            statistics_completed: 0,
            interrupted_statistics: false,
            acknowledged_generations: 0,
        }
    }
    pub(super) fn matches(&self, revision: u64, hash: Hash256, height: u64) -> bool {
        self.progress.revision == revision && self.progress.block == hash && self.height == height
    }
    pub(super) fn started(&self) -> bool {
        self.progress.on_chain_stage != Stage::Block
            || self.progress.watcher_stage != Stage::TopMetrics
            || self.statistics_completed != 0
    }
    #[cfg(test)]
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
        self.validate(view, block)?;
        let on_chain_block = self.resume_block(view, block, seen, effects);
        let watcher = self.resume_watcher(view, block, &mut clock, &mut before_query, effects);
        let generation = self.resume_generations(
            view,
            block,
            public_key,
            on_chain_block.is_ok(),
            &mut before_query,
            effects,
        );
        self.progress.stage = if self.progress.on_chain_stage == Stage::Block {
            Stage::Block
        } else if self.progress.watcher_stage != Stage::Complete {
            self.progress.watcher_stage
        } else if self.progress.on_chain_stage != Stage::Complete {
            self.progress.on_chain_stage
        } else {
            self.progress.statistics_stage
        };
        // All eligible work above was attempted. Deterministic error selection
        // retains the former block/watcher/on-chain precedence, then statistics; it does not
        // suppress the other lane. Panics still unwind to the terminal owner.
        on_chain_block.and(watcher).and(generation)
    }
    fn validate<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        block: &Block,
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
        // Protocol validation precedes every callback's first effect. This is
        // shared immutable input validation, not a watcher query dependency.
        if let Block::Micro(micro) = block {
            ae_protocol::Protocol::try_from(micro.header.common.version)
                .map_err(|_| Error::Data("monitor protocol"))?;
        }
        Ok(())
    }
    pub(super) fn stage(&self, lane: Subscriber) -> Stage {
        match lane {
            Subscriber::OnChain => self.progress.on_chain_stage,
            Subscriber::Watcher => self.progress.watcher_stage,
            Subscriber::Statistics => self.progress.statistics_stage,
        }
    }
    pub(super) fn completed(&self, lane: Subscriber) -> bool {
        self.stage(lane) == Stage::Complete
    }
    pub(super) fn accepts_statistics(&self, query: StatisticsQuery) -> bool {
        self.progress.revision == query.event_revision
            && self.progress.block == query.event
            && !self.completed(Subscriber::Statistics)
            && self.statistics_completed == query.ordinal
    }
    pub(super) fn pair_ready(&self) -> bool {
        matches!(self.progress.on_chain_stage, Stage::Generation(_))
            && matches!(self.progress.statistics_stage, Stage::Generation(_))
            && self.on_chain_completed == self.statistics_completed
    }
    fn refresh_stage(&mut self) {
        self.progress.stage = if self.progress.on_chain_stage == Stage::Block {
            Stage::Block
        } else if self.progress.watcher_stage != Stage::Complete {
            self.progress.watcher_stage
        } else if self.progress.on_chain_stage != Stage::Complete {
            self.progress.on_chain_stage
        } else {
            self.progress.statistics_stage
        };
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn step<S: repo::Read>(
        &mut self,
        lane: Subscriber,
        pair: bool,
        view: &repo::View<S>,
        block: &Block,
        seen: &mut Vec<Hash256>,
        accounts: impl Into<super::ObserverAccounts>,
        clock: &mut impl FnMut() -> Result<u128, Error>,
        before_query: &mut impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
        statistics: &mut impl Acquisition<S>,
    ) -> Step {
        let step = if let Err(error) = self.validate(view, block) {
            Step::one(lane, Err(error))
        } else {
            match lane {
                Subscriber::OnChain if self.progress.on_chain_stage == Stage::Block => {
                    Step::one(lane, self.resume_block(view, block, seen, effects))
                }
                Subscriber::Watcher => Step::one(
                    lane,
                    self.resume_watcher(view, block, clock, before_query, effects),
                ),
                Subscriber::OnChain | Subscriber::Statistics => self.generation_steps(
                    view,
                    block,
                    accounts.into(),
                    lane == Subscriber::OnChain || pair,
                    lane == Subscriber::Statistics || pair,
                    if pair { 2 } else { 1 },
                    before_query,
                    effects,
                    statistics,
                ),
            }
        };
        self.refresh_stage();
        step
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
    fn generation_count(&self, block: &Block, mode: HeaderMode) -> u64 {
        // aemon_mon sends every completed PoW generation in [from, height).
        // These are scalar cursors. The poll budget bounds actual reads and
        // effects, even for a jump spanning many more than one poll.
        match (block, mode) {
            (Block::Micro(_), _) => 0,
            (Block::Key(_), HeaderMode::Hyperchain) => 1,
            (Block::Key(_), HeaderMode::ProofOfWork) => self.height.saturating_sub(self.from),
        }
    }
    fn generation_stage(&self, completed: u64, count: u64) -> Stage {
        if completed == count {
            Stage::Complete
        } else {
            // PoW completed < count <= height-from. PoS has only ordinal0.
            Stage::Generation(
                self.from
                    .checked_add(completed)
                    .expect("bounded generation ordinal"),
            )
        }
    }
    fn read_generation<S: repo::Read>(
        &self,
        view: &repo::View<S>,
        block: &Block,
        height: u64,
    ) -> Result<Vec<ae_chain::block::MicroBlock>, Error> {
        Generation::of(block, view.config().mode, height).read(view)
    }
    #[allow(clippy::too_many_arguments)]
    fn generation_steps<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        block: &Block,
        accounts: super::ObserverAccounts,
        on_chain_ready: bool,
        statistics_ready: bool,
        max_units: usize,
        before_query: &mut impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
        acquisition: &mut impl Acquisition<S>,
    ) -> Step {
        let mut units = 0;
        let mut attempted = [false; 3];
        let count = self.generation_count(block, view.config().mode);
        if count == 0 {
            // A zero-height span / ignored non-key message has no statistics
            // samples. Completion alone must not create partial-effect evidence.
            if on_chain_ready {
                self.progress.on_chain_stage = Stage::Complete;
                units += 1;
                attempted[0] = true;
            }
            if statistics_ready && units < max_units {
                self.progress.statistics_stage = Stage::Complete;
                units += 1;
                attempted[2] = true;
            }
            return Step {
                units,
                errors: [None, None, None],
                attempted,
                pending: false,
            };
        }
        let mut on_chain_error = None;
        let mut statistics_error = None;
        let mut statistics_pending = false;
        while units < max_units {
            let on_chain =
                on_chain_ready && on_chain_error.is_none() && self.on_chain_completed < count;
            let statistics = statistics_ready
                && !statistics_pending
                && statistics_error.is_none()
                && self.statistics_completed < count;
            let ordinal = match (on_chain, statistics) {
                (true, true) => self.on_chain_completed.min(self.statistics_completed),
                (true, false) => self.on_chain_completed,
                (false, true) => self.statistics_completed,
                (false, false) => break,
            };
            let height = self
                .from
                .checked_add(ordinal)
                .expect("bounded generation ordinal");
            // One ephemeral successful bundle for this immutable view/ordinal.
            // Never share a refusal or retain decoded data across a resume.
            let mut shared = None;
            if on_chain && self.on_chain_completed == ordinal {
                units += 1;
                attempted[0] = true;
                match before_query(Query::Generation(height))
                    .and_then(|()| self.read_generation(view, block, height))
                {
                    Ok(micros) => {
                        if let Some(account) = accounts.on_chain {
                            calculations::confirmations(height, &micros, account, |effect| {
                                effects.emit(effect)
                            });
                        } else {
                            // No matching origin, but generation completion still advances TTL.
                            effects.emit(calculations::Effect::Expire(height));
                        }
                        self.on_chain_completed += 1;
                        self.progress.on_chain_stage =
                            self.generation_stage(self.on_chain_completed, count);
                        shared = Some(micros);
                    }
                    Err(error) => on_chain_error = Some(error),
                }
            }
            if statistics && units < max_units && self.statistics_completed == ordinal {
                units += 1;
                attempted[2] = true;
                // A cast owned by a retired child isn't sent again. Settle
                // only that ordinal, without manufacturing zero samples.
                let settled = if std::mem::take(&mut self.interrupted_statistics) {
                    true
                } else {
                    // This callback gate can refuse even a shared bundle; that is
                    // distinct from a separately attempted backend read failure.
                    let query = StatisticsQuery {
                        event_revision: self.progress.revision,
                        event: self.progress.block,
                        ordinal,
                        generation: Generation::of(block, view.config().mode, height),
                        public_key: accounts.statistics,
                    };
                    let result = if acquisition.new_attempt() {
                        match before_query(Query::StatisticsGeneration(height)) {
                            Ok(()) => acquisition.acquire(view, query, shared.take()),
                            Err(error) => Poll::Ready(Err(error)),
                        }
                    } else {
                        acquisition.acquire(view, query, None)
                    };
                    match result {
                        Poll::Ready(Ok(counts)) => {
                            counts.emit(|effect| effects.emit(effect));
                            true
                        }
                        Poll::Ready(Err(error)) => {
                            statistics_error = Some(error);
                            false
                        }
                        Poll::Pending => {
                            statistics_pending = true;
                            false
                        }
                    }
                };
                if settled {
                    self.statistics_completed += 1;
                    self.progress.statistics_stage =
                        self.generation_stage(self.statistics_completed, count);
                }
            }
            // Each failed callback stops for this resume, while its peer may
            // advance in ascending order. Joint acknowledgements never replay.
            let completed = self.on_chain_completed.min(self.statistics_completed);
            while self.acknowledged_generations < completed {
                effects.generation_done();
                self.acknowledged_generations += 1;
            }
            if acquisition.yielded() {
                break;
            }
        }
        Step {
            units,
            errors: [on_chain_error, None, statistics_error],
            attempted,
            pending: statistics_pending,
        }
    }
    #[cfg(test)]
    fn resume_generations<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        block: &Block,
        public_key: AccountPublicKey,
        on_chain_ready: bool,
        before_query: &mut impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
    ) -> Result<(), Error> {
        let result = self.generation_steps(
            view,
            block,
            public_key.into(),
            on_chain_ready,
            true,
            usize::MAX,
            before_query,
            effects,
            &mut crate::monitor::statistics_owner::Inline,
        );
        result
            .errors
            .into_iter()
            .flatten()
            .next()
            .map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests;
