use super::*;
use ae_chain::{
    block::{Block, MicroBlock},
    repository::{self as repo, serving},
};
use ae_codec::headers::{Header, HeaderMode};
use ae_storage::snapshots;
use num_bigint::BigInt;
use std::time::{SystemTime, UNIX_EPOCH};

mod calculations;

fn time(header: &Header) -> u64 {
    match header {
        Header::Key(h) => h.time,
        Header::Micro(h) => h.time,
    }
}
fn limits() -> serving::Limits {
    serving::Limits {
        items: 4096,
        bytes: 32 << 20,
    }
}
fn data(_: repo::Error) -> Error {
    Error::Data("monitor chain query")
}
type View = repo::View<snapshots::Reader>;
pub(super) const RECOVERY_LOOKAHEAD: u64 = 4096;
pub(super) struct Gap {
    before: u64,
    hash: Hash256,
    next: u64,
    witness: Option<u64>,
}
fn top_key_height(view: &View) -> Result<u64, Error> {
    let top = view.status().tip.ok_or(Error::Unavailable)?;
    match view.require_header(top).map_err(data)? {
        Header::Key(key) => Ok(key.common.height),
        Header::Micro(micro) => match view
            .require_header(Hash256(micro.common.previous_key_hash))
            .map_err(data)?
        {
            Header::Key(key) => Ok(key.common.height),
            Header::Micro(_) => Err(Error::Data("monitor top key header")),
        },
    }
}
impl Engine {
    pub(super) fn observe(&mut self) -> Result<(), Error> {
        self.active()?;
        let view = snapshots::Owner::current(&self.database)
            .and_then(|o| o.view())
            .map_err(|_| Error::Unavailable)?
            .value;
        if self.revision.is_none() {
            let height = top_key_height(&view)?;
            self.revision = Some(view.status().revision);
            self.last_height = Some(height);
            return Ok(());
        }
        if self.gap.is_some() {
            return self.recover_rollback(&view);
        }
        for _ in 0..64 {
            let revision = self.revision.expect("initialized");
            if revision >= view.status().revision {
                break;
            }
            let change = view
                .event(revision + 1)
                .map_err(data)?
                .ok_or(Error::Data("missing monitor journal event"))?;
            if change.old_tip != Some(change.new_tip) {
                let Some(block) = view.block(change.new_tip).map_err(data)? else {
                    self.gap = Some(Gap {
                        before: revision,
                        hash: change.new_tip,
                        next: change.revision.checked_add(1).ok_or(Error::Capacity)?,
                        witness: None,
                    });
                    return self.recover_rollback(&view);
                };
                self.new_top(&view, &block, change.new_tip)?;
            }
            self.revision = Some(change.revision);
        }
        Ok(())
    }
    fn recover_rollback(&mut self, view: &View) -> Result<(), Error> {
        let gap = self.gap.as_mut().expect("missing block observation");
        let skipped = view
            .status()
            .revision
            .checked_sub(gap.before)
            .ok_or(Error::Data("monitor journal revision regressed"))?;
        if skipped > RECOVERY_LOOKAHEAD {
            return Err(Error::Capacity);
        }
        // Continue a bounded scan across polls. A later retained rollback must
        // explicitly name this missing block, and every intervening journal
        // entry must remain readable before we resynchronize to the snapshot.
        for _ in 0..64 {
            if gap.next > view.status().revision {
                return Err(Error::Data(
                    "missing monitor block without rollback witness",
                ));
            }
            let later = view
                .event(gap.next)
                .map_err(data)?
                .ok_or(Error::Data("missing monitor recovery journal event"))?;
            if later.removed.contains(&gap.hash) {
                gap.witness = Some(later.revision);
            }
            if gap.next == view.status().revision {
                let witness = gap.witness.ok_or(Error::Data(
                    "missing monitor block without rollback witness",
                ))?;
                let height = top_key_height(view)?;
                self.revision = Some(view.status().revision);
                self.last_height = Some(height);
                self.seen.clear();
                self.gap = None;
                let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                status.skipped_observations = status.skipped_observations.saturating_add(skipped);
                status.rollback_recoveries = status.rollback_recoveries.saturating_add(1);
                status.last_rollback_witness = Some(witness);
                return Ok(());
            }
            gap.next = gap.next.checked_add(1).ok_or(Error::Capacity)?;
        }
        Ok(())
    }
    fn new_top(&mut self, view: &View, block: &Block, hash: Hash256) -> Result<(), Error> {
        let header = block.header();
        let height = header.common().height;
        let last = self.last_height.unwrap_or(height);
        let difficulty = match block {
            Block::Micro(micro) => {
                if self.seen.len() >= 4096 {
                    return Err(Error::Capacity);
                }
                self.seen.push(hash);
                self.micro(micro)?;
                None
            }
            Block::Key(key) => {
                if let Some(previous) = view.canonical_key(last).map_err(data)?
                    && let Some(generation) =
                        serving::generation_summary(view, previous, true, limits()).map_err(data)?
                {
                    for effect in calculations::micro_fork(&self.seen, &generation.micros) {
                        self.apply_calculated(effect);
                    }
                }
                self.seen.clear();
                let difficulty = match view.identity().algorithm_at(key.common.height) {
                    ae_protocol::ConsensusAlgorithm::OnDemand => {
                        ae_consensus::on_demand::TAG.into()
                    }
                    ae_protocol::ConsensusAlgorithm::Hyperchain => key.target.into(),
                    ae_protocol::ConsensusAlgorithm::Cuckoo => {
                        let difficulty = ae_consensus::target::Target(key.target)
                            .difficulty()
                            .map_err(|_| Error::Data("monitor difficulty"))?;
                        BigInt::from_bytes_be(num_bigint::Sign::Plus, difficulty.as_bytes())
                    }
                };
                Some(difficulty)
            }
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Data("clock"))?
            .as_millis();
        calculations::top_metrics(&header, now, difficulty, |effect| {
            self.apply_calculated(effect)
        });
        let previous = match block {
            Block::Micro(_) => Some(Hash256(header.common().previous_hash)),
            Block::Key(_) => height
                .checked_sub(1)
                .map(|h| view.canonical_key(h))
                .transpose()
                .map_err(data)?
                .flatten(),
        };
        calculations::previous_time_metric(
            &header,
            previous
                .and_then(|h| view.header(h).ok().flatten())
                .map(|h| time(&h)),
            |effect| self.apply_calculated(effect),
        );
        if view.config().mode == HeaderMode::Hyperchain {
            if matches!(block, Block::Key(_)) {
                let micros = if let Some(previous) = calculations::pos_previous_micro(&header) {
                    match view.require_block(previous).map_err(data)? {
                        Block::Micro(m) => vec![m],
                        _ => return Err(Error::Data("hyperchain generation")),
                    }
                } else {
                    vec![]
                };
                self.generation(last, &micros);
            }
        } else if matches!(block, Block::Key(_)) {
            if height.saturating_sub(last) > 4096 {
                return Err(Error::Capacity);
            }
            for completed in last..height {
                let key = view
                    .canonical_key(completed)
                    .map_err(data)?
                    .ok_or(Error::Data("canonical monitor generation"))?;
                let generation = serving::generation(view, key, true, limits())
                    .map_err(data)?
                    .ok_or(Error::Data("monitor generation"))?;
                let micros = generation
                    .micros
                    .into_iter()
                    .map(|b| match b {
                        Block::Micro(m) => Ok(m),
                        _ => Err(Error::Data("generation microblock")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                self.generation(completed, &micros);
            }
        }
        self.last_height = Some(height);
        Ok(())
    }
    fn apply_calculated(&mut self, effect: calculations::Effect) {
        match effect {
            calculations::Effect::Metric(name, value) => self.metrics.value(name, value),
            calculations::Effect::Confirm(hash) => {
                if self.queue.confirm(&hash) {
                    let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                    status.confirmed = status.confirmed.saturating_add(1);
                }
            }
            calculations::Effect::Expire(height) => {
                let expired = self.queue.expire(height);
                self.metrics.value("publisher.queue.ttl_expired", expired);
                let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                status.expired = status.expired.saturating_add(expired as u64);
            }
            calculations::Effect::Failure(error) => self.record(error),
        }
    }
    fn micro(&mut self, micro: &MicroBlock) -> Result<(), Error> {
        calculations::micro(micro, |effect| self.apply_calculated(effect))
    }
    fn generation(&mut self, height: u64, micros: &[MicroBlock]) {
        calculations::generation(height, micros, self.settings.public_key, |effect| {
            self.apply_calculated(effect)
        });
        let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
        status.generations = status.generations.saturating_add(1);
        status.queued = self.queue.len();
    }
}
