use super::*;
use ae_chain::{
    block::Block,
    repository::{self as repo, serving},
};
use ae_codec::headers::Header;
use ae_storage::snapshots;
use std::time::{SystemTime, UNIX_EPOCH};

mod calculations;
mod delivery;
pub(super) use delivery::Delivery;
#[cfg(feature = "test-support")]
pub use delivery::Query;
pub use delivery::{Progress as ObservationProgress, Stage as ObservationStage};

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
    pub(super) fn observe(&mut self, publication: Option<&publish::Job>) -> Result<(), Error> {
        self.active()?;
        let view = snapshots::Owner::current(&self.database)
            .and_then(|o| o.view())
            .map_err(|_| Error::Unavailable)?
            .value;
        if self.observation.revision.is_none() {
            let height = top_key_height(&view)?;
            self.observation.revision = Some(view.status().revision);
            self.observation.last_height = Some(height);
            return Ok(());
        }
        if self.observation.gap.is_some() {
            return self.recover_observation(&view);
        }
        for _ in 0..64 {
            let revision = self.observation.revision.expect("initialized");
            if revision > view.status().revision {
                return Err(Error::Data("monitor journal revision regressed"));
            }
            if revision == view.status().revision {
                if self.observation.delivery.is_some() {
                    return Err(Error::Data("missing pending monitor journal event"));
                }
                break;
            }
            let change = view
                .event(revision + 1)
                .map_err(data)?
                .ok_or(Error::Data("missing monitor journal event"))?;
            if self.observation.delivery.as_ref().is_some_and(|d| {
                d.progress.revision != change.revision
                    || d.progress.block != change.new_tip
                    || change.old_tip == Some(change.new_tip)
            }) {
                return Err(Error::Data("monitor pending event changed"));
            }
            if change.old_tip != Some(change.new_tip) {
                let Some(block) = view.block(change.new_tip).map_err(data)? else {
                    self.observation.gap = Some(Gap {
                        before: revision,
                        hash: change.new_tip,
                        next: change.revision.checked_add(1).ok_or(Error::Capacity)?,
                        witness: None,
                    });
                    return self.recover_observation(&view);
                };
                self.resume_observation(&view, &block, &change, publication)?;
            }
            self.observation.revision = Some(change.revision);
        }
        Ok(())
    }
    fn recover_rollback(&mut self, view: &View) -> Result<(), Error> {
        let gap = self
            .observation
            .gap
            .as_mut()
            .expect("missing block observation");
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
                self.observation.revision = Some(view.status().revision);
                self.observation.last_height = Some(height);
                self.observation.seen.clear();
                self.observation.gap = None;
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
    fn resume_observation(
        &mut self,
        view: &View,
        block: &Block,
        change: &repo::Change,
        publication: Option<&publish::Job>,
    ) -> Result<(), Error> {
        let height = block.header().common().height;
        if self
            .observation
            .delivery
            .as_ref()
            .is_some_and(|delivery| !delivery.matches(change.revision, change.new_tip, height))
        {
            return Err(Error::Data("monitor pending event changed"));
        }
        let delivery = self.observation.delivery.get_or_insert_with(|| {
            Delivery::new(
                change.revision,
                change.new_tip,
                self.observation.last_height.unwrap_or(height),
                height,
            )
        });
        let mut effects = Effects {
            metrics: &mut self.metrics,
            queue: &mut self.observation.queue,
            state: &self.state,
            publication,
        };
        delivery.resume(
            view,
            block,
            &mut self.observation.seen,
            self.settings.public_key,
            || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_millis())
                    .map_err(|_| Error::Data("clock"))
            },
            |query| {
                #[cfg(feature = "test-support")]
                {
                    self.state.observation.before_query(query).map_err(data)
                }
                #[cfg(not(feature = "test-support"))]
                {
                    let _ = query;
                    Ok(())
                }
            },
            &mut effects,
        )?;
        self.observation.last_height = Some(height);
        self.observation.delivery = None;
        Ok(())
    }
    fn recover_observation(&mut self, view: &View) -> Result<(), Error> {
        let result = self.recover_rollback(view);
        if result.is_ok() && self.observation.gap.is_none() {
            if self
                .observation
                .delivery
                .as_ref()
                .is_some_and(Delivery::started)
            {
                let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                status.partially_observed_rollbacks =
                    status.partially_observed_rollbacks.saturating_add(1);
            }
            // Only the existing exact removed-witness recovery authorizes
            // abandoning a pending callback. Already applied effects are not
            // undone or replayed; the next real event starts a new delivery.
            self.observation.delivery = None;
        }
        result
    }
}
struct Effects<'a> {
    metrics: &'a mut metrics::Metrics,
    queue: &'a mut ttl::Queue,
    state: &'a Handle,
    publication: Option<&'a publish::Job>,
}
impl delivery::Effects for Effects<'_> {
    fn emit(&mut self, effect: calculations::Effect) {
        match effect {
            calculations::Effect::Metric(name, value) => self.metrics.value(name, value),
            calculations::Effect::Confirm(hash) => {
                let confirmed = self.queue.confirm(&hash);
                if let Some(publication) = self.publication {
                    publication.observe_confirmation(hash, confirmed);
                }
                if confirmed {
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
            calculations::Effect::Failure(error) => {
                self.state
                    .status
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .last_error = Some(error);
            }
        }
    }
    fn generation_done(&mut self) {
        let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
        status.generations = status.generations.saturating_add(1);
        status.queued = self.queue.len();
    }
}
