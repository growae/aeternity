use super::*;
use ae_chain::repository::{self as repo, serving};
use ae_codec::headers::Header;
use ae_storage::snapshots;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) mod calculations;
mod delivery;
mod window;
#[cfg(feature = "test-support")]
pub use delivery::Query;
pub use delivery::Subscriber as ObservationSubscriber;
pub use delivery::{Progress as ObservationProgress, Stage as ObservationStage};
pub(super) use window::Window;
pub use window::{
    Frontier as ObservationFrontier, Removed as ObservationRemoved, Status as ObservationWindow,
    Work as ObservationWork,
};

fn time(header: &Header) -> u64 {
    match header {
        Header::Key(h) => h.time,
        Header::Micro(h) => h.time,
    }
}
pub(super) fn limits() -> serving::Limits {
    serving::Limits {
        items: 4096,
        bytes: 32 << 20,
    }
}
pub(super) fn data(_: repo::Error) -> Error {
    Error::Data("monitor chain query")
}
pub(super) const RECOVERY_LOOKAHEAD: u64 = 4096;
fn top_key_height<S: repo::Read>(view: &repo::View<S>) -> Result<u64, Error> {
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
#[derive(Clone, Copy)]
pub(super) struct ObserverAccounts {
    pub on_chain: Option<ae_types::AccountPublicKey>,
    pub statistics: Option<ae_types::AccountPublicKey>,
}
impl From<ae_types::AccountPublicKey> for ObserverAccounts {
    fn from(account: ae_types::AccountPublicKey) -> Self {
        Self {
            on_chain: Some(account),
            statistics: Some(account),
        }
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
        }
        let continuity::State {
            queue,
            last_height,
            revision,
            seen,
            window,
        } = &mut self.observation;
        let mut effects = Effects {
            metrics: &mut self.metrics,
            queue,
            status: &self.state.status,
            publication,
        };
        let mut statistics = super::statistics_owner::Adapter {
            owner: &mut self.statistics,
        };
        let result = window.poll_with_statistics(
            &view,
            revision,
            last_height,
            seen,
            self.accounts,
            || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis())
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
            &mut statistics,
        );
        {
            let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
            status.statistics = self.statistics.status();
            status.removed_observations =
                status.removed_observations.saturating_add(result.removed);
            status.partially_observed_rollbacks = status
                .partially_observed_rollbacks
                .saturating_add(result.partial);
            if let Some(removed) = result.last_removed {
                status.last_removed_observation = Some(removed);
                status.last_rollback_witness = Some(removed.witness);
            }
            if let Some((skipped, witness)) = result.rebased {
                status.skipped_observations = status.skipped_observations.saturating_add(skipped);
                status.rollback_recoveries = status.rollback_recoveries.saturating_add(1);
                status.last_rollback_witness = Some(witness);
            }
        }
        if let Some(error) = self.statistics.failure().cloned() {
            self.state
                .status
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .failure = Some(error);
            self.state.close();
            self.parent.request_shutdown();
        }
        // Voluntary work exhaustion/full-window backpressure is typed Pending
        // inside window status, never an error or successful callback itself.
        result.error.map_or(Ok(()), Err)
    }
}
struct Effects<'a> {
    metrics: &'a mut metrics::Metrics,
    queue: &'a mut ttl::Queue,
    status: &'a Mutex<Status>,
    publication: Option<&'a publish::Job>,
}
impl delivery::Effects for Effects<'_> {
    fn emit(&mut self, effect: calculations::Effect) {
        // A status reader can observe each effect before generation_done.
        // Publish each counter with the queue length it describes.
        match effect {
            calculations::Effect::Metric(name, value) => self.metrics.value(name, value),
            calculations::Effect::Confirm(hash) => {
                let confirmed = self.queue.confirm(&hash);
                if let Some(publication) = self.publication {
                    publication.observe_confirmation(hash, confirmed);
                }
                if confirmed {
                    let mut status = self.status.lock().unwrap_or_else(|e| e.into_inner());
                    status.queued = self.queue.len();
                    status.confirmed = status.confirmed.saturating_add(1);
                }
            }
            calculations::Effect::Expire(height) => {
                let expired = self.queue.expire(height);
                self.metrics.value("publisher.queue.ttl_expired", expired);
                let mut status = self.status.lock().unwrap_or_else(|e| e.into_inner());
                status.queued = self.queue.len();
                status.expired = status.expired.saturating_add(expired as u64);
            }
            calculations::Effect::Failure(error) => {
                self.status
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .last_error = Some(error);
            }
        }
    }
    fn generation_done(&mut self) {
        let mut status = self.status.lock().unwrap_or_else(|e| e.into_inner());
        status.generations = status.generations.saturating_add(1);
        status.queued = self.queue.len();
    }
}

#[cfg(test)]
mod tests {
    use super::calculations::Effect;
    use super::delivery::Effects as _;
    use super::*;

    #[test]
    fn queue_depth_tracks_each_effect_before_generation_completion() {
        let first = Hash256([1; 32]);
        let second = Hash256([2; 32]);
        let mut queue = ttl::Queue::default();
        assert_eq!(queue.insert(1, first, 5.into()), Some(0));
        assert_eq!(queue.insert(2, second, 4.into()), Some(1));
        let status = Mutex::new(Status {
            queued: queue.len(),
            ..Default::default()
        });
        let mut metrics = metrics::Metrics::default();
        let mut effects = Effects {
            metrics: &mut metrics,
            queue: &mut queue,
            status: &status,
            publication: None,
        };
        let snapshot = || {
            let s = status.lock().unwrap();
            (s.queued, s.confirmed, s.expired, s.generations)
        };
        // A reader can run between successive effects of one generation.
        effects.emit(Effect::Confirm(first));
        assert_eq!(snapshot(), (1, 1, 0, 0));
        effects.emit(Effect::Confirm(first));
        effects.emit(Effect::Expire(4));
        assert_eq!(snapshot(), (1, 1, 0, 0));
        effects.emit(Effect::Expire(5));
        assert_eq!(snapshot(), (0, 1, 1, 0));
        effects.emit(Effect::Confirm(second));
        effects.generation_done();
        assert_eq!(snapshot(), (0, 1, 1, 1));
    }
}
