use super::watch;
use crate::runtime;
use ae_chain::channel::report::observation;
pub use ae_chain::channel::report::{
    Previous,
    observation::{Limits, Observation},
};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Error {
    Runtime(watch::Error),
    Observation(observation::Error),
}
impl From<watch::Error> for Error {
    fn from(error: watch::Error) -> Self {
        Self::Runtime(error)
    }
}
impl runtime::Handle {
    // An explicit history-fallback audit, not a continuously scheduled watcher.
    // Absent channels include a retained closing effect when one can be proven.
    pub async fn channel_change_observation(
        &self,
        channel: [u8; 32],
        previous: Previous,
        limits: Limits,
        deadline: Instant,
    ) -> Result<Observation, Error> {
        let read_bytes = limits.state.reads.read_bytes;
        let previous_bytes = match &previous {
            Previous::Unknown | Previous::Stored => 0,
            Previous::Version(version) => [
                version.round.as_bytes().len(),
                version.solo_round.as_bytes().len(),
                version.locked_until.as_bytes().len(),
                version.state_hash.capacity(),
            ]
            .into_iter()
            .try_fold(0usize, usize::checked_add)
            .ok_or(watch::Error::Configuration)?,
        };
        if read_bytes == 0
            || read_bytes > 64 << 20
            || previous_bytes > read_bytes
            || limits.blocks == 0
            || limits.transactions == 0
        {
            return Err(watch::Error::Configuration.into());
        }
        if deadline <= Instant::now() {
            return Err(watch::Error::Timeout.into());
        }
        let parent = self.clone().without_http();
        let expected = Arc::downgrade(&parent.importer().ok_or(watch::Error::Unavailable)?);
        let importer = watch::live(&parent, &expected)?;
        let bound = parent.information.channel_watches.clone();
        let database = bound.database.upgrade().ok_or(watch::Error::Unavailable)?;
        let pending = importer
            .service_work(read_bytes + previous_bytes)
            .map_err(watch::Error::Importer)?
            .submit(move || {
                let view = database.view().map_err(watch::Error::Storage)?;
                if view.identity() != &bound.identity {
                    return Err(watch::Error::Unavailable.into());
                }
                observation::read(&view, channel, &previous, limits).map_err(Error::Observation)
            })
            .map_err(watch::Error::Importer)?;
        let observed = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| watch::Error::Timeout)?
            .map_err(watch::Error::Importer)??;
        watch::live(&parent, &expected)?;
        Ok(observed)
    }
}
