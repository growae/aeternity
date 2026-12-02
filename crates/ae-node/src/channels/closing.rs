use super::watch;
use crate::runtime;
use ae_chain::channel::closing;
pub use ae_chain::channel::{Limits, closing::Observation};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Error {
    Runtime(watch::Error),
    Channel(ae_chain::channel::Error),
}
impl From<watch::Error> for Error {
    fn from(error: watch::Error) -> Self {
        Self::Runtime(error)
    }
}
impl runtime::Handle {
    // A bounded observation, not a close/unlock subscription. The owning
    // watcher must still select/schedule requests and assemble callback status.
    pub async fn channel_closing_observation(
        &self,
        channel: [u8; 32],
        limits: Limits,
        deadline: Instant,
    ) -> Result<Observation, Error> {
        if limits.reads.read_bytes == 0 || limits.reads.read_bytes > 64 << 20 {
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
            .service_work(limits.reads.read_bytes)
            .map_err(watch::Error::Importer)?
            .submit(move || {
                let view = database.view().map_err(watch::Error::Storage)?;
                if view.identity() != &bound.identity {
                    return Err(watch::Error::Unavailable.into());
                }
                closing::observe(&view, channel, limits).map_err(Error::Channel)
            })
            .map_err(watch::Error::Importer)?;
        let observation = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| watch::Error::Timeout)?
            .map_err(watch::Error::Importer)??;
        watch::live(&parent, &expected)?;
        Ok(observation)
    }
}
