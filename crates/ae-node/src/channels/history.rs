use super::watch;
use crate::runtime;
pub use ae_chain::channel::history::{Entry, History, Limits, Stop};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Error {
    Runtime(watch::Error),
    History(ae_chain::channel::history::Error),
}
impl From<watch::Error> for Error {
    fn from(error: watch::Error) -> Self {
        Self::Runtime(error)
    }
}
impl runtime::Handle {
    pub async fn channel_history(
        &self,
        channel: [u8; 32],
        stop: Stop,
        limits: Limits,
        deadline: Instant,
    ) -> Result<History, Error> {
        if limits.reads.read_bytes == 0 || limits.reads.read_bytes > 64 << 20 {
            return Err(watch::Error::Configuration.into());
        }
        if deadline <= Instant::now() {
            return Err(watch::Error::Timeout.into());
        }
        let parent = self.clone().without_http();
        let expected = Arc::downgrade(&parent.importer().ok_or(watch::Error::Unavailable)?);
        let importer = watch::live(&parent, &expected)?;
        let bound = self.information.channel_watches.clone();
        let database = bound.database.upgrade().ok_or(watch::Error::Unavailable)?;
        let pending = importer
            .service_work(limits.reads.read_bytes)
            .map_err(watch::Error::Importer)?
            .submit(move || {
                let view = database.view().map_err(watch::Error::Storage)?;
                if view.identity() != &bound.identity {
                    return Err(watch::Error::Unavailable.into());
                }
                ae_chain::channel::history::read(&view, channel, stop, limits)
                    .map_err(Error::History)
            })
            .map_err(watch::Error::Importer)?;
        let history = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| watch::Error::Timeout)?
            .map_err(watch::Error::Importer)??;
        watch::live(&parent, &expected)?;
        Ok(history)
    }
}
