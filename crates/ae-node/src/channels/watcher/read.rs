use super::watch;
use crate::runtime;
pub use ae_chain::channel::report::replay::Error;
pub(super) use ae_chain::channel::report::replay::{Location, Resolved, location, metadata, query};
use ae_chain::repository::View;
use ae_storage::Snapshot;
use ae_sync::chain;
use std::sync::{Arc, Weak};
pub(super) async fn job<T: Send + 'static>(
    parent: &runtime::Handle,
    expected: &Weak<chain::Importer>,
    bytes: usize,
    work: impl FnOnce(&View<Snapshot<'_>>) -> Result<T, Error> + Send + 'static,
) -> Result<T, super::Error> {
    let importer = watch::live(parent, expected)?;
    let bound = parent.information.channel_watches.clone();
    let database = bound.database.upgrade().ok_or(super::Error::Unavailable)?;
    let pending = importer
        .service_work_wait(bytes)
        .await
        .map_err(watch::Error::Importer)?
        .submit(move || {
            let view = database.view().map_err(watch::Error::Storage)?;
            if view.identity() != &bound.identity {
                return Err(super::Error::Unavailable);
            }
            #[cfg(test)]
            bound.hub.probes.read();
            work(&view).map_err(|e| super::Error::Data(Arc::new(e)))
        })
        .map_err(watch::Error::Importer)?;
    let result = pending.wait().await.map_err(watch::Error::Importer)??;
    watch::live(parent, expected)?;
    Ok(result)
}
