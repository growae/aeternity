use super::watch;
use crate::runtime;
pub use ae_chain::channel::report::replay::Error;
pub(super) use ae_chain::channel::report::replay::{Location, Resolved, location, metadata};
use ae_chain::repository::View;
use ae_chain::{
    channel::{events::Event, history, report::replay},
    publication::BlockInfo,
};
use ae_storage::Snapshot;
use ae_sync::chain;
use std::sync::{Arc, Weak};

pub(super) struct Request {
    pub revision: u64,
    pub top: BlockInfo,
    pub channel: [u8; 32],
    pub index: history::index::Index,
    pub events: Vec<Event>,
}
pub(super) async fn resolve(
    parent: &runtime::Handle,
    expected: &Weak<chain::Importer>,
    request: Request,
    alive: impl Fn() -> bool + Send,
) -> Result<Option<Resolved>, super::Error> {
    resolve_for(parent, expected, request, alive, true).await
}
pub(super) async fn resolve_status(
    parent: &runtime::Handle,
    expected: &Weak<chain::Importer>,
    request: Request,
    alive: impl Fn() -> bool + Send,
) -> Result<Option<Resolved>, super::Error> {
    resolve_for(parent, expected, request, alive, false).await
}
async fn resolve_for(
    parent: &runtime::Handle,
    expected: &Weak<chain::Importer>,
    request: Request,
    alive: impl Fn() -> bool + Send,
    report_closed: bool,
) -> Result<Option<Resolved>, super::Error> {
    if !alive() {
        return Ok(None);
    }
    let mut cursor = job(parent, expected, 64 << 20, move |view| {
        let create = if report_closed {
            replay::Cursor::for_watcher
        } else {
            replay::Cursor::for_watcher_status
        };
        create(
            view,
            request.revision,
            request.top,
            request.channel,
            request.index,
            request.events,
        )
    })
    .await?;
    if !alive() {
        return Ok(None);
    }
    loop {
        if !alive() {
            return Ok(None);
        }
        let (next, resolved) = job(parent, expected, 64 << 20, move |view| {
            let result = cursor.next_page(
                view,
                history::Limits {
                    blocks: 256,
                    ..Default::default()
                },
            )?;
            Ok((cursor, result))
        })
        .await?;
        if !alive() {
            return Ok(None);
        }
        if let Some(resolved) = resolved {
            return Ok(Some(resolved));
        }
        cursor = next;
        // Each page returns its executor reservation before requesting another.
        // Other service work and shutdown can run between bounded pages.
        tokio::task::yield_now().await;
    }
}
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
