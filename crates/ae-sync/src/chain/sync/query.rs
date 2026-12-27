// Live aec_sync:sync_progress / aec_sync_stats:get_estimate queries.
// aeternity fa2a6d7. Copyright (c) Aeternity developers. ISC: LICENSE.
use super::*;

pub struct Ticket<T> {
    pending: blocking::Pending<Result<T, Error>>,
    source: Weak<dyn Source>,
    timeout: Duration,
}
impl<T> Ticket<T> {
    pub async fn wait(self) -> Result<T, Error> {
        let result = tokio::time::timeout(self.timeout, self.pending)
            .await
            .map_err(|_| Error::Timeout)??;
        // Even an already completed, unread response cannot outlive its owner.
        self.source.upgrade().ok_or(Error::Closed)?.check()?;
        result
    }
}
pub(super) trait Source: Send + Sync {
    fn check(&self) -> Result<(), Error>;
    fn capacity(&self) -> Result<(&blocking::Pool, usize), Error>;
    fn read_progress(
        self: Arc<Self>,
        slot: blocking::Reservation,
    ) -> Result<Ticket<lifecycle::Progress>, Error>;
    fn read_height(self: Arc<Self>, slot: blocking::Reservation) -> Result<Ticket<u64>, Error>;
    fn try_reserve(&self) -> Result<blocking::Reservation, Error> {
        self.check()?;
        let (pool, bytes) = self.capacity()?;
        Ok(pool.reserve(bytes)?)
    }
    fn progress(self: Arc<Self>) -> Result<Ticket<lifecycle::Progress>, Error> {
        let slot = self.try_reserve()?;
        self.read_progress(slot)
    }
    fn height(self: Arc<Self>) -> Result<Ticket<u64>, Error> {
        let slot = self.try_reserve()?;
        self.read_height(slot)
    }
    fn estimate(&self, task: u64) -> Result<Option<f64>, Error>;
}
// Peer requests keep their read credits while waiting for replies. A live
// query can queue for the same credits without keeping its owner alive.
// Use the original weak reference again after admission, never a successor.
async fn reserve_live(
    owner: &Weak<dyn Source>,
    mut stop: watch::Receiver<bool>,
    wait: Duration,
) -> Result<(Arc<dyn Source>, blocking::Reservation), Error> {
    let (pool, bytes) = {
        let source = owner.upgrade().ok_or(Error::Closed)?;
        source.check()?;
        let (pool, bytes) = source.capacity()?;
        (pool.clone(), bytes)
    };
    let slot = tokio::select! {
        biased;
        _ = stop.wait_for(|requested| *requested) => return Err(Error::Closed),
        result = tokio::time::timeout(wait, pool.reserve_wait(bytes)) =>
            result.map_err(|_| Error::Busy)??,
    };
    let source = owner.upgrade().ok_or(Error::Closed)?;
    source.check()?;
    Ok((source, slot))
}
impl Handle {
    pub fn same_owner(&self, other: &Self) -> bool {
        self.queries.ptr_eq(&other.queries)
    }
    pub fn progress(&self) -> Result<Ticket<lifecycle::Progress>, Error> {
        self.queries.upgrade().ok_or(Error::Closed)?.progress()
    }
    pub fn selected_height(&self) -> Result<Ticket<u64>, Error> {
        self.queries.upgrade().ok_or(Error::Closed)?.height()
    }
    pub async fn progress_wait(&self, wait: Duration) -> Result<lifecycle::Progress, Error> {
        let (source, slot) = reserve_live(&self.queries, self.stop.subscribe(), wait).await?;
        source.read_progress(slot)?.wait().await
    }
    pub async fn selected_height_wait(&self, wait: Duration) -> Result<u64, Error> {
        let (source, slot) = reserve_live(&self.queries, self.stop.subscribe(), wait).await?;
        source.read_height(slot)?.wait().await
    }
    pub fn estimate(&self, task: u64) -> Result<Option<f64>, Error> {
        self.queries.upgrade().ok_or(Error::Closed)?.estimate(task)
    }
}
fn selected(db: &Database) -> Result<u64, Error> {
    let view = db.view()?;
    let top = view.status().tip.ok_or(repository::Error::Uninitialized)?;
    Ok(view.require_header(top)?.common().height)
}
impl<O: MapOrder + Send + Sync + 'static> Context<O> {
    fn query<T: Send + 'static>(
        self: Arc<Self>,
        reserved: blocking::Reservation,
        read: impl FnOnce(&Self) -> Result<T, Error> + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.check()?;
        let source: Arc<dyn Source> = self.clone();
        let timeout = self.config.timeout;
        let pending = reserved.submit(move |cancel| {
            self.check()?;
            if cancel.cancelled() {
                return Err(Error::Closed);
            }
            let value = read(&self)?;
            self.check()?;
            if cancel.cancelled() {
                return Err(Error::Closed);
            }
            Ok(value)
        })?;
        Ok(Ticket {
            pending,
            source: Arc::downgrade(&source),
            timeout,
        })
    }
}
impl<O: MapOrder + Send + Sync + 'static> Source for Context<O> {
    fn check(&self) -> Result<(), Error> {
        if self.stopped.load(Ordering::Acquire) || *self.requested.borrow() || self.reads.stopped()
        {
            return Err(Error::Closed);
        }
        self.importer.check_open().map_err(Error::Policy)
    }
    fn capacity(&self) -> Result<(&blocking::Pool, usize), Error> {
        // Live progress and height inspect one local header. A peer RPC
        // already reserves its packet and decoder until the reply arrives.
        // Charging that same 80 MiB again leaves neither query able to run
        // alongside one pending request in the default 128 MiB pool.
        let header = self
            .importer
            .context
            .db
            .read_config()
            .header_read_weight()?;
        // Book::join limits the lifecycle snapshot to one task per peer.
        let bytes = self
            .config
            .peers
            .checked_mul(std::mem::size_of::<lifecycle::Task>())
            .and_then(|tasks| header.checked_add(tasks))
            .ok_or(Error::ResourceLimit)?;
        Ok((&self.reads, bytes))
    }
    fn read_progress(
        self: Arc<Self>,
        slot: blocking::Reservation,
    ) -> Result<Ticket<lifecycle::Progress>, Error> {
        self.query(slot, |context| {
            let (tasks, target, _) = context
                .shared
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .lifecycle();
            // The native inactive branch never reads chain storage.
            let height = if tasks.iter().any(|t| !t.suspect) {
                selected(&context.importer.context.db)?
            } else {
                0
            };
            lifecycle::progress(&tasks, target, height).map_err(Error::Progress)
        })
    }
    fn read_height(self: Arc<Self>, slot: blocking::Reservation) -> Result<Ticket<u64>, Error> {
        self.query(slot, |context| selected(&context.importer.context.db))
    }
    fn estimate(&self, task: u64) -> Result<Option<f64>, Error> {
        self.check()?;
        let estimate = self
            .shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .estimate(task);
        self.check()?;
        match estimate {
            Ok(speed) => Ok(Some(speed)),
            Err(statistics::Error::UnknownTask) => Ok(None),
            Err(error) => Err(Error::Statistics(error)),
        }
    }
}

#[cfg(test)]
mod tests;
