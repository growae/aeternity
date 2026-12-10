use super::watch;
use crate::runtime;
use ae_chain::{channel::history, repository as repo};
use ae_storage::{Database, Snapshot};
use ae_sync::chain;
pub use history::{Entry, History, Limits, Page, Stop};
use std::sync::{Arc, Weak};
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Error {
    Runtime(watch::Error),
    History(history::Error),
    Watcher(super::watcher::Error),
}
impl From<watch::Error> for Error {
    fn from(error: watch::Error) -> Self {
        Self::Runtime(error)
    }
}
fn validate(read_bytes: usize, deadline: Instant) -> Result<(), Error> {
    if read_bytes == 0 || read_bytes > 64 << 20 {
        return Err(watch::Error::Configuration.into());
    }
    if deadline <= Instant::now() {
        return Err(watch::Error::Timeout.into());
    }
    Ok(())
}
async fn query<T, F>(
    parent: &runtime::Handle,
    expected: &Weak<chain::Importer>,
    read_bytes: usize,
    deadline: Instant,
    work: F,
) -> Result<T, Error>
where
    T: Send + 'static,
    F: FnOnce(&repo::View<Snapshot<'_>>) -> Result<T, Error> + Send + 'static,
{
    validate(read_bytes, deadline)?;
    let importer = watch::live(parent, expected)?;
    let bound = parent.information.channel_watches.clone();
    let database: Arc<Database> = bound.database.upgrade().ok_or(watch::Error::Unavailable)?;
    let pending = importer
        .service_work(read_bytes)
        .map_err(watch::Error::Importer)?
        .submit(move || {
            let view = database.view().map_err(watch::Error::Storage)?;
            if view.identity() != &bound.identity {
                return Err(watch::Error::Unavailable.into());
            }
            work(&view)
        })
        .map_err(watch::Error::Importer)?;
    let value = timeout_at(deadline, pending.wait())
        .await
        .map_err(|_| watch::Error::Timeout)?
        .map_err(watch::Error::Importer)??;
    watch::live(parent, expected)?;
    Ok(value)
}
impl runtime::Handle {
    pub async fn channel_history(
        &self,
        channel: [u8; 32],
        stop: Stop,
        limits: Limits,
        deadline: Instant,
    ) -> Result<History, Error> {
        validate(limits.reads.read_bytes, deadline)?;
        let parent = self.clone().without_http();
        let expected = Arc::downgrade(&parent.importer().ok_or(watch::Error::Unavailable)?);
        query(
            &parent,
            &expected,
            limits.reads.read_bytes,
            deadline,
            move |view| {
                history::read_committed(view, channel, stop, limits).map_err(Error::History)
            },
        )
        .await
    }
    pub async fn channel_history_cursor(
        &self,
        channel: [u8; 32],
        stop: Stop,
        reads: repo::point::Limits,
        deadline: Instant,
    ) -> Result<Cursor, Error> {
        validate(reads.read_bytes, deadline)?;
        let parent = self.clone().without_http();
        let importer = Arc::downgrade(&parent.importer().ok_or(watch::Error::Unavailable)?);
        let cursor = query(
            &parent,
            &importer,
            reads.read_bytes,
            deadline,
            move |view| {
                history::Cursor::committed(view, channel, stop, reads).map_err(Error::History)
            },
        )
        .await?;
        Ok(Cursor {
            parent,
            importer,
            cursor,
            registration: None,
        })
    }
}
// Idle cursors hold only an immutable branch anchor and position. They retain
// no database Arc, snapshot, executor reservation, background task or thread.
pub struct Cursor {
    parent: runtime::Handle,
    importer: Weak<chain::Importer>,
    cursor: history::Cursor,
    registration: Option<super::watcher::Checkpoint>,
}
impl Cursor {
    pub(super) async fn between(
        parent: &runtime::Handle,
        checkpoint: super::watcher::Checkpoint,
        after: repo::Status,
        reads: repo::point::Limits,
        deadline: Instant,
    ) -> Result<Self, Error> {
        validate(reads.read_bytes, deadline)?;
        let parent = parent.clone().without_http();
        let importer = Arc::downgrade(&parent.importer().ok_or(watch::Error::Unavailable)?);
        let database = parent
            .information
            .channel_watches
            .database
            .upgrade()
            .ok_or(watch::Error::Unavailable)?;
        checkpoint
            .check_source(&database.events())
            .map_err(Error::Watcher)?;
        drop(database);
        let through = checkpoint.status();
        let channel = checkpoint.channel();
        let cursor = query(
            &parent,
            &importer,
            reads.read_bytes,
            deadline,
            move |view| {
                history::Cursor::between(view, channel, after, through, reads)
                    .map_err(Error::History)
            },
        )
        .await?;
        checkpoint.check().map_err(Error::Watcher)?;
        Ok(Self {
            parent,
            importer,
            cursor,
            registration: Some(checkpoint),
        })
    }
    pub fn is_complete(&self) -> bool {
        self.cursor.is_complete()
    }
    pub fn tip(&self) -> ae_types::Hash256 {
        self.cursor.tip()
    }
    pub fn revision(&self) -> u64 {
        self.cursor.revision()
    }
    pub async fn next_page(&mut self, limits: Limits, deadline: Instant) -> Result<Page, Error> {
        if let Some(checkpoint) = &self.registration {
            checkpoint.check().map_err(Error::Watcher)?;
        }
        if self.cursor.is_complete() {
            return Err(Error::History(history::Error::Completed));
        }
        let mut cursor = self.cursor.clone();
        let (cursor, page) = query(
            &self.parent,
            &self.importer,
            limits.reads.read_bytes,
            deadline,
            move |view| {
                let page = cursor.next_page(view, limits).map_err(Error::History)?;
                Ok((cursor, page))
            },
        )
        .await?;
        if let Some(checkpoint) = &self.registration {
            checkpoint.check().map_err(Error::Watcher)?;
        }
        // Advance only after successful delivery and the final lifecycle check.
        // Cancelling this future or timing out leaves the old position reusable.
        self.cursor = cursor;
        Ok(page)
    }
}
