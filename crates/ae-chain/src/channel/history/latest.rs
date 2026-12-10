use super::*;

#[derive(Debug, Clone)]
pub struct LatestPage {
    pub latest: Option<index::Latest>,
    pub complete: bool,
}

// Unlike full canonical history, watcher replay may refer to a retained side
// branch. Each page stays on the original immutable ancestry and database.
#[derive(Debug, Clone)]
pub struct LatestCursor {
    identity: repo::Identity,
    source: u64,
    revision: u64,
    tip: Hash256,
    channel: [u8; 32],
    next: Option<Hash256>,
}
impl LatestCursor {
    pub fn new<S: Read>(
        view: &View<S>,
        tip: Hash256,
        channel: [u8; 32],
        reads: point::Limits,
    ) -> Result<Self, Error> {
        let view = point::view(view, reads)?;
        view.require_header(tip)?;
        Ok(Self {
            identity: view.identity().clone(),
            source: view.source().source_id(),
            revision: view.status().revision,
            tip,
            channel,
            next: Some(tip),
        })
    }
    pub fn is_complete(&self) -> bool {
        self.next.is_none()
    }
    pub(crate) fn check<S: Read>(&self, view: &View<S>) -> Result<(), Error> {
        if view.identity() != &self.identity
            || view.source().source_id() != self.source
            || view.status().revision < self.revision
        {
            return Err(Error::SnapshotChanged);
        }
        // A rollback may discard this anchor entirely. Never silently retarget
        // a queued report to the replacement chain.
        view.require_header(self.tip)?;
        Ok(())
    }
    pub fn next_page<S: Read>(
        &mut self,
        view: &View<S>,
        index: Option<&index::Index>,
        limits: Limits,
    ) -> Result<LatestPage, Error> {
        if self.is_complete() {
            return Err(Error::Completed);
        }
        if limits.blocks == 0 || limits.transactions == 0 || limits.results == 0 {
            return Err(Error::InvalidPageLimits);
        }
        let view = point::view(view, limits.reads)?;
        self.check(&view)?;
        let mut next = self.next;
        let mut transactions = 0;
        for blocks in 0..limits.blocks {
            let current = next.expect("unfinished latest search");
            let chunk = match chunk(
                &view,
                current,
                self.channel,
                Stop::Block(None),
                limits.transactions - transactions,
                true,
            ) {
                Ok(chunk) => chunk,
                Err(Error::ResourceLimit) if blocks > 0 => break,
                Err(error) => return Err(error),
            };
            transactions += chunk.examined;
            let height = chunk.height.into();
            let cached = index
                .filter(|_| !chunk.committed)
                .map(|index| index.at_block(self.channel, &height, current))
                .transpose()
                .map_err(Error::Index)?
                .flatten();
            if let Some(entry) = cached.or_else(|| chunk.entries.last().copied()) {
                self.next = None;
                return Ok(LatestPage {
                    latest: Some(index::Latest { height, entry }),
                    complete: true,
                });
            }
            if chunk.done {
                self.next = None;
                return Ok(LatestPage {
                    latest: None,
                    complete: true,
                });
            }
            next = Some(chunk.previous);
        }
        self.next = next;
        Ok(LatestPage {
            latest: None,
            complete: false,
        })
    }
}
