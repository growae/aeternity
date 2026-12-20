use super::*;
use crate::jobs;
use ae_trie::scan::PageLimits;
use repository::retention::Tree;
use std::time::Instant;

impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    /// One tree per snapshot. The guard checks the caller's live GC owner
    /// between pages and while waiting on the shared gc_scan queue.
    pub fn scan_key_tree(
        &self,
        worker: &crate::blocking::Pool,
        tree: Tree,
        queue: Option<jobs::Handle>,
        timeout: Duration,
        current: impl Fn() -> bool + Send + 'static,
    ) -> Result<Ticket<u64>, Error> {
        self.check_open()?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Configuration)?;
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::Configuration)?;
        // Header/record decoding plus the bounded trie page, its next raw
        // node, cursor copies and child decoding. No complete-tree buffer.
        let weight = self
            .context
            .db
            .read_config()
            .header_read_weight()?
            .checked_add(64 << 20)
            .ok_or(Error::Busy)?;
        // Admission can pause for seconds between pages. Do not occupy
        // the importer's single read worker or its shared byte budget.
        let reservation = worker.reserve(weight)?;
        let context = self.context.clone();
        let pending = reservation.submit(move |cancel| {
            let check = || {
                context.check(&cancel, None)?;
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                if !current() {
                    return Err(Error::Stale);
                }
                Ok(())
            };
            check()?;
            let mut scan = context.db.view()?.scan_key_tree(tree, Default::default())?;
            if scan.is_complete() {
                check()?;
                return Ok(0);
            }
            // The operator runs this closure on a dedicated blocking pool.
            // Keep the same queue position across cancellation checks.
            let acquire = || {
                check()?;
                let Some(queue) = &queue else { return Ok(None) };
                runtime.block_on(async {
                    let admitted = queue.ask();
                    tokio::pin!(admitted);
                    loop {
                        tokio::select! {
                            result = &mut admitted => return result.map(Some).map_err(|_| Error::Busy),
                            _ = tokio::time::sleep(Duration::from_millis(50)) => check()?,
                        }
                    }
                })
            };
            let mut lease = acquire()?;
            while !scan.is_complete() {
                check()?;
                let remaining = 100 - (scan.progress().nodes % 100) as usize;
                scan.next_page(PageLimits { nodes: remaining, ..Default::default() })?;
                // Byte-limited pages can be shorter than one slice. Native
                // admission renews even on a final exact multiple of 100.
                if scan.progress().nodes % 100 == 0 {
                    drop(lease);
                    lease = acquire()?;
                }
            }
            check()?;
            Ok(scan.progress().nodes)
        })?;
        Ok(Ticket { pending, timeout })
    }
}
