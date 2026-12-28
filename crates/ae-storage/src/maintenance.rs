use super::*;
use ae_trie::scan::{Limits, PageLimits};

// This owner never exposes a normal Database or service lease. Its writable
// backend lock and borrowed snapshots keep preparation and repair exclusive.
pub struct Maintenance {
    database: Database,
}

impl Maintenance {
    pub fn open(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
    ) -> Result<Self, Error> {
        Self::open_with_backend(path, identity, config, DiskBackend::default())
    }
    pub fn open_with_backend(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
        backend: DiskBackend,
    ) -> Result<Self, Error> {
        Self::open_with_options(path, identity, config, backend.into())
    }
    pub fn open_with_options(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
        backend: DiskOptions,
    ) -> Result<Self, Error> {
        Ok(Self {
            database: Database::open_disposition(
                Some((path.as_ref(), backend)),
                identity,
                config,
                Default::default(),
                OpenDisposition::Maintenance,
                Default::default(),
            )?,
        })
    }
    pub fn recovery_required(&self) -> bool {
        self.database.policy_recovery_required()
    }
    pub fn view(&self) -> Result<View<Snapshot<'_>>, Error> {
        self.database.ensure_policy_recovered()?;
        self.database.view()
    }
    pub fn commit_repair(&mut self, plan: repo::repair::Plan) -> Result<repair::Receipt, Error> {
        self.database.commit_repair(plan)
    }
    pub fn commit_repair_with_proof_limits(
        &mut self,
        plan: repo::repair::Plan,
        limits: repair::GcProofLimits,
    ) -> Result<repair::Receipt, Error> {
        self.database.commit_repair_with_proof_limits(plan, limits)
    }
    // Validate and close; normal opening remains a separate operation with its
    // original migration/recovery behavior. The scan covers all eight selected
    // roots, including descendants and the two expiry caches. Historical repair
    // targets can be scanned separately through the borrowed view.
    pub fn finish(self, limits: Limits, page: PageLimits) -> Result<(), Error> {
        if page.nodes == 0 || page.bytes == 0 {
            return Err(Error::ResourceLimit);
        }
        let view = self.view()?;
        view.verify_tip()?;
        self.database.validate_gc()?;
        let target = view.status().tip.ok_or(Error::Uninitialized)?;
        let mut scan = view.scan_state(target, limits)?;
        while !scan.is_complete() {
            scan.next_page(page)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
