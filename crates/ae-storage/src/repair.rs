use super::*;
pub use crate::gc::repair_proof::Limits as GcProofLimits;
use repo::repair::Plan;

// A maintenance acknowledgment, deliberately separate from a block receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub target: Hash256,
    pub roots: repo::Roots,
    pub status: Status,
    pub generation: u64,
    pub nodes: usize,
    pub bytes: usize,
}

impl Database {
    // Exclusive maintenance: release shared database/service owners and views
    // first. A previously managed policy requires a clean reopen. This does not
    // provide an online conductor operation or bypass normal open validation.
    pub fn commit_repair(&mut self, plan: Plan) -> Result<Receipt, Error> {
        self.commit_repair_with_proof_limits(plan, GcProofLimits::default())
    }
    // These limits bound only the transient pending-frontier proof. Existing
    // preparation and combined commit-byte limits remain independent.
    pub fn commit_repair_with_proof_limits(
        &mut self,
        plan: Plan,
        limits: GcProofLimits,
    ) -> Result<Receipt, Error> {
        let mut writer = self.writer.lock().map_err(|_| backend_lock())?;
        self.ensure_policy_recovered()?;
        self.authorize_policy(None)?;
        let chain = self.events.reader().info();
        let gc = self.gc_events.reader().info();
        if chain.closed || chain.failure.is_some() || gc.closed || gc.failure.is_some() {
            return Err(Error::RecoveryRequired);
        }
        let view = self.view_locked(&writer)?;
        plan.validate_against(&view)?;
        let retention = view.retention()?;
        if gc.state != retention {
            return Err(Error::Conflict);
        }
        if plan.source_id() != self.source_id || plan.identity() != &self.identity {
            return Err(Error::Identity);
        }
        if plan.expected() != view.status()
            || plan.policy_generation() != writer.generation
            || plan.retention() != &retention
            || !view.is_canonical(plan.target())?
        {
            return Err(Error::Conflict);
        }
        let record_key = repo::key(repo::RECORDS, plan.target().0);
        let before = view
            .source()
            .get_bounded(&record_key, plan.commit_bytes_limit())?
            .ok_or(Error::Missing(plan.target()))?;
        if before.as_slice() != plan.record_before() {
            return Err(Error::Conflict);
        }
        let mut expected_record = repo::Record::decode(&before)?;
        expected_record.roots = plan.record_after().roots.clone();
        if &expected_record != plan.record_after() {
            return Err(Error::Corrupt("repair accounting changed"));
        }
        let header = view.require_header(plan.target())?;
        if header.common().height == 0
            || expected_record.roots.state.hash().0 != header.common().state_hash
        {
            return Err(Error::Corrupt("repair state binding"));
        }
        let encoded = expected_record.encode();
        if plan.writes().get(&record_key) != Some(&Some(encoded)) {
            return Err(Error::Corrupt("repair target record"));
        }
        let (next_gc, gc_writes) = self.repair_gc_with_proof(
            &retention,
            plan.target(),
            &repo::Record::decode(&before)?.roots,
            &expected_record.roots,
            plan.writes(),
            crate::gc::repair_proof::Context {
                source: &view.source().snapshot,
                byte_limit: plan.commit_bytes_limit(),
                limits,
            },
        )?;
        let mut batch = WriteBatch::default();
        let mut bytes = 0usize;
        let mut nodes = 0usize;
        for (key, value) in plan.writes() {
            let value = value
                .as_ref()
                .ok_or(Error::Corrupt("repair deletes data"))?;
            if key != &record_key {
                if key.len() != 33 || key[0] != repo::NODES {
                    return Err(Error::Corrupt("repair write domain"));
                }
                let hash =
                    Hash256::try_from(&key[1..]).map_err(|_| Error::Corrupt("repair node key"))?;
                if blake2b_256(value) != hash {
                    return Err(Error::Corrupt("repair node hash"));
                }
                nodes = nodes.checked_add(1).ok_or(Error::ResourceLimit)?;
            }
            bytes = bytes
                .checked_add(key.len())
                .and_then(|size| size.checked_add(value.len()))
                .ok_or(Error::ResourceLimit)?;
            if bytes > plan.commit_bytes_limit() {
                return Err(Error::ResourceLimit);
            }
            batch.put(key, value);
        }
        for (key, value) in &gc_writes {
            bytes = bytes
                .checked_add(key.len())
                .and_then(|n| n.checked_add(value.as_ref().map_or(0, Vec::len)))
                .filter(|n| *n <= plan.commit_bytes_limit())
                .ok_or(Error::ResourceLimit)?;
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            }
        }
        let generation = writer
            .generation
            .checked_add(1)
            .ok_or(Error::ResourceLimit)?;
        let receipt = Receipt {
            target: plan.target(),
            roots: expected_record.roots,
            status: view.status(),
            generation,
            nodes,
            bytes,
        };
        drop(view);
        // Status deliberately stays unchanged. Invalidate old repair and block
        // plans even if the WAL succeeds but its acknowledgment is lost.
        writer.generation = generation;
        if let Err(error) = self.write_commit(batch) {
            self.fail_policy();
            return Err(error);
        }
        if !gc_writes.is_empty() {
            self.gc_events.advance(&retention, &next_gc, receipt.status);
            self.wake_gc();
        }
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests;
