// db_rollback, apps/aeutils/priv/db_rollback and aec_consensus_bitcoin_ng
// at fa2a6d7. The process owner holds the configuration transition through
// resolution, joined shutdown, a single write attempt and service restoration.
use super::Plan;
use crate::{
    application::{Storage, command::rollback::Arguments},
    configuration::{
        consensus::Kind,
        runtime::Core,
        updates::{Snapshot, Transition, publication::EpochId},
    },
};
use ae_chain::repository::{
    self as repo,
    rollback::{self, Target, selection},
};
use ae_codec::api::{self, ApiType};
use ae_types::Hash256;
use std::fmt;

#[derive(Debug)]
pub enum RollbackError {
    Selection(selection::Error),
    Rejected(String),
    Cancelled,
    RecoveryRequired,
    CommitUncertain(repo::Error),
    Verification {
        revision: u64,
        tip: Hash256,
        cause: repo::Error,
    },
}
impl RollbackError {
    fn rejected(reason: impl fmt::Display) -> Self {
        Self::Rejected(reason.to_string())
    }
    fn commit(error: repo::Error) -> Self {
        // A backend error may mean the batch landed but acknowledgement
        // was lost. The same error during read-only planning is a rejection.
        match error {
            repo::Error::Backend(_) => Self::CommitUncertain(error),
            repo::Error::RecoveryRequired => Self::RecoveryRequired,
            _ => Self::rejected(error),
        }
    }
    pub fn requires_recovery(&self) -> bool {
        matches!(
            self,
            Self::CommitUncertain(_) | Self::Verification { .. } | Self::RecoveryRequired
        )
    }
    pub fn cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }
}
impl fmt::Display for RollbackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Selection(reason) => reason.fmt(f),
            Self::Rejected(reason) => write!(f, "Rollback rejected: {reason}"),
            Self::Cancelled => f.write_str("Rollback cancelled before commit"),
            Self::RecoveryRequired => f.write_str("Database recovery required before rollback"),
            Self::CommitUncertain(reason) => {
                write!(f, "Rollback commit outcome is unknown: {reason}")
            }
            Self::Verification {
                revision,
                tip,
                cause,
            } => write!(
                f,
                "Rollback committed at revision {revision} to {tip:?}, verification failed: {cause}"
            ),
        }
    }
}
impl std::error::Error for RollbackError {}

/// A single-use observation. No write batch or open snapshot survives shutdown.
pub struct Rollback {
    storage: Storage,
    epoch: EpochId,
    cache_revision: u64,
    source_revision: u64,
    policy_generation: u64,
    before: repo::Status,
    target: Target,
    limits: rollback::Limits,
    receipt: RollbackReceipt,
}
#[derive(Debug)]
pub struct RollbackReceipt {
    pub height: u64,
    pub revision: u64,
    pub tip: Hash256,
    top_height: u64,
    top_hash: Hash256,
    gc_history: Option<u64>,
    finalized_above_target: Option<u64>,
}
impl RollbackReceipt {
    pub fn text(&self) -> String {
        // The original script renders the old top as kh_ even for a micro tip.
        let top = api::encode(ApiType::KeyBlockHash, &self.top_hash.0);
        let mut text = format!("Current top (height: {}): {top}\n", self.top_height);
        if let Some(history) = self.gc_history {
            text.push_str(&format!("GC enabled; History: {history}\n"));
        }
        if let Some(finalized) = self.finalized_above_target {
            text.push_str(&format!(
                "Warning: finalized height {finalized} remains above the restored tip. On restart, sync may reject blocks through that height until fork resistance activates.\n"
            ));
        }
        text.push_str(&format!(
            "Rollback complete. Height: {}, Res: ok\n",
            self.height
        ));
        text
    }
}

impl Plan {
    /// Resolve once against this accepted generation. The owner must still join
    /// all services before calling commit, including when already in maintenance.
    pub fn resolve_rollback(
        &self,
        storage: &Storage,
        transition: &Transition,
        args: Arguments,
    ) -> Result<Rollback, RollbackError> {
        let client = storage.configuration();
        transition
            .check_owner(&client)
            .map_err(RollbackError::rejected)?;
        self.check_storage(storage)
            .map_err(|e| RollbackError::rejected(e.phase))?;
        if storage.identity().consensus != ae_protocol::ConsensusType::Pow
            || self
                .genesis()
                .settings()
                .consensus()
                .entries()
                .iter()
                .any(|(_, entry)| !matches!(entry.kind(), Kind::PowCuckoo | Kind::OnDemand))
        {
            return Err(RollbackError::rejected("unsupported rollback consensus"));
        }
        if storage.database().policy_recovery_required() {
            return Err(RollbackError::RecoveryRequired);
        }
        // Operational patches live in the retained cache, independently of
        // the file plan and the currently running GC worker.
        let cache = client.snapshot().map_err(RollbackError::rejected)?;
        let context = self.assembly.snapshot.context();
        let current = cache
            .configuration
            .resolve(&context)
            .map_err(RollbackError::rejected)?;
        let core =
            Core::resolve(&current, &self.assembly.options.cwd).map_err(RollbackError::rejected)?;
        let gc = core.garbage_collection();
        let gc_history = (gc.enabled && !args.whitelist).then_some(gc.history);
        let open = self
            .bootstrap
            .clone()
            .rebind(storage.opened())
            .map_err(|_| RollbackError::rejected("configured database binding changed"))?;
        let resolved = args
            .resolve(&open, &core)
            .map_err(RollbackError::Selection)?;
        let selection::Selection {
            top_height,
            top_hash,
            target,
        } = resolved.selection;
        let before = repo::Status {
            revision: resolved.revision,
            tip: Some(top_hash),
        };
        // Bind the selected height to its canonical key. Resolution and this
        // read must agree on the exact revision, even if the tip did not move.
        let view = storage.database().view().map_err(RollbackError::rejected)?;
        check_view(&view, before, cache.policy.generation)?;
        let tip = match target {
            Target::Height(h) => view
                .canonical_key(h)
                .map_err(RollbackError::rejected)?
                .ok_or_else(|| RollbackError::rejected("missing canonical rollback key"))?,
            Target::Key(h) | Target::Micro(h) => h,
        };
        let height = view
            .require_header(tip)
            .map_err(RollbackError::rejected)?
            .common()
            .height;
        if height > top_height || !view.is_canonical(tip).map_err(RollbackError::rejected)? {
            return Err(RollbackError::rejected(
                "rollback target is not on the canonical chain",
            ));
        }
        // Whitelist selection skips the configured GC window, never the
        // persisted retention floor. Preparation checks the floor again.
        view.require_retained(height)
            .map_err(RollbackError::rejected)?;
        let revision = before
            .revision
            .checked_add(1)
            .ok_or_else(|| RollbackError::rejected("repository revision exhausted"))?;
        Ok(Rollback {
            storage: storage.clone(),
            epoch: transition.epoch(),
            cache_revision: cache.revision,
            source_revision: cache.source.revision,
            policy_generation: cache.policy.generation,
            before,
            target,
            limits: self.assembly.options.storage.recovery,
            receipt: RollbackReceipt {
                height,
                revision,
                tip,
                top_height,
                top_hash,
                gc_history,
                finalized_above_target: view
                    .finalized_height()
                    .map_err(RollbackError::rejected)?
                    .filter(|h| *h > height),
            },
        })
    }
}

fn check_view<S: repo::Read>(
    view: &repo::View<S>,
    expected: repo::Status,
    generation: u64,
) -> Result<(), RollbackError> {
    if view.status() != expected || view.resilience().generation != generation {
        return Err(RollbackError::rejected(
            "repository or policy changed after selection",
        ));
    }
    Ok(())
}

impl Rollback {
    fn check_cache(&self, transition: &Transition) -> Result<(), RollbackError> {
        let client = self.storage.configuration();
        transition
            .check_owner(&client)
            .map_err(RollbackError::rejected)?;
        if !transition.owns_epoch(&self.epoch) {
            return Err(RollbackError::rejected("configuration transition replaced"));
        }
        let Snapshot {
            revision,
            source,
            policy,
            ..
        } = client.snapshot().map_err(RollbackError::rejected)?;
        if revision != self.cache_revision
            || source.revision != self.source_revision
            || policy.generation != self.policy_generation
        {
            return Err(RollbackError::rejected(
                "configuration changed after selection",
            ));
        }
        Ok(())
    }

    /// Run on the joined owner's blocking thread. Admission must atomically
    /// decide between a pending stop and this one irrevocable write attempt.
    pub fn commit(
        self,
        transition: &Transition,
        admit: impl FnOnce() -> bool,
    ) -> Result<RollbackReceipt, RollbackError> {
        self.check_cache(transition)?;
        let db = self.storage.database();
        let update = {
            let view = db.view().map_err(RollbackError::rejected)?;
            check_view(&view, self.before, self.policy_generation)?;
            rollback::prepare(&view, self.target, self.limits).map_err(RollbackError::rejected)?
        };
        let change = update.change();
        if update.expected() != self.before
            || change.revision != self.receipt.revision
            || change.old_tip != self.before.tip
            || change.new_tip != self.receipt.tip
            || change.ancestor != Some(self.receipt.tip)
        {
            return Err(RollbackError::rejected(
                "prepared rollback does not match selection",
            ));
        }
        self.check_cache(transition)?;
        if !admit() {
            return Err(RollbackError::Cancelled);
        }
        let committed = db.commit(update).map_err(RollbackError::commit)?;
        verify(db, committed.change()).map_err(|cause| RollbackError::Verification {
            revision: self.receipt.revision,
            tip: self.receipt.tip,
            cause,
        })?;
        Ok(self.receipt)
    }
}

fn verify(db: &ae_storage::Database, change: &repo::Change) -> Result<(), repo::Error> {
    let view = db.view()?;
    let expected = repo::Status {
        revision: change.revision,
        tip: Some(change.new_tip),
    };
    if view.status() != expected || view.event(change.revision)?.as_ref() != Some(change) {
        return Err(repo::Error::Corrupt("rollback receipt binding"));
    }
    view.verify_tip()
}

#[cfg(test)]
mod tests;
