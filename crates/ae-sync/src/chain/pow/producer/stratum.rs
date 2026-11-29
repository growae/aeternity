use super::*;
use ae_stratum::candidate::{Candidate, Sealed};

impl Client {
    // Registration precedes durable publication. A cache entry or a Ready
    // accounting record alone cannot authorize a reply after Stop/replacement.
    pub fn register_stratum(&self, candidate: &Candidate, revision: u64) -> Result<bool, Error> {
        let mut s = lock(&self.0.state);
        if s.shutdown || !s.status.running || !s.status.accepting {
            return Err(Error::Closed);
        }
        if !s.status.activated
            || s.status.candidate_revision != revision
            || candidate.parent() != s.status.top
            || Hash256(candidate.header().common.previous_key_hash) != s.status.key
        {
            return Ok(false);
        }
        if s.stratum_candidates.contains(&candidate.hash()) {
            return Ok(true);
        }
        // Same maximum as the durable work journal. Pressure must not evict
        // work which has already been announced to miners.
        if s.stratum_candidates.len() == 4096 {
            return Ok(false);
        }
        s.stratum_candidates.push(candidate.hash());
        Ok(true)
    }

    // This accepts a bounded mailbox position, not an importer job. It shares
    // the control lock and queue with explicit Start/Stop. Importer Busy keeps
    // the original position and receipt; it never rolls an accepted request
    // back into a later submission. Retained receipts hold the shared credit.
    pub fn queue_stratum(
        &self,
        admitter: &super::super::stratum::Admitter,
        solution: &Sealed,
        now: u64,
    ) -> Result<Option<super::super::stratum::Admission>, Error> {
        if !admitter.uses_database(&self.0.database) {
            return Err(Error::Binding);
        }
        let mut s = lock(&self.0.state);
        if s.shutdown || !s.status.running || !s.status.accepting || !s.status.activated {
            return Err(Error::Closed);
        }
        let mut used = lock(&self.0.control_credits);
        if *used >= self.0.control_limit {
            return Ok(None);
        }
        let revision = s
            .status
            .request_revision
            .checked_add(1)
            .ok_or(Error::Sequence)?;
        *used += 1;
        drop(used);
        let admission = super::super::stratum::Admission::queued(
            solution,
            control::Credit(self.0.control_credits.clone()),
        );
        let candidate_revision = s.status.candidate_revision;
        s.operations.push_back(control::Operation {
            revision,
            after: self.0.database.events().info().status.revision,
            kind: control::Kind::Stratum(Box::new(control::Stratum {
                observation: admission.observe(),
                admitter: admitter.clone(),
                now,
                candidate_revision,
                claimed: false,
            })),
        });
        s.status.request_revision = revision;
        s.status.controls_pending += 1;
        self.0.wake.notify_all();
        Ok(Some(admission))
    }
}
