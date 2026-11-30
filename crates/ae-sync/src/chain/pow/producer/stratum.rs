use super::*;
use ae_stratum::candidate::{Candidate, Sealed};

struct Receipt {
    result: Mutex<Option<Result<bool, Error>>>,
    _credit: control::Credit,
}
pub struct Registration {
    receipt: Arc<Receipt>,
}
impl Registration {
    // True means the producer applied registration at its mailbox position.
    // It is not a promise that a later Stop or accepted solution preserves it.
    pub fn poll(&self) -> Option<Result<bool, Error>> {
        lock(&self.receipt.result).clone()
    }
    pub fn cancel(&self) {
        // Serialized with application: an unprocessed request can never add
        // authority later. An already completed result remains unchanged.
        lock(&self.receipt.result).get_or_insert(Ok(false));
    }
}
pub(super) struct Register {
    candidate: Candidate,
    revision: u64,
    receipt: Arc<Receipt>,
}
impl Register {
    pub fn apply(&self, state: &mut State, top: Hash256, key: Hash256) {
        let mut result = lock(&self.receipt.result);
        if result.is_some() {
            return;
        }
        let candidate = &self.candidate;
        let valid = state.status.activated
            && state.status.stratum_eligible
            && state.status.candidate_revision == self.revision
            && candidate.parent() == top
            && Hash256(candidate.header().common.previous_key_hash) == key;
        let present = state.stratum_candidates.contains(&candidate.hash());
        // Match the journal maximum without evicting already published work.
        let accepted = valid && (present || state.stratum_candidates.len() < 4096);
        if accepted && !present {
            state.stratum_candidates.push(candidate.hash());
        }
        *result = Some(Ok(accepted));
    }
}
impl Drop for Register {
    fn drop(&mut self) {
        lock(&self.receipt.result).get_or_insert(Err(Error::Closed));
    }
}

impl Client {
    // Candidate completion shares the solution/control queue. Publication must
    // wait for the receipt; taking a queue position alone grants no authority.
    pub fn register_stratum(
        &self,
        candidate: &Candidate,
        revision: u64,
    ) -> Result<Option<Registration>, Error> {
        let mut s = lock(&self.0.state);
        if s.shutdown || !s.status.running || !s.status.accepting || !s.status.activated {
            return Err(Error::Closed);
        }
        let mut used = lock(&self.0.control_credits);
        if *used >= self.0.control_limit {
            return Ok(None);
        }
        let request_revision = s
            .status
            .request_revision
            .checked_add(1)
            .ok_or(Error::Sequence)?;
        *used += 1;
        drop(used);
        let receipt = Arc::new(Receipt {
            result: Mutex::new(None),
            _credit: control::Credit(self.0.control_credits.clone()),
        });
        s.operations.push_back(control::Operation {
            revision: request_revision,
            after: self.0.database.events().info().status.revision,
            kind: control::Kind::Register(Box::new(Register {
                candidate: candidate.clone(),
                revision,
                receipt: receipt.clone(),
            })),
        });
        s.status.request_revision = request_revision;
        s.status.controls_pending += 1;
        self.0.wake.notify_all();
        Ok(Some(Registration { receipt }))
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
