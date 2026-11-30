use super::*;
use ae_protocol::ConsensusAlgorithm;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Snapshot {
    pub algorithm: ConsensusAlgorithm,
    pub observed_revision: u64,
}
struct Receipt {
    result: Mutex<Option<Result<Snapshot, Error>>>,
    _credit: control::Credit,
}
pub struct Query {
    revision: u64,
    receipt: Arc<Receipt>,
}
impl Query {
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn poll(&self) -> Option<Result<Snapshot, Error>> {
        lock(&self.receipt.result).clone()
    }
}
pub(super) struct Request(Arc<Receipt>);
impl Request {
    pub fn complete(self, snapshot: Snapshot) {
        *lock(&self.0.result) = Some(Ok(snapshot));
    }
}
impl Drop for Request {
    fn drop(&mut self) {
        lock(&self.0.result).get_or_insert(Err(Error::Closed));
    }
}
impl Client {
    // aec_conductor:get_active_consensus_module is an ordered call, not a
    // status read. Earlier admissions and their events must finish first.
    // None means shared mailbox credits are exhausted; accepted queries keep
    // their position and credit until both request and receipt are released.
    pub fn query_consensus(&self) -> Result<Option<Query>, Error> {
        let mut state = lock(&self.0.state);
        if state.shutdown || !state.status.running || !state.status.accepting {
            return Err(Error::Closed);
        }
        let mut used = lock(&self.0.control_credits);
        if *used >= self.0.control_limit {
            return Ok(None);
        }
        let revision = state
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
        state.operations.push_back(control::Operation {
            revision,
            after: self.0.database.events().info().status.revision,
            kind: control::Kind::Consensus(Request(receipt.clone())),
        });
        state.status.request_revision = revision;
        state.status.controls_pending += 1;
        self.0.wake.notify_all();
        Ok(Some(Query { revision, receipt }))
    }
}
