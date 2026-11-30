// Canonical work preparation and ordinary Created admission for Stratum.
// This boundary does not drain durable pool receipts or mutate accounting.
use super::preparation;
use crate::chain::{self, Importer};
use ae_storage::snapshots;
use ae_stratum::candidate::{Candidate, Sealed};
use ae_types::Hash256;
use ae_vm_fate::maps::MapOrder;
use std::sync::{Arc, Mutex};
pub mod execution;

#[derive(Debug)]
pub enum Error {
    Preparation(preparation::Error),
    Binding,
    Candidate(ae_stratum::candidate::Error),
}
#[derive(Debug)]
pub struct Prepared {
    pub id: preparation::Id,
    pub request: preparation::Request,
    pub calculation_time: u64,
    pub final_time: u64,
    pub source: snapshots::Metadata,
    candidate: Arc<Candidate>,
}
impl Prepared {
    pub fn from_completion(completion: preparation::Completion) -> Result<Self, Error> {
        let preparation::Completion {
            id,
            request,
            calculation_time,
            final_time,
            result,
        } = completion;
        let prepared = result.map_err(Error::Preparation)?;
        let calculation_time = calculation_time.ok_or(Error::Binding)?;
        let final_time = final_time.ok_or(Error::Binding)?;
        if prepared
            .state
            .value
            .view
            .identity()
            .algorithm_at(prepared.header.common.height)
            != ae_protocol::ConsensusAlgorithm::Cuckoo
            || prepared.header.common.previous_hash != request.parent.0
            || prepared.header.miner != request.miner.0
            || prepared.header.beneficiary != request.beneficiary.0
            || prepared.state.value.candidate.temporary().time != calculation_time
            || prepared.state.value.candidate.temporary().info
                != (prepared.header.common.version >= 2)
                    .then_some(request.release_info.to_be_bytes())
            || prepared.state.metadata.status != prepared.state.value.status
            || prepared.state.metadata.source_id != prepared.state.value.source_id
            || prepared
                .state
                .value
                .finish(final_time)
                .map_err(|_| Error::Binding)?
                != prepared.header
        {
            return Err(Error::Binding);
        }
        let candidate = Arc::new(Candidate::new(prepared.header).map_err(Error::Candidate)?);
        // A work record needs frozen bytes, not a live trie/snapshot lease.
        Ok(Self {
            id,
            request,
            calculation_time,
            final_time,
            source: prepared.state.metadata,
            candidate,
        })
    }
    pub fn candidate(&self) -> &Arc<Candidate> {
        &self.candidate
    }
}

// The exact submission and final outcome remain together. Empty polling is
// neither a timeout nor permission to repeat an accepted submission. The
// caller retains this handle until its outcome has been durably reconciled.
pub struct Admission {
    observation: Observation,
    result: Option<Result<chain::Report, chain::Failure>>,
}
// The producer and accounting owner observe one request through queued and
// importer-accepted states. Dropping an observer never repeats admission.
struct Receipt {
    ticket: Option<chain::Ticket>,
    result: Option<Result<chain::Report, chain::Failure>>,
    _credit: Option<super::producer::control::Credit>,
}
#[derive(Clone)]
pub(in crate::chain::pow) struct Observation {
    solution: Sealed,
    receipt: Arc<Mutex<Receipt>>,
}
impl Observation {
    pub fn dispatched(&self) -> bool {
        self.receipt
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .ticket
            .is_some()
    }
    pub fn solution(&self) -> &Sealed {
        &self.solution
    }
    pub fn poll(&self) -> Option<Result<chain::Report, chain::Failure>> {
        let mut receipt = self.receipt.lock().unwrap_or_else(|e| e.into_inner());
        if receipt.result.is_none() {
            receipt.result = receipt.ticket.as_mut().and_then(chain::Ticket::try_result);
        }
        receipt.result.clone()
    }
    pub fn reject(&self, error: chain::Error) {
        let mut receipt = self.receipt.lock().unwrap_or_else(|e| e.into_inner());
        if receipt.ticket.is_none() && receipt.result.is_none() {
            receipt.result = Some(Err(chain::Failure {
                error,
                progress: Some(chain::Report::default()),
            }));
        }
    }
    pub fn dispatch(
        &self,
        admitter: &Admitter,
        now: u64,
        strict: bool,
    ) -> Result<(), chain::Error> {
        let mut receipt = self.receipt.lock().unwrap_or_else(|e| e.into_inner());
        if receipt.ticket.is_none() && receipt.result.is_none() {
            receipt.ticket = Some((admitter.submit)(&self.solution, now, strict)?);
        }
        Ok(())
    }
}
impl Admission {
    pub fn dispatched(&self) -> bool {
        self.observation.dispatched()
    }
    fn new(
        solution: &Sealed,
        ticket: Option<chain::Ticket>,
        credit: Option<super::producer::control::Credit>,
    ) -> Self {
        Self {
            observation: Observation {
                solution: solution.clone(),
                receipt: Arc::new(Mutex::new(Receipt {
                    ticket,
                    result: None,
                    _credit: credit,
                })),
            },
            result: None,
        }
    }
    pub(in crate::chain::pow) fn queued(
        solution: &Sealed,
        credit: super::producer::control::Credit,
    ) -> Self {
        Self::new(solution, None, Some(credit))
    }
    pub fn solution(&self) -> &Sealed {
        self.observation.solution()
    }
    pub fn result(&self) -> Option<&Result<chain::Report, chain::Failure>> {
        self.result.as_ref()
    }
    pub fn poll(&mut self) -> Option<&Result<chain::Report, chain::Failure>> {
        if self.result.is_none() {
            self.result = self.observation.poll();
        }
        self.result()
    }
    pub fn cancel(&self) {
        let mut receipt = self
            .observation
            .receipt
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(ticket) = &receipt.ticket {
            ticket.cancel();
        } else if receipt.result.is_none() {
            // No importer job was accepted. Serialize this decision with
            // dispatch so a cancelled queue entry can never start later.
            receipt.result = Some(Err(chain::Failure {
                error: chain::Error::Cancelled,
                progress: Some(chain::Report::default()),
            }));
        }
    }
    pub(in crate::chain::pow) fn observe(&self) -> Observation {
        self.observation.clone()
    }
}
impl<O: MapOrder + Clone + Send + Sync + 'static> Importer<O> {
    pub fn stratum_builder(
        &self,
        snapshots: snapshots::Owner,
        limits: ae_chain::repository::pow::key::Limits,
    ) -> Result<preparation::Builder<O>, super::producer::mining::Error> {
        if self.algorithm() != ae_protocol::ConsensusAlgorithm::Cuckoo
            || !snapshots.uses_database(self.database())
        {
            return Err(super::producer::mining::Error::Binding);
        }
        self.pow_preparation(snapshots, limits)
    }
    pub fn import_stratum(
        &self,
        solution: &Sealed,
        now_ms: u64,
        strictly_follow_top: bool,
    ) -> Result<Admission, chain::Error> {
        self.stratum_ticket(solution, now_ms, strictly_follow_top)
            .map(|ticket| Admission::new(solution, Some(ticket), None))
    }
    fn stratum_ticket(
        &self,
        solution: &Sealed,
        now_ms: u64,
        strictly_follow_top: bool,
    ) -> Result<chain::Ticket, chain::Error> {
        if self.algorithm_at(solution.header().common.height)
            != ae_protocol::ConsensusAlgorithm::Cuckoo
        {
            return Err(chain::Error::WrongConsensus);
        }
        if strictly_follow_top {
            self.import_created_block_at(solution.bytes().to_vec(), now_ms, solution.parent())
        } else {
            self.import_created_block(solution.bytes().to_vec(), now_ms)
        }
    }
}

impl Prepared {
    pub fn parent(&self) -> Hash256 {
        self.candidate.parent()
    }
}

// A narrow borrowed handle for the accounting actor. The root importer owns
// shutdown; this handle keeps the same database, policy and execution profile.
type Submit = dyn Fn(&Sealed, u64, bool) -> Result<chain::Ticket, chain::Error> + Send + Sync;
type Build = dyn Fn(
        snapshots::Owner,
        ae_chain::repository::pow::key::Limits,
    ) -> Result<Preparer, super::producer::mining::Error>
    + Send
    + Sync;
type Start = dyn Fn(
        preparation::Request,
        Arc<dyn super::generator::Clock>,
    ) -> Result<preparation::Task, preparation::Error>
    + Send
    + Sync;
#[derive(Clone)]
pub struct Preparer {
    start: Arc<Start>,
    database: Arc<ae_storage::Database>,
}
impl Preparer {
    // This is a cheap height preflight, not candidate authorization. A live
    // producer also checks its active module and orders registration. The
    // final preparation still validates its captured immutable schedule.
    pub fn stratum_eligible(&self, parent: Option<Hash256>) -> Result<bool, chain::Error> {
        let view = self.database.view()?;
        let Some(parent) = parent.or(view.status().tip) else {
            return Ok(false);
        };
        Ok(view
            .require_header(parent)?
            .common()
            .height
            .checked_add(1)
            .is_some_and(|height| {
                view.identity().algorithm_at(height) == ae_protocol::ConsensusAlgorithm::Cuckoo
            }))
    }
    pub fn start(
        &self,
        request: preparation::Request,
        clock: Arc<dyn super::generator::Clock>,
    ) -> Result<preparation::Task, preparation::Error> {
        (self.start)(request, clock)
    }
}
#[derive(Clone)]
pub struct Admitter {
    database: Arc<ae_storage::Database>,
    submit: Arc<Submit>,
    build: Arc<Build>,
    execution: Arc<execution::Build>,
}
impl Admitter {
    pub fn execution(
        &self,
        snapshots: snapshots::Owner,
        limits: ae_chain::repository::pow::key::Limits,
    ) -> Result<execution::Source, execution::Error> {
        (self.execution)(snapshots, limits)
    }
    pub fn preparer(
        &self,
        snapshots: snapshots::Owner,
        limits: ae_chain::repository::pow::key::Limits,
    ) -> Result<Preparer, super::producer::mining::Error> {
        (self.build)(snapshots, limits)
    }
    pub fn uses_database(&self, database: &Arc<ae_storage::Database>) -> bool {
        Arc::ptr_eq(&self.database, database)
    }
    pub fn submit(
        &self,
        solution: &Sealed,
        now_ms: u64,
        strictly_follow_top: bool,
    ) -> Result<Admission, chain::Error> {
        (self.submit)(solution, now_ms, strictly_follow_top)
            .map(|ticket| Admission::new(solution, Some(ticket), None))
    }
}
impl<O: MapOrder + Clone + Send + Sync + 'static> Importer<O> {
    pub fn stratum_admitter(&self) -> Admitter {
        let importer = self.borrowed();
        let preparation = self.borrowed();
        let execution = self.borrowed();
        Admitter {
            database: self.database().clone(),
            execution: Arc::new(move |snapshots, limits| {
                execution::Source::new(&execution, snapshots, limits)
            }),
            build: Arc::new(move |snapshots, limits| {
                let builder = preparation.stratum_builder(snapshots, limits)?;
                Ok(Preparer {
                    database: preparation.database().clone(),
                    start: Arc::new(move |request, clock| builder.start(request, clock)),
                })
            }),
            submit: Arc::new(move |solution, now, strict| {
                importer.stratum_ticket(solution, now, strict)
            }),
        }
    }
}
