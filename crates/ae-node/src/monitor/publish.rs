use super::*;
use crate::configuration::monitor::PublisherIdentity;
use ae_chain::{account, block::Block};
use ae_codec::api::{self, ApiType};
use ae_mempool::pool as policy;
use ae_storage::{
    pool::{Failure, worker},
    snapshots,
};
use ae_tx::{CanonicalTransaction, SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{Id, IdTag, Unsigned};
use num_bigint::{BigInt, Sign};
use std::time::{SystemTime, UNIX_EPOCH};

fn number(n: &Unsigned) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, n.as_bytes())
}
fn unsigned(n: BigInt) -> Result<Unsigned, Error> {
    if n.sign() == Sign::Minus {
        return Err(Error::Data("negative fee"));
    }
    Unsigned::from_field_bytes(&n.to_bytes_be().1).map_err(|_| Error::Data("fee"))
}
fn wait<T>(ticket: Result<worker::Ticket<T>, worker::Error>) -> Result<T, Error> {
    ticket
        .and_then(|ticket| ticket.wait_timeout(Duration::from_secs(2)))
        .map_err(Error::Pool)
}
fn raw_transaction(
    public_key: ae_types::AccountPublicKey,
    height: u64,
    nonce: &Unsigned,
    payload: &[u8],
    fee: Unsigned,
    policy: &crate::configuration::monitor::Policy,
) -> Result<Spend, Error> {
    let mut tx = Spend::new(public_key, Id::new(IdTag::Account, public_key.0))
        .map_err(|_| Error::Data("spend"))?;
    tx.set_amount(policy.amount().map_err(Error::Settings)?);
    tx.set_nonce(nonce.clone());
    tx.set_ttl(policy.ttl().map_err(Error::Settings)?.add(&height.into()));
    tx.set_payload(payload.to_vec());
    tx.set_fee(fee);
    Ok(tx)
}
// Numeric construction is shared with the pinned native trace comparisons.
fn adjust_transaction(
    previous: &Spend,
    height: u64,
    protocol: ae_protocol::Protocol,
    gas_price: &Unsigned,
    policy: &crate::configuration::monitor::Policy,
) -> Result<Spend, Error> {
    let candidate = Transaction::new(TransactionLeaf::Spend(previous.clone()));
    let pricing = candidate.view().pricing(&height.into(), protocol);
    let fee = unsigned(
        pricing
            .minimum_fee
            .max(number(gas_price) * pricing.gas_limit)
            .max(number(&policy.fee().map_err(Error::Settings)?)),
    )?;
    // Fee uses the preceding candidate even if new amount/TTL changes size.
    raw_transaction(
        previous.sender(),
        height,
        previous.nonce(),
        previous.payload(),
        fee,
        policy,
    )
}
#[cfg(test)]
mod tests;

#[derive(Clone, Copy)]
pub(super) struct Confirmation {
    pub hash: Hash256,
    pub counted: bool,
}
#[derive(Clone)]
pub(super) struct Publication {
    pub hash: Hash256,
    pub height: u64,
    pub ttl: Unsigned,
}
#[derive(Clone)]
struct Prepared {
    pool: worker::Client,
    height: u64,
    protocol: ae_protocol::Protocol,
    tx: Spend,
    attempts: u8,
}
#[derive(Clone)]
struct Pending {
    prepared: Prepared,
    signed: Arc<SignedTransaction<Transaction>>,
    ticket: Arc<worker::Ticket<ae_storage::pool::Submission>>,
}
#[derive(Clone)]
enum Phase {
    Preparing,
    Ready(Prepared),
    Submitting(Prepared, Arc<SignedTransaction<Transaction>>),
    Waiting(Pending),
    Observing(Pending),
    Received(Pending, Result<ae_storage::pool::Submission, worker::Error>),
    Complete(Result<Publication, Error>),
}
pub(super) struct Job {
    balance: bool,
    identity: Arc<PublisherIdentity>,
    phase: Mutex<Phase>,
    metric_errors: Mutex<u64>,
    confirmation: Mutex<Option<Confirmation>>,
}
impl Job {
    pub fn new(balance: bool, identity: Arc<PublisherIdentity>) -> Self {
        Self {
            balance,
            identity,
            phase: Mutex::new(Phase::Preparing),
            metric_errors: Mutex::new(0),
            confirmation: Mutex::new(None),
        }
    }
    fn phase(&self) -> Phase {
        self.phase.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    fn set(&self, phase: Phase) {
        *self.phase.lock().unwrap_or_else(|e| e.into_inner()) = phase;
    }
    pub fn outcome(&self) -> Option<Result<Publication, Error>> {
        match self.phase() {
            Phase::Complete(result) => Some(result),
            _ => None,
        }
    }
    // One bounded disposition for this owned job, never an external hash cache.
    // A signed pre-admission candidate may be observed, but only a matching
    // successful completion can reconcile it. Rejected/replaced candidates
    // cannot confer acceptance on another hash.
    pub fn observe_confirmation(&self, hash: Hash256, counted: bool) {
        let candidate = {
            let phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
            match &*phase {
                Phase::Submitting(_, signed) => Some(signed.hash()),
                Phase::Waiting(pending)
                | Phase::Observing(pending)
                | Phase::Received(pending, _) => Some(pending.signed.hash()),
                Phase::Complete(Ok(publication)) => Some(publication.hash),
                _ => None,
            }
        };
        if candidate == Some(hash) {
            let mut confirmation = self.confirmation.lock().unwrap_or_else(|e| e.into_inner());
            match &mut *confirmation {
                Some(previous) if previous.hash == hash => previous.counted |= counted,
                _ => *confirmation = Some(Confirmation { hash, counted }),
            }
        }
    }
    pub fn confirmation(&self) -> Option<Confirmation> {
        *self.confirmation.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn add_metric_errors(&self, errors: u64) {
        let mut current = self.metric_errors.lock().unwrap_or_else(|e| e.into_inner());
        *current = current.saturating_add(errors);
    }
    pub fn recover_after_join(&self) -> super::publisher_owner::Recovery {
        use super::publisher_owner::Recovery;
        match self.phase() {
            Phase::Preparing | Phase::Ready(_) => {
                // This request has no uncertain admission. Do not silently
                // retry a failed preparation/signing operation for its caller.
                self.set(Phase::Complete(Err(Error::WorkerPanicked)));
                Recovery::Finished
            }
            Phase::Waiting(_) => Recovery::ResumeReceipt,
            Phase::Received(_, _) | Phase::Complete(_) => {
                self.drain_after_failure(Error::WorkerPanicked);
                Recovery::Finished
            }
            Phase::Submitting(_, _) | Phase::Observing(_) => Recovery::Fatal,
        }
    }
    pub fn metric_errors(&self) -> u64 {
        *self.metric_errors.lock().unwrap_or_else(|e| e.into_inner())
    }
    // Unknown core failure is terminal. Retain and drain an admitted ticket;
    // never reconstruct or re-submit after such a failure.
    pub fn drain_after_failure(&self, failure: Error) {
        if let Phase::Waiting(pending) | Phase::Observing(pending) = self.phase() {
            loop {
                match pending.ticket.wait_timeout(Duration::from_millis(50)) {
                    Err(worker::Error::Timeout) => (),
                    result => {
                        self.set(Phase::Received(pending, result));
                        break;
                    }
                }
            }
        }
        let result = match self.phase() {
            Phase::Received(pending, Ok(_)) => Ok(Publication {
                hash: pending.signed.hash(),
                height: pending.prepared.height,
                ttl: pending.prepared.tx.ttl().clone(),
            }),
            Phase::Complete(result) => result,
            _ => Err(failure),
        };
        self.set(Phase::Complete(result));
    }
}
pub(super) struct Context {
    pub settings: Arc<Settings>,
    pub database: Arc<Database>,
    pub parent: runtime::Handle,
    pub state: Handle,
    pub metrics: metrics::Metrics,
}
impl Context {
    fn active(&self) -> Result<(), Error> {
        if self.state.closing.load(Ordering::Acquire) {
            Err(Error::Closed)
        } else if let Err(error) = self.state.publication_active() {
            Err(error)
        } else if !self.parent.status().ready {
            Err(Error::Unavailable)
        } else {
            Ok(())
        }
    }
    fn publisher_policy(&self) -> Result<Arc<crate::configuration::monitor::Policy>, Error> {
        #[cfg(all(test, feature = "test-support"))]
        self.state
            .publication
            .at(test_support::PublicationPoint::BeforePolicy);
        match &self.parent.information.configuration {
            Some(source) => loop {
                match source.poll_monitoring_policy() {
                    std::task::Poll::Ready(result) => break result.map_err(Error::Configuration),
                    std::task::Poll::Pending => {
                        // This dedicated child holds no snapshot or receipt while
                        // constructing the next candidate. Allow shutdown to join
                        // it even if a settings callback has not returned.
                        self.active()?;
                        thread::sleep(Duration::from_millis(2));
                    }
                }
            },
            None => Ok(Arc::new(crate::configuration::monitor::Policy::fixed(
                &self.settings,
            ))),
        }
    }
    fn adjusted_transaction(
        &self,
        previous: &Spend,
        pool: &worker::Client,
        height: u64,
        protocol: ae_protocol::Protocol,
    ) -> Result<Spend, Error> {
        let gas_price =
            wait(pool.bounded_miner_gas_price(ae_storage::pool::MAX_MINER_GAS_PRICE_BYTES))?;
        let policy = self.publisher_policy()?;
        adjust_transaction(previous, height, protocol, &gas_price.value, &policy)
    }
    fn prepare(&mut self, balance: bool, identity: &PublisherIdentity) -> Result<Prepared, Error> {
        self.active()?;
        identity.secret.as_ref().ok_or(Error::NoSigningKey)?;
        let pool = self
            .parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .map(|b| b.client)
            .filter(|p| p.uses_database(&self.database))
            .ok_or(Error::Unavailable)?;
        let view = snapshots::Owner::current(&self.database)
            .and_then(|o| o.view())
            .map_err(|_| Error::Unavailable)?
            .value;
        let top = view.status().tip.ok_or(Error::Unavailable)?;
        let block = view
            .require_block(top)
            .map_err(|_| Error::Data("top block"))?;
        let header = block.header();
        let height = header.common().height;
        let key = match block {
            Block::Key(_) => top,
            Block::Micro(_) => Hash256(header.common().previous_key_hash),
        };
        let protocol = ae_protocol::Protocol::try_from(header.common().version)
            .map_err(|_| Error::Data("protocol"))?;
        if balance {
            match account::repository::Reader::new(
                &view,
                ae_sync::chain::query::accounts::limits(),
                false,
            )
            .and_then(|r| r.account(identity.public_key, account::Selection::Current))
            {
                Ok(account) => self
                    .metrics
                    .value("publisher.balance", number(account.balance())),
                Err(_) => self.metrics.value("publisher.balance.not_found", 1),
            }
        }
        // Release the snapshot before waiting for a pool operation, which may
        // need to commit or refresh its own canonical-state view.
        drop(view);
        let nonce = wait(pool.next_nonce(identity.public_key))?.unwrap_or_else(|| 0.into());
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Data("clock"))?
            .as_secs();
        let top_kind = if matches!(block, Block::Key(_)) {
            ApiType::KeyBlockHash
        } else {
            ApiType::MicroBlockHash
        };
        let payload = format!(
            "{height}:{}:{}:{seconds}",
            api::encode(ApiType::KeyBlockHash, &key.0),
            api::encode(top_kind, &top.0)
        );
        let initial_policy = self.publisher_policy()?;
        let initial = raw_transaction(
            identity.public_key,
            height,
            &nonce,
            payload.as_bytes(),
            1.into(),
            &initial_policy,
        )?;
        let tx = self.adjusted_transaction(&initial, &pool, height, protocol)?;
        Ok(Prepared {
            pool,
            height,
            protocol,
            tx,
            attempts: 0,
        })
    }
    fn sign(
        &self,
        prepared: &Prepared,
        identity: &PublisherIdentity,
    ) -> Result<Arc<SignedTransaction<Transaction>>, Error> {
        self.active()?;
        if self
            .parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .is_none_or(|b| !prepared.pool.same_worker(&b.client))
        {
            return Err(Error::Unavailable);
        }
        let secret = identity.secret.as_ref().ok_or(Error::NoSigningKey)?;
        let mut message = self.parent.information.network.signing_prefix(false);
        message.extend(prepared.tx.encode());
        Ok(Arc::new(SignedTransaction::new(
            Transaction::new(TransactionLeaf::Spend(prepared.tx.clone())),
            vec![secret.sign(&message)],
        )))
    }
    fn boundary(&self, point: super::publisher_owner::Boundary) {
        #[cfg(feature = "test-support")]
        {
            self.state.publication.at(point.into());
            if self.state.publication.take_exit(point.into()) {
                // The real thread unwind is classified from retained production
                // phase state by the coordinator, exactly like any other panic.
                panic!("owned monitor publisher test exit");
            }
        }
        let _ = point;
    }
    pub fn run(&mut self, job: &Job) -> super::publisher_owner::Exit {
        use super::publisher_owner::{Boundary, Exit};
        loop {
            // Cloning the Arc<Ticket> does not consume it. The custody mutex is
            // released by phase() before every wait, query, hook or calculation.
            match job.phase() {
                Phase::Preparing => {
                    self.boundary(Boundary::BeforePreparation);
                    match self.prepare(job.balance, &job.identity) {
                        Ok(prepared) => job.set(Phase::Ready(prepared)),
                        Err(error) => job.set(Phase::Complete(Err(error))),
                    }
                }
                Phase::Ready(prepared) => {
                    self.boundary(Boundary::BeforeAdmission);
                    match self.sign(&prepared, &job.identity) {
                        Ok(signed) => job.set(Phase::Submitting(prepared, signed)),
                        Err(error) => job.set(Phase::Complete(Err(error))),
                    }
                }
                Phase::Submitting(mut prepared, signed) => {
                    self.boundary(Boundary::SubmittingCore);
                    // This core phase is deliberately not recoverable: a panic
                    // inside push may leave admission provenance uncertain.
                    let admitted = {
                        // Closing and the final pool submission have a shared
                        // linearization gate. No receipt/storage wait occurs
                        // here. A push completed under this gate remains owned
                        // even if close wins immediately after gate release.
                        let _gate = self
                            .state
                            .admission_gate
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if self.state.closing.load(Ordering::Acquire) {
                            Err(Error::Closed)
                        } else if let Err(error) = self.state.publication_active() {
                            Err(error)
                        } else if self
                            .parent
                            .worker_bindings()
                            .and_then(|b| b.admission.current())
                            .is_none_or(|b| !prepared.pool.same_worker(&b.client))
                        {
                            Err(Error::Unavailable)
                        } else {
                            {
                                let mut status =
                                    self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                                status.publication_attempts =
                                    status.publication_attempts.saturating_add(1);
                            }
                            prepared
                                .pool
                                .push(signed.clone(), policy::Event::Created, false)
                                .map_err(Error::Pool)
                        }
                    };
                    match admitted {
                        Ok(ticket) => {
                            prepared.attempts += 1;
                            job.set(Phase::Waiting(Pending {
                                prepared,
                                signed,
                                ticket: Arc::new(ticket),
                            }));
                        }
                        Err(error) => job.set(Phase::Complete(Err(error))),
                    }
                }
                Phase::Waiting(pending) => {
                    self.boundary(Boundary::BeforeReceipt);
                    // No lock survives phase(). Explicitly mark the consuming
                    // core before polling, then retain its terminal result
                    // before any callback; timeout never cancels this ticket.
                    job.set(Phase::Observing(pending.clone()));
                    self.boundary(Boundary::ObservingCore);
                    match pending.ticket.wait_timeout(Duration::from_millis(50)) {
                        Err(worker::Error::Timeout) => job.set(Phase::Waiting(pending)),
                        result => job.set(Phase::Received(pending, result)),
                    }
                }
                Phase::Observing(_) => return Exit::Panicked,
                Phase::Received(pending, result) => {
                    self.boundary(Boundary::AfterReceipt);
                    match result {
                        Ok(_) => job.set(Phase::Complete(Ok(Publication {
                            hash: pending.signed.hash(),
                            height: pending.prepared.height,
                            ttl: pending.prepared.tx.ttl().clone(),
                        }))),
                        Err(worker::Error::Service(Failure::Policy(
                            policy::Error::TooLowFee | policy::Error::TooLowMinerGasPrice,
                        ))) => {
                            let mut prepared = pending.prepared;
                            // Preserve the native sixth unused adjustment after five rejections.
                            match self.adjusted_transaction(
                                &prepared.tx,
                                &prepared.pool,
                                prepared.height,
                                prepared.protocol,
                            ) {
                                Ok(tx) if prepared.attempts < 5 => {
                                    prepared.tx = tx;
                                    job.set(Phase::Ready(prepared));
                                }
                                Ok(_) => {
                                    job.set(Phase::Complete(Err(Error::MaximumFeeAdjustments)))
                                }
                                Err(error) => job.set(Phase::Complete(Err(error))),
                            }
                        }
                        Err(error) => job.set(Phase::Complete(Err(Error::Pool(error)))),
                    }
                }
                Phase::Complete(_) => {
                    self.boundary(Boundary::BeforeCompletion);
                    return Exit::Complete;
                }
            }
        }
    }
}
