// aec_sync generation download/insertion, aeternity fa2a6d7.
// Copyright (c) 2017, Aeternity Anstalt. ISC: repository LICENSE.
use crate::{blocking, network};
use ae_chain::{
    block::Block,
    key::Rules,
    repository::{self, ledger},
};
use ae_execution::transactions::owned::Owned;
use ae_p2p::{
    message::{self, Details, Kind, Message, Value},
    runtime as net,
};
use ae_protocol::ConsensusType;
use ae_storage::Database;
use ae_types::Hash256;
use ae_vm_fate::maps::{MapOrder, order::Otp26};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

mod deadline;
mod download;
pub use download::Download;
pub mod generation;
pub mod hyperchain;
mod import;
mod intake;
pub mod on_demand;
pub mod packing;
pub mod pending;
mod policy;
pub mod pow;
pub mod query;
mod strategy;
pub mod sync;
#[cfg(test)]
mod tests;
pub use generation::Direction;

pub type OrphanLog = Arc<dyn Fn(Hash256) + Send + Sync>;

const DEFAULT_JOB_BYTES: usize = 128 << 20;

#[derive(Clone)]
pub struct Config {
    pub jobs: usize,
    pub bytes: usize,
    pub blocks: usize,
    pub conflicts: usize,
    pub timeout: Duration,
    pub ledger: ledger::Limits,
    pub orphan_log: Option<OrphanLog>,
    pub gossip_height: Option<ae_chain::gossip::height::Binding>,
    pub messages: message::Limits,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            jobs: 8,
            bytes: DEFAULT_JOB_BYTES,
            blocks: 4096,
            conflicts: 4,
            timeout: Duration::from_secs(60),
            ledger: ledger::Limits {
                policy: ledger::Policy {
                    origin: ledger::Origin::Sync,
                    gossip_depth: 5,
                },
                ..Default::default()
            },
            orphan_log: None,
            gossip_height: None,
            messages: Default::default(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Busy,
    Closed,
    Cancelled,
    Timeout,
    Stale,
    RecoveryRequired,
    WorkerPanicked,
    Hash,
    WrongConsensus,
    SpecialConsensusActive,
    BlockedByWhitelist,
    SameKeyDifferentContent,
    Policy {
        height: u64,
        top: u64,
    },
    GossipHeight(ae_chain::gossip::height::ReadError),
    Refused(Vec<u8>),
    Message(message::Error),
    Block(ae_chain::block::Error),
    Generation(generation::Error),
    Network(network::Error),
    Runtime(net::Error),
    Storage(repository::Error),
    Validation {
        operational: bool,
        reason: String,
    },
    // Local execution allowance exhaustion is operational. Preserve the
    // actual input height even if the selected tip has moved by sample time.
    FateResourceLimit {
        height: u64,
        transaction_index: usize,
        report: Box<ae_execution::contracts::fate::ResourceFailure>,
    },
    PolicyUncertain {
        error: repository::Error,
    },
    CommitUncertain {
        hash: Hash256,
        error: repository::Error,
    },
}
impl From<repository::Error> for Error {
    fn from(e: repository::Error) -> Self {
        match e {
            repository::Error::RecoveryRequired => Self::RecoveryRequired,
            repository::Error::PolicyClosed => Self::Closed,
            other => Self::Storage(other),
        }
    }
}
impl From<message::Error> for Error {
    fn from(e: message::Error) -> Self {
        Self::Message(e)
    }
}
impl From<net::Error> for Error {
    fn from(e: net::Error) -> Self {
        Self::Runtime(e)
    }
}
impl From<network::Error> for Error {
    fn from(e: network::Error) -> Self {
        Self::Network(e)
    }
}
impl From<blocking::Error> for Error {
    fn from(e: blocking::Error) -> Self {
        match e {
            blocking::Error::Busy => Self::Busy,
            blocking::Error::Cancelled => Self::Cancelled,
            blocking::Error::Panicked => Self::WorkerPanicked,
            blocking::Error::Configuration | blocking::Error::Spawn => Self::Configuration,
            blocking::Error::Stopped => Self::Closed,
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Present,
    Committed { revision: u64 },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Accepted {
    pub hash: Hash256,
    pub outcome: Outcome,
    // Count from the successfully handled input, including Present outcomes.
    // None identifies a key block; this is not a canonical transaction count.
    pub micro_transactions: Option<u64>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    // An acknowledged prefix, not the peer's height or a sync-completion claim.
    pub accepted: Vec<Accepted>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    // None means the wait ended without observing the worker's result. An
    // in-flight block can already be committed; inspect durable state.
    pub progress: Option<Report>,
    pub error: Error,
}

struct Context<O> {
    db: Arc<Database>,
    policy_scope: ae_storage::policy::Scope,
    strategy: strategy::Strategy<O>,
    config: Config,
    stopped: AtomicBool,
    downloads: tokio::sync::watch::Sender<usize>,
    shutdown: tokio::sync::watch::Sender<bool>,
    recovery: Mutex<Option<Error>>,
    height: query::Height,
    intake: Mutex<Option<pow::producer::intake::Route>>,
    intake_requests: Mutex<pow::producer::intake::Registry>,
    intake_accepting: Mutex<bool>,
    #[cfg(test)]
    commit_hook: Option<CommitHook>,
    #[cfg(test)]
    policy_hook: Option<PolicyHook>,
}
#[cfg(test)]
type CommitHook = Arc<
    dyn Fn(&Database, repository::Update) -> Result<ae_storage::Committed, repository::Error>
        + Send
        + Sync,
>;
#[cfg(test)]
type PolicyHook = Arc<
    dyn Fn(
            &Database,
            ae_chain::resilience::Event,
            ae_chain::resilience::Config,
        ) -> Result<ae_chain::resilience::Snapshot, repository::Error>
        + Send
        + Sync,
>;
#[derive(Clone)]
struct DownloadReads {
    jobs: blocking::Pool,
    diagnostics: blocking::Pool,
    active: tokio::sync::watch::Sender<usize>,
}
pub struct Importer<O = Otp26> {
    context: Arc<Context<O>>,
    jobs: blocking::Pool,
    writes: blocking::Pool,
    download_reads: Option<DownloadReads>,
    owns_shutdown: bool,
}
pub struct Ticket {
    pending: blocking::Pending<Result<Report, Failure>>,
    deadline: deadline::Deadline,
}
impl Ticket {
    // Poll this receipt once to completion. An empty poll retains the same
    // accepted job; it is not a timeout or permission to resubmit the block.
    pub fn try_result(&mut self) -> Option<Result<Report, Failure>> {
        self.pending.try_result().map(|r| {
            r.map_err(|e| Failure {
                progress: None,
                error: e.into(),
            })
            .and_then(|r| r)
        })
    }
    pub fn cancel(&self) {
        self.pending.cancel();
    }
    pub async fn wait(self) -> Result<Report, Failure> {
        self.deadline.wait(self.pending).await
    }
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    fn pow_preparation(
        &self,
        snapshots: ae_storage::snapshots::Owner,
        limits: repository::pow::key::Limits,
    ) -> Result<pow::preparation::Builder<O>, pow::producer::mining::Error>
    where
        O: Clone,
    {
        use pow::producer::mining::Error;
        let strategy::Strategy::Pow(profile) = &self.context.strategy else {
            return Err(Error::Binding);
        };
        // Preparation is shared by local PoW callbacks; each worker and the
        // Stratum entrypoint bind their own consensus algorithm separately.
        if !matches!(
            profile.identity.algorithm,
            ae_protocol::ConsensusAlgorithm::Cuckoo | ae_protocol::ConsensusAlgorithm::OnDemand
        ) {
            return Err(Error::Binding);
        }
        let identity = self
            .database()
            .view()
            .map_err(Error::Repository)?
            .identity()
            .clone();
        pow::preparation::Builder::new(
            snapshots,
            pow::preparation::Config {
                identity,
                execution: Arc::new(profile.execution.clone()),
                rules: Arc::new(profile.rules.clone()),
                limits,
            },
        )
        .map_err(|_| Error::Configuration)
    }
    // The runtime owner retains the same importer lifetime through service
    // shutdown so a late uncertain commit cannot be hidden by task teardown.
    pub(crate) fn shared(&self) -> Self {
        Self {
            context: self.context.clone(),
            jobs: self.jobs.clone(),
            writes: self.writes.clone(),
            download_reads: self.download_reads.clone(),
            owns_shutdown: self.owns_shutdown,
        }
    }
    pub(crate) fn borrowed(&self) -> Self {
        Self {
            context: self.context.clone(),
            jobs: self.jobs.clone(),
            writes: self.writes.clone(),
            download_reads: self.download_reads.clone(),
            owns_shutdown: false,
        }
    }
    pub(crate) fn database(&self) -> &Arc<Database> {
        &self.context.db
    }
    /// The retained callback binding; inspecting identity does not read it.
    pub fn gossip_height(&self) -> Option<&ae_chain::gossip::height::Binding> {
        self.context.config.gossip_height.as_ref()
    }
    pub(crate) fn gossip_depth(&self) -> u64 {
        self.context.config.ledger.policy.gossip_depth
    }
    pub(crate) fn network(&self) -> &ae_protocol::NetworkProfile {
        self.context.strategy.network()
    }
    pub(crate) fn consensus(&self) -> ConsensusType {
        match self.context.strategy.mode() {
            ae_codec::headers::HeaderMode::ProofOfWork => ConsensusType::Pow,
            ae_codec::headers::HeaderMode::Hyperchain => ConsensusType::Pos,
        }
    }
    pub(crate) fn algorithm(&self) -> ae_protocol::ConsensusAlgorithm {
        match &self.context.strategy {
            strategy::Strategy::Pow(profile) => profile.identity.algorithm,
            strategy::Strategy::Hyperchain(_) => ae_protocol::ConsensusAlgorithm::Hyperchain,
        }
    }
    pub(crate) fn algorithm_at(&self, height: u64) -> ae_protocol::ConsensusAlgorithm {
        match &self.context.strategy {
            strategy::Strategy::Pow(profile) => profile.identity.algorithm_at(height),
            strategy::Strategy::Hyperchain(_) => ae_protocol::ConsensusAlgorithm::Hyperchain,
        }
    }
    pub(crate) fn has_algorithm(&self, algorithm: ae_protocol::ConsensusAlgorithm) -> bool {
        match &self.context.strategy {
            strategy::Strategy::Pow(profile) => profile
                .identity
                .consensus_schedule()
                .iter()
                .any(|(_, entry)| *entry == algorithm),
            strategy::Strategy::Hyperchain(_) => {
                algorithm == ae_protocol::ConsensusAlgorithm::Hyperchain
            }
        }
    }
    pub(crate) fn stop_owned(&self) {
        if self.owns_shutdown {
            self.stop();
        }
    }
    pub(crate) async fn join_owned(&self) {
        if self.owns_shutdown {
            self.join().await;
        }
    }
    pub(crate) async fn settle(&self) {
        if self.owns_shutdown {
            self.join().await;
        } else {
            self.jobs.drain().await;
            self.writes.drain().await;
            if let Some(reads) = &self.download_reads {
                reads.jobs.drain().await;
                reads.diagnostics.drain().await;
            }
        }
    }
    pub fn new(
        db: Arc<Database>,
        execution: Owned<O>,
        mut rules: Rules,
        config: Config,
    ) -> Result<Self, Error> {
        if execution.consensus() != ConsensusType::Pow {
            return Err(Error::WrongConsensus);
        }
        let identity = {
            let view = db.view()?;
            if !view.identity().matches(execution.network())
                || view.identity().genesis != rules.genesis_hash
            {
                return Err(Error::Storage(repository::Error::Identity));
            }
            if view.identity().consensus != ConsensusType::Pow
                || view
                    .identity()
                    .consensus_schedule()
                    .iter()
                    .any(|(_, algorithm)| *algorithm == ae_protocol::ConsensusAlgorithm::Hyperchain)
                || view.config().mode != ae_codec::headers::HeaderMode::ProofOfWork
                || view.status().tip.is_none()
            {
                return Err(Error::Configuration);
            }
            view.identity().clone()
        };
        // On-demand's dirty_validate_key_hash_at_height callback accepts all
        // hashes. Its generic linkage and protocol checks still run normally.
        rules.checkpoints.retain(|height, _| {
            identity.algorithm_at(*height) == ae_protocol::ConsensusAlgorithm::Cuckoo
        });
        Self::with_strategy(
            db,
            strategy::Strategy::Pow(Box::new(strategy::Pow {
                identity,
                execution,
                rules,
            })),
            config,
        )
    }
    fn validate_config(config: &Config) -> Result<(), Error> {
        if config.blocks == 0
            || config.blocks > 65_536
            || config.conflicts > 1024
            || !matches!(config.ledger.policy.origin, ledger::Origin::Sync)
            || config.timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.timeout)
                .is_none()
            || config
                .messages
                .body_bytes
                .checked_add(config.messages.work_bytes)
                .is_none_or(|n| n > config.bytes)
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
    fn with_strategy(
        db: Arc<Database>,
        strategy: strategy::Strategy<O>,
        config: Config,
    ) -> Result<Self, Error> {
        Self::validate_config(&config)?;
        let policy_scope = db.policy_scope()?;
        let height = query::Height::new(&db)?;
        let jobs = blocking::Pool::named("ae-chain-import", 1, config.jobs, config.bytes)?;
        // One reserved local admission can finish ahead of a full external
        // intake queue. External writes retain their original jobs/byte credit.
        let writes = blocking::Pool::named(
            "ae-chain-write",
            1,
            1,
            config.messages.body_bytes + config.messages.work_bytes,
        )?;
        Ok(Self {
            context: Arc::new(Context {
                db,
                policy_scope,
                strategy,
                config,
                stopped: AtomicBool::new(false),
                downloads: tokio::sync::watch::channel(0).0,
                shutdown: tokio::sync::watch::channel(false).0,
                recovery: Mutex::new(None),
                height,
                intake: Mutex::new(None),
                intake_requests: Mutex::new(Default::default()),
                intake_accepting: Mutex::new(true),
                #[cfg(test)]
                commit_hook: None,
                #[cfg(test)]
                policy_hook: None,
            }),
            jobs,
            writes,
            download_reads: None,
            owns_shutdown: true,
        })
    }
    /// Enable before sharing the importer. A generation can occupy the import
    /// budget for its entire download. Keep one bounded snapshot worker and
    /// one bounded operator worker, so long diagnostics cannot block status.
    pub fn with_download_reads(mut self) -> Result<Self, Error> {
        if self.download_reads.is_none() {
            if !self.owns_shutdown || Arc::get_mut(&mut self.context).is_none() {
                return Err(Error::Configuration);
            }
            self.check_open()?;
            let bytes = self.context.config.bytes.min(DEFAULT_JOB_BYTES);
            self.download_reads = Some(DownloadReads {
                jobs: blocking::Pool::named("ae-chain-snapshot", 1, 1, bytes)?,
                diagnostics: blocking::Pool::named("ae-chain-diag", 1, 1, bytes)?,
                active: tokio::sync::watch::channel(0).0,
            });
        }
        Ok(self)
    }
    pub fn recovery_required(&self) -> bool {
        self.context.db.events().info().failure.is_some()
            || self.context.db.policy_recovery_required()
            || self
                .context
                .recovery
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some()
    }
    pub fn recovery_reason(&self) -> Option<Error> {
        // The first cause survives task cancellation and shutdown. It does
        // not identify a complete committed prefix; storage must be reconciled.
        self.context
            .recovery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .or_else(|| {
                (self.context.db.policy_recovery_required()
                    || self.context.db.events().info().failure.is_some())
                .then_some(Error::RecoveryRequired)
            })
    }
    pub fn available(&self) -> (usize, usize) {
        self.jobs.available()
    }
    // Graceful roots fence new external reservations while keeping the
    // producer and local admission alive to finish the already accepted prefix.
    pub fn close_intake(&self) {
        *self
            .context
            .intake_accepting
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = false;
    }
    pub async fn drain_intake(&self) {
        self.close_intake();
        self.jobs.drain().await;
        if let Some(reads) = &self.download_reads {
            reads.jobs.drain().await;
            reads.diagnostics.drain().await;
        }
    }
    pub fn stop(&self) {
        self.close_intake();
        self.context.stopped.store(true, Ordering::Release);
        self.context.shutdown.send_replace(true);
        pow::producer::intake::Registry::close(&self.context.intake_requests);
        self.jobs.stop();
        self.writes.stop();
        if let Some(reads) = &self.download_reads {
            reads.jobs.stop();
            reads.diagnostics.stop();
        }
    }
    pub async fn join(&self) {
        self.jobs.join().await;
        self.writes.join().await;
        if let Some(reads) = &self.download_reads {
            reads.jobs.join().await;
            reads.diagnostics.join().await;
        }
    }

    // Offline/retained packets use the same decoder and actual ledger as live
    // downloads. The source packet and decoded-work reservation remain charged
    // through completion, including unread replies.
    pub fn import(
        &self,
        packet: Vec<u8>,
        requested: Hash256,
        direction: Direction,
        now_ms: u64,
    ) -> Result<Ticket, Error> {
        self.check_open()?;
        if packet.len() > self.context.config.messages.body_bytes.saturating_add(2) {
            return Err(Error::Busy);
        }
        self.submit(
            self.reserve()?,
            Input::Packet(packet),
            requested,
            direction,
            now_ms,
            tokio::time::Instant::now() + self.context.config.timeout,
        )
    }
    // A reconstructed or full gossip block still goes through standalone
    // validation, gossip admission policy, execution and durable publication.
    // The bytes are decoded within the same joined import worker and quota as
    // generation insertion. Successful light reconstruction alone is not admission.
    pub fn import_block(&self, bytes: Vec<u8>, now_ms: u64) -> Result<Ticket, Error> {
        self.import_block_with_origin(bytes, now_ms, ledger::Origin::Gossip)
    }
    pub fn import_synced_block(&self, bytes: Vec<u8>, now_ms: u64) -> Result<Ticket, Error> {
        self.import_block_with_origin(bytes, now_ms, ledger::Origin::Sync)
    }
    pub fn import_created_block(&self, bytes: Vec<u8>, now_ms: u64) -> Result<Ticket, Error> {
        self.import_block_with_origin(bytes, now_ms, ledger::Origin::Created)
    }
    // A local sealer has an explicit seal even when its canonical proof words
    // are zero. Byte-oriented imports cannot recover that native record detail.
    pub fn import_created_key(
        &self,
        header: ae_codec::headers::KeyHeader,
        now_ms: u64,
        parent: Option<Hash256>,
    ) -> Result<Ticket, Error> {
        self.check_open()?;
        if self.consensus() != ConsensusType::Pow {
            return Err(Error::WrongConsensus);
        }
        if ae_codec::headers::Header::Key(header.clone())
            .encode()
            .map_err(|_| Error::Hash)?
            .len()
            > self.context.config.messages.body_bytes
        {
            return Err(Error::Busy);
        }
        let context = self.context.clone();
        self.created_reservation()?
            .submit(move |cancel| context.apply_created_key(header, now_ms, cancel, parent))
            .map(|pending| Ticket {
                pending,
                deadline: deadline::Deadline::Single(self.context.config.timeout),
            })
            .map_err(Into::into)
    }
    // Strictly-follow-top production uses ordinary validation and execution.
    // Both consensus owners check the selected parent on their commit-bound
    // snapshot and on every conflict retry.
    pub fn import_created_block_at(
        &self,
        bytes: Vec<u8>,
        now_ms: u64,
        parent: Hash256,
    ) -> Result<Ticket, Error> {
        self.check_open()?;
        if bytes.len() > self.context.config.messages.body_bytes {
            return Err(Error::Busy);
        }
        let context = self.context.clone();
        self.created_reservation()?
            .submit(move |cancel| context.apply_created_block_at(bytes, now_ms, cancel, parent))
            .map(|pending| Ticket {
                pending,
                deadline: deadline::Deadline::Single(self.context.config.timeout),
            })
            .map_err(Into::into)
    }
    fn import_block_with_origin(
        &self,
        bytes: Vec<u8>,
        now_ms: u64,
        origin: ledger::Origin,
    ) -> Result<Ticket, Error> {
        self.check_open()?;
        if bytes.len() > self.context.config.messages.body_bytes {
            return Err(Error::Busy);
        }
        if matches!(origin, ledger::Origin::Created) {
            let context = self.context.clone();
            return self
                .created_reservation()?
                .submit(move |cancel| context.apply_block(bytes, now_ms, cancel, origin))
                .map(|pending| Ticket {
                    pending,
                    deadline: deadline::Deadline::Single(self.context.config.timeout),
                })
                .map_err(Into::into);
        }
        self.intake(
            self.reserve()?,
            intake::Material::Encoded(bytes, origin),
            now_ms,
            None,
            vec![],
        )
    }
    pub(crate) fn check_open(&self) -> Result<(), Error> {
        if self.context.stopped.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if self.recovery_required() {
            return Err(Error::RecoveryRequired);
        }
        if self.context.policy_scope.is_closed() || !self.context.db.policy_ready() {
            return Err(Error::Closed);
        }
        Ok(())
    }
    fn reserve(&self) -> Result<blocking::Reservation, Error> {
        let accepting = self
            .context
            .intake_accepting
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !*accepting {
            return Err(Error::Closed);
        }
        self.check_open()?;
        let weight = self
            .context
            .config
            .messages
            .body_bytes
            .checked_add(self.context.config.messages.work_bytes)
            .ok_or(Error::Busy)?;
        self.jobs.reserve(weight).map_err(Into::into)
    }
    fn submit(
        &self,
        reservation: blocking::Reservation,
        input: Input,
        requested: Hash256,
        direction: Direction,
        now_ms: u64,
        first: tokio::time::Instant,
    ) -> Result<Ticket, Error> {
        self.check_open()?;
        self.intake(
            reservation,
            intake::Material::Generation(input, requested, direction, first),
            now_ms,
            None,
            vec![],
        )
    }
}
impl<O> Drop for Importer<O> {
    fn drop(&mut self) {
        if self.owns_shutdown {
            self.context.stopped.store(true, Ordering::Release);
            self.context.shutdown.send_replace(true);
            pow::producer::intake::Registry::close(&self.context.intake_requests);
            self.jobs.stop();
            self.writes.stop();
            if let Some(reads) = &self.download_reads {
                reads.jobs.stop();
                reads.diagnostics.stop();
            }
        }
    }
}
enum Input {
    Packet(Vec<u8>),
    Live(Box<Live>),
}
struct Live {
    received: net::Received,
    client: net::Client,
}
