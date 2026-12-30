use super::*;
use ae_codec::headers::Header;
use ae_mempool::pool as policy;
use ae_protocol::{ConsensusType, NetworkProfile, Protocol};
use ae_types::AccountPublicKey;
use std::collections::BTreeMap;
mod gas_price;
mod prepared;
pub use gas_price::MAX_MINER_GAS_PRICE_BYTES;
pub(crate) use gas_price::Operational;
#[derive(Debug, Clone)]
pub struct Config {
    pub policy: policy::Config,
    pub limits: policy::Limits,
    pub failures: policy::FailureSettings,
    pub consensus: ConsensusType,
    pub events: usize,
    pub commit_bytes: usize,
    pub overlay: ae_trie::OverlayLimits,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            policy: Default::default(),
            limits: Default::default(),
            failures: Default::default(),
            consensus: ConsensusType::Pow,
            events: 1024,
            commit_bytes: 64 * 1024 * 1024,
            overlay: Default::default(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    Repository(Error),
    Policy(policy::Error),
    AlreadyRunning,
    RestartRequired,
    Configuration(super::ConfigurationError),
}
impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Self::Repository(e)
    }
}
impl From<policy::Error> for Failure {
    fn from(e: policy::Error) -> Self {
        Self::Policy(e)
    }
}
impl Failure {
    pub fn is_operational(&self) -> bool {
        match self {
            Self::Policy(e) => e.is_operational(),
            _ => true,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Inspection {
    pub chain: Status,
    pub revision: u64,
    pub active: usize,
    pub visited: usize,
    pub retained_record_bytes: usize,
    pub gc_height: u64,
    pub maintenance: Maintenance,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicySettings {
    pub minimum_miner_gas_price: ae_types::Unsigned,
    pub maximum_auth_gas: ae_types::Unsigned,
    pub nonce_offset: num_bigint::BigInt,
    pub tx_ttl: num_bigint::BigInt,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Submission {
    pub outcome: policy::PushOutcome,
    pub chain: Status,
    pub revision: u64,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Maintenance {
    pub gced: u64,
    pub origin_gced: u64,
}
#[derive(Clone)]
struct Live {
    pool: policy::Pool,
    members: BTreeSet<Hash256>,
    chain: Status,
    revision: u64,
    height: u64,
    maintenance: Maintenance,
    // Administrative deletion can precede delivery of already-committed
    // chain events. Their requeue lists must not undo that later deletion.
    deleted_through: BTreeMap<Hash256, u64>,
}
struct Plan {
    live: Live,
    writes: repo::Writes,
    cleanup: Vec<Cleanup>,
}
enum Cleanup {
    Expiry(u64),
    Origin(usize),
}
// One owner serializes transient state. Admission normally plans independently
// of chain commits, taking their writer lease only after repeated conflicts.
// The optional request worker owns this service without exposing its Pool.
pub struct Service {
    db: Arc<Database>,
    network: NetworkProfile,
    config: Config,
    live: Live,
    _lease: Arc<()>,
    uncertain: bool,
    #[cfg(test)]
    before_submit_commit: Option<Box<dyn FnMut() + Send>>,
}
fn tip<S: Read>(stored: &Stored<S>) -> Result<(Hash256, Header), Failure> {
    let hash = stored.chain.status().tip.ok_or(Error::Uninitialized)?;
    Ok((hash, stored.chain.require_block(hash)?.header()))
}
fn lookup<S: ae_trie::NodeReader>(
    accounts: &ae_state::accounts::Accounts<S>,
    key: AccountPublicKey,
) -> Result<Option<policy::AccountInfo>, policy::Error> {
    accounts
        .lookup(key)
        .map(|a| a.map(policy::AccountInfo::from))
        .map_err(policy::Error::Account)
}
struct Selection<'a> {
    gas: u64,
    ignore: &'a BTreeSet<Hash256>,
    options: policy::SelectOptions,
}
fn select<S: Read>(
    pool: &mut policy::Pool,
    view: &repo::View<S>,
    block: Hash256,
    input: Selection<'_>,
    overlay: ae_trie::OverlayLimits,
    now: impl FnMut() -> i64,
) -> Result<policy::Candidate, Failure> {
    // Native get_candidate/4 returns before loading the parent in this case.
    if input.gas < policy::MIN_TRANSACTION_GAS {
        return Ok(policy::Candidate {
            block,
            transactions: vec![],
            gas_left: input.gas,
            expired: false,
            work: 0,
        });
    }
    let header = view.require_block(block)?.header();
    let trees = view.trees(block, overlay)?;
    Ok(pool.candidate(
        policy::CandidateRequest {
            block,
            height: header.common().height,
            protocol: Protocol::try_from(header.common().version).map_err(Error::Protocol)?,
            max_gas: input.gas,
            ignore: input.ignore,
            options: input.options,
        },
        |k| lookup(&trees.accounts, k),
        now,
    )?)
}
#[derive(Debug, Clone)]
pub struct FailedTransaction {
    pub hash: Hash256,
    pub reason: String,
    pub tuple: bool,
}
fn restore<S: Read>(stored: &Stored<S>, config: &Config) -> Result<Live, Failure> {
    let (hash, header) = tip(stored)?;
    let height = header.common().height;
    let trees = stored.chain.trees(hash, config.overlay)?;
    let members: BTreeSet<_> = stored.members(config.limits.entries)?.into_iter().collect();
    let mut txs = Vec::with_capacity(members.len());
    let mut bytes = 0usize;
    for hash in &members {
        if matches!(stored.location(*hash)?, Location::Block(_)) {
            return Err(Error::Corrupt("canonical transaction in durable pool").into());
        }
        let tx = stored
            .transaction(*hash)?
            .ok_or(Error::Corrupt("pool record missing"))?;
        let mut record = stored.chain.config().transaction_record();
        record.max_record_bytes = record.max_record_bytes.min(config.limits.record_bytes);
        let n = ae_tx::storage::encode(&tx, record)
            .map_err(Error::from)?
            .len();
        bytes = bytes.checked_add(n).ok_or(Error::ResourceLimit)?;
        if bytes > config.limits.retained_record_bytes {
            return Err(Error::ResourceLimit.into());
        }
        txs.push(Arc::new(tx));
    }
    let mut pool = policy::Pool::new(config.policy.clone(), config.limits, height);
    pool.reconcile(
        policy::Reconcile {
            key_top: false,
            requeue: &txs,
            confirmed: &[],
        },
        |k| lookup(&trees.accounts, k),
        stored.chain.config().transaction_record(),
    )?;
    Ok(Live {
        pool,
        members,
        chain: stored.chain.status(),
        revision: stored.revision,
        height,
        maintenance: Maintenance::default(),
        deleted_through: BTreeMap::new(),
    })
}
impl Service {
    pub fn start(
        db: Arc<Database>,
        network: NetworkProfile,
        mut config: Config,
    ) -> Result<Self, Failure> {
        if !db.identity.matches(&network) {
            return Err(Error::Identity.into());
        }
        let lease = Arc::new(());
        {
            let mut owner = db.pool_owner.lock().map_err(|_| backend_lock())?;
            if owner.upgrade().is_some() {
                return Err(Failure::AlreadyRunning);
            }
            *owner = Arc::downgrade(&lease);
        }
        let live = {
            config.policy = db.pool_policy(&config.policy)?;
            config.failures = db.pool_failures(&config.failures)?;
            let stored = db.pool_view()?;
            let live = restore(&stored, &config)?;
            db.commit_pool(&stored, Default::default(), config.commit_bytes, || Ok(()))?;
            live
        };
        Ok(Self {
            db,
            network,
            config,
            live,
            _lease: lease,
            uncertain: false,
            #[cfg(test)]
            before_submit_commit: None,
        })
    }
    pub fn recover(&mut self, mut config: Config) -> Result<(), Failure> {
        let db = self.db.clone();
        config.policy = db.pool_policy(&config.policy)?;
        config.failures = db.pool_failures(&config.failures)?;
        let stored = db.pool_view()?;
        let live = restore(&stored, &config)?;
        db.commit_pool(&stored, Default::default(), config.commit_bytes, || Ok(()))?;
        self.live = live;
        self.config = config;
        self.uncertain = false;
        Ok(())
    }
    fn plan(&self, stored: &Stored<Snapshot<'_>>) -> Result<Plan, Failure> {
        // Capture before reconciliation too: requeued transactions settle TTL
        // from the current policy, while existing entries retain their expiry.
        self.plan_inner(stored, &self.planning_config()?)
    }
    pub(super) fn caller_config(&self) -> Config {
        self.config.clone()
    }
    fn planning_config(&self) -> Result<Config, Failure> {
        let mut config = self.config.clone();
        config.policy = self.db.pool_policy(&config.policy)?;
        Ok(config)
    }
    fn plan_inner(&self, stored: &Stored<Snapshot<'_>>, config: &Config) -> Result<Plan, Failure> {
        if self.uncertain {
            return Err(Failure::RestartRequired);
        }
        let current = stored.chain.status();
        if current.revision < self.live.chain.revision || stored.revision < self.live.revision {
            return Err(Error::Corrupt("pool revision moved backwards").into());
        }
        if current == self.live.chain {
            if stored.revision != self.live.revision {
                return Err(Failure::RestartRequired);
            }
            let mut live = self.live.clone();
            live.pool.reconfigure(config.policy.clone());
            return Ok(Plan {
                live,
                writes: Default::default(),
                cleanup: vec![],
            });
        }
        if current.revision - self.live.chain.revision > self.config.events as u64 {
            return Err(Error::ResourceLimit.into());
        }
        let mut events = vec![];
        let mut removed = BTreeSet::new();
        let mut discarded = BTreeSet::new();
        for revision in self.live.chain.revision + 1..=current.revision {
            let event = stored
                .chain
                .event(revision)?
                .ok_or(Error::Corrupt("missing chain event"))?;
            removed.extend(event.removed.iter().copied());
            discarded.extend(event.discarded.iter().copied());
            events.push(event);
        }
        // A later administrative rollback can physically remove state needed
        // by a delayed event. Rebuild as at startup, never guess old state.
        if events.iter().any(|e| {
            removed.contains(&e.new_tip)
                || e.requeue
                    .iter()
                    .chain(e.confirm.iter().map(|(h, _)| h))
                    .any(|h| discarded.contains(h))
        }) {
            return Ok(Plan {
                live: restore(stored, config)?,
                writes: Default::default(),
                cleanup: vec![],
            });
        }
        let mut live = self.live.clone();
        live.pool.reconfigure(config.policy.clone());
        let mut collected = BTreeSet::new();
        let mut cleanup = vec![];
        for event in events {
            if event.old_tip != live.chain.tip {
                return Err(Error::Corrupt("pool event continuity").into());
            }
            let changed = event.old_tip != Some(event.new_tip);
            for hash in &event.requeue {
                if !live
                    .deleted_through
                    .get(hash)
                    .is_some_and(|through| event.revision <= *through)
                {
                    live.members.insert(*hash);
                }
            }
            for (hash, _) in &event.confirm {
                live.members.remove(hash);
            }
            if changed {
                let header = stored.chain.require_block(event.new_tip)?.header();
                let height = header.common().height;
                let key = matches!(header, Header::Key(_));
                if event.inserted.is_none() {
                    live.pool.update_gc_height(height, height);
                } else {
                    let trees = match stored.chain.trees(event.new_tip, self.config.overlay) {
                        Ok(t) => t,
                        Err(Error::Pruned { .. }) => {
                            return Ok(Plan {
                                live: restore(stored, config)?,
                                writes: Default::default(),
                                cleanup: vec![],
                            });
                        }
                        Err(e) => return Err(e.into()),
                    };
                    if key && height > live.height {
                        let mut candidates = false;
                        let gone = live.pool.collect_expired(height, usize::MAX, |h| {
                            candidates = true;
                            Ok(live.members.contains(&h))
                        })?;
                        if candidates {
                            cleanup.push(Cleanup::Expiry(gone.len() as u64));
                        }
                        live.maintenance.gced =
                            live.maintenance.gced.saturating_add(gone.len() as u64);
                        for hash in gone {
                            live.members.remove(&hash);
                            collected.insert(hash);
                        }
                    }
                    let changed: BTreeSet<_> = event
                        .requeue
                        .iter()
                        .chain(event.confirm.iter().map(|(h, _)| h))
                        .copied()
                        .collect();
                    let mut requeue = vec![];
                    let mut confirmed = vec![];
                    for hash in changed {
                        let tx = Arc::new(
                            stored
                                .transaction(hash)?
                                .ok_or(Error::Corrupt("event transaction missing"))?,
                        );
                        if live.members.contains(&hash) {
                            requeue.push(tx);
                        } else {
                            confirmed.push(tx);
                        }
                    }
                    live.pool.reconcile(
                        policy::Reconcile {
                            key_top: key,
                            requeue: &requeue,
                            confirmed: &confirmed,
                        },
                        |k| lookup(&trees.accounts, k),
                        stored.chain.config().transaction_record(),
                    )?;
                    if key {
                        live.pool.update_gc_height(height, height);
                    }
                }
                live.height = height;
            }
            live.chain = Status {
                revision: event.revision,
                tip: Some(event.new_tip),
            };
        }
        if live.chain != current {
            return Err(Error::Corrupt("pool event tip").into());
        }
        live.revision = stored.revision;
        live.deleted_through
            .retain(|_, through| *through > current.revision);
        let mut writes = repo::Writes::new();
        for hash in collected {
            if !live.members.contains(&hash) {
                writes.insert(repo::key(MEMBERS, hash.0), None);
            }
        }
        Ok(Plan {
            live,
            writes,
            cleanup,
        })
    }
    fn finish(
        &mut self,
        stored: &Stored<Snapshot<'_>>,
        plan: Plan,
        check: impl FnMut() -> Result<(), Error>,
    ) -> Result<(), Failure> {
        self.finish_with_writer(stored, plan, None, check)
    }
    fn finish_with_writer(
        &mut self,
        stored: &Stored<Snapshot<'_>>,
        mut plan: Plan,
        writer: Option<PoolWriter<'_>>,
        check: impl FnMut() -> Result<(), Error>,
    ) -> Result<(), Failure> {
        // Release the writer before delivering cleanup observations. Sinks may
        // read the database, just as they can after an ordinary pool commit.
        let result = match writer {
            Some(writer) => writer.commit(stored, plan.writes, self.config.commit_bytes, check),
            None => self
                .db
                .commit_pool(stored, plan.writes, self.config.commit_bytes, check),
        };
        match result {
            Ok(revision) => {
                plan.live.revision = revision;
                self.live = plan.live;
                // Catch-up cleanup and explicit passes share the same durable
                // acknowledgement. Rejected plans and recovery emit nothing.
                use ae_chain::instrumentation::Counter;
                for observation in plan.cleanup {
                    match observation {
                        Cleanup::Expiry(n) => self
                            .db
                            .instrumentation()
                            .counter(Counter::PoolGarbageCollected, n),
                        Cleanup::Origin(n) => {
                            for _ in 0..n {
                                self.db
                                    .instrumentation()
                                    .counter(Counter::PoolOriginGarbageCollected, 1);
                            }
                        }
                    }
                }
                Ok(())
            }
            Err(e) => {
                if matches!(e, Error::Backend(_)) {
                    self.uncertain = true;
                }
                Err(e.into())
            }
        }
    }
    pub fn refresh(&mut self) -> Result<Inspection, Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let plan = self.plan(&stored)?;
        self.finish(&stored, plan, || Ok(()))?;
        Ok(self.inspection())
    }
    pub(super) fn inspection(&self) -> Inspection {
        let (active, visited) = self.live.pool.sizes();
        Inspection {
            chain: self.live.chain,
            revision: self.live.revision,
            active,
            visited,
            retained_record_bytes: self.live.pool.retained_record_bytes(),
            gc_height: self.live.pool.gc_height(),
            maintenance: self.live.maintenance,
        }
    }
    pub(super) fn read_inspection(&self) -> Result<Inspection, Failure> {
        if self.uncertain {
            return Err(Failure::RestartRequired);
        }
        Ok(self.inspection())
    }
    pub(super) fn read_policy_settings(
        &self,
        maximum_bytes: usize,
    ) -> Result<PolicySettings, Failure> {
        if self.uncertain {
            return Err(Failure::RestartRequired);
        }
        let source = self.db.pool_configuration();
        let current = source
            .map(|s| s.read())
            .transpose()
            .map_err(Failure::Configuration)?;
        let p = current.as_deref().unwrap_or(&self.config.policy);
        let operational = self.operational();
        let price = operational
            .price
            .as_ref()
            .unwrap_or(&p.minimum_miner_gas_price);
        let bytes = [price, &p.maximum_auth_gas]
            .into_iter()
            .try_fold(std::mem::size_of::<PolicySettings>(), |size, n| {
                size.checked_add(n.as_bytes().len())
            })
            .and_then(|n| n.checked_add(policy::integer_bytes(&p.tx_ttl)))
            .and_then(|n| n.checked_add(policy::integer_bytes(&p.nonce_offset)))
            .filter(|n| *n <= maximum_bytes)
            .ok_or(policy::Error::ResourceLimit)?;
        debug_assert!(bytes <= maximum_bytes);
        Ok(PolicySettings {
            minimum_miner_gas_price: price.clone(),
            maximum_auth_gas: p.maximum_auth_gas.clone(),
            nonce_offset: p.nonce_offset.clone(),
            tx_ttl: p.tx_ttl.clone(),
        })
    }
    pub fn push(
        &mut self,
        tx: Arc<Signed>,
        event: policy::Event,
        gossip_cached: bool,
    ) -> Result<Submission, Failure> {
        if event == policy::Event::Received && gossip_cached {
            // The original cache shortcut does not enter the pool service or
            // read chain state. This is the last observed revision, not a new admission.
            return Ok(Submission {
                outcome: policy::PushOutcome::Cached,
                chain: self.live.chain,
                revision: self.live.revision,
            });
        }
        self.submit(tx, Some((event, gossip_cached)), || Ok(()))
    }
    pub fn force_push(&mut self, tx: Arc<Signed>) -> Result<Submission, Failure> {
        self.db
            .instrumentation()
            .counter(ae_chain::instrumentation::Counter::PoolPush, 1);
        self.force_push_counted(tx)
    }
    pub(super) fn force_push_counted(&mut self, tx: Arc<Signed>) -> Result<Submission, Failure> {
        self.submit(tx, None, || Ok(()))
    }
    fn submit(
        &mut self,
        tx: Arc<Signed>,
        options: Option<(policy::Event, bool)>,
        mut check: impl FnMut() -> Result<(), Error>,
    ) -> Result<Submission, Failure> {
        // Rebase only a definitely uncommitted optimistic conflict. Keep this
        // inside the accepted request: repeating Client::receive would consult
        // the first-level gossip cache again and suppress the transaction.
        // Bound extra planning work. The final attempt excludes concurrent
        // chain publication from snapshot capture through commit, so repeated
        // movement cannot discard a valid transaction after its cache check.
        // Neither an ambiguous write nor a rejected guard may be replayed.
        let mut observed = false;
        for attempt in 0..=4 {
            let db = self.db.clone();
            let serialized = if attempt == 4 {
                // Resolve external policy before acquiring the database lock.
                let config = self.planning_config()?;
                Some((db.pool_writer()?, config))
            } else {
                None
            };
            let mut rejected = false;
            let result = self.submit_once(tx.clone(), options, &mut observed, serialized, || {
                let result = check();
                rejected |= result.is_err();
                result
            });
            match result {
                Err(Failure::Repository(Error::Conflict)) if !rejected && attempt < 4 => (),
                other => return other,
            }
        }
        unreachable!("last admission attempt returns its result")
    }
    fn submit_once(
        &mut self,
        tx: Arc<Signed>,
        options: Option<(policy::Event, bool)>,
        observed: &mut bool,
        serialized: Option<(PoolWriter<'_>, Config)>,
        check: impl FnMut() -> Result<(), Error>,
    ) -> Result<Submission, Failure> {
        use ae_chain::instrumentation::Counter;
        let db = self.db.clone();
        let stored = match &serialized {
            Some((writer, _)) => writer.view()?,
            None => db.pool_view()?,
        };
        let mut plan = match &serialized {
            Some((_, config)) => self.plan_inner(&stored, config)?,
            None => self.plan(&stored)?,
        };
        let mut location = stored.client_location(tx.hash())?;
        if location == Location::Pool
            && plan.writes.get(&repo::key(MEMBERS, tx.hash().0)) == Some(&None)
        {
            location = Location::Deleted;
        }
        let outcome = if let Some((event, gossip_cached)) = options {
            let (hash, header) = tip(&stored)?;
            let trees = stored.chain.trees(hash, self.config.overlay)?;
            plan.live.pool.push_observed(
                tx.clone(),
                policy::PushOptions {
                    event,
                    location,
                    gossip_cached,
                },
                &policy::Admission {
                    trees: &trees,
                    network: &self.network,
                    protocol: Protocol::try_from(header.common().version)
                        .map_err(Error::Protocol)?,
                    consensus: self.config.consensus,
                    height: header.common().height,
                    record: stored.chain.config().transaction_record(),
                },
                |event| {
                    // A rebase is still the same native caller-side admission
                    // observation, not another push or policy-error counter.
                    if !*observed {
                        *observed = true;
                        db.instrumentation().counter(
                            match event {
                                policy::AdmissionEvent::Submit => Counter::PoolPush,
                                policy::AdmissionEvent::Ignore => Counter::PoolPushIgnore,
                                policy::AdmissionEvent::Reject => Counter::PoolPushError,
                            },
                            1,
                        );
                    }
                },
            )?
        } else {
            plan.live
                .pool
                .force_push(tx.clone(), stored.chain.config().transaction_record())?
        };
        if matches!(outcome, policy::PushOutcome::Accepted { .. }) {
            stored.retain(&tx, &mut plan.writes)?;
            if !matches!(location, Location::Block(_)) {
                plan.live.members.insert(tx.hash());
            }
        }
        #[cfg(test)]
        if let Some(before) = &mut self.before_submit_commit {
            before();
        }
        self.finish_with_writer(&stored, plan, serialized.map(|(writer, _)| writer), check)?;
        Ok(Submission {
            outcome,
            chain: self.live.chain,
            revision: self.live.revision,
        })
    }
    pub fn peek(
        &mut self,
        max: usize,
        account: Option<AccountPublicKey>,
        nonce: Option<&Unsigned>,
    ) -> Result<Vec<Arc<Signed>>, Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let plan = self.plan(&stored)?;
        let values = plan.live.pool.peek(max, account, nonce);
        self.finish(&stored, plan, || Ok(()))?;
        Ok(values)
    }
    pub fn inspect(&mut self, hash: Hash256) -> Result<policy::Inspection, Failure> {
        self.inspect_bounded(hash, usize::MAX)
    }
    pub(super) fn inspect_bounded(
        &mut self,
        hash: Hash256,
        maximum_bytes: usize,
    ) -> Result<policy::Inspection, Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let plan = self.plan(&stored)?;
        let location = stored.client_location(hash)?;
        if location == Location::Pool && plan.live.pool.expiry_size(hash)? > maximum_bytes {
            return Err(policy::Error::ResourceLimit.into());
        }
        let value = plan.live.pool.inspect(hash, location)?;
        self.finish(&stored, plan, || Ok(()))?;
        Ok(value)
    }
    // Native peek/max_nonce read the active/visited account index without a
    // reconciliation write. The owning worker serializes these after earlier
    // accepted commands and holds response credit independently of its mailbox.
    pub fn pending(&self, limits: policy::accounts::Limits) -> Result<Vec<Arc<Signed>>, Failure> {
        self.live.pool.pending(limits).map_err(Into::into)
    }
    pub(super) fn pending_snapshot(
        &self,
        owner: Option<AccountPublicKey>,
        limits: policy::accounts::Limits,
        reserve: impl FnOnce(usize) -> Result<(), policy::Error>,
    ) -> Result<Vec<Arc<Signed>>, Failure> {
        self.live
            .pool
            .pending_snapshot(owner, limits, reserve)
            .map_err(Into::into)
    }
    pub fn pending_account(
        &self,
        owner: AccountPublicKey,
        limits: policy::accounts::Limits,
    ) -> Result<Vec<Arc<Signed>>, Failure> {
        self.live
            .pool
            .pending_account(owner, limits)
            .map_err(Into::into)
    }
    pub fn account_nonce(
        &self,
        owner: AccountPublicKey,
        state: &Unsigned,
        strategy: policy::accounts::Strategy,
        limits: policy::accounts::Limits,
    ) -> Result<Unsigned, Failure> {
        self.live
            .pool
            .account_nonce(owner, state, strategy, limits)
            .map_err(Into::into)
    }
    pub fn pending_before(
        &self,
        owner: Option<AccountPublicKey>,
        nonce: &Unsigned,
        limits: policy::accounts::Limits,
    ) -> Result<Vec<Arc<Signed>>, Failure> {
        self.live
            .pool
            .pending_before(owner, nonce, limits)
            .map_err(Into::into)
    }
    pub fn minimum_miner_gas_price(&self) -> Result<Unsigned, Failure> {
        self.read_miner_gas_price(usize::MAX)
    }
    // Native max strategy: generalized accounts use zero; otherwise choose
    // max(selected account nonce, pooled nonce)+1. Missing accounts stay None.
    pub fn next_nonce(&mut self, account: AccountPublicKey) -> Result<Option<Unsigned>, Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let plan = self.plan(&stored)?;
        let (hash, _) = tip(&stored)?;
        let trees = stored.chain.trees(hash, self.config.overlay)?;
        let value = match lookup(&trees.accounts, account)? {
            None => None,
            Some(account) if account.generalized => Some(0.into()),
            Some(info) => Some(
                plan.live
                    .pool
                    .max_nonce(account)
                    .unwrap_or(&info.nonce)
                    .max(&info.nonce)
                    .add(&1.into()),
            ),
        };
        self.finish(&stored, plan, || Ok(()))?;
        Ok(value)
    }
    pub fn max_nonce(&mut self, account: AccountPublicKey) -> Result<Option<Unsigned>, Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let plan = self.plan(&stored)?;
        let value = plan.live.pool.max_nonce(account).cloned();
        self.finish(&stored, plan, || Ok(()))?;
        Ok(value)
    }
    pub fn delete(&mut self, hash: Hash256) -> Result<(), Failure> {
        if self.uncertain {
            return Err(Failure::RestartRequired);
        }
        let db = self.db.clone();
        let stored = db.pool_view()?;
        // Native deletion reads the shared record and location before touching
        // the pool. It does not reconcile other entries or read account state.
        let (location, tx) = stored
            .find_transaction(hash)?
            .ok_or(policy::Error::NotFound)?;
        if matches!(location, Location::Block(_)) {
            return Err(policy::Error::AlreadyAccepted.into());
        }
        let current = stored.chain.status();
        if current.revision < self.live.chain.revision || stored.revision < self.live.revision {
            return Err(Error::Corrupt("pool revision moved backwards").into());
        }
        if current == self.live.chain && stored.revision != self.live.revision {
            return Err(Failure::RestartRequired);
        }
        if current != self.live.chain
            && !self.live.deleted_through.contains_key(&hash)
            && self.live.deleted_through.len() >= self.config.limits.entries
        {
            return Err(policy::Error::ResourceLimit.into());
        }
        let mut plan = Plan {
            live: self.live.clone(),
            writes: Default::default(),
            cleanup: vec![],
        };
        plan.live.pool.delete_transaction(&tx, location)?;
        plan.live.members.remove(&hash);
        if current != self.live.chain {
            plan.live.deleted_through.insert(hash, current.revision);
        }
        plan.writes.insert(repo::key(MEMBERS, hash.0), None);
        self.finish(&stored, plan, || Ok(()))
    }
    pub fn candidate(
        &mut self,
        gas: u64,
        ignore: &BTreeSet<Hash256>,
        options: policy::SelectOptions,
        now: impl FnMut() -> i64,
    ) -> Result<policy::Candidate, Failure> {
        self.candidate_using::<Snapshot<'_>>(None, gas, ignore, options, now)
    }
    // Use this captured committed parent for account nonce/height/protocol.
    // Pool membership and visits still belong to the one current live pool.
    pub fn candidate_at<S: Read>(
        &mut self,
        view: &repo::View<S>,
        block: Hash256,
        gas: u64,
        ignore: &BTreeSet<Hash256>,
        options: policy::SelectOptions,
        now: impl FnMut() -> i64,
    ) -> Result<policy::Candidate, Failure> {
        self.candidate_using(Some((view, block, false)), gas, ignore, options, now)
    }
    pub fn candidate_at_canonical<S: Read>(
        &mut self,
        view: &repo::View<S>,
        block: Hash256,
        gas: u64,
        ignore: &BTreeSet<Hash256>,
        options: policy::SelectOptions,
        now: impl FnMut() -> i64,
    ) -> Result<policy::Candidate, Failure> {
        self.candidate_using(Some((view, block, true)), gas, ignore, options, now)
    }
    fn candidate_using<S: Read>(
        &mut self,
        parent: Option<(&repo::View<S>, Hash256, bool)>,
        gas: u64,
        ignore: &BTreeSet<Hash256>,
        options: policy::SelectOptions,
        now: impl FnMut() -> i64,
    ) -> Result<policy::Candidate, Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        if let Some((view, _, _)) = parent
            && (view.source().source_id() != stored.chain.source().source_id()
                || view.identity() != stored.chain.identity())
        {
            return Err(Error::Identity.into());
        }
        // A retired candidate must not shorten a requeued transaction's TTL
        // using account state from the branch which just lost selection.
        if let Some((view, hash, true)) = parent
            && gas >= policy::MIN_TRANSACTION_GAS
        {
            view.require_block(hash)?;
            if !stored.chain.is_canonical(hash)? {
                return Err(Error::Conflict.into());
            }
        }
        let mut plan = self.plan(&stored)?;
        let input = Selection {
            gas,
            ignore,
            options,
        };
        let result = match parent {
            Some((view, hash, _)) => select(
                &mut plan.live.pool,
                view,
                hash,
                input,
                self.config.overlay,
                now,
            ),
            None => select(
                &mut plan.live.pool,
                &stored.chain,
                stored.chain.status().tip.ok_or(Error::Uninitialized)?,
                input,
                self.config.overlay,
                now,
            ),
        }?;
        self.finish(&stored, plan, || Ok(()))?;
        Ok(result)
    }
    pub fn record_failure(
        &mut self,
        hash: Hash256,
        reason: &str,
        tuple: bool,
    ) -> Result<bool, Failure> {
        Ok(self.record_failures(&[FailedTransaction {
            hash,
            reason: reason.into(),
            tuple,
        }])?[0])
    }
    // One acknowledgement covers the ordered native failed_txs batch. An
    // operational failure publishes none of its counts or membership changes.
    pub fn record_failures(
        &mut self,
        failures: &[FailedTransaction],
    ) -> Result<Vec<bool>, Failure> {
        self.record_failures_using(None, failures)
    }
    pub fn record_failures_at(
        &mut self,
        parent: Hash256,
        failures: &[FailedTransaction],
    ) -> Result<Vec<bool>, Failure> {
        self.record_failures_using(Some(parent), failures)
    }
    fn record_failures_using(
        &mut self,
        parent: Option<Hash256>,
        failures: &[FailedTransaction],
    ) -> Result<Vec<bool>, Failure> {
        if failures.len() > self.config.limits.work {
            return Err(Error::ResourceLimit.into());
        }
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let mut plan = self.plan(&stored)?;
        let mut result = Vec::with_capacity(failures.len());
        // A failure is meaningful only while its execution parent remains on
        // the selected chain. The same commit fence protects catch-up and the
        // report from a concurrent branch change.
        if let Some(parent) = parent
            && !stored.chain.is_canonical(parent)?
        {
            self.finish(&stored, plan, || Ok(()))?;
            return Ok(vec![false; failures.len()]);
        }
        for f in failures {
            let limit = plan.live.pool.transaction(f.hash).and_then(|tx| {
                self.config.failures.limit(
                    kind_name(tx.transaction().view().kind()),
                    self.config.failures.reason(&f.reason, f.tuple),
                )
            });
            let removed = plan.live.pool.record_failure(f.hash, limit)?;
            if removed {
                plan.live.members.remove(&f.hash);
                plan.writes.insert(repo::key(MEMBERS, f.hash.0), None);
            }
            result.push(removed);
        }
        self.finish(&stored, plan, || Ok(()))?;
        Ok(result)
    }
    pub fn ttl(&mut self, hash: Hash256) -> Result<num_bigint::BigInt, Failure> {
        self.ttl_bounded(hash, usize::MAX)
    }
    pub(super) fn ttl_bounded(
        &mut self,
        hash: Hash256,
        maximum_bytes: usize,
    ) -> Result<num_bigint::BigInt, Failure> {
        self.refresh()?;
        if self.live.pool.expiry_size(hash)? > maximum_bytes {
            return Err(policy::Error::ResourceLimit.into());
        }
        Ok(self.live.pool.ttl(hash)?)
    }
    pub fn shorten_ttl(
        &mut self,
        hash: Hash256,
        ttl: num_bigint::BigInt,
    ) -> Result<num_bigint::BigInt, Failure> {
        self.shorten_ttl_bounded(hash, ttl, usize::MAX)
    }
    pub(super) fn shorten_ttl_bounded(
        &mut self,
        hash: Hash256,
        ttl: num_bigint::BigInt,
        maximum_bytes: usize,
    ) -> Result<num_bigint::BigInt, Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let mut plan = self.plan(&stored)?;
        if plan.live.pool.expiry_size(hash)? > maximum_bytes
            || policy::integer_bytes(&ttl) > maximum_bytes
        {
            return Err(policy::Error::ResourceLimit.into());
        }
        let value = plan.live.pool.shorten_ttl(hash, ttl)?;
        self.finish(&stored, plan, || Ok(()))?;
        Ok(value)
    }
    pub fn adjust_ttl(&mut self, difference: num_bigint::BigInt) -> Result<(), Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let mut plan = self.plan(&stored)?;
        plan.live.pool.adjust_ttl(difference)?;
        self.finish(&stored, plan, || Ok(()))
    }
    pub fn note_origin(
        &mut self,
        origin: Option<AccountPublicKey>,
        nonce: ae_types::Unsigned,
    ) -> Result<(), Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let mut plan = self.plan(&stored)?;
        plan.live.pool.note_origin(origin, nonce);
        self.finish(&stored, plan, || Ok(()))
    }
    pub fn collect(&mut self, origins: bool, expiry_limit: usize) -> Result<Vec<Hash256>, Failure> {
        self.collect_inner(None, true, origins, expiry_limit)
    }
    pub fn collect_at(
        &mut self,
        height: u64,
        synchronized: bool,
        limit: usize,
    ) -> Result<Vec<Hash256>, Failure> {
        self.collect_inner(Some(height), synchronized, false, limit)
    }
    fn collect_inner(
        &mut self,
        height: Option<u64>,
        synchronized: bool,
        origins: bool,
        limit: usize,
    ) -> Result<Vec<Hash256>, Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let mut plan = self.plan(&stored)?;
        let (hash, header) = tip(&stored)?;
        let height = height.unwrap_or(header.common().height);
        let mut expiry_candidates = false;
        let mut removable = |h| {
            expiry_candidates = true;
            Ok(plan.live.members.contains(&h))
        };
        let mut gone = if synchronized {
            plan.live
                .pool
                .collect_expired(height, limit, &mut removable)?
        } else {
            plan.live.pool.collect_at(height, limit, &mut removable)?
        };
        let expired = gone.len() as u64;
        let mut origin_removed = 0;
        plan.live.maintenance.gced = plan.live.maintenance.gced.saturating_add(gone.len() as u64);
        // Empty native origin passes do not read the selected account state.
        if origins && plan.live.pool.origins_len() != 0 {
            let trees = stored.chain.trees(hash, self.config.overlay)?;
            let removed = plan.live.pool.collect_origins(
                |k| lookup(&trees.accounts, k),
                |h| Ok(plan.live.members.contains(&h)),
            )?;
            origin_removed = removed.len();
            plan.live.maintenance.origin_gced = plan
                .live
                .maintenance
                .origin_gced
                .saturating_add(removed.len() as u64);
            gone.extend(removed);
        }
        for hash in &gone {
            plan.live.members.remove(hash);
            plan.writes.insert(repo::key(MEMBERS, hash.0), None);
        }
        if expiry_candidates {
            plan.cleanup.push(Cleanup::Expiry(expired));
        }
        if origin_removed != 0 {
            plan.cleanup.push(Cleanup::Origin(origin_removed));
        }
        self.finish(&stored, plan, || Ok(()))?;
        Ok(gone)
    }
    pub fn sync_target(&mut self, target: u64) -> Result<(), Failure> {
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let mut plan = self.plan(&stored)?;
        plan.live.pool.update_gc_height(plan.live.height, target);
        self.finish(&stored, plan, || Ok(()))
    }
    pub fn reconfigure(
        &mut self,
        policy: policy::Config,
        failures: policy::FailureSettings,
    ) -> Result<(), Failure> {
        if self.db.pool_configuration().is_some() {
            return Err(Failure::Configuration(super::ConfigurationError::Conflict));
        }
        let db = self.db.clone();
        let stored = db.pool_view()?;
        let mut plan = self.plan(&stored)?;
        plan.live.pool.reconfigure(policy.clone());
        self.finish(&stored, plan, || Ok(()))?;
        self.config.policy = policy;
        self.config.failures = failures;
        Ok(())
    }
}
fn kind_name(kind: ae_tx::TransactionKind) -> &'static str {
    use ae_tx::TransactionKind::*;
    match kind {
        ChannelCloseMutual => "channel_close_mutual_tx",
        ChannelCloseSolo => "channel_close_solo_tx",
        ChannelCreate => "channel_create_tx",
        ChannelDeposit => "channel_deposit_tx",
        ChannelForceProgress => "channel_force_progress_tx",
        ChannelOffchain => "channel_offchain_tx",
        ChannelSetDelegates => "channel_set_delegates_tx",
        ChannelSettle => "channel_settle_tx",
        ChannelSlash => "channel_slash_tx",
        ChannelSnapshotSolo => "channel_snapshot_solo_tx",
        ChannelWithdraw => "channel_withdraw_tx",
        ContractCall => "contract_call_tx",
        ContractCreate => "contract_create_tx",
        GaAttach => "ga_attach_tx",
        GaMeta => "ga_meta_tx",
        HcVote => "hc_vote_tx",
        NameClaim => "name_claim_tx",
        NamePreclaim => "name_preclaim_tx",
        NameRevoke => "name_revoke_tx",
        NameTransfer => "name_transfer_tx",
        NameUpdate => "name_update_tx",
        OracleExtend => "oracle_extend_tx",
        OracleQuery => "oracle_query_tx",
        OracleRegister => "oracle_register_tx",
        OracleResponse => "oracle_response_tx",
        PayingFor => "paying_for_tx",
        Spend => "spend_tx",
    }
}
#[cfg(test)]
#[path = "service_tests.rs"]
mod tests;
