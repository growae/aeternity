#![forbid(unsafe_code)]
use ae_chain::repository::{self as repo, Error, Identity, Read, ReadConfig, Status, Update, View};
use ae_chain::resilience;
use ae_crypto::blake2b_256;
use ae_trie::NodeReader;
use ae_types::Hash256;
use rocksdb::{DB, Direction, Env, IteratorMode, Options, WriteBatch, WriteOptions};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
static NEXT_SOURCE: AtomicU64 = AtomicU64::new(1);
pub mod channel_cache;
pub mod error_store;
pub mod events;
pub mod gc;
pub mod hyperchain;
pub mod maintenance;
pub mod mnesia;
pub mod parent_posts;
pub mod peers;
pub mod pinning_agent;
pub mod pinning_children;
pub mod policy;
pub mod pool;
pub mod pow;
pub mod repair;
pub mod replay;
pub mod snapshots;
pub mod stratum;

#[derive(Debug, Clone, Copy, Default)]
pub struct Notifications {
    pub chain: events::Config,
    pub gc: gc::events::Config,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OpenDisposition {
    Ordinary,
    Import,
    Maintenance,
}

/// Operator-selected disk profile. Both profiles use the Rust RocksDB
/// schema. MnesiaCompat preserves the logical selection across reopens,
/// imports and repairs. It cannot open native Erlang database files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DiskBackend {
    #[default]
    RocksDb,
    MnesiaCompat,
}

/// Operational settings for one open. Only the backend is persisted.
#[derive(Debug, Clone, Copy, Default)]
pub struct DiskOptions {
    pub backend: DiskBackend,
    pub max_open_files: Option<std::num::NonZeroU32>,
}

impl From<DiskBackend> for DiskOptions {
    fn from(backend: DiskBackend) -> Self {
        Self {
            backend,
            max_open_files: None,
        }
    }
}

impl DiskOptions {
    fn file_budget(self) -> i32 {
        if self.backend == DiskBackend::RocksDb
            && let Some(limit) = self.max_open_files
        {
            // RocksDB applies its own minimum and platform descriptor limit.
            return i32::try_from(limit.get()).unwrap_or(i32::MAX);
        }
        disk_open_files()
    }
}

// Databases created before backend selection used the RocksDB profile.
// Preserve their exact representation, including the default import marker.
const BACKEND_KEY: &[u8] = b"\0disk-backend";
const MNESIA_PROFILE: &[u8] = b"\x01mnesia";

pub struct Database {
    db: DB,
    disk_backend: Option<DiskBackend>,
    identity: Identity,
    writer: Mutex<resilience::Snapshot>,
    policy_owner: Mutex<std::sync::Weak<policy::Inner>>,
    policy_recovery: std::sync::atomic::AtomicBool,
    policy_managed: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    policy_write_failure: std::sync::atomic::AtomicU8,
    source_id: u64,
    config: ReadConfig,
    gc_worker: Mutex<std::sync::Weak<gc::worker::Shared>>,
    pool_owner: Mutex<std::sync::Weak<()>>,
    pool_worker: Mutex<std::sync::Weak<pool::worker::Shared>>,
    // Process-local operational settings outlive individual admission owners.
    pool_operational: Mutex<pool::Operational>,
    peer_owner: Mutex<std::sync::Weak<()>>,
    channel_cache_owner: Mutex<std::sync::Weak<()>>,
    parent_posts_owner: Mutex<std::sync::Weak<()>>,
    stratum_owner: Mutex<std::sync::Weak<()>>,
    pinning_children_owner: Mutex<std::sync::Weak<()>>,
    pinning_agent_owner: Mutex<std::sync::Weak<()>>,
    hyperchain_owner: Mutex<std::sync::Weak<()>>,
    snapshot_owner: Mutex<std::sync::Weak<snapshots::Shared>>,
    pow_generator_owner: Mutex<std::sync::Weak<()>>,
    pow_producer_owner: Mutex<std::sync::Weak<()>>,
    pow_group_owner: Mutex<std::sync::Weak<()>>,
    events: events::Source,
    gc_events: gc::events::Source,
    instrumentation: ae_chain::instrumentation::Publisher,
    #[cfg(test)]
    gc_write_failure: std::sync::atomic::AtomicU8,
    #[cfg(test)]
    event_write_failure: std::sync::atomic::AtomicU8,
}
#[derive(Clone)]
pub struct Snapshot<'a> {
    snapshot: Arc<rocksdb::Snapshot<'a>>,
    source_id: u64,
    policy: resilience::Snapshot,
}
impl std::fmt::Debug for Snapshot<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("source_id", &self.source_id)
            .finish_non_exhaustive()
    }
}
fn backend(e: rocksdb::Error) -> Error {
    Error::Backend(e.to_string())
}
#[cfg(any(test, target_os = "linux", target_os = "macos", target_os = "freebsd"))]
// Reserve most descriptors for peers, other services and compaction. Keep
// the previous default on constrained hosts and cap the table metadata
// retained by each database, even when the process has no soft limit.
fn disk_file_budget(soft: Option<u64>) -> i32 {
    (soft.unwrap_or(u64::MAX) / 4).clamp(64, 256) as i32
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
fn disk_open_files() -> i32 {
    use rustix::process::{Resource, getrlimit};
    disk_file_budget(getrlimit(Resource::Nofile).current)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "freebsd")))]
fn disk_open_files() -> i32 {
    64
}

fn write_options() -> WriteOptions {
    let mut o = WriteOptions::default();
    o.set_sync(true);
    o.disable_wal(false);
    o
}
impl Database {
    pub fn instrumentation(&self) -> &ae_chain::instrumentation::Publisher {
        &self.instrumentation
    }
    // Called once by each logical conductor initialization, after its services
    // are ready. Read the fresh top, not a constructor's earlier snapshot, and
    // serialize publication with selected-top commits.
    pub fn publish_selected_height(&self) -> Result<u64, Error> {
        use ae_chain::instrumentation::{Event, Gauge, Value};
        let policy = self.writer.lock().map_err(|_| backend_lock())?;
        let view = self.view_locked(&policy)?;
        let info = self.events.reader().info();
        if info.closed || info.status != view.status() {
            return Err(Error::Backend("commit event source requires reopen".into()));
        }
        let height = view
            .require_block(view.status().tip.ok_or(Error::Uninitialized)?)?
            .header()
            .common()
            .height;
        self.instrumentation
            .event(Event::Gauge(Gauge::Height, Value::Integer(height)));
        Ok(height)
    }
    pub fn open(path: impl AsRef<Path>, identity: Identity) -> Result<Self, Error> {
        Self::open_with_config(path, identity, ReadConfig::default())
    }
    pub fn open_with_config(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
    ) -> Result<Self, Error> {
        Self::open_with_recovery_limits(path, identity, config, Default::default())
    }
    pub fn open_with_recovery_limits(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
        recovery: repo::rollback::Limits,
    ) -> Result<Self, Error> {
        Self::open_with_backend(path, identity, config, recovery, DiskBackend::default())
    }
    pub fn open_with_backend(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
        recovery: repo::rollback::Limits,
        backend: DiskBackend,
    ) -> Result<Self, Error> {
        Self::open_with_options(path, identity, config, recovery, backend.into())
    }
    pub fn open_with_options(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
        recovery: repo::rollback::Limits,
        backend: DiskOptions,
    ) -> Result<Self, Error> {
        Self::open_disposition(
            Some((path.as_ref(), backend)),
            identity,
            config,
            recovery,
            OpenDisposition::Ordinary,
            Default::default(),
        )
    }
    // Every open owns a separate memory environment. RocksDB retains the
    // environment through OptionsMustOutliveDB, including background work.
    pub fn open_in_memory(
        identity: Identity,
        config: ReadConfig,
        recovery: repo::rollback::Limits,
    ) -> Result<Self, Error> {
        Self::open_in_memory_with_notifications(identity, config, recovery, Default::default())
    }
    pub fn open_in_memory_with_notifications(
        identity: Identity,
        config: ReadConfig,
        recovery: repo::rollback::Limits,
        notifications: Notifications,
    ) -> Result<Self, Error> {
        Self::open_disposition(
            None,
            identity,
            config,
            recovery,
            OpenDisposition::Ordinary,
            notifications,
        )
    }
    pub fn is_persistent(&self) -> bool {
        self.disk_backend.is_some()
    }
    pub fn disk_backend(&self) -> Option<DiskBackend> {
        self.disk_backend
    }
    pub fn open_with_events(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
        recovery: repo::rollback::Limits,
        events: events::Config,
    ) -> Result<Self, Error> {
        Self::open_with_notifications(
            path,
            identity,
            config,
            recovery,
            Notifications {
                chain: events,
                ..Default::default()
            },
        )
    }
    pub fn open_with_notifications(
        path: impl AsRef<Path>,
        identity: Identity,
        config: ReadConfig,
        recovery: repo::rollback::Limits,
        notifications: Notifications,
    ) -> Result<Self, Error> {
        Self::open_disposition(
            Some((path.as_ref(), DiskOptions::default())),
            identity,
            config,
            recovery,
            OpenDisposition::Ordinary,
            notifications,
        )
    }
    fn open_disposition(
        disk: Option<(&Path, DiskOptions)>,
        identity: Identity,
        config: ReadConfig,
        recovery: repo::rollback::Limits,
        disposition: OpenDisposition,
        notifications: Notifications,
    ) -> Result<Self, Error> {
        let path = disk.map(|(path, _)| path);
        let disk_backend = disk.map(|(_, profile)| profile.backend);
        let importing = disposition == OpenDisposition::Import;
        let maintenance = disposition == OpenDisposition::Maintenance;
        notifications.chain.validate()?;
        notifications.gc.validate()?;
        if Identity::decode(&identity.encode())? != identity
            || identity.header_mode() != config.mode
        {
            return Err(Error::Identity);
        }
        if maintenance {
            let path = path.ok_or(Error::Uninitialized)?;
            // The Rust RocksDB wrapper calls create_dir_all before opening.
            // Maintenance never creates an absent database directory.
            if !std::fs::metadata(path)
                .map_err(|error| Error::Backend(error.to_string()))?
                .is_dir()
            {
                return Err(Error::Corrupt("maintenance database directory"));
            }
        }
        let mut o = Options::default();
        o.create_if_missing(!maintenance);
        o.set_paranoid_checks(true);
        o.set_write_buffer_size(16 * 1024 * 1024);
        o.set_max_write_buffer_number(2);
        o.set_max_background_jobs(2);
        if let Some((_, options)) = disk {
            o.set_max_open_files(options.file_budget());
            // RocksDB reserves ten files and divides the table cache into
            // shards. With 64 shards a small budget holds only one reader
            // per shard. Eight shards let hot tables share the space.
            o.set_table_cache_num_shard_bits(3);
            // Trie hashes span the key range of nearly every flushed table.
            // Skip tables that cannot hold a requested key before reading
            // their data blocks. Existing tables without filters remain valid.
            let mut table = rocksdb::BlockBasedOptions::default();
            table.set_bloom_filter(10.0, false);
            o.set_block_based_table_factory(&table);
        } else {
            o.set_max_open_files(64);
            o.set_env(&Env::mem_env().map_err(backend)?);
        }
        // On POSIX, RocksDB tracks locks held by this process by filename.
        // Resolve all disk opens to the same directory spelling, including
        // imports through a symlink and repairs through its physical path.
        // Maintenance must never create a missing database.
        #[cfg(unix)]
        let directory = path
            .map(|path| {
                if !maintenance {
                    std::fs::create_dir_all(path)?;
                }
                path.canonicalize()
            })
            .transpose()
            .map_err(|error| Error::Backend(error.to_string()))?;
        #[cfg(unix)]
        let path = directory.as_deref();
        // rocksdb 0.24 uses to_string_lossy for its C path. A UTF-8 alias
        // can resolve to a non-UTF-8 target and select a different database.
        if path.is_some_and(|path| path.to_str().is_none()) {
            return Err(Error::Backend("database path is not valid UTF-8".into()));
        }
        // rocksdb 0.24 calls std::fs::create_dir_all even with a memory Env.
        // Use the already-existing filesystem root as the virtual DB name,
        // never the user's database directory. All DB files and locks live
        // exclusively inside this open's memory environment.
        // The memory filesystem requires an absolute name. The dot prevents
        // RocksDB from treating root-prefixed "//MANIFEST" names as UNC paths.
        let db = DB::open(&o, path.unwrap_or(Path::new("/."))).map_err(backend)?;
        if !importing
            && let Some(path) = path
            && db.get(replay::PROGRESS).map_err(backend)?.is_none()
            && replay::has_marker(path)?
        {
            return Err(Error::IncompleteImport);
        }
        if importing && db.get(replay::PROGRESS).map_err(backend)?.is_none() {
            for entry in db.iterator(IteratorMode::Start) {
                let (key, _) = entry.map_err(backend)?;
                if key.as_ref() != repo::IDENTITY
                    && key.as_ref() != repo::STATUS
                    && key.as_ref() != BACKEND_KEY
                {
                    return Err(Error::NotEmpty);
                }
            }
        }
        if importing
            && db.get(replay::PROGRESS).map_err(backend)?.is_none()
            && db
                .get(repo::STATUS)
                .map_err(backend)?
                .map(|b| Status::decode(&b))
                .transpose()?
                .is_some_and(|s| s != Status::default())
        {
            return Err(Error::NotEmpty);
        }
        let mut upgrade = false;
        match db.get(repo::IDENTITY).map_err(backend)? {
            Some(b) => {
                if Identity::decode(&b)? != identity {
                    return Err(Error::Identity);
                }
                // Check under the exclusive database lock before migrations,
                // recovery or writes to an existing store.
                if let Some(requested) = disk_backend {
                    let stored = match db.get(BACKEND_KEY).map_err(backend)?.as_deref() {
                        None => DiskBackend::RocksDb,
                        Some(MNESIA_PROFILE) => DiskBackend::MnesiaCompat,
                        Some(_) => return Err(Error::Corrupt("disk backend")),
                    };
                    if requested != stored {
                        return Err(Error::Backend(
                            "chain.db_backend differs from the existing database".into(),
                        ));
                    }
                }
                upgrade = b != identity.encode();
            }
            None => {
                if maintenance {
                    return Err(Error::Corrupt("missing identity"));
                }
                if db
                    .iterator(IteratorMode::Start)
                    .next()
                    .transpose()
                    .map_err(backend)?
                    .is_some()
                {
                    return Err(Error::Corrupt("unrecognized database"));
                }
                let mut batch = WriteBatch::default();
                batch.put(repo::IDENTITY, identity.encode());
                if disk_backend == Some(DiskBackend::MnesiaCompat) {
                    batch.put(BACKEND_KEY, MNESIA_PROFILE);
                }
                batch.put(repo::STATUS, Status::default().encode());
                db.write_opt(batch, &write_options()).map_err(backend)?;
            }
        }
        let source_id = NEXT_SOURCE
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::ResourceLimit)?;
        let event_status = Status::decode(
            &db.get(repo::STATUS)
                .map_err(backend)?
                .ok_or(Error::Corrupt("missing status"))?,
        )?;
        if maintenance && event_status.tip.is_none() {
            return Err(Error::Uninitialized);
        }
        let gc_state = db
            .get(repo::GC_STATE)
            .map_err(backend)?
            .map(|b| repo::retention::State::decode(&b))
            .transpose()?
            .unwrap_or_default();
        let result = Self {
            instrumentation: Default::default(),
            db,
            disk_backend,
            identity,
            writer: Mutex::new(Default::default()),
            policy_owner: Mutex::new(Default::default()),
            policy_recovery: std::sync::atomic::AtomicBool::new(false),
            policy_managed: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            policy_write_failure: std::sync::atomic::AtomicU8::new(0),
            source_id,
            config,
            gc_worker: Mutex::new(Default::default()),
            pool_owner: Mutex::new(Default::default()),
            pool_worker: Mutex::new(Default::default()),
            pool_operational: Mutex::new(Default::default()),
            peer_owner: Mutex::new(Default::default()),
            channel_cache_owner: Mutex::new(Default::default()),
            parent_posts_owner: Mutex::new(Default::default()),
            stratum_owner: Mutex::new(Default::default()),
            pinning_children_owner: Mutex::new(Default::default()),
            pinning_agent_owner: Mutex::new(Default::default()),
            hyperchain_owner: Mutex::new(Default::default()),
            snapshot_owner: Mutex::new(Default::default()),
            pow_generator_owner: Mutex::new(Default::default()),
            pow_producer_owner: Mutex::new(Default::default()),
            pow_group_owner: Mutex::new(Default::default()),
            events: events::Source::new(event_status, notifications.chain),
            gc_events: gc::events::Source::new(gc_state, event_status, notifications.gc),
            #[cfg(test)]
            gc_write_failure: std::sync::atomic::AtomicU8::new(0),
            #[cfg(test)]
            event_write_failure: std::sync::atomic::AtomicU8::new(0),
        };
        if maintenance {
            result.view()?.verify_tip_metadata()?;
        } else {
            result.view()?.verify_tip()?;
        }
        result.validate_gc()?;
        result.validate_replay(importing)?;
        result.validate_pool()?;
        result.validate_peers()?;
        result.validate_parent_posts()?;
        result.validate_stratum()?;
        result.validate_pinning_children()?;
        result.validate_pinning_agent()?;
        if maintenance {
            if repo::rollback::community_fork_target(&result.view()?)?.is_some() {
                return Err(Error::Corrupt("pending community recovery"));
            }
            // Repair writes compatible nodes and Record roots only. Keep raw
            // legacy capabilities and all automatic startup recovery intact
            // until the caller closes this handle and opens normally.
            return Ok(result);
        }
        if upgrade {
            // Current readers retain legacy block and transaction formats.
            // Mark the new writer capability atomically only after validation;
            // old binaries then refuse to open instead of losing metadata.
            let mut batch = WriteBatch::default();
            batch.put(repo::IDENTITY, result.identity.encode());
            stratum::payouts::history::upgrade(&result, &mut batch)?;
            if result.identity.consensus == ae_protocol::ConsensusType::Pos
                && result.db.get(repo::HC_STATE).map_err(backend)?.is_none()
            {
                let view = result.view()?;
                if view.status().tip.is_some() {
                    // Version 10 admitted only genesis. Preserve its explicit
                    // empty historical event interval when upgrading.
                    let checkpoint = view.hyperchain_checkpoint()?;
                    batch.put(
                        repo::HC_STATE,
                        checkpoint.encode(result.config.hyperchain_metadata)?,
                    );
                }
            }
            result
                .db
                .write_opt(batch, &write_options())
                .map_err(backend)?;
        }
        if !importing {
            result.enforce_community_fork(recovery)?;
        }
        Ok(result)
    }
    pub fn rollback(
        &self,
        target: repo::rollback::Target,
        limits: repo::rollback::Limits,
    ) -> Result<Committed, repo::rollback::Failure> {
        let plan = repo::rollback::prepare(&self.view()?, target, limits)?;
        Ok(self.commit(plan)?)
    }
    pub fn enforce_community_fork(
        &self,
        limits: repo::rollback::Limits,
    ) -> Result<Option<Committed>, Error> {
        let view = self.view()?;
        let Some(target) = repo::rollback::community_fork_target(&view)? else {
            return Ok(None);
        };
        let plan = repo::rollback::prepare(&view, target, limits).map_err(|error| match error {
            repo::rollback::Failure::Repository(e) => e,
            _ => Error::Corrupt("community rollback target"),
        })?;
        Ok(Some(self.commit(plan)?))
    }
    pub fn view(&self) -> Result<View<Snapshot<'_>>, Error> {
        let policy = self.writer.lock().map_err(|_| backend_lock())?;
        self.view_locked(&policy)
    }
    pub fn read_config(&self) -> &ReadConfig {
        &self.config
    }
    pub fn hyperchain_reader<O>(
        &self,
        identity: &Identity,
        profile: Arc<repo::hyperchain::Profile<O>>,
        config: repo::hyperchain::Config,
    ) -> Result<repo::hyperchain::Reader<Snapshot<'_>, O>, Error> {
        repo::hyperchain::reader(self.view()?, identity, profile, config)
    }
    pub fn gc_events(&self) -> gc::events::Reader {
        self.gc_events.reader()
    }
    pub fn gc_event_snapshot(&self) -> Result<(View<Snapshot<'_>>, gc::events::Cursor), Error> {
        let policy = self.writer.lock().map_err(|_| backend_lock())?;
        let view = self.view_locked(&policy)?;
        let (info, cursor) = self.gc_events.reader().snapshot();
        if info.closed || info.state != view.retention()? {
            return Err(Error::Backend("GC event source requires reopen".into()));
        }
        Ok((view, cursor))
    }
    pub fn events(&self) -> events::Reader {
        self.events.reader()
    }
    // Commit and snapshot both take writer -> event-source locks. A consumer
    // can reconcile this pinned view and then replay strictly after its cursor.
    pub fn event_snapshot(&self) -> Result<(View<Snapshot<'_>>, events::Cursor), Error> {
        let policy = self.writer.lock().map_err(|_| backend_lock())?;
        let view = self.view_locked(&policy)?;
        let reader = self.events.reader();
        let info = reader.info();
        if info.closed || info.status != view.status() {
            return Err(Error::Backend("commit event source requires reopen".into()));
        }
        Ok((view, reader.cursor()))
    }
    fn view_locked(&self, policy: &resilience::Snapshot) -> Result<View<Snapshot<'_>>, Error> {
        View::load_with_config(
            Snapshot {
                snapshot: Arc::new(self.db.snapshot()),
                source_id: self.source_id,
                policy: *policy,
            },
            self.config.clone(),
        )
    }
    pub fn open_with_resilience(
        path: impl AsRef<Path>,
        identity: Identity,
        read: ReadConfig,
        policy: resilience::Config,
    ) -> Result<Self, Error> {
        let db = Self::open_with_config(path, identity, read)?;
        db.update_resilience(resilience::Event::Start, policy)?;
        Ok(db)
    }
    // Config is an explicit snapshot of external configuration. A worker Start
    // retains runtime state; reopening the database starts a fresh lifecycle.
    pub fn update_resilience(
        &self,
        event: resilience::Event,
        config: resilience::Config,
    ) -> Result<resilience::Snapshot, Error> {
        self.update_resilience_checked(event, config, || Ok(()))
    }
    fn update_resilience_checked(
        &self,
        event: resilience::Event,
        config: resilience::Config,
        check: impl FnOnce() -> Result<(), Error>,
    ) -> Result<resilience::Snapshot, Error> {
        self.update_resilience_owned(event, config, None, check)
    }
    fn update_resilience_owned(
        &self,
        event: resilience::Event,
        config: resilience::Config,
        owner: Option<&Arc<policy::Inner>>,
        check: impl FnOnce() -> Result<(), Error>,
    ) -> Result<resilience::Snapshot, Error> {
        let mut policy = self.writer.lock().map_err(|_| backend_lock())?;
        self.authorize_policy(owner)?;
        self.ensure_policy_recovered()?;
        if event != resilience::Event::Start
            && owner.is_some_and(|o| !o.ready.load(Ordering::Acquire))
        {
            return Err(Error::PolicyClosed);
        }
        self.policy_operation(|| {
            let view = self.view_locked(&policy)?;
            let (state, ensure) = policy.state.transition(event, config);
            let old = view.finalized_height()?;
            let new = if let (Some(depth), Some(tip)) = (ensure, view.status().tip) {
                resilience::finalized_at(view.require_block(tip)?.header().common().height, depth)
                    .or(old)
            } else {
                old
            };
            if policy.state != state || old != new {
                let generation = policy
                    .generation
                    .checked_add(1)
                    .ok_or(Error::ResourceLimit)?;
                check()?;
                if new != old {
                    let mut batch = WriteBatch::default();
                    batch.put(
                        repo::FINALIZED,
                        repo::encode_finalized(new.expect("positive finalized height"))?,
                    );
                    // An engine error can have an uncertain durable outcome. Old
                    // plans must be invalidated even when the write returns Err.
                    policy.generation = generation;
                    self.write_policy(batch)?;
                }
                *policy = resilience::Snapshot { generation, state };
            }
            if let Some(owner) = owner {
                owner.ready.store(true, Ordering::Release);
            }
            Ok(*policy)
        })
    }
    pub fn clear_finalized_height(&self) -> Result<(), Error> {
        self.clear_finalized_owned(None)
    }
    fn clear_finalized_owned(&self, owner: Option<&Arc<policy::Inner>>) -> Result<(), Error> {
        let mut policy = self.writer.lock().map_err(|_| backend_lock())?;
        self.authorize_policy(owner)?;
        self.ensure_policy_recovered()?;
        self.policy_operation(|| {
            if self.view_locked(&policy)?.finalized_height()?.is_some() {
                let generation = policy
                    .generation
                    .checked_add(1)
                    .ok_or(Error::ResourceLimit)?;
                let mut batch = WriteBatch::default();
                batch.delete(repo::FINALIZED);
                policy.generation = generation;
                self.write_policy(batch)?;
            }
            Ok(())
        })
    }
    pub fn commit(&self, update: Update) -> Result<Committed, Error> {
        self.commit_checked(update, || Ok(()))
    }
    fn commit_checked(
        &self,
        update: Update,
        check: impl FnMut() -> Result<(), Error>,
    ) -> Result<Committed, Error> {
        self.commit_extra(update, None, check)
    }
    fn commit_extra(
        &self,
        update: Update,
        extra: Option<(&[u8], &[u8])>,
        mut check: impl FnMut() -> Result<(), Error>,
    ) -> Result<Committed, Error> {
        let mut guard = self
            .writer
            .lock()
            .map_err(|_| Error::Backend("poisoned chain writer".into()))?;
        self.ensure_policy_recovered()?;
        if !self.policy_ready() {
            return Err(Error::PolicyClosed);
        }
        if update.source_id() != self.source_id || update.identity() != &self.identity {
            return Err(Error::Identity);
        }
        if update.policy_generation() != guard.generation {
            return Err(Error::Conflict);
        }
        let current = Status::decode(
            &self
                .db
                .get(repo::STATUS)
                .map_err(backend)?
                .ok_or(Error::Corrupt("missing status"))?,
        )?;
        if current != update.expected() {
            return Err(Error::Conflict);
        }
        let pool_writes = self.pool_chain_writes(update.change(), update.writes())?;
        let receipt =
            stratum::payouts::retention::on_insert(self, &self.view_locked(&guard)?, &update)?;
        let extra_bytes = extra
            .map_or(Some(0), |(k, v)| k.len().checked_add(v.len()))
            .and_then(|n| {
                n.checked_add(
                    receipt
                        .as_ref()
                        .map_or(0, |raw| stratum::payouts::retention::KEY.len() + raw.len()),
                )
            })
            .ok_or(Error::ResourceLimit)?;
        let reserved_bytes = pool::write_bytes(&pool_writes)?
            .checked_add(extra_bytes)
            .ok_or(Error::ResourceLimit)?;
        let total = pool::write_bytes(update.writes())?
            .checked_add(reserved_bytes)
            .ok_or(Error::ResourceLimit)?;
        if total > update.commit_bytes_limit() {
            return Err(Error::ResourceLimit);
        }
        let mut batch = WriteBatch::default();
        for (k, v) in update.writes().iter().chain(pool_writes.iter()) {
            check()?;
            match v {
                Some(b) => batch.put(k, b),
                None => batch.delete(k),
            }
        }
        let gc_progress = self.gc_barrier(&update, &mut batch, reserved_bytes)?;
        if let Some(raw) = receipt {
            batch.put(stratum::payouts::retention::KEY, raw);
        }
        if let Some((key, value)) = extra {
            batch.put(key, value);
        }
        check()?;
        let publication = self.events.prepare(&update);
        let result = self.write_commit(batch);
        self.wake_gc();
        self.wake_pool();
        if let Err(error) = result {
            self.events.fail(events::Failure::UncertainWrite);
            self.gc_events.fail(gc::events::Failure::UncertainWrite);
            return Err(error);
        }
        if let Some((prior, next)) = gc_progress {
            self.gc_events.advance(
                &prior,
                &next,
                Status {
                    revision: update.change().revision,
                    tip: Some(update.change().new_tip),
                },
            );
        }
        self.events.publish(&update, publication);
        self.observe_commit(&update);
        self.gc_after_commit(&mut guard, &update);
        Ok(Committed { update })
    }
    fn observe_commit(&self, update: &Update) {
        use ae_chain::{
            instrumentation::{Event, Gauge, Value},
            publication::{Kind, Origin},
        };
        let context = update.publication();
        let Some(block) = context.block else {
            return;
        };
        // The native mining interval listens to key block_created only, not
        // micro_block_created. Feed after acknowledged commit even if the
        // bounded publication ring could not retain this notification.
        if context.origin == Origin::Created && block.kind == Kind::Key {
            self.instrumentation.event(Event::BlockCreated);
        }
        if matches!(
            context.origin,
            Origin::Created | Origin::Received | Origin::Synced
        ) && update.change().old_tip != Some(update.change().new_tip)
        {
            self.instrumentation.event(Event::TopChanged);
            self.instrumentation
                .event(Event::Gauge(Gauge::Height, Value::Integer(block.height)));
            if update.identity().consensus == ae_protocol::ConsensusType::Pow
                && let Some(info) = update.key_info()
            {
                self.instrumentation
                    .event(Event::Gauge(Gauge::KeyInfo, Value::Integer(info.into())));
            }
        }
    }
    fn write_commit(&self, batch: WriteBatch) -> Result<(), Error> {
        #[cfg(test)]
        let failure = self.event_write_failure.swap(0, Ordering::Relaxed);
        #[cfg(test)]
        if failure == 1 {
            return Err(Error::Backend("injected unacknowledged write".into()));
        }
        self.db
            .write_opt(batch, &write_options())
            .map_err(backend)?;
        #[cfg(test)]
        if failure == 2 {
            return Err(Error::Backend("injected acknowledgment loss".into()));
        }
        Ok(())
    }
}
// A receipt is available only after RocksDB acknowledges the synchronous WAL
// batch. Subscribers may resume using the persistent revision event stream.
#[derive(Debug)]
pub struct Committed {
    update: Update,
}
impl Committed {
    pub fn update(&self) -> &Update {
        &self.update
    }
    pub fn change(&self) -> &repo::Change {
        self.update.change()
    }
}
impl NodeReader for Snapshot<'_> {
    fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        let b = self
            .snapshot
            .get(repo::key(repo::NODES, h.0))
            .map_err(|e| ae_trie::Error::Backend(e.to_string()))?;
        if b.as_ref().is_some_and(|b| blake2b_256(b) != *h) {
            return Err(ae_trie::Error::HashMismatch(*h));
        }
        Ok(b)
    }
}
impl Read for Snapshot<'_> {
    fn visit_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: usize,
        visit: &mut repo::Visitor<'_>,
    ) -> Result<(), Error> {
        for (count, pair) in self
            .snapshot
            .iterator(IteratorMode::From(start, Direction::Forward))
            .enumerate()
        {
            let (k, v) = pair.map_err(backend)?;
            if k.as_ref() >= end {
                break;
            }
            if count >= limit {
                return Err(Error::ResourceLimit);
            }
            visit(&k, &v)?;
        }
        Ok(())
    }
    fn range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<repo::Entries, Error> {
        let mut out = vec![];
        for pair in self
            .snapshot
            .iterator(IteratorMode::From(start, Direction::Forward))
        {
            let (k, v) = pair.map_err(backend)?;
            if k.as_ref() >= end {
                break;
            }
            if out.len() >= limit {
                return Err(Error::ResourceLimit);
            }
            out.push((k.to_vec(), v.to_vec()));
        }
        Ok(out)
    }
    fn source_id(&self) -> u64 {
        self.source_id
    }
    fn resilience(&self) -> resilience::Snapshot {
        self.policy
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.snapshot.get(key).map_err(backend)
    }
    fn get_bounded(&self, key: &[u8], bytes: usize) -> Result<Option<Vec<u8>>, Error> {
        self.snapshot
            .get_pinned(key)
            .map_err(backend)?
            .map(|value| {
                if value.len() > bytes {
                    return Err(Error::ResourceLimit);
                }
                Ok(value.to_vec())
            })
            .transpose()
    }
    fn prefix(&self, prefix: &[u8], limit: usize) -> Result<repo::Entries, Error> {
        let mut out = vec![];
        for pair in self
            .snapshot
            .iterator(IteratorMode::From(prefix, Direction::Forward))
        {
            let (k, v) = pair.map_err(backend)?;
            if !k.starts_with(prefix) {
                break;
            }
            if out.len() >= limit {
                return Err(Error::ResourceLimit);
            }
            out.push((k.to_vec(), v.to_vec()));
        }
        Ok(out)
    }
}
fn backend_lock() -> Error {
    Error::Backend("poisoned chain writer".into())
}

#[cfg(test)]
mod tests;
