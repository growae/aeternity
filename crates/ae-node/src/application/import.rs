use super::{Error, Options, bootstrap, configuration};
use ae_chain::{
    admission,
    block::Block,
    interchange,
    key::Rules,
    repository::{Identity, ledger},
};
use ae_protocol::ConsensusAlgorithm;
use ae_storage::replay::{Archive, Failure, Phase, PreparedChunk, Progress, Replay};
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, Copy, Default)]
pub struct Limits {
    pub archive: interchange::Limits,
    pub scan: ae_trie::scan::Limits,
    pub page: ae_trie::scan::PageLimits,
}

// This owner fixes configuration and checks the source before touching the
// destination. It starts no keys, miners, listeners or runtime services.
pub struct Prepared {
    archive: Archive,
    configured: bootstrap::configured::Prepared,
    database: PathBuf,
    identity: Identity,
    rules: Rules,
    storage: bootstrap::Config,
    limits: Limits,
}
pub struct Import {
    archive: Archive,
    configured: bootstrap::configured::Prepared,
    replay: Replay,
    rules: Rules,
    ledger: ledger::Limits,
    limits: Limits,
    chunk: Option<(u64, PreparedChunk)>,
}

impl Prepared {
    pub fn load(
        configuration: &configuration::Configuration,
        context: std::sync::Arc<configuration::resolution::Context>,
        specification: &configuration::execution::Specification,
        options: Options,
        archive: impl AsRef<Path>,
        limits: Limits,
    ) -> Result<Self, Error> {
        if !options.cwd.is_absolute() {
            return Err(Error::at(
                "import working directory",
                "absolute path required",
            ));
        }
        let source = options
            .cwd
            .join(archive)
            .canonicalize()
            .map_err(|e| Error::at("import source", e))?;
        let database = destination(&options.cwd.join(&options.database))
            .map_err(|e| Error::at("import destination", e))?;
        if source.starts_with(&database) || database.starts_with(&source) {
            return Err(Error::at(
                "import destination",
                "source and destination overlap",
            ));
        }
        let archive =
            Archive::open(source, limits.archive).map_err(|e| Error::at("import archive", e))?;
        let snapshot = configuration
            .capture(context)
            .map_err(|e| Error::at("configuration capture", e))?;
        let resolved = snapshot.resolved();
        if bootstrap::configured::persistence(&resolved)
            .map_err(|e| Error::at("storage configuration", e))?
            != bootstrap::Persistence::Disk
        {
            return Err(Error::at(
                "import destination",
                "persistent storage required",
            ));
        }
        let initial = ae_state::Trees {
            accounts: Default::default(),
            contracts: Default::default(),
            calls: Default::default(),
            channels: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        let configured = bootstrap::configured::Prepared::load(
            &resolved,
            options.network.as_deref(),
            &options.cwd,
            &initial,
            specification,
            options.execution,
            &6_000_000.into(),
            Default::default(),
            Default::default(),
        )
        .map_err(|e| Error::at("genesis and execution", e))?;
        let genesis = configured.genesis();
        let settings = genesis.settings();
        let identity = settings
            .identity(
                genesis.trees().roots().hash(),
                configured.execution().fingerprint(),
            )
            .map_err(|e| Error::at("import identity", e))?;
        // The replay archive currently carries the selected PoW chain only.
        // Hyperchain requires its independently verified parent/epoch inputs.
        if identity.consensus_schedule().iter().any(|(_, algorithm)| {
            !matches!(
                algorithm,
                ConsensusAlgorithm::Cuckoo | ConsensusAlgorithm::OnDemand
            )
        }) {
            return Err(Error::at("import consensus", "unsupported replay schedule"));
        }
        if archive.manifest().network != identity.network
            || archive.manifest().genesis != identity.genesis
        {
            return Err(Error::at(
                "import identity",
                "archive network or genesis mismatch",
            ));
        }
        let mut rules = Rules::new(
            admission::PowRules {
                edge_bits: settings.cuckoo_edge_bits(),
                now_ms: 0,
                micro_cycle_ms: settings.micro_cycle_ms(),
                configured_gas_limit: num_bigint::BigInt::from_bytes_be(
                    num_bigint::Sign::Plus,
                    configured.execution().effective_gas_limit().as_bytes(),
                ),
                body_limits: Default::default(),
            },
            identity.genesis,
        );
        rules.checkpoints = configured.auxiliary().whitelist().checkpoints();
        rules.custom_forks = configured.custom_forks().clone();
        rules.preset_forks = configured.preset_forks().clone();
        rules.expected_mine_rate = settings.retarget_rate();
        let mut storage = options.storage;
        storage.persistence = bootstrap::Persistence::Disk;
        storage.read.mode = identity.header_mode();
        Ok(Self {
            archive,
            configured,
            database,
            identity,
            rules,
            storage,
            limits,
        })
    }
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    pub fn manifest(&self) -> &interchange::Manifest {
        self.archive.manifest()
    }
    pub fn start(self) -> Result<Import, Error> {
        let backend = self
            .configured
            .logical_backend()
            .disk_profile()
            .ok_or_else(|| Error::at("import destination", "persistent storage required"))?;
        let replay = Replay::open_with_backend(
            self.database,
            self.identity,
            self.archive.manifest().clone(),
            self.storage.read,
            self.limits.archive,
            self.storage.recovery,
            backend,
        )
        .map_err(|e| Error::at("import database", e))?;
        Ok(Import {
            archive: self.archive,
            configured: self.configured,
            replay,
            rules: self.rules,
            ledger: self.storage.genesis,
            limits: self.limits,
            chunk: None,
        })
    }
}

impl Import {
    pub fn manifest(&self) -> &interchange::Manifest {
        self.archive.manifest()
    }
    pub fn progress(&self) -> &Progress {
        self.replay.progress()
    }
    // Each committed block and its resume position are one durable batch.
    // Interruptions between steps cannot publish a partially verified import.
    pub fn step(&mut self, blocks: usize, now_ms: u64) -> Result<Progress, Error> {
        if blocks == 0 {
            return Err(Error::at("import batch", "positive block limit required"));
        }
        match self.replay.progress().phase {
            Phase::Replay => {
                let index = self.replay.progress().chunk;
                if self.chunk.as_ref().is_none_or(|(i, _)| *i != index) {
                    let index_usize =
                        usize::try_from(index).map_err(|e| Error::at("import chunk index", e))?;
                    let bytes = self
                        .archive
                        .chunk(index_usize)
                        .map_err(|e| Error::at("import chunk", e))?;
                    let prepared = self
                        .replay
                        .prepare_chunk(&bytes)
                        .map_err(|e| Error::at("import chunk", e))?;
                    self.chunk = Some((index, prepared));
                }
                self.rules.admission.now_ms = now_ms;
                let genesis = self.configured.genesis();
                let header = genesis
                    .settings()
                    .genesis_header(genesis.trees().roots().hash());
                let rules = &self.rules;
                let limits = self.ledger;
                let progress = self
                    .configured
                    .execution()
                    .execution()
                    .with_config(|config| {
                        self.replay.apply_prepared(
                            &self.chunk.as_ref().expect("loaded chunk").1,
                            blocks,
                            |view, block| {
                                if view.status().tip.is_none() {
                                    if block != &Block::Key(header.clone()) {
                                        return Err(Failure::Validation(
                                            "configured genesis mismatch".into(),
                                        ));
                                    }
                                    ledger::bootstrap(
                                        view,
                                        genesis.settings().profile(),
                                        &header,
                                        genesis.trees(),
                                        limits,
                                    )
                                } else {
                                    ledger::prepare(view, block, config, rules, limits)
                                }
                                .map_err(|e| Failure::Validation(format!("{e:?}")))
                            },
                        )
                    })
                    .map_err(|e| Error::at("import execution", e))?;
                if progress.chunk != index || progress.phase != Phase::Replay {
                    self.chunk = None;
                }
                Ok(progress)
            }
            Phase::Verify => self
                .replay
                .verify_step(self.limits.scan, self.limits.page)
                .map_err(|e| Error::at("import state verification", e)),
            Phase::Complete => Ok(self.replay.progress().clone()),
        }
    }
    pub fn finish(self) -> Result<ae_storage::Database, Error> {
        self.replay
            .into_database()
            .map_err(|e| Error::at("import completion", e))
    }
}

// Resolve existing ancestors before appending a new destination. This also
// detects an archive reached through a symlink or a path containing '..'.
fn destination(path: &Path) -> std::io::Result<PathBuf> {
    let mut resolved = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                resolved.pop();
            }
            Component::CurDir => (),
            other => resolved.push(other.as_os_str()),
        }
        match resolved.canonicalize() {
            Ok(path) => resolved = path,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
    }
    Ok(resolved)
}
