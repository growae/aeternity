// An offline, stored-hash maintenance owner. No runtime or network services.
use super::{Options, bootstrap, configuration};
use ae_chain::{block::Block, repository as repo};
use ae_codec::api::{self, ApiType};
use ae_types::Hash256;
use std::{fmt, path::PathBuf, sync::Arc};

mod facts;
pub use facts::Limits as FactsLimits;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Preflight,
    CommitUncertain,
    PostCommitVerification,
}
impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preflight => "preflight",
            Self::CommitUncertain => "commit_uncertain",
            Self::PostCommitVerification => "post_commit_verification",
        }
    }
}
#[derive(Debug)]
pub struct Failure {
    phase: Phase,
    detail: String,
}
impl Failure {
    fn at(phase: Phase, detail: impl fmt::Debug) -> Self {
        let mut detail = format!("{detail:?}");
        if detail.len() > 8192 {
            let end = (0..=8192)
                .rev()
                .find(|n| detail.is_char_boundary(*n))
                .unwrap();
            detail.truncate(end);
        }
        Self { phase, detail }
    }
    pub fn phase(&self) -> Phase {
        self.phase
    }
    pub fn detail(&self) -> &str {
        &self.detail
    }
}
impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "repair {}: {}", self.phase.as_str(), self.detail)
    }
}
impl std::error::Error for Failure {}
pub(super) fn preflight(error: impl fmt::Debug) -> Failure {
    Failure::at(Phase::Preflight, error)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target {
    hash: Hash256,
    micro: bool,
}
impl Target {
    pub fn parse(text: &str) -> Result<Self, Failure> {
        if text.len() > 128 {
            return Err(preflight("block hash length"));
        }
        let (kind, micro) = if text.starts_with("kh_") {
            (ApiType::KeyBlockHash, false)
        } else if text.starts_with("mh_") {
            (ApiType::MicroBlockHash, true)
        } else {
            return Err(preflight("expected kh_ or mh_ block hash"));
        };
        let bytes = api::decode_as(kind, text).map_err(preflight)?;
        let hash = Hash256(
            bytes
                .try_into()
                .map_err(|_| preflight("block hash length"))?,
        );
        Ok(Self { hash, micro })
    }
    pub fn hash(self) -> Hash256 {
        self.hash
    }
    pub fn encoded(self) -> String {
        api::encode(
            if self.micro {
                ApiType::MicroBlockHash
            } else {
                ApiType::KeyBlockHash
            },
            &self.hash.0,
        )
    }
}

#[derive(Clone, Default)]
pub struct Limits {
    pub repair: repo::repair::Limits,
    pub hyperchain: bootstrap::configured::hyperchain::Limits,
    pub facts: FactsLimits,
}

pub struct Prepared {
    configured: bootstrap::configured::Prepared,
    identity: repo::Identity,
    database: PathBuf,
    read: repo::ReadConfig,
    target: Target,
    limits: Limits,
    recipe: Recipe,
}
enum Recipe {
    Pow(ae_chain::key::Rules),
    Hyperchain {
        config: Box<repo::HyperchainConfig<ae_vm_fate::maps::order::Otp26>>,
        facts: facts::Facts,
    },
}
impl Prepared {
    #[allow(clippy::too_many_arguments)]
    pub fn load(
        configuration: &configuration::Configuration,
        context: Arc<configuration::resolution::Context>,
        specification: &configuration::execution::Specification,
        options: Options,
        target: Target,
        parent_facts: Option<PathBuf>,
        limits: Limits,
    ) -> Result<Self, Failure> {
        if !options.cwd.is_absolute() {
            return Err(preflight("absolute working directory required"));
        }
        let snapshot = configuration.capture(context).map_err(preflight)?;
        let resolved = snapshot.resolved();
        if bootstrap::configured::persistence(&resolved).map_err(preflight)?
            != bootstrap::Persistence::Disk
        {
            return Err(preflight("repair requires persistent storage"));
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
        .map_err(preflight)?;
        Self::from_configured(
            configured,
            options.cwd.join(options.database),
            options.storage.read,
            target,
            parent_facts.map(|p| options.cwd.join(p)),
            limits,
        )
    }
    // Embedders may retain the exact initial trees and execution resources used
    // at genesis. This still starts no owners or services.
    pub fn from_configured(
        configured: bootstrap::configured::Prepared,
        database: PathBuf,
        mut read: repo::ReadConfig,
        target: Target,
        parent_facts: Option<PathBuf>,
        limits: Limits,
    ) -> Result<Self, Failure> {
        if !database.is_absolute() {
            return Err(preflight("absolute database path required"));
        }
        if !configured.persistent() {
            return Err(preflight("repair requires persistent storage"));
        }
        if parent_facts.as_ref().is_some_and(|p| !p.is_absolute()) {
            return Err(preflight("absolute parent facts path required"));
        }
        let identity = configured.identity().map_err(preflight)?;
        if !bootstrap::supports_runtime_schedule(configured.genesis().settings()) {
            return Err(preflight("unsupported consensus schedule"));
        }
        read.mode = identity.header_mode();
        let recipe = if identity.consensus == ae_protocol::ConsensusType::Pos {
            let config = configured
                .hyperchain_config(limits.hyperchain.clone())
                .map_err(preflight)?;
            let parent = configured
                .genesis()
                .settings()
                .consensus()
                .genesis()
                .hyperchain()
                .map_err(preflight)?;
            let path = parent_facts.ok_or_else(|| preflight("HC parent facts required"))?;
            let facts = facts::Facts::load(&path, &identity, target, &parent, limits.facts)?;
            Recipe::Hyperchain {
                config: Box::new(config),
                facts,
            }
        } else {
            if parent_facts.is_some() {
                return Err(preflight("parent facts require HC consensus"));
            }
            Recipe::Pow(
                configured
                    .pow_rules(
                        configured.genesis().settings().micro_cycle_ms(),
                        Default::default(),
                    )
                    .map_err(preflight)?,
            )
        };
        Ok(Self {
            configured,
            identity,
            database,
            read,
            target,
            limits,
            recipe,
        })
    }
    pub fn identity(&self) -> &repo::Identity {
        &self.identity
    }
    pub fn target(&self) -> Target {
        self.target
    }
    pub fn run(self) -> Result<ae_storage::repair::Receipt, Failure> {
        let backend = self
            .configured
            .logical_backend()
            .disk_profile()
            .ok_or_else(|| preflight("repair requires persistent storage"))?;
        let mut maintenance = ae_storage::maintenance::Maintenance::open_with_backend(
            &self.database,
            self.identity,
            self.read,
            backend,
        )
        .map_err(preflight)?;
        let plan = {
            let view = maintenance.view().map_err(preflight)?;
            let block = view.require_block(self.target.hash).map_err(preflight)?;
            if matches!(block, Block::Micro(_)) != self.target.micro {
                return Err(preflight("stored block hash kind mismatch"));
            }
            match &self.recipe {
                Recipe::Pow(rules) => {
                    self.configured
                        .execution()
                        .execution()
                        .with_config(|config| {
                            repo::repair::prepare(
                                &view,
                                self.target.hash,
                                config,
                                rules,
                                self.limits.repair,
                            )
                            .map_err(preflight)
                        })?
                }
                Recipe::Hyperchain { config, facts } => {
                    let host = facts.capture(&view)?;
                    repo::repair::hyperchain::prepare(
                        &view,
                        self.target.hash,
                        config,
                        &host,
                        self.limits.repair,
                    )
                    .map_err(preflight)?
                }
            }
        };
        let expected = plan.record_after().clone();
        let receipt = match maintenance.commit_repair(plan) {
            Ok(receipt) => receipt,
            Err(error) => {
                return Err(Failure::at(
                    if maintenance.recovery_required() {
                        Phase::CommitUncertain
                    } else {
                        Phase::Preflight
                    },
                    error,
                ));
            }
        };
        let verify = || -> Result<(), repo::Error> {
            let view = maintenance.view()?;
            if view.require_record(self.target.hash)? != expected || view.status() != receipt.status
            {
                return Err(repo::Error::Corrupt("repair acknowledgment binding"));
            }
            let mut cursor = ae_trie::scan::Cursor::new(
                expected.roots.array().into_iter().flatten(),
                self.limits.repair.closure,
            )
            .map_err(repo::Error::Trie)?;
            while !cursor.is_complete() {
                cursor = cursor
                    .page(view.source(), self.limits.repair.closure_page)
                    .map_err(repo::Error::Trie)?
                    .next;
            }
            Ok(())
        };
        verify().map_err(|e| Failure::at(Phase::PostCommitVerification, e))?;
        maintenance
            .finish(self.limits.repair.closure, self.limits.repair.closure_page)
            .map_err(|e| Failure::at(Phase::PostCommitVerification, e))?;
        Ok(receipt)
    }
}
