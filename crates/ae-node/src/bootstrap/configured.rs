// One immutable startup assembly keeps the executed VM configuration paired
// with the identity written to storage. No worker or network is started here.
use super::{Config, Opened, Persistence, genesis};
use crate::configuration::{
    auxiliary,
    chain::Settings,
    consensus::Kind,
    currency, execution, forks, presets,
    resolution::{Mode, Resolved},
};
use ae_state::Trees;
use ae_types::{Hash256, Unsigned};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

mod access;
pub use access::{DatabaseAccess, RequestedAccess};
mod backend;
pub use backend::LogicalBackend;
pub mod hyperchain;
pub mod pow;

#[derive(Debug)]
pub enum Error {
    Binding,
    Resolution(crate::configuration::resolution::Error),
    Chain(crate::configuration::chain::Error),
    Auxiliary(auxiliary::Error),
    Forks(presets::Error),
    Execution(execution::Error),
    Genesis(genesis::Error),
}
#[derive(Clone)]
pub struct Prepared {
    open_files: Option<std::num::NonZeroU32>,
    access: DatabaseAccess,
    dry_run: std::sync::Arc<crate::dry_run_worker::pipeline::configuration::Settings>,
    cwd: PathBuf,
    mode: Mode,
    genesis: genesis::Prepared,
    execution: execution::Bound,
    auxiliary: auxiliary::Loaded,
    forks: forks::Loaded,
    currency: Result<std::sync::Arc<currency::Plan>, currency::Error>,
    gas_reporting: Result<
        std::sync::Arc<crate::configuration::http::GasReporting>,
        crate::configuration::resolution::Error,
    >,
    http_cache: std::sync::Arc<crate::configuration::http::cache::Policy>,
    dry_run_gas_limit:
        Result<std::sync::Arc<serde_json::Value>, crate::configuration::resolution::Error>,
}
pub struct Open {
    access: DatabaseAccess,
    dry_run: std::sync::Arc<crate::dry_run_worker::pipeline::configuration::Settings>,
    cwd: PathBuf,
    mode: Mode,
    chain: Opened,
    execution: execution::Bound,
    auxiliary: auxiliary::Loaded,
    forks: forks::Loaded,
    currency: Result<std::sync::Arc<currency::Plan>, currency::Error>,
    gas_reporting: Result<
        std::sync::Arc<crate::configuration::http::GasReporting>,
        crate::configuration::resolution::Error,
    >,
    http_cache: std::sync::Arc<crate::configuration::http::cache::Policy>,
    dry_run_gas_limit:
        Result<std::sync::Arc<serde_json::Value>, crate::configuration::resolution::Error>,
}
// Borrowed pure recipe shared by runtime and offline maintenance assembly.
pub(super) struct Recipe<'a> {
    settings: &'a Settings,
    identity: ae_chain::repository::Identity,
    execution: &'a execution::Bound,
    auxiliary: &'a auxiliary::Loaded,
    forks: &'a forks::Loaded,
}
impl Prepared {
    pub fn database_access(&self) -> DatabaseAccess {
        self.access
    }
    pub fn logical_backend(&self) -> LogicalBackend {
        self.access.backend
    }
    pub(crate) fn disk_options(&self) -> Option<ae_storage::DiskOptions> {
        Some(ae_storage::DiskOptions {
            backend: self.logical_backend().disk_profile()?,
            max_open_files: self.open_files,
        })
    }
    pub(crate) fn persistent(&self) -> bool {
        self.access.backend.persistence() == Persistence::Disk
    }
    pub fn identity(&self) -> Result<ae_chain::repository::Identity, Error> {
        self.genesis
            .settings()
            .identity(
                self.genesis.trees().roots().hash(),
                self.execution.fingerprint(),
            )
            .map_err(Error::Chain)
    }
    fn recipe(&self) -> Result<Recipe<'_>, Error> {
        Ok(Recipe {
            settings: self.genesis.settings(),
            identity: self.identity()?,
            execution: &self.execution,
            auxiliary: &self.auxiliary,
            forks: &self.forks,
        })
    }
}
impl Open {
    fn recipe(&self) -> Recipe<'_> {
        Recipe {
            settings: self.chain.settings(),
            identity: self.chain.identity().clone(),
            execution: &self.execution,
            auxiliary: &self.auxiliary,
            forks: &self.forks,
        }
    }
}
impl Prepared {
    #[allow(clippy::too_many_arguments)]
    pub fn load(
        resolved: &Resolved<'_>,
        network: Option<&[u8]>,
        cwd: &Path,
        initial: &Trees,
        specification: &execution::Specification,
        resources: execution::Resources,
        gas_limit: &Unsigned,
        preset_limits: presets::Limits,
        auxiliary_limits: auxiliary::Limits,
    ) -> Result<Self, Error> {
        let settings = Settings::resolve(resolved, network).map_err(Error::Chain)?;
        let gas_limit =
            block_gas_limit(resolved, &settings, gas_limit).map_err(Error::Execution)?;
        // Metadata resolution failures belong to the request boundary. They
        // must not prevent a chain from opening or change its durable identity.
        let currency = currency::Plan::resolve(resolved, settings.profile().network_id(), cwd)
            .map(std::sync::Arc::new);
        let dry_run_gas_limit = crate::configuration::http::external_dry_run_gas_limit(resolved)
            .map(std::sync::Arc::new);
        let gas_reporting =
            crate::configuration::http::GasReporting::resolve(resolved).map(std::sync::Arc::new);
        let auxiliary = auxiliary::Loaded::configured(resolved, &settings, cwd, auxiliary_limits)
            .map_err(Error::Auxiliary)?;
        let consensus = if settings.consensus().genesis().kind() == Kind::Hyperchain {
            ae_protocol::ConsensusType::Pos
        } else {
            ae_protocol::ConsensusType::Pow
        };
        let forks =
            forks::Loaded::load(resolved, &settings, cwd, preset_limits).map_err(Error::Forks)?;
        let execution = execution::Bound::build_with_name_auction_timeout(
            specification,
            &auxiliary,
            settings.profile(),
            consensus,
            &gas_limit,
            resources,
            execution::name_claim_bid_timeout(resolved).map_err(Error::Execution)?,
        )
        .map_err(Error::Execution)?
        .with_forks(&forks);
        let genesis = genesis::Prepared::load_at(
            resolved,
            network,
            cwd,
            initial,
            execution.execution(),
            execution.fingerprint(),
            execution.effective_gas_limit(),
            preset_limits,
        )
        .map_err(Error::Genesis)?;
        Ok(Self {
            open_files: resolved.database_open_files(),
            access: DatabaseAccess::resolve(resolved).map_err(Error::Resolution)?,
            dry_run: std::sync::Arc::new(
                crate::dry_run_worker::pipeline::configuration::Settings::from_snapshot(
                    resolved.snapshot(),
                    specification.word_bytes(),
                )
                .map_err(Error::Resolution)?,
            ),
            cwd: cwd.into(),
            mode: resolved.mode().map_err(Error::Resolution)?,
            genesis,
            execution,
            auxiliary,
            forks,
            currency,
            gas_reporting,
            http_cache: std::sync::Arc::new(crate::configuration::http::cache::Policy::resolve(
                resolved,
            )),
            dry_run_gas_limit,
        })
    }
    pub(crate) fn set_application_mode(
        &mut self,
        target: crate::configuration::resolution::ApplicationMode,
    ) {
        use crate::configuration::resolution::ApplicationMode;
        self.mode = Mode {
            maintenance: target == ApplicationMode::Maintenance,
            offline: target == ApplicationMode::Offline,
            development: target == ApplicationMode::Development,
        };
    }
    pub fn genesis(&self) -> &genesis::Prepared {
        &self.genesis
    }
    pub fn execution(&self) -> &execution::Bound {
        &self.execution
    }
    pub fn preset_forks(&self) -> &ae_chain::forks::PresetForks {
        self.forks.presets()
    }
    pub fn custom_forks(&self) -> &ae_chain::forks::CustomForks {
        self.forks.allocations()
    }
    pub fn auxiliary(&self) -> &auxiliary::Loaded {
        &self.auxiliary
    }
    pub fn open(self, path: impl AsRef<Path>, config: Config) -> Result<Open, Error> {
        let path = self.cwd.join(path);
        let chain = super::Opened::open_configured(
            path,
            self.genesis.settings().clone(),
            self.genesis.trees(),
            self.execution.fingerprint(),
            config,
            self.disk_options(),
        )
        .map_err(|e| Error::Genesis(genesis::Error::Database(e)))?;
        Ok(self.with_chain(chain))
    }
    pub(crate) fn check_binding(&self, chain: &Opened) -> Result<(), Error> {
        // Stored identity does not include every configured consensus choice.
        // Compare the complete checked settings, including HC parameters,
        // retarget timing, microblock cycle and Cuckoo graph size as well.
        let identity = self
            .genesis
            .settings()
            .identity(
                self.genesis.trees().roots().hash(),
                self.execution.fingerprint(),
            )
            .map_err(Error::Chain)?;
        if &identity != chain.identity()
            || self.genesis.settings() != chain.settings()
            || self.access.backend.disk_profile() != chain.database().disk_backend()
        {
            return Err(Error::Binding);
        }
        Ok(())
    }
    pub(crate) fn rebind(self, chain: &Opened) -> Result<Open, Error> {
        self.check_binding(chain)?;
        Ok(self.with_chain(chain.clone()))
    }
    fn with_chain(self, chain: Opened) -> Open {
        Open {
            access: self.access,
            dry_run: self.dry_run,
            cwd: self.cwd,
            mode: self.mode,
            chain,
            execution: self.execution,
            auxiliary: self.auxiliary,
            forks: self.forks,
            currency: self.currency,
            gas_reporting: self.gas_reporting,
            http_cache: self.http_cache,
            dry_run_gas_limit: self.dry_run_gas_limit,
        }
    }
}
pub(crate) fn persistence(
    resolved: &Resolved<'_>,
) -> Result<Persistence, crate::configuration::resolution::Error> {
    logical_backend(resolved).map(LogicalBackend::persistence)
}

pub(crate) const BLOCK_GAS_LIMIT: &str = "aecore.block_gas_limit";
pub(crate) const FIXED_BLOCK_GAS_LIMIT: &str = "aecore.block_gas_limit is fixed on this network";

// aec_governance:ensure_env/0 checks the raw application value before startup.
// The caller's fallback is an embedding default, not an operator override.
fn block_gas_limit(
    resolved: &Resolved<'_>,
    settings: &Settings,
    fallback: &Unsigned,
) -> Result<Unsigned, execution::Error> {
    use crate::configuration::application_input::Term;

    let invalid = execution::Error::Field(BLOCK_GAS_LIMIT);
    let configured = if let Some(value) = resolved.raw_application("aecore", "block_gas_limit") {
        value
            .as_number()
            .and_then(|n| n.as_str().parse::<num_bigint::BigUint>().ok())
    } else if let Some(term) = resolved
        .operator_environment()
        .and_then(|env| env.get("aecore", "block_gas_limit"))
    {
        match term {
            Term::Integer(value) => value.to_biguint(),
            _ => None,
        }
    } else {
        return Ok(fallback.clone());
    };
    let value = configured.ok_or_else(|| invalid.clone())?;
    if let Some(fixed) = settings.profile().fixed_block_gas_limit()
        && value != fixed.into()
    {
        return Err(execution::Error::Field(FIXED_BLOCK_GAS_LIMIT));
    }
    Unsigned::from_field_bytes(&value.to_bytes_be()).map_err(|_| invalid)
}

fn logical_backend(
    resolved: &Resolved<'_>,
) -> Result<LogicalBackend, crate::configuration::resolution::Error> {
    use crate::configuration::resolution::Error::Field;

    // aecore_env checks the backend once before applying chain.persist.
    // aec_db reads the raw application value, without setup expansion.
    let application = if let Some(value) = resolved.raw_application("aecore", "persist") {
        value.as_bool().ok_or(Field("aecore.persist"))?
    } else if let Some(term) = resolved
        .operator_environment()
        .and_then(|env| env.get("aecore", "persist"))
    {
        match term.atom() {
            Some("true") => true,
            Some("false") => false,
            _ => return Err(Field("aecore.persist")),
        }
    } else {
        true
    };
    let initial = application
        .then(|| LogicalBackend::disk(resolved))
        .transpose()?;
    let persist = match resolved.get(&["chain", "persist"])? {
        Some(value) => value.as_bool().ok_or(Field("chain.persist"))?,
        None => application,
    };
    match (persist, initial) {
        (false, _) => Ok(LogicalBackend::Memory),
        (true, Some(backend)) => Ok(backend),
        (true, None) => LogicalBackend::disk(resolved),
    }
}
impl Open {
    pub fn database_access(&self) -> DatabaseAccess {
        self.access
    }
    pub fn logical_backend(&self) -> LogicalBackend {
        LogicalBackend::from_database(self.chain.database())
    }
    pub(crate) fn dry_run(
        &self,
    ) -> &std::sync::Arc<crate::dry_run_worker::pipeline::configuration::Settings> {
        &self.dry_run
    }
    pub(crate) fn gas_reporting(
        &self,
    ) -> &Result<
        std::sync::Arc<crate::configuration::http::GasReporting>,
        crate::configuration::resolution::Error,
    > {
        &self.gas_reporting
    }
    pub(crate) fn http_cache(&self) -> &std::sync::Arc<crate::configuration::http::cache::Policy> {
        &self.http_cache
    }
    pub fn external_dry_run_gas_limit(
        &self,
    ) -> &Result<std::sync::Arc<serde_json::Value>, crate::configuration::resolution::Error> {
        &self.dry_run_gas_limit
    }
    pub(crate) fn currency(&self) -> &Result<std::sync::Arc<currency::Plan>, currency::Error> {
        &self.currency
    }
    pub fn startup_directory(&self) -> &Path {
        &self.cwd
    }
    pub fn mode(&self) -> Mode {
        self.mode
    }
    pub fn chain(&self) -> &Opened {
        &self.chain
    }
    pub fn execution(&self) -> &execution::Bound {
        &self.execution
    }
    pub fn preset_forks(&self) -> &ae_chain::forks::PresetForks {
        self.forks.presets()
    }
    pub fn custom_forks(&self) -> &ae_chain::forks::CustomForks {
        self.forks.allocations()
    }
    pub fn auxiliary(&self) -> &auxiliary::Loaded {
        &self.auxiliary
    }
    pub fn checkpoints(&self) -> BTreeMap<u64, Hash256> {
        self.auxiliary.whitelist().checkpoints()
    }
}
