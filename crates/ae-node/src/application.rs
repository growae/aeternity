// Application assembly owns the immutable configuration used by every service.
// Embedding callers may still use the lower-level runtime APIs independently.
use crate::{
    bootstrap,
    configuration::{
        self, Configuration,
        execution::Specification,
        resolution::{ApplicationMode, Context, Snapshot},
    },
    http, runtime,
};
use std::{path::PathBuf, sync::Arc};

pub mod command;
pub mod import;
mod plan;
mod production;
pub mod repair;
mod storage;
pub use plan::{Plan, Rebind, Rollback, RollbackError, RollbackReceipt};
pub use storage::Storage;

// aecore.app.src selects aehttp for active, nosync and dev, never basic alone.
fn runs_http(mode: ApplicationMode) -> bool {
    mode != ApplicationMode::Maintenance
}

#[derive(Debug)]
pub struct Error {
    pub phase: &'static str,
    detail: String,
    hint: Option<&'static str>,
}
impl Error {
    fn at(phase: &'static str, error: impl std::fmt::Debug) -> Self {
        Self {
            phase,
            detail: format!("{error:?}"),
            hint: None,
        }
    }
    fn genesis(error: bootstrap::configured::Error) -> Self {
        use bootstrap::configured::Error::Execution;
        use configuration::execution::Error::Field;

        let mut failure = Self::at("genesis and execution", &error);
        // Give operators the rule without printing arbitrary configuration
        // values, paths or the rest of the execution profile.
        failure.hint = match error {
            Execution(Field(bootstrap::configured::FIXED_BLOCK_GAS_LIMIT)) => Some(
                "aecore.block_gas_limit is fixed on this network. Remove the override or set it to the integer 6000000.",
            ),
            Execution(Field(bootstrap::configured::BLOCK_GAS_LIMIT)) => Some(
                "Set aecore.block_gas_limit to a nonnegative integer. Mainnet and UAT require 6000000 or no override.",
            ),
            _ => None,
        };
        failure
    }
    fn database(error: bootstrap::configured::Error) -> Self {
        let mut failure = Self::at("database", &error);
        if let bootstrap::configured::Error::Genesis(bootstrap::genesis::Error::Database(
            bootstrap::Error::Repository(cause),
        )) = error
        {
            failure.hint = match cause {
                ae_chain::repository::Error::IncompleteImport => Some(
                    "Archive import is incomplete. Resume with `import --archive <directory>` using the same archive, database and configuration.",
                ),
                // The RocksDB C binding passes Status::ToString through as text.
                // Match the NoSpace subcode only, never a filename in its context.
                ae_chain::repository::Error::Backend(message)
                    if message
                        .strip_prefix("IO error: No space left on device")
                        .is_some_and(|rest| rest.is_empty() || rest.starts_with(": ")) =>
                {
                    Some(
                        "Database storage is full. Free space on the database volume and restart the node.",
                    )
                }
                ae_chain::repository::Error::Identity => Some(
                    "Database identity check failed. Check the database path, network, genesis and execution profile. Use a separate data directory for a different chain or profile.",
                ),
                _ => None,
            };
        }
        failure
    }
    pub fn detail(&self) -> &str {
        &self.detail
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "node startup failed during {}", self.phase)?;
        if let Some(hint) = self.hint {
            write!(f, ". {hint}")?;
        }
        Ok(())
    }
}
impl std::error::Error for Error {}

#[derive(Clone)]
pub struct Options {
    pub cwd: PathBuf,
    pub database: PathBuf,
    pub network: Option<Vec<u8>>,
    pub execution: configuration::execution::Resources,
    pub storage: bootstrap::Config,
    pub preparation: runtime::Preparation,
    pub miner_directories: ae_sync::chain::pow::configuration::Directories,
    pub stratum_rewards: Option<configuration::stratum::Rewards>,
    pub http: http::ConfiguredLimits,
    pub dry_run: http::DryRunConfig,
    pub plugin_environment: std::collections::BTreeMap<String, String>,
    pub plugin_limits: crate::plugins::Limits,
    /// Optional explicit CPU acquisition. Without a provider, an operator CPU
    /// declaration samples local unavailability; packaged mempool defaults stay
    /// unchanged. Planning never invokes a factory or acquires host CPU state.
    pub cpu_sampler: Option<ae_sync::tx_pool_feedback::CpuConfig>,
    /// Explicit Rust ad_hoc providers for captured metrics_probes modules.
    pub metric_probes: Arc<dyn configuration::metrics::probes::Provider>,
}
impl Options {
    pub fn new(cwd: PathBuf, database: PathBuf, dry_run: http::DryRunConfig) -> Self {
        Self {
            cwd,
            database,
            dry_run,
            network: None,
            execution: Default::default(),
            storage: Default::default(),
            preparation: Default::default(),
            miner_directories: Default::default(),
            stratum_rewards: None,
            http: Default::default(),
            plugin_environment: Default::default(),
            plugin_limits: Default::default(),
            cpu_sampler: None,
            metric_probes: Arc::new(configuration::metrics::probes::Builtin::default()),
        }
    }
}
enum PublicationBinding {
    Immediate(configuration::updates::publication::Permit),
    ServiceInputs(configuration::updates::publication::Permit),
    Reload(configuration::updates::publication::Permit),
}
impl PublicationBinding {
    fn permit(&self) -> configuration::updates::publication::Permit {
        match self {
            Self::Immediate(p) | Self::ServiceInputs(p) | Self::Reload(p) => p.clone(),
        }
    }
    fn pending(
        &self,
        transition: &configuration::updates::Transition,
        recovery: bool,
    ) -> Result<(), Error> {
        if let Self::Reload(permit) = self {
            transition
                .publication_pending(permit, recovery)
                .map_err(|e| Error::at("monitor publication binding", e))?;
        }
        Ok(())
    }
    fn ready(&self, transition: &configuration::updates::Transition) -> Result<(), Error> {
        if let Self::Reload(permit) = self {
            transition
                .publication_ready(permit)
                .map_err(|e| Error::at("monitor publication readiness", e))?;
        }
        Ok(())
    }
}
pub struct Prepared {
    publication: PublicationBinding,
    cache_inputs: Option<(Configuration, Arc<Context>)>,
    node: runtime::Prepared,
    storage: Storage,
    settings: runtime::Settings,
    http: http::ConfiguredLimits,
    dry_run: http::DryRunConfig,
    plugins: crate::plugins::Plan,
    plugin_logging: Option<crate::operational_log::Handle>,
    cpu_logging: Option<crate::operational_log::Handle>,
    candidate_warning: Option<&'static str>,
}
impl Prepared {
    pub fn load(
        configuration: &Configuration,
        context: Arc<Context>,
        specification: &Specification,
        options: Options,
    ) -> Result<Self, Error> {
        Plan::load(configuration, context, specification, options)?.open()
    }
    pub fn configured(&self) -> &bootstrap::configured::Open {
        self.node.configured()
    }
    pub fn storage(&self) -> &Storage {
        &self.storage
    }
    pub fn take_candidate_warning(&mut self) -> Option<&'static str> {
        self.candidate_warning.take()
    }
    pub fn configure_development_logging(
        &mut self,
        logging: Option<crate::operational_log::Handle>,
    ) {
        self.node.configure_development_logging(logging);
    }
    pub fn configure_monitor_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        self.node.configure_monitor_logging(logging);
    }
    pub fn configure_channel_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        self.node.configure_channel_logging(logging);
    }
    pub fn configure_gc_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        let observer = match &mut self.settings {
            runtime::Settings::Cuckoo(s) | runtime::Settings::OnDemandAutomatic(s) => {
                &mut s.config.connections.observer
            }
            runtime::Settings::OnDemand(s) => &mut s.config.connections.observer,
            runtime::Settings::Hyperchain(s) => &mut s.config.connections.observer,
        };
        observer.gc_log = logging.map(|log| log.gc_output());
    }
    pub fn configure_sync_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        let connections = match &mut self.settings {
            runtime::Settings::Cuckoo(s) | runtime::Settings::OnDemandAutomatic(s) => {
                &mut s.config.connections
            }
            runtime::Settings::OnDemand(s) => &mut s.config.connections,
            runtime::Settings::Hyperchain(s) => &mut s.config.connections,
        };
        connections.importer.orphan_log = logging.as_ref().map(|log| log.orphan_output());
        connections.observer.sync_log = logging.map(|log| log.sync_output());
    }
    pub fn configure_peer_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        let observer = match &mut self.settings {
            runtime::Settings::Cuckoo(s) | runtime::Settings::OnDemandAutomatic(s) => {
                &mut s.config.connections.observer
            }
            runtime::Settings::OnDemand(s) => &mut s.config.connections.observer,
            runtime::Settings::Hyperchain(s) => &mut s.config.connections.observer,
        };
        observer.peer_log = logging.map(|log| log.peer_output());
    }
    /// Bind diagnostics before launch; no source is constructed or read here.
    /// Repeated binding replaces this pending binding without nesting factories.
    pub fn configure_cpu_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        self.cpu_logging = logging;
    }
    pub fn configure_plugin_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        self.plugin_logging = logging;
    }
    pub fn configure_metric_probe_provider(
        &mut self,
        provider: Arc<dyn configuration::metrics::probes::Provider>,
    ) -> Result<(), Error> {
        self.node
            .configure_metric_probe_provider(provider)
            .map_err(|e| Error::at("metrics provider configuration", e))
    }
    pub fn configure_metrics_output(
        &mut self,
        output: Option<Box<dyn ae_sync::observe::pipeline::Log>>,
    ) -> Result<(), Error> {
        self.node
            .configure_metrics_output(output)
            .map_err(|error| Error::at("metrics output binding", error))
    }
    pub fn launch(mut self) -> Result<Running, Error> {
        if let Some(log) = self.cpu_logging.take() {
            let feedback = match &mut self.settings {
                runtime::Settings::Cuckoo(s) | runtime::Settings::OnDemandAutomatic(s) => {
                    &mut s.config.workers.tx_pool_push
                }
                runtime::Settings::OnDemand(s) => &mut s.config.workers.tx_pool_push,
                runtime::Settings::Hyperchain(s) => &mut s.config.workers.tx_pool_push,
            };
            if let Some(cpu) = feedback.as_mut().and_then(|config| config.cpu.as_mut()) {
                cpu.factory = log.cpu_factory(cpu.factory.clone());
            }
        }
        let node = self
            .node
            .launch_with_monitor_publication(
                self.settings,
                || Ok(Default::default()),
                self.publication.permit(),
                Some(self.storage.monitoring()),
            )
            .map_err(|e| {
                let phase = match &e.error {
                    runtime::Error::Pow(error)
                        if **error == crate::pow::Error::BeneficiaryNotConfigured =>
                    {
                        "autostart: beneficiary not configured"
                    }
                    _ => "runtime launch",
                };
                Error::at(phase, e.error)
            })?;
        // A staged replacement has not published its service inputs yet. New
        // channel admission uses its captured configuration until service
        // startup and cache installation succeed, then follows live updates.
        node.handle()
            .channel_live_policy(self.cache_inputs.is_none());
        let plugins = crate::plugins::Owner::prepare(
            self.plugins,
            self.storage.configuration(),
            self.publication.permit(),
            node.handle(),
            self.plugin_logging,
        )
        .map_err(|e| Error::at("plugin owner", e))?;
        Ok(Running {
            services_started: false,
            plugins,
            publication: self.publication,
            cache_inputs: self.cache_inputs,
            node,
            storage: self.storage,
            http: self.http,
            dry_run: Some(self.dry_run),
        })
    }
}
pub struct Running {
    // Maintenance completes the same activation barrier without a listener.
    services_started: bool,
    publication: PublicationBinding,
    cache_inputs: Option<(Configuration, Arc<Context>)>,
    node: runtime::Running,
    storage: Storage,
    http: http::ConfiguredLimits,
    dry_run: Option<http::DryRunConfig>,
    plugins: crate::plugins::Owner,
}
impl Running {
    // Capture the ready worker before publication, then observe that same
    // worker after its queued depth callback. A lost/failed worker is an error
    // requiring the caller's joined recovery; accepted publication is retained.
    pub async fn apply_reload(
        &self,
        previous: &Plan,
        candidate: &Plan,
        transition: &mut configuration::updates::Transition,
    ) -> Result<(), Error> {
        let client = self.configuration_client()?;
        transition
            .check_owner(&self.storage.configuration())
            .map_err(|e| Error::at("configuration binding", e))?;
        self.publication.pending(transition, false)?;
        candidate.publish_reload(previous, transition)?;
        self.settle_client(client).await?;
        self.publication.ready(transition)
    }
    /// A mode change publishes readiness without installing file settings
    /// or replacing the application's live cache and policy revisions.
    pub async fn settle_mode(
        &self,
        transition: &configuration::updates::Transition,
    ) -> Result<(), Error> {
        transition
            .check_owner(&self.storage.configuration())
            .map_err(|e| Error::at("configuration binding", e))?;
        self.publication.pending(transition, false)?;
        self.settle_configuration().await?;
        self.publication.ready(transition)
    }
    pub async fn recover_reload(
        &self,
        transition: &mut configuration::updates::Transition,
    ) -> Result<(), Error> {
        let client = self.configuration_client()?;
        transition
            .check_owner(&self.storage.configuration())
            .map_err(|e| Error::at("configuration binding", e))?;
        self.publication.pending(transition, true)?;
        transition
            .recover()
            .map_err(|e| Error::at("configuration recovery", e))?;
        self.settle_client(client).await?;
        self.publication.ready(transition)
    }
    pub async fn settle_configuration(&self) -> Result<(), Error> {
        self.settle_client(self.configuration_client()?).await
    }
    fn configuration_client(&self) -> Result<ae_sync::resilience::Client, Error> {
        let handle = self.handle();
        if !self.services_started
            || !handle.status().ready
            || (runs_http(handle.mode()) && handle.http().is_none())
        {
            return Err(Error::at("configuration notification", "runtime not ready"));
        }
        let binding = handle
            .worker_bindings()
            .and_then(|b| b.resilience)
            .ok_or_else(|| Error::at("configuration notification", "worker unavailable"))?;
        binding
            .current()
            .ok_or_else(|| Error::at("configuration notification", "worker unavailable"))
    }
    async fn settle_client(&self, client: ae_sync::resilience::Client) -> Result<(), Error> {
        client
            .snapshot()
            .map_err(|e| Error::at("configuration notification", e))?
            .await
            .map_err(|e| Error::at("configuration notification", e))?;
        if !self.handle().status().ready {
            return Err(Error::at(
                "configuration notification",
                "runtime no longer ready",
            ));
        }
        Ok(())
    }
    pub fn storage(&self) -> &Storage {
        &self.storage
    }
    pub fn handle(&self) -> runtime::Handle {
        self.node.handle()
    }
    // The caller retains this owner while awaiting startup. Cancelling this
    // future does not detach ownership; shutdown still joins every service.
    pub async fn start_http(&mut self) -> Result<Vec<http::Handle>, Error> {
        let mut handle = self.handle();
        while !handle.status().ready {
            let status = handle.status();
            if !status.running || status.failure.is_some() {
                return Err(Error::at("runtime readiness", status.failure));
            }
            handle
                .changed()
                .await
                .map_err(|e| Error::at("runtime readiness", e))?;
        }
        // Maintenance has no HTTP or channel WebSocket owner. The generation
        // must still publish service inputs and activate its live policies.
        let listeners = if runs_http(handle.mode()) {
            self.node
                .listen_configured_http(self.http.clone(), self.dry_run.clone())
                .await
                .map_err(|e| Error::at("HTTP bind", e))?
        } else {
            Vec::new()
        };
        if let Some((configuration, context)) = &self.cache_inputs {
            self.storage
                .install_service_inputs(configuration.clone(), context.clone())?;
            // A failed installation must remain pending if readiness is retried.
            self.cache_inputs = None;
        }
        self.node.handle().channel_live_policy(true);
        if let PublicationBinding::ServiceInputs(permit) = &self.publication {
            permit
                .activate_service_inputs()
                .map_err(|e| Error::at("monitor publication activation", e))?;
        }
        self.services_started = true;
        Ok(listeners)
    }
    pub fn plugins(&self) -> crate::plugins::Handle {
        self.plugins.handle()
    }
    pub async fn shutdown(self) -> Result<runtime::Exit, Error> {
        // The plugin owner retains cleanup if this future is cancelled. A
        // plugin error must still join core owners before it is reported.
        let plugins = self.plugins.shutdown().await;
        let node = self.node.shutdown().await;
        let exit = node.map_err(|e| Error::at("joined shutdown", e))?;
        plugins.map_err(|e| Error::at("plugin shutdown", e))?;
        Ok(exit)
    }
}

#[cfg(test)]
#[test]
fn genesis_guidance_only_names_recognized_gas_settings() {
    use bootstrap::configured::Error::Execution;
    use configuration::execution::Error::Field;

    let message = |name| Error::genesis(Execution(Field(name))).to_string();
    assert!(message("aecore.block_gas_limit").contains("nonnegative integer"));
    assert!(message("aecore.block_gas_limit is fixed on this network").contains("6000000"));
    assert_eq!(
        message("unrelated profile field"),
        "node startup failed during genesis and execution"
    );
}

#[cfg(test)]
#[test]
fn database_startup_guidance_distinguishes_identity_and_incomplete_import() {
    use ae_chain::repository::Error as Cause;
    let startup = |cause| {
        Error::database(bootstrap::configured::Error::Genesis(
            bootstrap::genesis::Error::Database(bootstrap::Error::Repository(cause)),
        ))
    };
    let identity = startup(Cause::Identity);
    assert!(identity.detail().contains("Identity"));
    let message = identity.to_string();
    assert!(message.contains("Database identity check failed"));
    assert!(message.contains("execution profile"));
    assert!(!message.contains("--archive"));
    let incomplete = startup(Cause::IncompleteImport).to_string();
    assert!(incomplete.contains("Archive import is incomplete."));
    assert!(incomplete.contains("import --archive <directory>"));
    assert!(!incomplete.contains("identity"));
    for detail in [
        "IO error: No space left on device",
        "IO error: No space left on device: While appending to file: /private/database",
    ] {
        let failure = startup(Cause::Backend(detail.into()));
        assert!(failure.detail().contains(detail));
        assert_eq!(
            failure.to_string(),
            "node startup failed during database. Database storage is full. Free space on the database volume and restart the node."
        );
    }
    for detail in [
        "IO error: While opening a file: /private/No space left on device",
        "IO error: No space left on device suffix",
        "Corruption: No space left on device",
    ] {
        assert_eq!(
            startup(Cause::Backend(detail.into())).to_string(),
            "node startup failed during database"
        );
    }
    let other = startup(Cause::Corrupt("private detail"));
    assert_eq!(other.to_string(), "node startup failed during database");
    assert!(other.detail().contains("private detail"));
}
