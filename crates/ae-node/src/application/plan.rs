use super::*;

#[cfg(test)]
mod regulators;
mod rollback;
pub use rollback::{Rollback, RollbackError, RollbackReceipt};

// A staged assembly retains actual decoded genesis and execution resources.
// Opening it never rereads the profile, allocation or historical override files.
// It does not reserve storage, bind services or promise activation will succeed.
#[derive(Clone)]
pub struct Plan {
    bootstrap: bootstrap::configured::Prepared,
    assembly: Assembly,
}
#[derive(Clone)]
struct Assembly {
    configuration: Configuration,
    snapshot: Snapshot,
    core: configuration::runtime::Core,
    quota: configuration::discovery::quota::Policy,
    height: configuration::discovery::height::Policy,
    interval: configuration::network::interval::Policy,
    peers: configuration::network::registry::Policy,
    connection: configuration::network::connection::Policy,
    stratum_directory: PathBuf,
    stratum_enabled: bool,
    options: Options,
    plugins: crate::plugins::Plan,
}

// Validated against one retained database. It owns both the captured candidate
// inputs and the storage binding, so activation cannot select another database.
// The caller must join and drop the previous runtime owners before activate().
pub struct Rebind {
    plan: Plan,
    storage: Storage,
    install_cache: bool,
    publication: PublicationBinding,
}
impl Rebind {
    pub fn activate(self) -> Result<Prepared, Error> {
        if let PublicationBinding::Reload(permit) = &self.publication {
            permit
                .check_binding()
                .map_err(|e| Error::at("monitor publication binding", e))?;
        }
        let open = self
            .plan
            .bootstrap
            .rebind(self.storage.opened())
            .map_err(|e| Error::at("database binding", e))?;
        let mut prepared = self
            .plan
            .assembly
            .finish(open, self.storage, self.install_cache)?;
        prepared.publication = self.publication;
        Ok(prepared)
    }
}

impl Plan {
    pub fn load(
        configuration: &Configuration,
        context: Arc<Context>,
        specification: &Specification,
        mut options: Options,
    ) -> Result<Self, Error> {
        if !options.cwd.is_absolute() {
            return Err(Error::at("working directory", "absolute path required"));
        }
        // Embedders can enter here directly. The CLI has already fixed the
        // root relative to the VM directory, which may differ from options.cwd.
        let context = configuration::logging::after_setup(context, &options.cwd)
            .map_err(|e| Error::at("logging configuration", e))?;
        let (configuration, plugins) = crate::plugins::Plan::prepare(
            configuration,
            context.clone(),
            options.cwd.clone(),
            std::mem::take(&mut options.plugin_environment),
            options.plugin_limits.clone(),
        )
        .map_err(|e| Error::at("plugin planning", e))?;
        let configuration =
            configuration::dev_mode::suggest_mining_defaults(&configuration, &context)
                .map_err(|e| Error::at("development mining suggestions", e))?;
        let snapshot = configuration
            .capture(context)
            .map_err(|e| Error::at("configuration capture", e))?;
        Self::from_snapshot(configuration, snapshot, specification, options, plugins)
    }
    fn from_snapshot(
        configuration: Configuration,
        snapshot: Snapshot,
        specification: &Specification,
        mut options: Options,
        plugins: crate::plugins::Plan,
    ) -> Result<Self, Error> {
        let resolved = snapshot.resolved();
        options.database = options.cwd.join(&options.database);
        check_database(&resolved, &options.database)?;
        configuration::logging::resolve(&resolved, &options.cwd)
            .map_err(|e| Error::at("logging configuration", e))?;
        let stratum_directory = options.cwd.join(
            resolved
                .data_directory("aestratum")
                .map_err(|e| Error::at("Stratum resource directory", e))?,
        );
        // Validate cached user values before opening storage. Resolve the payment
        // contract against the actual network once the genesis binding exists.
        let stratum_enabled =
            configuration::stratum::Plan::resolve(&resolved, b"", &stratum_directory)
                .map_err(|e| Error::at("Stratum configuration", e))?
                .is_some();
        // aehttp_app:check_env runs in every mode. Only an active aehttp
        // application reads the four HTTP and channel WebSocket listeners.
        let mode = resolved
            .mode()
            .map_err(|e| Error::at("application mode", e))?
            .application();
        Self::check_listeners(&resolved, &options, mode)?;
        configuration::channels::Plan::resolve(&resolved)
            .map_err(|e| Error::at("channel listener configuration", format!("{e:?}")))?;
        crate::channels::websocket::jobs::Owner::new(
            crate::channels::websocket::jobs::Policy::resolve(&resolved)
                .map_err(|e| Error::at("channel jobs policy", format!("{e:?}")))?,
            Default::default(),
        )
        .map_err(|e| Error::at("channel jobs limits", format!("{e:?}")))?;
        runtime::Settings::validate_ping_regulator(&resolved)
            .map_err(|e| Error::at("sync ping regulator", e))?;
        runtime::Settings::validate_sampler_timing(&resolved)
            .map_err(|e| Error::at("sampler timing configuration", e))?;
        runtime::Settings::validate_cpu_sampler(&resolved, options.cpu_sampler.as_ref())
            .map_err(|e| Error::at("CPU sampler configuration", format!("{e:?}")))?;
        let initial = ae_state::Trees {
            accounts: Default::default(),
            contracts: Default::default(),
            calls: Default::default(),
            channels: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        let core = configuration::runtime::Core::resolve(&resolved, &options.cwd)
            .map_err(|e| Error::at("core configuration", e))?;
        let quota = configuration::discovery::quota::Policy::resolve(&resolved)
            .map_err(|e| Error::at("gossip quota configuration", e))?;
        let height = configuration::discovery::height::Policy::resolve(&resolved)
            .map_err(|e| Error::at("discovery configuration", e))?;
        let interval = configuration::network::interval::Policy::resolve(&resolved)
            .map_err(|e| Error::at("pool interval configuration", e))?;
        let peers = configuration::network::registry::Policy::resolve(&resolved)
            .map_err(|e| Error::at("peer configuration", e))?;
        let connection = configuration::network::connection::Policy::resolve(&resolved)
            .map_err(|e| Error::at("connection configuration", e))?;
        let bootstrap = bootstrap::configured::Prepared::load(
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
        Ok(Self {
            bootstrap,
            assembly: Assembly {
                configuration,
                snapshot,
                core,
                quota,
                height,
                interval,
                peers,
                connection,
                stratum_directory,
                stratum_enabled,
                options,
                plugins,
            },
        })
    }

    fn check_listeners(
        resolved: &configuration::resolution::Resolved<'_>,
        options: &Options,
        mode: ApplicationMode,
    ) -> Result<(), Error> {
        if runs_http(mode) {
            configuration::http::startup::Startup::resolve(resolved)
                .map_err(|e| Error::at("HTTP configuration", e))?
                .configs(&options.http)
                .map_err(|e| Error::at("HTTP limits", e))?;
            configuration::http::startup::channel::Startup::resolve(resolved)
                .map_err(|e| Error::at("channel WebSocket configuration", e))?
                .config(&options.http)
                .map_err(|e| Error::at("channel WebSocket limits", e))?;
        } else {
            configuration::http::startup::groups(resolved)
                .map_err(|e| Error::at("HTTP configuration", e))?;
        }
        Ok(())
    }
    /// Change only the selected runtime role. Keep the original startup
    /// snapshot, genesis, execution profile and configured mode flags intact.
    pub fn with_application_mode(mut self, target: ApplicationMode) -> Result<Self, Error> {
        Self::check_listeners(
            &self.assembly.snapshot.resolved(),
            &self.assembly.options,
            target,
        )?;
        self.bootstrap.set_application_mode(target);
        Ok(self)
    }
    pub fn genesis(&self) -> &bootstrap::genesis::Prepared {
        self.bootstrap.genesis()
    }
    pub fn execution(&self) -> &configuration::execution::Bound {
        self.bootstrap.execution()
    }
    pub fn auxiliary(&self) -> &configuration::auxiliary::Loaded {
        self.bootstrap.auxiliary()
    }
    pub fn configuration(&self) -> &Snapshot {
        &self.assembly.snapshot
    }
    pub fn logging(
        &self,
    ) -> Result<crate::operational_log::Settings, configuration::logging::Error> {
        configuration::logging::resolve(
            &self.assembly.snapshot.resolved(),
            &self.assembly.options.cwd,
        )
    }
    pub fn database_access(&self) -> bootstrap::configured::DatabaseAccess {
        self.bootstrap.database_access()
    }
    pub fn logical_backend(&self) -> bootstrap::configured::LogicalBackend {
        self.bootstrap.logical_backend()
    }
    pub fn database(&self) -> &std::path::Path {
        &self.assembly.options.database
    }
    // Validate without taking any live service or storage ownership. Path
    // equality is lexical and conservative; aliases require an explicit restart.
    pub fn bind(self, storage: &Storage) -> Result<Rebind, Error> {
        self.check_storage(storage)?;
        if &self.assembly.core.pool != storage.initial_pool() {
            return Err(Error::at(
                "pool policy binding",
                "changed policy requires coordinated reload",
            ));
        }
        // Ordinary embedding reassembly cannot change the lifetime seed.
        storage
            .parent()
            .check(storage.database(), self.assembly.core.resilience())
            .map_err(|e| Error::at("policy binding", e))?;
        Ok(Rebind {
            plan: self,
            storage: storage.clone(),
            install_cache: true,
            publication: PublicationBinding::ServiceInputs(
                configuration::updates::publication::Permit::service_inputs(),
            ),
        })
    }
    // A coordinated reload defers cache/policy publication until readiness.
    // The guard belongs to this exact retained cache, not merely its filename.
    pub fn bind_reload(
        self,
        storage: &Storage,
        transition: &configuration::updates::Transition,
    ) -> Result<Rebind, Error> {
        self.check_storage(storage)?;
        transition
            .check_owner(&storage.configuration())
            .map_err(|e| Error::at("configuration binding", e))?;
        storage
            .parent()
            .check(storage.database(), storage.resilience().initial())
            .map_err(|e| Error::at("policy binding", e))?;
        let permit = transition
            .bind_publication(&storage.configuration())
            .map_err(|e| Error::at("monitor publication binding", e))?;
        Ok(Rebind {
            plan: self,
            storage: storage.clone(),
            install_cache: false,
            publication: PublicationBinding::Reload(permit),
        })
    }
    fn check_storage(&self, storage: &Storage) -> Result<(), Error> {
        if self.database() != storage.path() {
            return Err(Error::at("database binding", "database path changed"));
        }
        self.bootstrap
            .check_binding(storage.opened())
            .map_err(|e| Error::at("database binding", e))?;
        Ok(())
    }
    pub(super) fn publish_reload(
        &self,
        previous: &Plan,
        transition: &mut configuration::updates::Transition,
    ) -> Result<(), Error> {
        let before_monitoring =
            configuration::monitor::Policy::resolve(&previous.assembly.snapshot.resolved());
        let after_monitoring =
            configuration::monitor::Policy::resolve(&self.assembly.snapshot.resolved());
        let before_http =
            configuration::http::cache::Policy::resolve(&previous.assembly.snapshot.resolved());
        let after_http =
            configuration::http::cache::Policy::resolve(&self.assembly.snapshot.resolved());
        transition
            .install(
                self.assembly.configuration.clone(),
                self.assembly.snapshot.context(),
                configuration::updates::FilePolicies {
                    core: &previous.assembly.core,
                    quota: &previous.assembly.quota,
                    height: &previous.assembly.height,
                    interval: &previous.assembly.interval,
                    peers: &previous.assembly.peers,
                    connection: &previous.assembly.connection,
                    monitoring: &before_monitoring,
                    http_cache: &before_http,
                },
                configuration::updates::FilePolicies {
                    core: &self.assembly.core,
                    quota: &self.assembly.quota,
                    height: &self.assembly.height,
                    interval: &self.assembly.interval,
                    peers: &self.assembly.peers,
                    connection: &self.assembly.connection,
                    monitoring: &after_monitoring,
                    http_cache: &after_http,
                },
            )
            .map_err(|e| Error::at("configuration publication", e))
    }
    // Consume the staged trees on ordinary startup. Retaining a candidate for
    // later reuse is explicit: callers may clone it before opening.
    pub fn open(self) -> Result<Prepared, Error> {
        let Self {
            bootstrap,
            assembly,
        } = self;
        // A path can change after staging. Recheck native-format refusal at
        // activation, while leaving memory-only paths entirely untouched.
        check_database(&assembly.snapshot.resolved(), &assembly.options.database)?;
        let open = bootstrap
            .open(&assembly.options.database, assembly.options.storage.clone())
            .map_err(Error::database)?;
        let storage = Storage::new(
            open.chain(),
            assembly.options.database.clone(),
            assembly.core.resilience(),
            assembly.configuration.clone(),
            assembly.snapshot.context(),
        )?;
        assembly.finish(open, storage, false)
    }
}
impl Assembly {
    fn configure_regulators(
        settings: &mut runtime::Settings,
        resolved: &configuration::resolution::Resolved<'_>,
        cpu: Option<&ae_sync::tx_pool_feedback::CpuConfig>,
    ) -> Result<(), Error> {
        settings
            .configure_gossip_regulator(resolved)
            .map_err(|e| Error::at("gossip regulator", e))?;
        settings
            .configure_ping_regulator(resolved)
            .map_err(|e| Error::at("sync ping regulator", e))?;
        settings
            .configure_tasks_regulator(resolved)
            .map_err(|e| Error::at("sync tasks regulator", e))?;
        settings
            .configure_gc_regulator(resolved)
            .map_err(|e| Error::at("GC scan regulator", e))?;
        settings
            .configure_pool_sampler(resolved, cpu)
            .map_err(|e| Error::at("transaction pool sampler", e))?;
        Ok(())
    }

    fn finish(
        self,
        open: bootstrap::configured::Open,
        storage: Storage,
        rebind: bool,
    ) -> Result<Prepared, Error> {
        let Self {
            configuration,
            snapshot,
            core,
            quota: _,
            height: _,
            interval: _,
            peers: _,
            connection: _,
            stratum_directory,
            stratum_enabled,
            options,
            plugins,
        } = self;
        let resolved = snapshot.resolved();
        let mut node = runtime::Prepared::new(open, options.preparation)
            .map_err(|e| Error::at("consensus preparation", e.error))?;
        // The native dev role owns a separate aedevmode application. Lower-
        // level runtime embeddings omit that app unless explicitly configured.
        let mode = node.configured().mode().application();
        if mode == ApplicationMode::Development {
            node.configure_development_emitter()
                .map_err(|e| Error::at("development emitter configuration", e))?;
        }
        let stratum_enabled = stratum_enabled && mode == ApplicationMode::Normal;
        // Native conductor options precede mode-specific reward-key effects.
        // Instance configuration is consumed after mode setup in settings().
        let production = production::Plan::resolve(&resolved, node.family(), stratum_enabled)?;
        let stratum = if stratum_enabled {
            if node.family() != runtime::Family::Cuckoo {
                return Err(Error::at("Stratum consensus", "Cuckoo required"));
            }
            let prepared = configuration::stratum::Plan::resolve(
                &resolved,
                node.configured().chain().settings().profile().network_id(),
                &stratum_directory,
            )
            .map_err(|e| Error::at("Stratum configuration", e))?
            .expect("validated enabled section")
            .load_or_create()
            .map_err(|e| Error::at("Stratum reward keys", e))?;
            let prepared = if let Some(rewards) = options.stratum_rewards {
                prepared.with_rewards(rewards)
            } else {
                prepared
            };
            Some(
                crate::stratum::configured::Config::new(prepared)
                    .map_err(|e| Error::at("Stratum runtime configuration", e))?,
            )
        } else {
            None
        };
        let mut settings = production.settings(
            &resolved,
            &node,
            &options.miner_directories,
            core.cache_source(),
            stratum,
        )?;
        settings
            .apply_core(&core)
            .map_err(|e| Error::at("core services", e))?;
        settings.retain_resilience(storage.parent());
        Self::configure_regulators(&mut settings, &resolved, options.cpu_sampler.as_ref())?;
        settings
            .retain_gossip_configuration(Arc::new(storage.configuration()))
            .map_err(|e| Error::at("gossip configuration", e))?;
        node.configure_live_network(
            &resolved,
            &mut settings,
            ae_p2p::connection_policy::Reader::new(Arc::new(storage.configuration())),
        )
        .map_err(|e| Error::at("network configuration", e))?;
        node.configure_optional_network(&resolved, &mut settings)
            .map_err(|e| Error::at("optional network configuration", e))?;
        node.retain_http_configuration(storage.configuration());
        let analytics = ae_sync::analytics::Owner::configured(Arc::new(storage.configuration()));
        settings.retain_peer_configuration(Arc::new(
            storage
                .configuration()
                .analytics_peers(analytics.environment()),
        ));
        settings.retain_analytics_owner(analytics);
        node.configure_discovery(&resolved, &mut settings)
            .map_err(|e| Error::at("discovery configuration", e))?;
        settings.retain_gossip_quota(Arc::new(storage.configuration()));
        settings.retain_pool_interval(storage.configuration().pool_interval());
        node.retain_gossip_height(
            &mut settings,
            storage
                .configuration()
                .gossip_height()
                .map_err(|e| Error::at("gossip height configuration", format!("{e:?}")))?,
        );
        node.configure_metrics(&resolved, &mut settings)
            .map_err(|e| Error::at("metrics configuration", e))?;
        node.configure_metric_probe_provider(options.metric_probes.clone())
            .map_err(|e| Error::at("metrics provider configuration", e))?;
        Ok(Prepared {
            candidate_warning: production
                .candidate_warning(node.configured().chain().settings().micro_cycle_ms()),
            publication: PublicationBinding::Immediate(
                configuration::updates::publication::Permit::immediate(),
            ),
            cache_inputs: rebind.then(|| (configuration, snapshot.context())),
            node,
            storage,
            settings,
            http: options.http,
            dry_run: options.dry_run,
            plugins,
            plugin_logging: None,
            cpu_logging: None,
        })
    }
}

fn check_database(
    resolved: &configuration::resolution::Resolved<'_>,
    database: &std::path::Path,
) -> Result<(), Error> {
    if bootstrap::configured::persistence(resolved)
        .map_err(|e| Error::at("storage configuration", e))?
        == bootstrap::Persistence::Disk
    {
        for marker in ["schema.DAT", "mnesia"] {
            if database
                .join(marker)
                .try_exists()
                .map_err(|e| Error::at("database path", e))?
            {
                return Err(Error::at(
                    "database format",
                    "native Mnesia import required",
                ));
            }
        }
    }
    Ok(())
}
