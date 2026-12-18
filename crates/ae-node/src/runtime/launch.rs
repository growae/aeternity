use super::*;
use crate::configuration::updates::publication::Permit;
use crate::monitor::continuity::Parent;
use conductor::runtime::supervision;

pub struct Automatic {
    pub config: pow::Config,
    pub clocks: Arc<dyn group::Clocks>,
}
pub type Cuckoo = Automatic;
pub struct OnDemand {
    pub config: pow::Config<pow::Commands>,
    pub clock: Arc<dyn generator::Clock>,
}
pub struct Hyperchain {
    pub config: hyperchain::Config,
    pub runtime: conductor::Config,
    pub services: ae_sync::chain::hyperchain::configuration::Services,
    pub cache: ae_storage::pool::worker::CacheController,
    pub identity: hyperchain::Identity,
    pub clocks: Arc<dyn supervision::Factory + Sync>,
}
pub enum Settings {
    Cuckoo(Box<Cuckoo>),
    OnDemand(Box<OnDemand>),
    OnDemandAutomatic(Box<Automatic>),
    Hyperchain(Box<Hyperchain>),
}
impl Settings {
    pub fn family(&self) -> Family {
        match self {
            Self::Cuckoo(_) => Family::Cuckoo,
            Self::OnDemand(_) | Self::OnDemandAutomatic(_) => Family::OnDemand,
            Self::Hyperchain(_) => Family::Hyperchain,
        }
    }
}
pub struct StartError {
    pub error: Error,
    pub prepared: Prepared,
    pub settings: Settings,
}
impl std::fmt::Debug for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FamilyStartError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
struct Clocks(Arc<dyn supervision::Factory + Sync>);
impl supervision::Factory for Clocks {
    fn clock(&self, generation: u64) -> Result<Box<dyn conductor::runtime::Clock>, String> {
        self.0.clock(generation)
    }
}
enum Launch {
    Embedded,
    Application {
        permit: Permit,
        continuity: Option<Parent>,
    },
}
impl Prepared {
    pub fn launch<F>(self, settings: Settings, outputs: F) -> Result<Running, Box<StartError>>
    where
        F: FnMut() -> Result<observe::Outputs, observe::Error> + Send + 'static,
    {
        self.launch_inner(settings, outputs, Launch::Embedded)
    }
    pub(crate) fn launch_with_monitor_publication<F>(
        self,
        settings: Settings,
        outputs: F,
        permit: Permit,
        continuity: Option<Parent>,
    ) -> Result<Running, Box<StartError>>
    where
        F: FnMut() -> Result<observe::Outputs, observe::Error> + Send + 'static,
    {
        self.launch_inner(
            settings,
            outputs,
            Launch::Application { permit, continuity },
        )
    }
    fn launch_inner<F>(
        self,
        settings: Settings,
        outputs: F,
        launch: Launch,
    ) -> Result<Running, Box<StartError>>
    where
        F: FnMut() -> Result<observe::Outputs, observe::Error> + Send + 'static,
    {
        if self.family() != settings.family() {
            return Err(Box::new(StartError {
                error: Error::Family {
                    configured: self.family(),
                    requested: settings.family(),
                },
                prepared: self,
                settings,
            }));
        }
        let mode = self.configured().mode().application();
        // The application selects aemon via the active and nosync roles.
        // Embedded callers select the monitor directly through its settings.
        let (permit, continuity, selected) = match launch {
            Launch::Embedded => (Permit::immediate(), None, true),
            Launch::Application { permit, continuity } => (
                permit,
                continuity,
                matches!(mode, ApplicationMode::Normal | ApplicationMode::Offline),
            ),
        };
        let monitor = if selected {
            self.configured().dry_run().monitoring()
        } else {
            Ok(None)
        };
        let monitor_settings = match monitor {
            Ok(settings) => settings,
            Err(error) => {
                return Err(Box::new(StartError {
                    error: Error::MonitoringConfiguration(error),
                    prepared: self,
                    settings,
                }));
            }
        };
        let mut continuity = match continuity.map(|parent| parent.reserve()).transpose() {
            Ok(reservation) => reservation,
            Err(error) => {
                return Err(Box::new(StartError {
                    error: Error::Monitoring(error),
                    prepared: self,
                    settings,
                }));
            }
        };
        let monitoring = match monitor_settings
            .map(|monitor| {
                crate::monitor::Owner::prepare_with_publication(
                    monitor,
                    self.configured().chain().database().clone(),
                    permit.clone(),
                    continuity.take(),
                )
            })
            .transpose()
        {
            Ok(owner) => owner,
            Err(error) => {
                return Err(Box::new(StartError {
                    error: Error::Monitoring(error),
                    prepared: self,
                    settings,
                }));
            }
        };
        let development_config = self.3.clone();
        let development = match development_config
            .clone()
            .map(|config| {
                crate::dev_mode::Owner::prepare(
                    config,
                    self.configured().chain().database().clone(),
                    permit.clone(),
                )
            })
            .transpose()
        {
            Ok(owner) => owner,
            Err(error) => {
                return Err(Box::new(StartError {
                    error: Error::Development(error),
                    prepared: self,
                    settings,
                }));
            }
        };
        let metrics_config = self.1.clone();
        let monitoring_log = self.4.clone();
        let channel_log = self.5.clone();
        let mut channel_services = match self
            .configured()
            .dry_run()
            .channel_services(channel_log.as_ref().map(|log| log.channel_output()))
        {
            Ok(owner) => owner,
            Err(error) => {
                return Err(Box::new(StartError {
                    error: Error::Channels(error),
                    prepared: self,
                    settings,
                }));
            }
        };
        channel_services.set_configuration(self.2.clone());
        let information = Arc::new(Information {
            monitoring: monitoring.as_ref().map(crate::monitor::Owner::handle),
            monitoring_log: monitoring_log.clone(),
            development: development.as_ref().map(crate::dev_mode::Owner::handle),
            network: self.configured().chain().settings().profile().clone(),
            channel_services: channel_services.handle(),
            channel_registry: Arc::new(crate::channels::registry::Hub::default()),
            channel_authentication: Arc::new(crate::channels::authentication::Bound::capture(
                &self,
            )),
            channel_watches: Arc::new(crate::channels::watch::Bound::capture(&self)),
            channel_cache: Arc::new(crate::channels::cache::Hub::default()),
            configuration: self.2.clone(),
            peer_analytics_enabled: self.configured().dry_run().peer_analytics_enabled(),
            construction: http::construction::service::Bound::capture(&self),
            dry_run: Arc::new(http::dry_run::service::Bound::capture(&self)),
            gas_reporting: self.configured().gas_reporting().clone(),
            http_cache: self.configured().http_cache().clone(),
            http_specification: Default::default(),
            gas_cache: Arc::new(
                chain::query::gas_prices::Cache::new(Default::default())
                    .expect("default gas cache"),
            ),
            protocol_parameters: http::parameters::Bound::capture(&self),
            hyperchain_contracts: self.hyperchain().map(|p| p.execution().profile.contracts),
            block_gas_limit: self.configured().execution().effective_gas_limit().clone(),
            dry_run_gas_limit: self.configured().external_dry_run_gas_limit().clone(),
            currency: self.configured().currency().clone(),
            started: std::time::Instant::now(),
            build: ae_sync::peer::info::Metadata::current(),
            expected_mine_rate: self
                .configured()
                .chain()
                .settings()
                .mine_rate_input()
                .clone(),
            order: self.configured().execution().execution().with_config(|c| {
                c.fate
                    .as_ref()
                    .expect("configured FATE profile")
                    .order
                    .clone()
            }),
        });
        let prefix = match &settings {
            Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                &s.config.connections.observer.prefix
            }
            Settings::OnDemand(s) => &s.config.connections.observer.prefix,
            Settings::Hyperchain(s) => &s.config.connections.observer.prefix,
        }
        .clone();
        let mut application = match self
            .1
            .clone()
            .map(|s| metrics::Owner::prepare(s, prefix, self.configured().chain().database()))
            .transpose()
        {
            Ok(owner) => owner,
            Err(error) => {
                return Err(Box::new(StartError {
                    error: match error {
                        metrics::PrepareError::Output(error) => Error::Metrics(error),
                        metrics::PrepareError::Probes(error) => Error::MetricProbes(error),
                    },
                    prepared: self,
                    settings,
                }));
            }
        };
        let exporter = application.as_ref().map(|m| m.view().client);
        let mut outputs = outputs;
        let outputs = move || {
            let mut out = outputs()?;
            if let Some(client) = &exporter {
                if out.statsd.is_some() || out.metrics.is_some() {
                    return Err(observe::Error::Configuration);
                }
                out.metrics = Some(client.clone());
            }
            Ok(out)
        };
        let running = match (self.0, settings) {
            (PreparedInner::Pow(p), Settings::Cuckoo(s)) => {
                match pow::launch(*p, s.config.clone(), s.clocks.clone(), outputs) {
                    Ok(r) => RunningInner::Cuckoo(r),
                    Err(e) => {
                        return Err(Box::new(StartError {
                            error: Error::Pow(Box::new(e.error)),
                            prepared: Prepared(
                                PreparedInner::Pow(Box::new(e.prepared)),
                                metrics_config,
                                self.2,
                                development_config,
                                monitoring_log,
                                channel_log,
                            ),
                            settings: Settings::Cuckoo(s),
                        }));
                    }
                }
            }
            (PreparedInner::Pow(p), Settings::OnDemandAutomatic(s)) => {
                match pow::launch_on_demand(*p, s.config.clone(), s.clocks.clone(), outputs) {
                    Ok(r) => RunningInner::OnDemand(r),
                    Err(e) => {
                        return Err(Box::new(StartError {
                            error: Error::Pow(Box::new(e.error)),
                            prepared: Prepared(
                                PreparedInner::Pow(Box::new(e.prepared)),
                                metrics_config,
                                self.2,
                                development_config,
                                monitoring_log,
                                channel_log,
                            ),
                            settings: Settings::OnDemandAutomatic(s),
                        }));
                    }
                }
            }
            (PreparedInner::Pow(p), Settings::OnDemand(s)) => {
                match pow::launch_commands(*p, s.config.clone(), s.clock.clone(), outputs) {
                    Ok(r) => RunningInner::OnDemand(r),
                    Err(e) => {
                        return Err(Box::new(StartError {
                            error: Error::Pow(Box::new(e.error)),
                            prepared: Prepared(
                                PreparedInner::Pow(Box::new(e.prepared)),
                                metrics_config,
                                self.2,
                                development_config,
                                monitoring_log,
                                channel_log,
                            ),
                            settings: Settings::OnDemand(s),
                        }));
                    }
                }
            }
            (PreparedInner::Hyperchain(p), Settings::Hyperchain(s)) => {
                let Hyperchain {
                    config,
                    runtime,
                    services,
                    cache,
                    identity,
                    clocks,
                } = *s;
                let inputs = hyperchain::ConfiguredInputs {
                    prepared: *p,
                    runtime,
                    services,
                    cache,
                    identity,
                };
                match hyperchain::launch_configured_supervised(
                    inputs,
                    config.clone(),
                    Clocks(clocks.clone()),
                    outputs,
                ) {
                    Ok(r) => RunningInner::Hyperchain(r),
                    Err(e) => {
                        let hyperchain::ConfiguredInputs {
                            prepared,
                            runtime,
                            services,
                            cache,
                            identity,
                        } = e.inputs;
                        return Err(Box::new(StartError {
                            error: Error::Hyperchain(Box::new(e.error)),
                            prepared: Prepared(
                                PreparedInner::Hyperchain(Box::new(prepared)),
                                metrics_config,
                                self.2,
                                development_config,
                                monitoring_log,
                                channel_log,
                            ),
                            settings: Settings::Hyperchain(Box::new(Hyperchain {
                                config,
                                runtime,
                                services,
                                cache,
                                identity,
                                clocks,
                            })),
                        }));
                    }
                }
            }
            _ => unreachable!("checked family and prepared identity"),
        };
        channel_services.activate();
        let mut running = Running {
            development_owner: development,
            monitoring_owner: monitoring,
            channel_services_owner: channel_services,
            channel_registry_owner: crate::channels::registry::Owner(
                information.channel_registry.clone(),
            ),
            http_handle: tokio::sync::watch::channel(None).0,
            gas_cache_owner: http::gas::Owner(information.gas_cache.clone()),
            channel_cache_owner: crate::channels::cache::Owner(information.channel_cache.clone()),
            channel_watcher_owner: crate::channels::watcher::Owner(
                information.channel_watches.hub.clone(),
            ),
            mode,
            information,
            inner: running,
            metrics: None,
            http: None,
            notice_next: Arc::new(AtomicBool::new(false)),
        };
        let channel_parent = running.handle().without_http();
        running.channel_services_owner.bind(channel_parent);
        if let Some(application) = &mut application {
            application.bind(running.handle());
        }
        running.metrics = application;
        let development_parent = running.handle().without_http();
        if let Some(development) = &mut running.development_owner {
            development.bind(development_parent);
        }
        let monitor_parent = running.handle().without_http();
        if let Some(monitor) = &mut running.monitoring_owner {
            monitor.bind(monitor_parent);
        }
        if let Some(continuity) = continuity {
            // No monitoring thread exists. Only a successfully launched
            // disabled runtime resets retained observation custody.
            continuity.disabled();
        }
        Ok(running)
    }
}
