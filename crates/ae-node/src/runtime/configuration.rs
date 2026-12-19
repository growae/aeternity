use std::sync::Arc;
mod sync_ping;
mod tx_pool_push;

use super::{Prepared, Settings};
use crate::configuration::{
    resolution::Resolved,
    runtime::{Core, Error},
};
use ae_sync::{keys, runtime::workers};

fn keys(core: &Core, target: &mut Option<keys::Config>) {
    let mut settings = core.keys.clone();
    if let Some(old) = target {
        settings.requests = old.requests;
    }
    *target = Some(settings);
}
fn gc(core: &Core, target: &mut Option<workers::GarbageCollection>) {
    target.get_or_insert_default().policy = core.gc;
}
fn pool(core: &Core, target: &mut ae_storage::pool::Config) {
    // Consensus and resource limits are independent of operational pool policy.
    target.policy = core.pool.clone();
    target.failures = core.failures.clone();
}
fn resilience(core: &Core, target: &mut Option<ae_sync::resilience::Config>) {
    target.get_or_insert_default().initial = core.resilience;
}
fn pow<P>(core: &Core, target: &mut crate::pow::Config<P>) -> Result<(), Error> {
    // Validate before changing any caller-owned settings.
    ae_mempool::gossip::Cache::new(1, target.cache_limit).map_err(Error::Cache)?;
    target.cache_source = Some(core.cache_source());
    keys(core, &mut target.workers.keys);
    gc(core, &mut target.workers.gc);
    pool(core, &mut target.workers.pool);
    resilience(core, &mut target.workers.resilience);
    target.connections.sync.resilience = core.resilience;
    Ok(())
}
// This is the Rust root's acquisition choice, not an inference about an
// Erlang release boot graph. Raw os_mon flags do not construct a service.
enum CpuAcquisition<'a> {
    Provided(&'a ae_sync::tx_pool_feedback::CpuConfig),
    Unavailable(ae_sync::jobs::sampler::cpu::unavailable::Reason),
}
impl<'a> From<Option<&'a ae_sync::tx_pool_feedback::CpuConfig>> for CpuAcquisition<'a> {
    fn from(provider: Option<&'a ae_sync::tx_pool_feedback::CpuConfig>) -> Self {
        match provider {
            Some(provider) => Self::Provided(provider),
            None => Self::Unavailable(ae_sync::jobs::sampler::cpu::unavailable::Reason::NotStarted),
        }
    }
}
impl CpuAcquisition<'_> {
    fn resolve(
        self,
        resolved: &Resolved<'_>,
        prior: Option<&ae_sync::tx_pool_feedback::Config>,
    ) -> Result<ae_sync::tx_pool_feedback::Config, tx_pool_push::Error> {
        match self {
            Self::Provided(provider) => tx_pool_push::resolve_with_cpu(resolved, prior, provider),
            Self::Unavailable(reason) => tx_pool_push::resolve_with_cpu(
                resolved,
                prior,
                &ae_sync::tx_pool_feedback::CpuConfig::unavailable(reason),
            ),
        }
    }
}

impl Settings {
    pub(crate) fn retain_gossip_height(&mut self, source: ae_chain::gossip::height::Binding) {
        let connections = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.connections,
            Self::OnDemand(s) => &mut s.config.connections,
            Self::Hyperchain(s) => {
                s.runtime.admission.gossip_height = Some(source.clone());
                &mut s.config.connections
            }
        };
        connections.importer.gossip_height = Some(source);
    }
    fn has_startup_defaults(&self) -> bool {
        let connections = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &s.config.connections,
            Self::OnDemand(s) => &s.config.connections,
            Self::Hyperchain(s) => &s.config.connections,
        };
        connections.network.startup.defaults.is_some()
    }
    pub(crate) fn validate_sampler_timing(
        resolved: &Resolved<'_>,
    ) -> Result<(), tx_pool_push::Error> {
        tx_pool_push::timing(resolved, None).map(|_| ())
    }
    /// A CPU declaration without a constructed provider samples unavailability.
    /// Explicit providers take precedence; validation never calls either source.
    pub(crate) fn validate_cpu_sampler(
        resolved: &Resolved<'_>,
        cpu: Option<&ae_sync::tx_pool_feedback::CpuConfig>,
    ) -> Result<(), tx_pool_push::Error> {
        if matches!(
            resolved.jobs_sampler_selection(),
            Some(
                ae_sync::tx_pool_feedback::Sampling::Cpu
                    | ae_sync::tx_pool_feedback::Sampling::MempoolCpu
                    | ae_sync::tx_pool_feedback::Sampling::CpuMempool
            )
        ) {
            return CpuAcquisition::from(cpu)
                .resolve(resolved, None)
                .map(|_| ());
        }
        if let Some(cpu) = cpu {
            let mut config = tx_pool_push::resolve(resolved, None)?;
            cpu.validate(config.feedback.bounds, config.pending_samples)
                .map_err(tx_pool_push::Error::Owner)?;
            config.cpu = Some(cpu.clone());
            config.validate().map_err(tx_pool_push::Error::Owner)?;
        }
        Ok(())
    }
    pub(crate) fn configure_cpu_sampler(
        &mut self,
        cpu: Option<&ae_sync::tx_pool_feedback::CpuConfig>,
    ) -> Result<(), tx_pool_push::Error> {
        // Explicit Some overrides a prior typed option; None leaves it intact.
        let Some(cpu) = cpu else {
            return Ok(());
        };
        let target = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.workers.tx_pool_push,
            Self::OnDemand(s) => &mut s.config.workers.tx_pool_push,
            Self::Hyperchain(s) => &mut s.config.workers.tx_pool_push,
        };
        let prior = target.as_ref().ok_or(tx_pool_push::Error::Configuration)?;
        // Full borrowed validation precedes copying the resolved prior settings.
        prior.validate().map_err(tx_pool_push::Error::Owner)?;
        cpu.validate(prior.feedback.bounds, prior.pending_samples)
            .map_err(tx_pool_push::Error::Owner)?;
        let mut candidate = prior.clone();
        candidate.cpu = Some(cpu.clone());
        candidate.validate().map_err(tx_pool_push::Error::Owner)?;
        *target = Some(candidate);
        Ok(())
    }
    /// Preserve the default path; explicit CPU declarations use the same local
    /// availability choice as preflight and take levels from the snapshot.
    pub(crate) fn configure_pool_sampler(
        &mut self,
        resolved: &Resolved<'_>,
        cpu: Option<&ae_sync::tx_pool_feedback::CpuConfig>,
    ) -> Result<(), tx_pool_push::Error> {
        if !matches!(
            resolved.jobs_sampler_selection(),
            Some(
                ae_sync::tx_pool_feedback::Sampling::Cpu
                    | ae_sync::tx_pool_feedback::Sampling::MempoolCpu
                    | ae_sync::tx_pool_feedback::Sampling::CpuMempool
            )
        ) {
            self.configure_pool_push_regulator(resolved)?;
            return self.configure_cpu_sampler(cpu);
        }
        let target = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.workers.tx_pool_push,
            Self::OnDemand(s) => &mut s.config.workers.tx_pool_push,
            Self::Hyperchain(s) => &mut s.config.workers.tx_pool_push,
        };
        // Use only this generation's explicit provider choice, as preflight
        // does. Neither a hidden prior provider nor raw os_mon flags activates it.
        // Publish only the completely resolved candidate; refusal retains prior.
        *target = Some(CpuAcquisition::from(cpu).resolve(resolved, target.as_ref())?);
        Ok(())
    }
    pub(crate) fn configure_pool_push_regulator(
        &mut self,
        resolved: &Resolved<'_>,
    ) -> Result<(), tx_pool_push::Error> {
        let target = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.workers.tx_pool_push,
            Self::OnDemand(s) => &mut s.config.workers.tx_pool_push,
            Self::Hyperchain(s) => &mut s.config.workers.tx_pool_push,
        };
        *target = Some(tx_pool_push::resolve(resolved, target.as_ref())?);
        Ok(())
    }

    pub(crate) fn configure_gossip_regulator(
        &mut self,
        resolved: &Resolved<'_>,
    ) -> Result<(), crate::channels::websocket::jobs::Error> {
        let policy =
            crate::channels::websocket::jobs::Policy::resolve_named(resolved, "sync_gossip")?;
        crate::channels::websocket::jobs::Owner::new(policy.clone(), Default::default())?;
        let connections = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.connections,
            Self::OnDemand(s) => &mut s.config.connections,
            Self::Hyperchain(s) => &mut s.config.connections,
        };
        connections.gossip_regulator = policy.parameters();
        Ok(())
    }

    /// Resolve and validate local queue representation without starting a task,
    /// opening storage, acquiring a CPU source, or requiring a runtime.
    pub(crate) fn validate_ping_regulator(
        resolved: &Resolved<'_>,
    ) -> Result<(), ae_sync::jobs::Error> {
        sync_ping::resolve(resolved).map(|_| ())
    }

    pub(crate) fn configure_ping_regulator(
        &mut self,
        resolved: &Resolved<'_>,
    ) -> Result<(), ae_sync::jobs::Error> {
        // Resolve completely before changing any caller-owned settings.
        let policy = sync_ping::resolve(resolved)?;
        let connections = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.connections,
            Self::OnDemand(s) => &mut s.config.connections,
            Self::Hyperchain(s) => &mut s.config.connections,
        };
        connections.ping_regulator = policy;
        Ok(())
    }

    pub(crate) fn configure_tasks_regulator(
        &mut self,
        resolved: &Resolved<'_>,
    ) -> Result<(), crate::channels::websocket::jobs::Error> {
        let policy =
            crate::channels::websocket::jobs::Policy::resolve_named(resolved, "sync_tasks")?;
        crate::channels::websocket::jobs::Owner::new(policy.clone(), Default::default())?;
        let connections = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.connections,
            Self::OnDemand(s) => &mut s.config.connections,
            Self::Hyperchain(s) => &mut s.config.connections,
        };
        connections.tasks_regulator = policy.parameters();
        Ok(())
    }

    pub(crate) fn configure_gc_regulator(
        &mut self,
        resolved: &Resolved<'_>,
    ) -> Result<(), crate::channels::websocket::jobs::Error> {
        let policy = crate::channels::websocket::jobs::Policy::resolve_named(resolved, "gc_scan")?;
        crate::channels::websocket::jobs::Owner::new(policy.clone(), Default::default())?;
        let gc_scan = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.workers.gc_scan,
            Self::OnDemand(s) => &mut s.config.workers.gc_scan,
            Self::Hyperchain(s) => &mut s.config.workers.gc_scan,
        };
        gc_scan.policy = policy.parameters();
        Ok(())
    }

    pub(crate) fn retain_analytics_owner(&mut self, owner: ae_sync::analytics::Owner) {
        let target = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.workers.analytics_owner,
            Self::OnDemand(s) => &mut s.config.workers.analytics_owner,
            Self::Hyperchain(s) => &mut s.config.workers.analytics_owner,
        };
        *target = Some(owner);
    }
    pub(crate) fn retain_peer_configuration(
        &mut self,
        source: std::sync::Arc<dyn ae_p2p::registry::configuration::Source>,
    ) {
        let connections = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.connections,
            Self::OnDemand(s) => &mut s.config.connections,
            Self::Hyperchain(s) => &mut s.config.connections,
        };
        connections.network.registry.policy_source = Some(source);
    }
    pub(crate) fn retain_pool_interval(&mut self, source: ae_sync::pool::interval::Reader) {
        let connections = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.connections,
            Self::OnDemand(s) => &mut s.config.connections,
            Self::Hyperchain(s) => &mut s.config.connections,
        };
        connections.network.pool_interval = Some(source);
    }
    pub(crate) fn retain_gossip_quota(
        &mut self,
        source: std::sync::Arc<dyn ae_sync::quota::Source>,
    ) {
        let connections = match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => &mut s.config.connections,
            Self::OnDemand(s) => &mut s.config.connections,
            Self::Hyperchain(s) => &mut s.config.connections,
        };
        connections.gossip_quota = Some(source);
    }
    pub(crate) fn retain_gossip_configuration(
        &mut self,
        source: std::sync::Arc<dyn ae_mempool::gossip::CapacitySource>,
    ) -> Result<(), Error> {
        match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => s.config.cache_source = Some(source),
            Self::OnDemand(s) => s.config.cache_source = Some(source),
            Self::Hyperchain(s) => s.cache.configure_source_idle(source).map_err(|e| {
                Error::CacheConfiguration(
                    ae_storage::pool::worker::CacheConfigurationError::Lifecycle(e),
                )
            })?,
        }
        Ok(())
    }
    pub(crate) fn retain_resilience(&mut self, parent: &ae_sync::resilience::Parent) {
        // These fields bind a borrowed parent to its original lifetime. Live
        // policy comes from that parent's revisioned source, not these seeds.
        let initial = parent.source().initial();
        match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => {
                s.config.workers.resilience.get_or_insert_default().initial = initial;
                s.config.connections.sync.resilience = initial;
                s.config.workers.resilience_parent = Some(parent.clone());
            }
            Self::OnDemand(s) => {
                s.config.workers.resilience.get_or_insert_default().initial = initial;
                s.config.connections.sync.resilience = initial;
                s.config.workers.resilience_parent = Some(parent.clone());
            }
            Self::Hyperchain(s) => {
                s.runtime.resilience.get_or_insert_default().initial = initial;
                s.config.connections.sync.resilience = initial;
                s.runtime.resilience_parent = Some(parent.clone());
            }
        }
    }
    pub fn apply_network(&mut self, network: &crate::configuration::network::Network) {
        match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => {
                network.apply(&mut s.config.connections)
            }
            Self::OnDemand(s) => network.apply(&mut s.config.connections),
            Self::Hyperchain(s) => network.apply(&mut s.config.connections),
        }
    }
    pub fn apply_core(&mut self, core: &Core) -> Result<(), Error> {
        match self {
            Self::Cuckoo(s) | Self::OnDemandAutomatic(s) => pow(core, &mut s.config),
            Self::OnDemand(s) => pow(core, &mut s.config),
            Self::Hyperchain(s) => {
                if !s.cache.uses_cache(&s.runtime.gossip) {
                    return Err(Error::CacheBinding);
                }
                s.cache
                    .configure_source_idle(core.cache_source())
                    .map_err(|e| {
                        Error::CacheConfiguration(
                            ae_storage::pool::worker::CacheConfigurationError::Lifecycle(e),
                        )
                    })?;
                keys(core, &mut s.config.workers.keys);
                gc(core, &mut s.config.workers.gc);
                pool(core, &mut s.runtime.pool);
                resilience(core, &mut s.runtime.resilience);
                s.config.connections.sync.resilience = core.resilience;
                // The independent maintenance child borrows conductor admission.
                // Its presence must not also enable admission's internal timer.
                if s.config.workers.pool_gc.is_some() {
                    s.runtime.pool_worker.origins_interval = None;
                }
                Ok(())
            }
        }
    }
}
impl Prepared {
    pub fn configure_metrics_log(
        &mut self,
        writer: Option<Box<dyn std::io::Write + Send>>,
    ) -> Result<(), crate::configuration::metrics::Error> {
        let pipeline = self
            .1
            .as_ref()
            .and_then(|s| s.output.pipeline.as_ref())
            .ok_or(crate::configuration::metrics::Error::NotConfigured)?;
        pipeline.set_log(writer);
        Ok(())
    }
    pub fn configure_metrics_output(
        &mut self,
        output: Option<Box<dyn ae_sync::observe::pipeline::Log>>,
    ) -> Result<(), crate::configuration::metrics::Error> {
        let pipeline = self
            .1
            .as_ref()
            .and_then(|settings| settings.output.pipeline.as_ref())
            .ok_or(crate::configuration::metrics::Error::NotConfigured)?;
        pipeline.set_log_output(output);
        Ok(())
    }
    pub fn configure_metric_probe_provider(
        &mut self,
        provider: Arc<dyn crate::configuration::metrics::probes::Provider>,
    ) -> Result<(), crate::configuration::metrics::Error> {
        let settings = self
            .1
            .as_mut()
            .ok_or(crate::configuration::metrics::Error::NotConfigured)?;
        settings.provider = provider;
        Ok(())
    }
    pub fn configure_metrics(
        &mut self,
        resolved: &Resolved<'_>,
        settings: &mut Settings,
    ) -> Result<(), crate::configuration::metrics::Error> {
        use crate::configuration::metrics::{Error, Metrics};
        if self.family() != settings.family() {
            return Err(Error::Family);
        }
        let metrics = Metrics::resolve(resolved)?;
        let (routing, observer) = match settings {
            Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => (
                &mut s.config.workers.routing,
                &mut s.config.connections.observer,
            ),
            Settings::OnDemand(s) => (
                &mut s.config.workers.routing,
                &mut s.config.connections.observer,
            ),
            Settings::Hyperchain(s) => (
                &mut s.config.workers.routing,
                &mut s.config.connections.observer,
            ),
        };
        let output = metrics.apply(routing, observer)?;
        self.1 = Some(super::metrics::Settings {
            output,
            process: metrics.process.enabled(&metrics.probes),
            probes: metrics.probes,
            provider: self
                .1
                .as_ref()
                .map(|s| s.provider.clone())
                .unwrap_or_else(|| {
                    Arc::new(crate::configuration::metrics::probes::Builtin::default())
                }),
        });
        Ok(())
    }

    pub fn configure_optional_network(
        &self,
        resolved: &Resolved<'_>,
        settings: &mut Settings,
    ) -> Result<(), crate::configuration::network::Error> {
        use crate::configuration::network::{Error, Optional};
        if self.family() != settings.family() {
            return Err(Error::Family);
        }
        let optional = Optional::resolve(resolved)?;
        match settings {
            Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                optional.apply(&mut s.config.workers, &mut s.config.connections)
            }
            Settings::OnDemand(s) => {
                optional.apply(&mut s.config.workers, &mut s.config.connections)
            }
            Settings::Hyperchain(s) => {
                optional.apply_hyperchain(&mut s.config.workers, &mut s.config.connections)
            }
        }
        Ok(())
    }
    pub(crate) fn retain_gossip_height(
        &mut self,
        settings: &mut Settings,
        source: ae_chain::gossip::height::Binding,
    ) {
        settings.retain_gossip_height(source.clone());
        if let super::PreparedInner::Pow(prepared) = &mut self.0 {
            prepared.set_gossip_height(Some(source));
        }
    }
    pub fn configure_discovery(
        &mut self,
        resolved: &Resolved<'_>,
        settings: &mut Settings,
    ) -> Result<(), crate::configuration::discovery::Error> {
        use crate::configuration::discovery::{Discovery, Error};
        if self.family() != settings.family() {
            return Err(Error::Family);
        }
        let discovery = Discovery::resolve(resolved)?;
        match settings {
            Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                discovery.apply(&mut s.config.connections)?
            }
            Settings::OnDemand(s) => discovery.apply(&mut s.config.connections)?,
            Settings::Hyperchain(s) => {
                discovery.apply(&mut s.config.connections)?;
                s.runtime.admission.gossip_height =
                    s.config.connections.importer.gossip_height.clone();
            }
        }
        if let super::PreparedInner::Pow(prepared) = &mut self.0 {
            let source = match settings {
                Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                    s.config.connections.importer.gossip_height.clone()
                }
                Settings::OnDemand(s) => s.config.connections.importer.gossip_height.clone(),
                Settings::Hyperchain(_) => unreachable!("matched runtime family"),
            };
            prepared.set_gossip_height(source);
        }
        Ok(())
    }
    pub fn configure_network(
        &self,
        resolved: &Resolved<'_>,
        settings: &mut Settings,
    ) -> Result<(), crate::configuration::network::Error> {
        if self.family() != settings.family() {
            return Err(crate::configuration::network::Error::Family);
        }
        let network = if settings.has_startup_defaults() {
            crate::configuration::network::Network::resolve(resolved)?
        } else {
            crate::configuration::network::Network::resolve_for_network(
                resolved,
                self.configured().chain().settings().profile().network_id(),
            )?
        };
        settings.apply_network(&network);
        Ok(())
    }
    pub(crate) fn configure_live_network(
        &self,
        resolved: &Resolved<'_>,
        settings: &mut Settings,
        source: ae_p2p::connection_policy::Reader,
    ) -> Result<(), crate::configuration::network::Error> {
        if self.family() != settings.family() {
            return Err(crate::configuration::network::Error::Family);
        }
        let network = if settings.has_startup_defaults() {
            crate::configuration::network::Network::resolve_live(resolved)?
        } else {
            crate::configuration::network::Network::resolve_live_for_network(
                resolved,
                self.configured().chain().settings().profile().network_id(),
            )?
        };
        settings.apply_network(&network);
        let connections = match settings {
            Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => &mut s.config.connections,
            Settings::OnDemand(s) => &mut s.config.connections,
            Settings::Hyperchain(s) => &mut s.config.connections,
        };
        connections.network.connection_policy = Some(source.clone());
        connections.observer.peer_count_policy = Some(source.clone());
        connections.peer.connection_policy = Some(source);
        Ok(())
    }
    pub fn configure_core(
        &self,
        resolved: &Resolved<'_>,
        settings: &mut Settings,
    ) -> Result<(), Error> {
        if self.family() != settings.family() {
            return Err(Error::Family);
        }
        let core = Core::resolve(resolved, self.configured().startup_directory())?;
        settings.apply_core(&core)
    }
}

#[cfg(test)]
mod gc_scan_tests;

#[cfg(test)]
mod quota_tests;

#[cfg(test)]
mod height_tests;

#[cfg(test)]
mod interval_tests;

#[cfg(test)]
mod tx_pool_push_tests;
