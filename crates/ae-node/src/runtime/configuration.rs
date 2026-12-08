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
    target.cache_source = Some(ae_mempool::gossip::fixed_capacity(core.cache_size.clone()));
    keys(core, &mut target.workers.keys);
    gc(core, &mut target.workers.gc);
    pool(core, &mut target.workers.pool);
    resilience(core, &mut target.workers.resilience);
    target.connections.sync.resilience = core.resilience;
    Ok(())
}
impl Settings {
    pub(crate) fn validate_sampler_timing(
        resolved: &Resolved<'_>,
    ) -> Result<(), tx_pool_push::Error> {
        tx_pool_push::timing(resolved, None).map(|_| ())
    }
    /// CPU acquisition is an explicit embedding option. A raw declaration may
    /// select callbacks/levels, but never creates an implicit host provider.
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
            let cpu = cpu.ok_or(tx_pool_push::Error::Owner(
                ae_sync::tx_pool_feedback::Error::CpuSourceUnavailable,
            ))?;
            return tx_pool_push::resolve_with_cpu(resolved, None, cpu).map(|_| ());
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
    /// Preserve the existing default path; explicit CPU declarations require a
    /// provider before final validation and take their levels from the snapshot.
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
        // Explicit operator CPU selection requires the same Options provider as
        // Plan preflight. A hidden prior provider cannot make None succeed here.
        let cpu = cpu.ok_or(tx_pool_push::Error::Owner(
            ae_sync::tx_pool_feedback::Error::CpuSourceUnavailable,
        ))?;
        // Publish only the completely resolved candidate; refusal retains prior.
        *target = Some(tx_pool_push::resolve_with_cpu(
            resolved,
            target.as_ref(),
            cpu,
        )?);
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
                    .configure_source_idle(ae_mempool::gossip::fixed_capacity(
                        core.cache_size.clone(),
                    ))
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
            .and_then(|s| s.pipeline.as_ref())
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
            .and_then(|settings| settings.pipeline.as_ref())
            .ok_or(crate::configuration::metrics::Error::NotConfigured)?;
        pipeline.set_log_output(output);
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
        self.1 = Some(metrics.apply(routing, observer)?);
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
                s.runtime.admission.ledger.policy.gossip_depth = discovery.gossip_depth();
            }
        }
        if let super::PreparedInner::Pow(prepared) = &mut self.0 {
            prepared.set_gossip_depth(discovery.gossip_depth());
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
        let network = crate::configuration::network::Network::resolve(resolved)?;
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
        settings.apply_network(&crate::configuration::network::Network::resolve_live(
            resolved,
        )?);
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
