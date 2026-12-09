use super::*;
use std::{collections::HashMap, future::Future, pin::Pin};
use tokio::task::{Id, JoinSet};

type Run = Pin<Box<dyn Future<Output = Failure> + Send>>;
pub(super) struct Group<O: MapOrder + Send + Sync + 'static> {
    cache: Option<admission::CacheOwner>,
    importer: Option<chain::Importer<O>>,
    pending: Vec<(Child, Run)>,
    tasks: JoinSet<Failure>,
    ids: HashMap<Id, Child>,
    stop: Vec<Box<dyn Fn() + Send>>,
    network: Option<network::Handle>,
    received_metrics: Option<crate::tx_pool_push::RegistryBinding>,
    selection_failure: Option<Failure>,
}
impl<O: MapOrder + Clone + Send + Sync + 'static> Group<O> {
    pub fn new() -> Self {
        Self {
            cache: None,
            importer: None,
            pending: vec![],
            tasks: JoinSet::new(),
            ids: HashMap::new(),
            stop: vec![],
            network: None,
            received_metrics: None,
            selection_failure: None,
        }
    }
    fn add(
        &mut self,
        child: Child,
        stop: impl Fn() + Send + 'static,
        run: impl Future<Output = Failure> + Send + 'static,
    ) {
        self.stop.push(Box::new(stop));
        self.pending.push((child, Box::pin(run)));
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare<F>(
        &mut self,
        inputs: &Sources<O>,
        dependencies: &super::super::workers::Bindings,
        config: &Config,
        outputs: &mut F,
        gossip_queue: crate::jobs::Handle,
        tasks_queue: crate::jobs::Handle,
        ping_queue: crate::jobs::Handle,
        cache: Option<&mut admission::CacheController>,
        number: u64,
    ) -> Result<Generation, Failure>
    where
        F: FnMut() -> Result<observe::Outputs, observe::Error>,
    {
        if let Some(cache) = cache {
            let pool = dependencies
                .admission
                .snapshot()
                .value
                .ok_or_else(|| Failure::new(Child::GossipCache, "admission unavailable"))?;
            if !cache.uses_cache(&pool.client.gossip_cache()) {
                return Err(Failure::new(Child::GossipCache, "foreign cache lookup"));
            }
            self.cache = Some(
                cache
                    .start()
                    .map_err(|e| Failure::new(Child::GossipCache, e))?,
            );
        }
        let db = &inputs.database;
        let network_profile = inputs.network().clone();
        let consensus = inputs.consensus();
        self.importer = Some(
            inputs
                .importer(&config.importer)
                .map_err(|e| Failure::new(Child::Importer, e))?,
        );
        let mut network_config = config.network.clone();
        network_config.scheduled_ping_admission = true;
        if let Some(analytics) = dependencies.analytics.as_ref().and_then(|a| a.current()) {
            network_config.registry.analytics_defaults = analytics.configure_network(
                &mut network_config.registry.policy,
                config.analytics_limits.clone(),
            );
        }
        let received = dependencies.received.clone();
        let (network, scheduled, incoming, service) = network::create_bound_admissions(
            db.clone(),
            dependencies.admission.clone(),
            inputs.identity.clone(),
            network_profile.clone(),
            network_config,
            received.clone(),
            dependencies.votes.clone(),
        )
        .await
        .map_err(|e| Failure::new(Child::Network, e))?;
        self.network = Some(network.clone());
        let handle = network.clone();
        self.add(Child::Network, move || handle.shutdown(), async move {
            let exit = service.run().await;
            match exit.pool.and_then(|status| status.interval_failure) {
                Some(error) => Failure::interval(Child::Network, error),
                None => Failure::new(Child::Network, exit.status.failure),
            }
        });
        let regulator = gossip::Regulator::new(gossip_queue);
        let (gossip, incoming, service) = gossip::create_with_quota(
            db.clone(),
            dependencies.admission.clone(),
            network.peers(),
            incoming,
            network_profile,
            consensus,
            config.gossip,
            dependencies.votes.clone(),
            Some(regulator.clone()),
            config.gossip_quota.clone(),
        )
        .map_err(|e| Failure::new(Child::Gossip, e))?;
        let service = match received.as_ref() {
            Some(regulator) => service
                .with_received(regulator.clone())
                .map_err(|e| Failure::new(Child::Gossip, e))?,
            None => service,
        };
        let handle = gossip.clone();
        self.add(Child::Gossip, move || handle.shutdown(), async move {
            match service.run().await.last_error {
                Some(gossip::Error::Selection(error)) => Failure::selected(Child::Gossip, error),
                error => Failure::new(Child::Gossip, error),
            }
        });
        let mut peer_config = config.peer.clone();
        peer_config.port_mapping = dependencies.upnp_listener.clone();
        let (peer, incoming, service) = peer::create_regulated_bound(
            db.clone(),
            network.clone(),
            scheduled,
            incoming,
            peer_config,
            dependencies.analytics.clone(),
            dependencies.capabilities.clone(),
            ping_queue,
        )
        .map_err(|e| Failure::new(Child::Peer, e))?;
        let handle = peer.clone();
        self.add(Child::Peer, move || handle.shutdown(), async move {
            Failure::new(Child::Peer, service.run().await.last_error)
        });
        let tasks_regulator = sync::Regulator::new(tasks_queue);
        let (sync, incoming, service) = sync::create_regulated_bound(
            self.importer.as_ref().expect("prepared importer").shared(),
            network.clone(),
            peer.clone(),
            incoming,
            config.sync.clone(),
            dependencies.resilience.clone(),
            tasks_regulator.clone(),
        )
        .map_err(|e| Failure::new(Child::Sync, e))?;
        let handle = sync.clone();
        self.add(Child::Sync, move || handle.shutdown(), async move {
            Failure::new(Child::Sync, service.run().await.last_error)
        });
        // Native event subscriptions start at the live tail on each new owner.
        // An old owner's completed broadcasts are never replayed on restart.
        let (propagation, service) = conductor::create_with_quota(
            db.clone(),
            network.clone(),
            sync.clone(),
            None,
            config.propagation.clone(),
            config.gossip_quota.clone(),
        )
        .map_err(|e| Failure::new(Child::Propagation, e))?;
        let handle = propagation.clone();
        self.add(Child::Propagation, move || handle.shutdown(), async move {
            match service.run().await.last_error {
                Some(conductor::Error::Selection(error)) => {
                    Failure::selected(Child::Propagation, error)
                }
                error => Failure::new(Child::Propagation, error),
            }
        });
        let maintenance = if let Some(gc) = &dependencies.gc {
            let (handle, service) =
                maintenance::create_bound(db, sync.clone(), gc.clone(), config.maintenance)
                    .map_err(|e| Failure::new(Child::Maintenance, e))?;
            let stop = handle.clone();
            self.add(Child::Maintenance, move || stop.shutdown(), async move {
                Failure::new(Child::Maintenance, service.run().await.last_error)
            });
            Some(handle)
        } else {
            None
        };
        let outputs = outputs().map_err(|e| Failure::new(Child::Observer, e))?;
        let registry = outputs
            .metrics
            .as_ref()
            .and_then(observe::statsd::Client::registry);
        if let Some(current) = &registry {
            regulator
                .bind_registry(current.clone())
                .map_err(|e| Failure::new(Child::Gossip, e))?;
            tasks_regulator
                .bind_registry(current.clone())
                .map_err(|e| Failure::new(Child::Sync, e))?;
        }
        if let Some(received) = &received {
            // Service joins the old Group before preparing another. The token
            // additionally fences late old binds/teardown against replacement.
            let binding = received
                .registry_binding()
                .map_err(|e| Failure::new(Child::Network, e))?;
            binding
                .bind(registry)
                .map_err(|e| Failure::new(Child::Network, e))?;
            self.received_metrics = Some(binding);
        }
        let (observer, service) = observe::create_bound(
            observe::Sources {
                database: db.clone(),
                network: network.clone(),
                peer: peer.clone(),
                gossip: gossip.clone(),
                sync: sync.clone(),
                admission: dependencies
                    .admission
                    .snapshot()
                    .value
                    .ok_or_else(|| Failure::new(Child::Observer, "admission unavailable"))?
                    .client,
            },
            incoming,
            config.observer.clone(),
            outputs,
            dependencies.admission.clone(),
            dependencies.routing.clone(),
        )
        .map_err(|e| Failure::new(Child::Observer, e))?;
        let handle = observer.clone();
        self.add(Child::Observer, move || handle.shutdown(), async move {
            Failure::new(Child::Observer, service.run().await.last_error)
        });
        Ok(Generation {
            number,
            cache: self.cache.as_ref().map(admission::CacheOwner::handle),
            network,
            gossip,
            peer,
            sync,
            propagation,
            maintenance,
            observer,
        })
    }
    pub fn launch(&mut self) {
        // All channels and consumers are already constructed. Network runs
        // last, so no inbound listener is exposed during partial construction.
        for (child, run) in self.pending.drain(..).rev() {
            let handle = self.tasks.spawn(run);
            self.ids.insert(handle.id(), child);
        }
    }
    pub async fn next(&mut self) -> Failure {
        let result = match self
            .tasks
            .join_next_with_id()
            .await
            .expect("active children")
        {
            Ok((id, result)) => {
                self.ids.remove(&id);
                result
            }
            Err(error) => {
                let child = self.ids.remove(&error.id()).expect("owned child");
                Failure::new(child, error)
            }
        };
        // A dependent channel can close before this child's JoinSet completion
        // is observed. Retain typed causes through the entire joined teardown.
        if result.callback()
            && self
                .selection_failure
                .as_ref()
                .is_none_or(|before| result.callback_priority() > before.callback_priority())
        {
            self.selection_failure = Some(result.clone());
        }
        result
    }
    pub fn selection_failure(&self) -> Option<Failure> {
        self.selection_failure.clone()
    }
    pub fn recovery_required(&self) -> bool {
        self.importer
            .as_ref()
            .is_some_and(|i| i.recovery_required())
    }
    pub fn cache_failure(&self) -> Option<Failure> {
        self.cache
            .as_ref()
            .filter(|cache| !cache.is_running())
            .map(|_| Failure::new(Child::GossipCache, "cache stopped"))
    }
    pub fn network_setup_failure(&self) -> Option<Failure> {
        self.network
            .as_ref()?
            .status()
            .initial_setup_failure
            .map(|error| Failure::new(Child::Network, error))
    }
    pub async fn shutdown(&mut self) {
        // Network encapsulates both the listener and transports. Stop accepting
        // first, then signal consumers in reverse construction order; keep all
        // tasks driven together while their cross-service work drains.
        if let Some(network) = &self.network {
            network.shutdown();
        }
        for stop in self.stop.iter().rev() {
            stop();
        }
        if let Some(importer) = &self.importer {
            importer.stop_owned();
        }
        // Also join the services constructed before an initial-start failure.
        self.launch();
        while !self.tasks.is_empty() {
            self.next().await;
        }
        if let Some(importer) = &self.importer {
            importer.join_owned().await;
        }
        self.cache.take();
        self.received_metrics.take();
    }
}
impl<O: MapOrder + Send + Sync + 'static> Drop for Group<O> {
    fn drop(&mut self) {
        if let Some(network) = &self.network {
            network.shutdown();
        }
        for stop in self.stop.iter().rev() {
            stop();
        }
        if let Some(importer) = &self.importer {
            importer.stop_owned();
        }
        // JoinSet aborts remaining tasks on abrupt owner cancellation. That
        // path deliberately leaves the public joined flag false.
    }
}

#[cfg(test)]
mod quota_completion_tests {
    use super::*;
    use crate::{quota::ReadError, test_support::within};
    #[tokio::test]
    async fn joined_sibling_results_retain_callback_cause_and_dependency_priority() {
        for reasons in [
            vec![ReadError::Value],
            vec![ReadError::Expansion],
            vec![ReadError::Value, ReadError::Unavailable],
            vec![ReadError::Unavailable, ReadError::Expansion],
        ] {
            let mut group = Group::<ae_vm_fate::maps::order::Otp26>::new();
            group.add(Child::Peer, || {}, async {
                Failure::new(Child::Peer, "ordinary closed")
            });
            let mut sends = vec![];
            for reason in &reasons {
                let (send, wait) = tokio::sync::oneshot::channel();
                sends.push(send);
                let reason = *reason;
                group.add(Child::Gossip, || {}, async move {
                    wait.await.unwrap();
                    Failure::selected(Child::Gossip, reason)
                });
            }
            group.launch();
            assert!(within(group.next()).await.selection.is_none());
            assert!(group.selection_failure().is_none());
            for send in sends {
                send.send(()).unwrap();
            }
            within(group.shutdown()).await;
            let expected = if reasons.contains(&ReadError::Unavailable) {
                ReadError::Unavailable
            } else {
                reasons[0]
            };
            assert_eq!(group.selection_failure().unwrap().selection, Some(expected));
            assert!(group.tasks.is_empty());
            assert!(group.ids.is_empty());
        }
    }
}

#[cfg(test)]
mod interval_completion_tests;
