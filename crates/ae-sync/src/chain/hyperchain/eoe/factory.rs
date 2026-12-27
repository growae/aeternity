use super::*;

pub struct Recoverable {
    pub runtime: Runtime,
    pub epochs: Epochs,
    pub factory: Factory,
    pub signing: ae_hyperchain::signing::Keys,
}
type Spawn = dyn FnMut(&Arc<Source>, Arc<()>) -> Result<Runtime, Error> + Send;
pub struct Factory {
    source: Weak<Source>,
    epoch: Weak<()>,
    hub: pool::Hub,
    capacity: runtime::Capacity,
    spawn: Box<Spawn>,
}
impl Factory {
    pub fn capacity(&self) -> &runtime::Capacity {
        &self.capacity
    }
    pub fn hub(&self) -> &pool::Hub {
        &self.hub
    }
    // The independent epoch feed is the authority for this factory. It may
    // outlive any number of joined runtimes; this weak token cannot extend
    // the feed's lifetime, reset its cursor or create another subscription.
    pub fn spawn(&mut self) -> Result<Runtime, Error> {
        let _epoch = self.epoch.upgrade().ok_or(Error::Closed)?;
        let source = self.source.upgrade().ok_or(Error::Closed)?;
        if self.hub.is_closed() {
            return Err(Error::Closed);
        }
        let lease = {
            let epochs = source
                .epochs_live
                .lock()
                .map_err(|_| Error::Worker("poisoned epoch owner".into()))?;
            if !epochs.ptr_eq(&self.epoch) {
                return Err(Error::Closed);
            }
            let mut live = source
                .live
                .lock()
                .map_err(|_| Error::Worker("poisoned EOE source owner".into()))?;
            if live.upgrade().is_some() {
                return Err(Error::AlreadyRunning);
            }
            let lease = Arc::new(());
            *live = Arc::downgrade(&lease);
            lease
        };
        (self.spawn)(&source, lease)
    }
}
pub(super) struct Recipe {
    config: Config,
    keys: Arc<BTreeMap<AccountPublicKey, Ed25519SecretKey>>,
    services: Services,
    capacity: runtime::Capacity,
}
impl Recipe {
    pub(super) fn new(
        config: Config,
        keys: Arc<BTreeMap<AccountPublicKey, Ed25519SecretKey>>,
        services: Services,
    ) -> Result<Self, Error> {
        let capacity =
            runtime::Capacity::new(config.runtime).map_err(|e| Error::Worker(e.to_string()))?;
        Ok(Self {
            config,
            keys,
            services,
            capacity,
        })
    }
    pub(super) fn spawn(
        &self,
        source: &Arc<Source>,
        lease: Arc<()>,
        order: impl MapOrder + Send + 'static,
    ) -> Result<(Runtime, ae_hyperchain::signing::Keys, events::Cursor), Error> {
        let initial = source.capture().map_err(Error::State)?;
        let cursor = initial.metadata.cursor.clone();
        let protocol = initial.tip.protocol;
        drop(initial);
        // Only immutable keys and service bindings survive replacement.
        // Host state, machines, mailboxes and shutdown flags start fresh.
        let mut host = local_host::LocalHost::with_shared_keys(
            self.config.host.clone(),
            Tip {
                trees: None,
                protocol,
                consensus: ConsensusType::Pos,
            },
            self.keys.clone(),
        )
        .with_selected_source(Arc::new(Live {
            source: source.clone(),
            _lease: lease,
        }));
        if let Some(hub) = &self.services.pool {
            host = host
                .with_independent_pool(hub.clone())
                .map_err(Error::StateHost)?;
        }
        host.set_parent_cache(self.services.parent.clone());
        if let Some(route) = &self.services.route {
            host.set_parent_route(route.clone());
        }
        let signing = host.signer();
        let mut coordinator = coordinator::Coordinator::new(
            host,
            self.config.block_time.clone(),
            self.config.coordinator,
        );
        coordinator.set_live_gossip_cache(self.services.gossip.clone());
        let runtime = match (&self.services.publication, self.services.elapsed) {
            (port, Some(elapsed)) => Runtime::spawn_with_clock(
                coordinator,
                order,
                self.config.runtime,
                self.capacity.clone(),
                port.clone(),
                elapsed,
            ),
            (Some(port), None) => Runtime::spawn_managed_with_capacity(
                coordinator,
                order,
                self.config.runtime,
                self.capacity.clone(),
                port.clone(),
            ),
            (None, None) => Runtime::spawn_with_capacity(
                coordinator,
                order,
                self.config.runtime,
                self.capacity.clone(),
            ),
        }
        .map_err(|e| Error::Worker(e.to_string()))?;
        Ok((runtime, signing, cursor))
    }
}
impl Source {
    pub fn connect_recoverable(
        self: &Arc<Self>,
        config: Config,
        keys: BTreeMap<AccountPublicKey, Ed25519SecretKey>,
        order: impl MapOrder + Clone + Send + 'static,
        hub: pool::Hub,
    ) -> Result<Recoverable, Error> {
        self.connect_recoverable_with(
            config,
            keys,
            order,
            Services {
                pool: Some(hub),
                ..Default::default()
            },
        )
    }
    pub(super) fn connect_recoverable_with(
        self: &Arc<Self>,
        config: Config,
        keys: BTreeMap<AccountPublicKey, Ed25519SecretKey>,
        order: impl MapOrder + Clone + Send + 'static,
        services: Services,
    ) -> Result<Recoverable, Error> {
        self.connect_recoverable_shared(config, Arc::new(keys), order, services)
    }
    pub(super) fn connect_recoverable_shared(
        self: &Arc<Self>,
        config: Config,
        keys: Arc<BTreeMap<AccountPublicKey, Ed25519SecretKey>>,
        order: impl MapOrder + Clone + Send + 'static,
        services: Services,
    ) -> Result<Recoverable, Error> {
        config.epochs.validate()?;
        if config.host.network != self.network {
            return Err(Error::Identity);
        }
        let hub = services.pool.clone().ok_or(Error::Configuration)?;
        let limits = config.epochs;
        let recipe = Recipe::new(config, keys, services)?;
        let (epoch, lease) = self.reserve(true)?;
        let epoch = epoch.expect("independent epoch lease");
        let (runtime, signing, cursor) = recipe.spawn(self, lease, order.clone())?;
        let factory = Factory {
            source: Arc::downgrade(self),
            epoch: Arc::downgrade(&epoch),
            hub: hub.clone(),
            capacity: recipe.capacity.clone(),
            spawn: Box::new(move |source, lease| {
                recipe
                    .spawn(source, lease, order.clone())
                    .map(|(runtime, _, _)| runtime)
            }),
        };
        let epochs = self.epochs(cursor, Target::Independent { hub, _lease: epoch }, limits);
        Ok(Recoverable {
            runtime,
            epochs,
            factory,
            signing,
        })
    }
}

#[cfg(test)]
mod managed_tests {
    use super::*;
    use crate::test_support::{hyperchain::Node, within};
    use ae_hyperchain::eoe::{self, coordinator::managed, runtime::publication::DeferredPort};

    async fn negotiate(runtime: &Runtime, epoch: u64) {
        let key = |n: u8| Ed25519SecretKey::from_seed(&[n; 32]).public_key();
        let mut call = runtime
            .client()
            .call(runtime::Command::Negotiate(eoe::Negotiation {
                epoch: epoch.into(),
                height: 50.into(),
                hash: vec![9; 32],
                leader: key(12),
                validators: [
                    (key(12), 4.into()),
                    (key(13), 3.into()),
                    (key(14), 3.into()),
                ]
                .into(),
                seed: Some(vec![8; 32]),
                current_length: 10.into(),
            }))
            .unwrap_or_else(|_| panic!("bounded negotiation"));
        within(async {
            loop {
                if let Some(reply) = call.try_reply().unwrap() {
                    assert_eq!(reply.unwrap(), runtime::Applied::Unit);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        // The runtime executes its two-step callback turn after replying to
        // Negotiate, before receiving this separate read-only command.
        let mut barrier = runtime
            .client()
            .call(runtime::Command::Votes(runtime::VoteQuery {
                epoch: epoch.into(),
                kind: None,
                maximum: 0,
            }))
            .unwrap_or_else(|_| panic!("bounded barrier"));
        within(async {
            loop {
                if let Some(reply) = barrier.try_reply().unwrap() {
                    assert!(matches!(reply.unwrap(), runtime::Applied::Votes(_)));
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    #[tokio::test]
    async fn managed_factory_keeps_unbound_publications_and_retired_credits_across_restart() {
        let node = Node::new(1);
        let source = Source::new(
            node.db.clone(),
            node.config.identity.clone(),
            node.config.profile.network.clone(),
            Default::default(),
        )
        .unwrap();
        let hub = pool::Hub::new(node.config.profile.network.clone(), Default::default()).unwrap();
        let pool = hub.start_pool(Default::default()).unwrap();
        let port = DeferredPort::new(
            Default::default(),
            crate::votes::publication::RESPONSE_BYTES,
        )
        .unwrap();
        let capacity = port.capacity();
        let leader = Ed25519SecretKey::from_seed(&[12; 32]);
        let Recoverable {
            runtime,
            epochs,
            mut factory,
            ..
        } = source
            .connect_recoverable_with(
                Config {
                    host: local_host::Config {
                        network: node.config.profile.network.clone(),
                        election_contract: node.config.profile.contracts.election,
                        parent_epoch_length: 5.into(),
                        parent_start_height: 1.into(),
                        limits: Default::default(),
                    },
                    block_time: 10000.into(),
                    coordinator: Default::default(),
                    runtime: runtime::Config {
                        batch_steps: 2,
                        ..Default::default()
                    },
                    epochs: Default::default(),
                },
                [(leader.public_key(), leader)].into(),
                node.config.profile.order.clone(),
                Services {
                    pool: Some(hub.clone()),
                    publication: Some(port.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
        negotiate(&runtime, 7).await;
        within(async {
            while capacity.used() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        // No concrete publisher is bound. Neither initial construction nor
        // replacement may use the immediate LocalHost publication fallback.
        assert_eq!(pool.client().inspect(|p| p.len()).unwrap(), 0);
        let old = runtime.retire();
        assert!(old.result.is_ok());
        assert_eq!(old.callbacks.len(), 2);
        for report in &old.callbacks {
            assert_eq!(report.completed, 0);
            assert!(report.waiting.is_none());
            assert_eq!(report.disposition, managed::Disposition::Retired);
        }
        let reports = 2 * std::mem::size_of::<managed::Report>();
        assert_eq!(capacity.used(), reports);
        let replacement = factory.spawn().unwrap();
        negotiate(&replacement, 8).await;
        within(async {
            while capacity.used() == reports {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(pool.client().inspect(|p| p.len()).unwrap(), 0);
        let next = replacement.retire();
        assert!(next.result.is_ok());
        assert_eq!(next.callbacks.len(), 2);
        assert!(
            next.callbacks
                .iter()
                .all(|r| r.completed == 0 && r.waiting.is_none())
        );
        assert_eq!(capacity.used(), 2 * reports);
        drop(old);
        drop(next);
        assert_eq!(capacity.used(), 0);
        port.close();
        drop(epochs);
        assert!(hub.is_closed());
        assert!(matches!(factory.spawn(), Err(Error::Closed)));
        assert_eq!(source.snapshots().live_snapshots(), 0);
    }
}
