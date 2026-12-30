use super::*;
use crate::{
    bootstrap::configured,
    configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
        updates::publication::{Issuer, Permit},
    },
};
use ae_codec::api::{self, ApiType};
use ae_crypto::Ed25519SecretKey;
use ae_state::Trees;
use ae_storage::{pool::worker, snapshots};
use ae_sync::{
    chain::on_demand::control::{Command as BlockCommand, Kind},
    keys,
};
use ae_tx::TransactionLeaf;
use ae_types::AccountPublicKey;
use serde_json::json;
use std::{
    future::{Future, poll_fn},
    path::PathBuf,
    sync::atomic::AtomicU64,
    task::Poll,
};
use test_support::PublicationPoint;

use crate::test_execution_profile as profile;

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("bounded monitor startup test")
}
async fn until(mut condition: impl FnMut() -> bool) {
    within(async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
fn signer() -> Ed25519SecretKey {
    Ed25519SecretKey::from_seed(&[41; 32])
}
fn settings(autostart: bool, secret: bool) -> Settings {
    Settings {
        policy: None,
        public_key: signer().public_key(),
        secret: secret.then(|| Arc::new(signer())),
        autostart,
        amount: 20_000.into(),
        fee: 100_000_000_000_000u64.into(),
        ttl: 10.into(),
        interval: Duration::from_secs(3600),
    }
}
struct Clock(AtomicU64);
impl ae_sync::chain::pow::generator::Clock for Clock {
    fn unix_millis(&self) -> i128 {
        self.0.fetch_add(1000, Ordering::Relaxed) as i128
    }
}
// The parent runs the normal small on-demand workers with monitoring disabled.
// Tests prepare the actual monitor Owner before binding so barriers are armed
// before its first observation; no runtime launch or chain hook is necessary.
struct Node {
    directory: PathBuf,
    running: Option<runtime::Running>,
    handle: runtime::Handle,
    database: Arc<Database>,
    configuration: Option<crate::configuration::updates::Owner>,
}
impl Node {
    async fn start(persist: bool) -> Self {
        Self::start_configured(persist, false).await
    }
    async fn start_configured(persist: bool, metrics: bool) -> Self {
        Self::start_with_cache(persist, metrics, None).await
    }
    async fn start_with_cache(persist: bool, metrics: bool, auto: Option<bool>) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "ae-monitor-baseline-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("alloc.json"),
            serde_json::to_vec(&json!({
                api::encode(ApiType::AccountPubkey, &signer().public_key().0):
                    1_000_000_000_000_000_000u64
            }))
            .unwrap(),
        )
        .unwrap();
        let mut value = json!({
            "fork_management":{"network_id":"ae_monitor_baseline"},
            "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
            "chain":{"persist":persist,"hard_forks":{"1":0,"6":1},
                "consensus":{"0":{"type":"on_demand"}}}
        });
        if metrics {
            value["metrics"] = json!({"host":"127.0.0.1","port":0});
        }
        if let Some(autostart) = auto {
            // Retain a live configuration source but bind the monitor separately.
            let mut bytes = vec![41; 32];
            bytes.extend(signer().public_key().0);
            value["monitoring"] = json!({"active":false,"publisher":{
                "pubkey":api::encode(ApiType::AccountPubkey,&signer().public_key().0),
                "privkey":api::encode(ApiType::Signature,&bytes),
                "autostart":autostart,"interval":3_600_000,
                "amount":20_000,"fee":100_000_000_000_000u64,"ttl":10
            }});
        }
        let config = Configuration::from_value(value).unwrap();
        let context = Context::new(Directories {
            home: "release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        let trees = Trees {
            accounts: Default::default(),
            calls: Default::default(),
            channels: Default::default(),
            contracts: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        let open = configured::Prepared::load(
            &config.resolve(&context).unwrap(),
            None,
            &directory,
            &trees,
            &Specification::from_value(&profile::default_value()).unwrap(),
            Default::default(),
            &6_000_000.into(),
            Default::default(),
            Default::default(),
        )
        .unwrap()
        .open("chain", Default::default())
        .unwrap();
        let database = open.chain().database().clone();
        let mut prepared = runtime::Prepared::new(open, Default::default()).unwrap();
        let mut commands = crate::pow::Config::with_production(crate::pow::Commands::new(
            AccountPublicKey([42; 32]),
        ));
        commands.workers.keys = Some(keys::Config::new(
            directory.join("keys"),
            b"isolated monitor fixture".to_vec(),
        ));
        commands.workers.admission.origins_interval = None;
        commands.connections.network.listen = Some(std::net::SocketAddrV4::new(
            std::net::Ipv4Addr::LOCALHOST,
            0,
        ));
        commands.connections.network.startup.include_default_peers = false;
        commands
            .connections
            .network
            .registry
            .policy
            .maximum_outbound = 0.into();
        commands.connections.network.registry.policy.maximum_probes = 0.into();
        commands.poll = Duration::from_millis(2);
        let mut settings = runtime::Settings::OnDemand(Box::new(runtime::OnDemand {
            config: commands,
            clock: Arc::new(Clock(AtomicU64::new(1_000_000))),
        }));
        if metrics {
            prepared
                .configure_metrics(&config.resolve(&context).unwrap(), &mut settings)
                .unwrap();
        }
        let configuration = auto.map(|_| {
            let parent =
                ae_sync::resilience::Parent::new(database.clone(), Default::default()).unwrap();
            settings.retain_resilience(&parent);
            let live = crate::configuration::updates::Owner::new(
                config,
                Arc::new(context),
                parent.source(),
            )
            .unwrap();
            prepared.retain_http_configuration(live.client());
            live
        });
        let running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        within(async {
            while !handle.status().ready {
                assert!(handle.status().running && handle.status().failure.is_none());
                handle.changed().await.unwrap();
            }
        })
        .await;
        assert!(handle.monitoring().is_none());
        Self {
            directory,
            running: Some(running),
            handle,
            database,
            configuration,
        }
    }
    fn owner(&self, settings: Settings, permit: Permit, parent: &continuity::Parent) -> Owner {
        Owner::prepare_with_publication(
            settings,
            self.database.clone(),
            permit,
            Some(parent.reserve().unwrap()),
        )
        .unwrap()
    }
    fn pool(&self) -> worker::Client {
        self.handle
            .worker_bindings()
            .unwrap()
            .admission
            .current()
            .unwrap()
            .client
    }
    async fn saturate_snapshots(&self) -> Vec<ae_chain::repository::View<snapshots::Reader>> {
        let owner = snapshots::Owner::current(&self.database).unwrap();
        until(|| owner.live_snapshots() == 0).await;
        let readers = (0..snapshots::Config::default().maximum_snapshots)
            .map(|_| owner.view().unwrap().value)
            .collect::<Vec<_>>();
        assert_eq!(readers.len(), 8);
        assert_eq!(owner.live_snapshots(), 8);
        assert!(matches!(owner.view(), Err(snapshots::Error::ResourceLimit)));
        readers
    }
    async fn block(&self, kind: Kind) {
        let request = self
            .handle
            .commands()
            .unwrap()
            .client
            .submit(BlockCommand::Blocks { count: 1, kind })
            .unwrap();
        let completed = within(async {
            let waiting = request.wait();
            tokio::pin!(waiting);
            loop {
                tokio::select! {
                    result = &mut waiting => break result.unwrap(),
                    _ = tokio::time::sleep(Duration::from_millis(2)) => {
                        while self.handle.try_output().is_some() {}
                    }
                }
            }
        })
        .await;
        assert!(completed.result.as_ref().unwrap().command.result.is_ok());
    }
    async fn check_spend_and_confirm(&self, monitor: &Handle, hash: Hash256) {
        let transactions = within(self.pool().peek(10, None, None).unwrap())
            .await
            .unwrap();
        assert_eq!(transactions.len(), 1);
        assert_eq!(transactions[0].hash(), hash);
        let TransactionLeaf::Spend(spend) = transactions[0].transaction().leaf() else {
            panic!("real monitor self-spend");
        };
        assert_eq!(spend.sender(), signer().public_key());
        assert_eq!(spend.recipient().value, signer().public_key().0);
        assert_eq!(spend.nonce(), &1.into());
        assert_eq!(spend.ttl(), &10.into());
        assert_eq!(spend.fee(), &100_000_000_000_000u64.into());
        self.block(Kind::Key).await;
        self.block(Kind::Micro).await;
        self.block(Kind::Key).await;
        let revision = self.database.view().unwrap().status().revision;
        until(|| monitor.status().revision == Some(revision)).await;
        assert!(
            self.database
                .view()
                .unwrap()
                .location(hash)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            (
                monitor.status().submitted,
                monitor.status().confirmed,
                monitor.status().expired,
                monitor.status().queued
            ),
            (1, 1, 0, 0)
        );
    }
    async fn stop(mut self) {
        let exit = within(self.running.take().unwrap().shutdown())
            .await
            .unwrap();
        assert!(exit.status().joined);
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        self.handle.request_shutdown();
        self.running.take();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}
fn no_publication(monitor: &Handle) {
    let status = monitor.status();
    assert_eq!(status.revision, None);
    assert_eq!(
        (status.submitted, status.queued, status.publication_attempts),
        (0, 0, 0)
    );
    assert!(!status.publisher_running && !status.publication_in_flight);
    assert!(status.publisher_joined);
}

#[tokio::test]
async fn initial_snapshot_refusal_defers_periodic_until_baseline_in_both_backends() {
    for persist in [false, true] {
        let node = Node::start(persist).await;
        let parent = continuity::Parent::default();
        let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
        let monitor = owner.handle();
        let mut first = monitor.observation_probe().hold_next();
        let mut publication = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforePreparation);
        let readers = node.saturate_snapshots().await;
        owner.bind(node.handle.clone());
        within(first.entered()).await.unwrap();
        let mut retry = monitor.observation_probe().hold_next();
        first.release().unwrap();
        within(retry.entered()).await.unwrap();
        assert_eq!(monitor.status().last_error, Some(Error::Unavailable));
        assert!(monitor.status().publishing);
        no_publication(&monitor);
        drop(readers);
        assert!(
            within(node.pool().peek(10, None, None).unwrap())
                .await
                .unwrap()
                .is_empty()
        );
        retry.release().unwrap();
        // The one-hour interval was not scheduled on a refused baseline read.
        // Only an actual child reaching its real preparation boundary releases this.
        within(publication.entered()).await.unwrap();
        until(|| monitor.status().revision.is_some()).await;
        publication.release().unwrap();
        until(|| monitor.status().submitted == 1).await;
        monitor.stop_publishing().unwrap();
        until(|| !monitor.status().publishing).await;
        let hash = monitor.status().last_transaction.unwrap();
        node.check_spend_and_confirm(&monitor, hash).await;
        within(owner.finish()).await.unwrap();
        assert!(monitor.status().joined);
        node.stop().await;
    }
}

#[tokio::test]
async fn initial_single_refusal_preserves_missing_key_precedence_and_never_replays() {
    for secret in [true, false] {
        let node = Node::start(false).await;
        let parent = continuity::Parent::default();
        let mut owner = node.owner(settings(false, secret), Permit::immediate(), &parent);
        let monitor = owner.handle();
        let mut first = monitor.observation_probe().hold_next();
        let readers = node.saturate_snapshots().await;
        // Poll exactly once to enqueue the real Single before binding the owner.
        let mut single = Box::pin(monitor.single_transaction());
        poll_fn(|cx| {
            assert!(single.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(monitor.status().outstanding_commands, 1);
        owner.bind(node.handle.clone());
        within(first.entered()).await.unwrap();
        let mut retry = monitor.observation_probe().hold_next();
        first.release().unwrap();
        within(retry.entered()).await.unwrap();
        assert_eq!(
            within(single).await,
            Err(if secret {
                Error::Unavailable
            } else {
                Error::NoSigningKey
            })
        );
        no_publication(&monitor);
        assert_eq!(monitor.status().outstanding_commands, 0);
        drop(readers);
        retry.release().unwrap();
        until(|| monitor.status().revision.is_some()).await;
        assert!(
            within(node.pool().peek(10, None, None).unwrap())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(monitor.status().submitted, 0);
        if secret {
            let hash = within(monitor.single_transaction()).await.unwrap();
            node.check_spend_and_confirm(&monitor, hash).await;
        } else {
            assert_eq!(
                within(monitor.single_transaction()).await,
                Err(Error::NoSigningKey)
            );
            assert_eq!(monitor.status().submitted, 0);
        }
        within(owner.finish()).await.unwrap();
        node.stop().await;
    }
}

#[tokio::test]
async fn initial_single_keeps_pending_ready_and_discarded_permit_errors() {
    let node = Node::start(false).await;
    let parent = continuity::Parent::default();
    let issuer = Issuer::default();
    let permit = issuer.bind().unwrap();
    let owner = node.owner(settings(false, false), permit.clone(), &parent);
    let monitor = owner.handle();
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(Error::Unavailable)
    );
    issuer.ready(&permit).unwrap();
    assert_eq!(monitor.status().publication, PublicationState::Ready);
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(Error::Unavailable)
    );
    issuer.discard();
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(Error::Closed)
    );
    assert_eq!(monitor.status().outstanding_commands, 0);
    no_publication(&monitor);
    within(owner.finish()).await.unwrap();
    assert!(monitor.status().joined);
    drop(parent.reserve().unwrap());
    node.stop().await;
}

#[tokio::test]
async fn closing_before_first_baseline_joins_an_empty_reusable_capsule() {
    let node = Node::start(false).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut first = monitor.observation_probe().hold_next();
    let readers = node.saturate_snapshots().await;
    owner.bind(node.handle.clone());
    within(first.entered()).await.unwrap();
    let mut retry = monitor.observation_probe().hold_next();
    first.release().unwrap();
    within(retry.entered()).await.unwrap();
    no_publication(&monitor);
    monitor.close();
    drop(readers);
    retry.release().unwrap();
    within(owner.finish()).await.unwrap();
    assert!(monitor.status().joined);
    assert_eq!(monitor.status().queued, 0);
    assert_eq!(monitor.status().revision, None);
    // No invented checkpoint and no uninitialized queued hash to park.
    drop(parent.reserve().unwrap());
    node.stop().await;
}

#[tokio::test]
async fn later_observation_read_refusal_keeps_dispatch_and_owned_receipt_live() {
    let node = Node::start(false).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let baseline = monitor.status().revision;
    let mut first = monitor.observation_probe().hold_next();
    within(first.entered()).await.unwrap();
    let readers = node.saturate_snapshots().await;
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let mut second = monitor.observation_probe().hold_next();
    first.release().unwrap();
    within(second.entered()).await.unwrap();
    // This iteration has consumed the Single. Its next read still really fails,
    // but the already-established baseline must allow the new publisher child.
    let mut third = monitor.observation_probe().hold_next();
    let mut preparing = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforePreparation);
    second.release().unwrap();
    within(preparing.entered()).await.unwrap();
    within(third.entered()).await.unwrap();
    assert_eq!(monitor.status().revision, baseline);
    assert_eq!(monitor.status().last_error, Some(Error::Unavailable));
    assert!(monitor.status().publication_in_flight);
    drop(readers);
    let mut receipt = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    preparing.release().unwrap();
    within(receipt.entered()).await.unwrap();
    assert_eq!(monitor.status().publication_attempts, 1);
    // One real ticket remains owned while observation recovers. No transaction
    // is mined before completion in this test; late confirmation ordering is separate.
    third.release().unwrap();
    receipt.release().unwrap();
    let hash = within(single).await.unwrap();
    assert_eq!(monitor.status().publication_attempts, 1);
    node.check_spend_and_confirm(&monitor, hash).await;
    within(owner.finish()).await.unwrap();
    assert!(monitor.status().publisher_joined && monitor.status().joined);
    node.stop().await;
}

#[tokio::test]
async fn closing_during_first_observation_keeps_queued_single_closed_precedence() {
    let node = Node::start(false).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, false), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut observation = monitor.observation_probe().hold_next();
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    owner.bind(node.handle.clone());
    within(observation.entered()).await.unwrap();
    assert!(node.handle.status().ready);
    monitor.close();
    observation.release().unwrap();
    assert_eq!(within(single).await, Err(Error::Closed));
    within(owner.finish()).await.unwrap();
    no_publication(&monitor);
    assert!(monitor.status().joined);
    assert_eq!(monitor.status().outstanding_commands, 0);
    node.stop().await;
}

#[tokio::test]
async fn startup_conflict_fails_the_monitor_and_closes_a_pending_single_before_observation() {
    use ae_sync::{
        observe::registry::Kind,
        routing::{Name, Part},
    };
    let node = Node::start_configured(false, true).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, false), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let name: Name = ["ae", "epoch", "aemon", "gen_stats", "tx", "monitoring"]
        .into_iter()
        .map(Part::atom)
        .collect();
    within(registry.create(&name, Kind::Counter, true).unwrap())
        .await
        .unwrap();
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    owner.bind(node.handle.clone());
    let response = within(single).await;
    let result = within(owner.finish()).await;
    node.stop().await;
    let failure = Error::StartupMetricConflict("gen_stats.tx.monitoring");
    assert_eq!(result, Err(failure.clone()));
    assert_eq!(monitor.status().failure, Some(failure));
    assert_eq!(response, Err(Error::Closed));
    no_publication(&monitor);
    let status = monitor.status();
    assert!(status.joined && status.statistics.joined);
    assert_eq!(status.outstanding_commands, 0);
    assert_eq!(status.statistics.restarts, 0);
    assert_eq!(status.statistics.requests, 0);
    assert_eq!(status.metric_errors, 1);
}

async fn occupy_registry(
    client: &ae_sync::observe::registry::Client,
) -> Vec<ae_sync::observe::registry::Ticket<()>> {
    use ae_sync::{
        observe::{registry, reporter::Limits},
        routing::{Name, Part},
    };
    let name: Name = ["ae", "epoch", "test", "held"]
        .into_iter()
        .map(Part::atom)
        .collect();
    let mut credits = Vec::new();
    let limit = Limits::default().requests;
    within(async {
        while credits.len() < limit {
            let ticket = client.ensure(&name, registry::Kind::Counter, true);
            match ticket {
                Ok(ticket) => credits.push(ticket),
                Err(registry::Error::Busy) => tokio::time::sleep(Duration::from_millis(2)).await,
                Err(error) => panic!("registry unavailable: {error:?}"),
            }
        }
    })
    .await;
    assert_eq!(client.info().pending, limit);
    assert!(matches!(
        client.ensure(&name, registry::Kind::Counter, true),
        Err(registry::Error::Busy)
    ));
    credits
}

#[tokio::test]
async fn registration_backlog_startup_waits_before_observation_and_rechecks_conflicts() {
    use ae_sync::{
        observe::registry,
        routing::{Name, Part},
    };
    let node = Node::start_configured(false, true).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let name: Name = ["ae", "epoch", "aemon", "gen_stats", "tx", "monitoring"]
        .into_iter()
        .map(Part::atom)
        .collect();
    within(
        registry
            .create(&name, registry::Kind::Counter, true)
            .unwrap(),
    )
    .await
    .unwrap();
    let held = occupy_registry(&registry).await;
    owner.bind(node.handle.clone());
    // Publishing records the pending automatic Start on the first owner
    // iteration. Initial observer registration must still be incomplete.
    until(|| monitor.status().publishing).await;
    let blocked = monitor.status();
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(held);
    let response = within(single).await;
    let result = within(owner.finish()).await;
    node.stop().await;
    assert_eq!(
        blocked.metric_errors, 0,
        "registry backlog skipped initial ensures"
    );
    assert_eq!(blocked.revision, None);
    assert_eq!(blocked.publication_attempts, 0);
    assert_eq!(response, Err(Error::Closed));
    assert_eq!(
        result,
        Err(Error::StartupMetricConflict("gen_stats.tx.monitoring"))
    );
    no_publication(&monitor);
    let state = monitor.status();
    assert_eq!((state.metric_errors, state.outstanding_commands), (1, 0));
    assert!(state.joined && state.statistics.joined);
}

#[tokio::test]
async fn registration_backlog_startup_shutdown_releases_all_accepted_work() {
    let node = Node::start_configured(false, true).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let held = occupy_registry(&registry).await;
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    owner.bind(node.handle.clone());
    until(|| monitor.status().publishing).await;
    no_publication(&monitor);
    within(owner.finish()).await.unwrap();
    assert_eq!(within(single).await, Err(Error::Closed));
    no_publication(&monitor);
    let state = monitor.status();
    assert!(state.joined && state.statistics.joined && !state.publishing);
    assert_eq!((state.metric_errors, state.outstanding_commands), (0, 0));
    drop(held);
    let mut fresh = node.owner(settings(false, true), Permit::immediate(), &parent);
    let handle = fresh.handle();
    fresh.bind(node.handle.clone());
    until(|| handle.status().revision.is_some()).await;
    assert_eq!(handle.status().metric_errors, 0);
    within(fresh.finish()).await.unwrap();
    node.stop().await;
}

#[tokio::test]
async fn registration_backlog_publisher_retries_and_rejects_calls_on_the_revealed_conflict() {
    use ae_sync::{
        observe::registry,
        routing::{Name, Part},
    };
    let node = Node::start_configured(false, true).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let name: Name = ["ae", "epoch", "aemon", "publisher", "balance"]
        .into_iter()
        .map(Part::atom)
        .collect();
    within(
        registry
            .create(&name, registry::Kind::Counter, true)
            .unwrap(),
    )
    .await
    .unwrap();
    let held = occupy_registry(&registry).await;
    monitor.start_publishing().unwrap();
    until(|| monitor.status().publisher_registering).await;
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(monitor.status().publication_attempts, 0);
    assert_eq!(monitor.status().metric_errors, 0);
    drop(held);
    assert_eq!(
        within(single).await,
        Err(Error::PublisherMetricConflict("publisher.balance"))
    );
    until(|| !monitor.status().publishing).await;
    let state = monitor.status();
    assert_eq!(
        (
            state.metric_errors,
            state.publisher_restarts,
            state.outstanding_commands
        ),
        (1, 1, 0)
    );
    assert_eq!((state.publication_attempts, state.submitted), (0, 0));
    within(owner.finish()).await.unwrap();
    node.stop().await;
}

#[tokio::test]
async fn registration_backlog_startup_timeout_is_terminal_and_closes_accepted_calls() {
    let node = Node::start_configured(false, true).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let held = occupy_registry(&registry).await;
    owner.bind(node.handle.clone());
    until(|| monitor.status().publishing).await;
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(Error::Closed)
    );
    let failure = Error::MetricRegistrationTimeout("publisher.queue.size");
    assert_eq!(within(owner.finish()).await, Err(failure.clone()));
    no_publication(&monitor);
    let state = monitor.status();
    assert_eq!(state.failure, Some(failure));
    assert_eq!((state.metric_errors, state.outstanding_commands), (1, 0));
    assert!(state.joined && state.statistics.joined);
    drop(held);
    node.stop().await;
}

#[tokio::test]
async fn registration_backlog_publisher_timeout_replaces_only_the_publisher() {
    let node = Node::start_configured(false, true).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let held = occupy_registry(&registry).await;
    monitor.start_publishing().unwrap();
    until(|| monitor.status().publisher_registering).await;
    let failure = Error::MetricRegistrationTimeout("publisher.balance");
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(failure.clone())
    );
    until(|| !monitor.status().publishing).await;
    let state = monitor.status();
    assert_eq!(state.last_error, Some(failure));
    assert_eq!(
        (
            state.publisher_restarts,
            state.statistics.restarts,
            state.metric_errors
        ),
        (1, 0, 1)
    );
    assert_eq!(
        (state.publication_attempts, state.outstanding_commands),
        (0, 0)
    );
    assert!(state.failure.is_none());
    drop(held);
    monitor.start_publishing().unwrap();
    until(|| monitor.status().submitted == 1).await;
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    assert_eq!(monitor.status().publication_attempts, 1);
    within(owner.finish()).await.unwrap();
    node.stop().await;
}

#[tokio::test]
async fn registration_backlog_statistics_timeout_retries_the_permanent_worker() {
    use test_support::StatisticsPoint;
    let node = Node::start_configured(false, true).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let probe = monitor.statistics_probe();
    let mut replied = probe.hold_next(StatisticsPoint::AfterReply);
    probe.retire_next(StatisticsPoint::AfterReply);
    node.block(Kind::Key).await;
    within(replied.entered()).await.unwrap();
    until(|| monitor.status().statistics.completed == 1).await;
    let held = occupy_registry(&registry).await;
    replied.release().unwrap();
    within(async {
        while monitor.status().statistics.initialization_failures == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    drop(held);
    until(|| !monitor.status().statistics.registering).await;
    let state = monitor.status();
    assert_eq!(
        (
            state.publisher_restarts,
            state.statistics.restarts,
            state.statistics.initialization_failures
        ),
        (0, 2, 1)
    );
    assert_eq!(
        state.last_error,
        Some(Error::MetricRegistrationTimeout("gen_stats.tx.total"))
    );
    assert_eq!(
        (state.statistics.completed, state.statistics.requests),
        (1, 1)
    );
    assert!(state.failure.is_none());
    node.block(Kind::Key).await;
    until(|| monitor.status().statistics.completed == 2).await;
    assert_eq!(monitor.status().statistics.requests, 2);
    within(owner.finish()).await.unwrap();
    node.stop().await;
}

fn set_autostart(node: &Node, enabled: bool) {
    let live = node.configuration.as_ref().unwrap().client();
    let patch = Configuration::from_value(json!({
        "monitoring":{"publisher":{"autostart":enabled}}
    }))
    .unwrap();
    live.update(patch, false, None, || true).unwrap();
    assert_eq!(live.monitoring_publisher_autostart(), Ok(enabled));
}

async fn startup_switch(initial: bool, enabled: bool) {
    let node = Node::start_with_cache(false, true, Some(initial)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(initial, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    // OTP enters the watcher after all observer ensures and before publisher init.
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    set_autostart(&node, enabled);
    let mut next = monitor.observation_probe().hold_next();
    watcher.release().unwrap();
    within(next.entered()).await.unwrap();
    let initialized = monitor.status();
    // Once the publisher exists a configuration update alone must neither
    // cancel its outstanding Start nor enqueue another one.
    set_autostart(&node, !enabled);
    next.release().unwrap();
    if !initialized.publishing {
        monitor.start_publishing().unwrap();
    }
    until(|| monitor.status().submitted == 1).await;
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    let state = monitor.status();
    let pool = within(node.pool().peek(10, None, None).unwrap())
        .await
        .unwrap();
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert!(initialized.revision.is_some());
    assert_eq!(
        initialized.publishing, enabled,
        "publisher init read stale autostart"
    );
    assert_eq!(
        (
            state.publication_attempts,
            state.submitted,
            state.metric_errors
        ),
        (1, 1, 0)
    );
    assert_eq!(pool.len(), 1);
    assert_eq!(state.last_transaction, Some(pool[0].hash()));
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    assert!(monitor.status().joined);
}

#[tokio::test]
async fn startup_autostart_enables_at_watcher_completion() {
    startup_switch(false, true).await;
}

#[tokio::test]
async fn startup_autostart_disables_at_watcher_completion() {
    startup_switch(true, false).await;
}

#[tokio::test]
async fn startup_autostart_keeps_unchanged_choices() {
    startup_switch(false, false).await;
    startup_switch(true, true).await;
}

#[tokio::test]
async fn startup_autostart_waits_for_commit_and_honors_stop() {
    use ae_sync::{
        observe::registry,
        routing::{Name, Part},
    };
    for stop in [false, true] {
        let node = Node::start_with_cache(false, true, Some(false)).await;
        let parent = continuity::Parent::default();
        let issuer = Issuer::default();
        let permit = issuer.bind().unwrap();
        let mut owner = node.owner(settings(true, true), permit.clone(), &parent);
        let monitor = owner.handle();
        let registry = node.handle.metrics().unwrap().registry().unwrap();
        let name: Name = ["ae", "epoch", "aemon", "publisher", "balance"]
            .into_iter()
            .map(Part::atom)
            .collect();
        owner.bind(node.handle.clone());
        until(|| monitor.status().revision.is_some()).await;
        issuer.ready(&permit).unwrap();
        if stop {
            monitor.stop_publishing().unwrap();
            until(|| monitor.status().outstanding_commands == 0).await;
        }
        let mut before = monitor.observation_probe().hold_next();
        within(before.entered()).await.unwrap();
        assert_eq!(registry.metric_info(&name), Err(registry::Error::NotFound));
        assert_eq!(monitor.status().publication_attempts, 0);
        assert_eq!(
            monitor.timer_slots.load(Ordering::Acquire),
            usize::from(!stop)
        );
        set_autostart(&node, true);
        issuer.commit().unwrap();
        let mut after = monitor.observation_probe().hold_next();
        before.release().unwrap();
        within(after.entered()).await.unwrap();
        assert_eq!(monitor.status().publishing, !stop);
        if stop {
            assert_eq!(registry.metric_info(&name), Err(registry::Error::NotFound));
            monitor.start_publishing().unwrap();
        }
        after.release().unwrap();
        until(|| monitor.status().submitted == 1).await;
        assert!(registry.metric_info(&name).is_ok());
        within(owner.finish()).await.unwrap();
        assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
        assert_eq!(monitor.status().publication_attempts, 1);
        node.stop().await;
    }
}

#[tokio::test]
async fn startup_autostart_disable_preserves_explicit_start() {
    let node = Node::start_with_cache(false, true, Some(true)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    monitor.start_publishing().unwrap();
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 2);
    assert_eq!(monitor.status().outstanding_commands, 0);
    set_autostart(&node, false);
    watcher.release().unwrap();
    until(|| monitor.status().submitted == 1).await;
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    within(owner.finish()).await.unwrap();
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    assert_eq!(monitor.status().publication_attempts, 1);
    node.stop().await;
}

#[tokio::test]
async fn startup_autostart_late_enable_cannot_displace_reserved_slots() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let slots: Vec<_> = (0..MAX_PUBLISHER_TIMERS)
        .map(|_| publisher_owner::TimerSlot::reserve(&monitor.timer_slots).unwrap())
        .collect();
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    set_autostart(&node, true);
    watcher.release().unwrap();
    until(|| monitor.status().revision.is_some()).await;
    let status = monitor.status();
    assert_eq!(status.last_error, Some(Error::Capacity));
    assert!(!status.publishing);
    assert_eq!(monitor.start_publishing(), Err(Error::Capacity));
    assert_eq!(
        monitor.timer_slots.load(Ordering::Acquire),
        MAX_PUBLISHER_TIMERS
    );
    drop(slots);
    monitor.start_publishing().unwrap();
    until(|| monitor.status().submitted == 1).await;
    within(owner.finish()).await.unwrap();
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    assert_eq!(monitor.status().publication_attempts, 1);
    node.stop().await;
}

fn balance_metric() -> ae_sync::routing::Name {
    ["ae", "epoch", "aemon", "publisher", "balance"]
        .into_iter()
        .map(ae_sync::routing::Part::atom)
        .collect()
}

enum StartPhase {
    Initializing,
    Registering,
}

async fn commands_at_startup(
    node: &Node,
    monitor: &Handle,
    start_first: bool,
    phase: StartPhase,
    resume: impl FnOnce(),
) {
    use ae_sync::observe::registry;
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let mut registration = monitor.hold_next_publisher_registration();
    let mut job = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforePreparation);
    // If the automatic Start is already registering it owns one complete
    // group before either caller can run. Otherwise it follows both.
    let automatic = usize::from(matches!(phase, StartPhase::Registering));
    if start_first {
        monitor.start_publishing().unwrap();
    }
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    if !start_first {
        monitor.start_publishing().unwrap();
    }
    assert_eq!(monitor.status().outstanding_commands, 2);
    resume();

    // An ensure group and a Single cannot enter concurrently. Hold each
    // completed registration until the next observation point is armed.
    let mut groups = automatic;
    loop {
        let registered = within(async {
            tokio::select! {
                result = registration.entered() => { result.unwrap(); true }
                result = job.entered() => { result.unwrap(); false }
            }
        })
        .await;
        if !registered {
            break;
        }
        groups += 1;
        assert!(groups <= 2);
        let next = monitor.hold_next_publisher_registration();
        registration.release().unwrap();
        registration = next;
    }
    let info = registry.metric_info(&balance_metric());
    let success = ["ae", "epoch", "aemon", "publisher", "post_tx", "success"]
        .into_iter()
        .map(ae_sync::routing::Part::atom)
        .collect();
    let counter = registry.metric_info(&success);
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 2);
    // Stop both periodic chains while the Single owns its receipt.
    monitor.stop_publishing().unwrap();
    until(|| monitor.status().outstanding_commands == 1 && !monitor.status().publishing).await;
    job.release().unwrap();
    let hash = within(single).await.unwrap();
    let pool = within(node.pool().peek(10, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    assert_eq!(monitor.status().publication_attempts, 1);
    assert_eq!(monitor.status().submitted, 1);
    assert_eq!(pool.len(), 1);
    assert_eq!(pool[0].hash(), hash);
    assert_eq!(
        groups,
        automatic + usize::from(start_first),
        "implicit Start overtook accepted commands"
    );
    if groups != 0 {
        assert!(counter.is_ok());
        assert!(
            info.is_ok(),
            "an earlier Start must register before the Single"
        );
    } else {
        assert_eq!(counter, Err(registry::Error::NotFound));
        assert_eq!(info, Err(registry::Error::NotFound));
    }
}

async fn startup_mailbox(start_first: bool, reserved: bool) {
    let node = Node::start_with_cache(false, true, Some(reserved)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(reserved, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    assert_eq!(
        monitor.timer_slots.load(Ordering::Acquire),
        usize::from(reserved)
    );
    commands_at_startup(
        &node,
        &monitor,
        start_first,
        StartPhase::Initializing,
        || {
            if !reserved {
                set_autostart(&node, true);
            }
            watcher.release().unwrap();
        },
    )
    .await;
    within(owner.finish()).await.unwrap();
    // A Single ahead of both Starts succeeds before the success counter exists.
    assert_eq!(monitor.status().metric_errors, u64::from(!start_first));
    node.stop().await;
}

#[tokio::test]
async fn startup_autostart_mailbox_manual_then_single() {
    startup_mailbox(true, false).await;
}

#[tokio::test]
async fn startup_autostart_mailbox_single_then_manual() {
    startup_mailbox(false, false).await;
}

#[tokio::test]
async fn startup_reserved_mailbox_manual_then_single() {
    startup_mailbox(true, true).await;
}

#[tokio::test]
async fn startup_reserved_mailbox_single_then_manual() {
    startup_mailbox(false, true).await;
}

async fn restart_mailbox(start_first: bool) {
    use ae_sync::observe::registry::Kind;
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let name = balance_metric();
    within(registry.create(&name, Kind::Counter, true).unwrap())
        .await
        .unwrap();
    let mut failed = monitor.hold_next_publisher_replacement();
    monitor.start_publishing().unwrap();
    within(failed.entered()).await.unwrap();
    within(registry.delete(&name).unwrap()).await.unwrap();

    // The existing cache acceptance callback runs with its lock held.
    // The replacement must acquire it after discarding the old mailbox.
    let (entered, blocked) = tokio::sync::oneshot::channel();
    let (resume, wait) = std::sync::mpsc::channel();
    let live = node.configuration.as_ref().unwrap().client();
    let update = tokio::task::spawn_blocking(move || {
        let patch =
            Configuration::from_value(json!({"monitoring":{"publisher":{"autostart":true}}}))
                .unwrap();
        live.update(patch, false, None, || {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).is_ok()
        })
    });
    within(blocked).await.unwrap();
    // Hold the next observation explicitly. The cache read now leaves
    // the coordinator free to drain commands between observer turns.
    let mut observing = monitor.observation_probe().hold_next();
    failed.release().unwrap();
    within(observing.entered()).await.unwrap();
    assert_eq!(monitor.status().publisher_restarts, 1);
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    commands_at_startup(
        &node,
        &monitor,
        start_first,
        StartPhase::Initializing,
        || {
            resume.send(()).unwrap();
            observing.release().unwrap();
        },
    )
    .await;
    within(update).await.unwrap().unwrap();
    within(owner.finish()).await.unwrap();
    assert_eq!(monitor.status().publisher_restarts, 1);
    // The failed registration contributes one error. A Single ahead of
    // both Starts also updates the still absent post_tx.success counter.
    assert_eq!(monitor.status().metric_errors, 1 + u64::from(!start_first));
    assert!(monitor.status().failure.is_none());
    node.stop().await;
}

#[tokio::test]
async fn startup_reserved_mailbox_replacement_manual_then_single() {
    restart_mailbox(true).await;
}

#[tokio::test]
async fn startup_reserved_mailbox_replacement_single_then_manual() {
    restart_mailbox(false).await;
}

async fn pending_mailbox(start_first: bool) {
    let node = Node::start_with_cache(false, true, Some(true)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut pending = monitor.hold_next_publisher_registration();
    owner.bind(node.handle.clone());
    within(pending.entered()).await.unwrap();
    // The automatic Start owns the publisher. Hold the coordinator as
    // well so both callers enter before it can drain another command.
    let mut observing = monitor.observation_probe().hold_next();
    within(observing.entered()).await.unwrap();
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    assert_eq!(monitor.status().publication_attempts, 0);
    commands_at_startup(
        &node,
        &monitor,
        start_first,
        StartPhase::Registering,
        || {
            pending.release().unwrap();
            observing.release().unwrap();
        },
    )
    .await;
    within(owner.finish()).await.unwrap();
    assert_eq!(monitor.status().publisher_restarts, 0);
    assert_eq!(monitor.status().metric_errors, 0);
    node.stop().await;
}

#[tokio::test]
async fn startup_pending_mailbox_manual_then_single() {
    pending_mailbox(true).await;
}

#[tokio::test]
async fn startup_pending_mailbox_single_then_manual() {
    pending_mailbox(false).await;
}

fn set_observer_filter(node: &Node, account: AccountPublicKey) {
    let live = node.configuration.as_ref().unwrap().client();
    let patch = Configuration::from_value(json!({"monitoring":{"publisher":{
        "pubkey":api::encode(ApiType::AccountPubkey,&account.0),
        "autostart":false
    }}}))
    .unwrap();
    live.update(patch, false, None, || true).unwrap();
    assert_eq!(live.monitoring_statistics_account(), Ok(Some(account)));
}

fn generation_max(node: &Node, field: &str) -> num_bigint::BigInt {
    use ae_sync::{
        observe::{
            registry::{Reading, Value},
            reporter::Points,
        },
        routing::Part,
    };
    let name = ["ae", "epoch", "aemon", "gen_stats", "tx", field]
        .into_iter()
        .map(Part::atom)
        .collect();
    let client = node.handle.metrics().unwrap().registry().unwrap();
    let Reading::Values(samples) = client.get_value(&name, &Points::default_points()).unwrap()
    else {
        panic!("generation histogram is missing")
    };
    let Value::Integer(max) = &samples
        .iter()
        .find(|(k, _)| *k == Part::atom("max"))
        .unwrap()
        .1
    else {
        panic!("generation count is not an integer")
    };
    max.clone()
}

async fn observer_selection(on_chain: bool, statistics: bool) -> (u64, usize, num_bigint::BigInt) {
    let node = Node::start_with_cache(false, true, Some(true)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let credits = occupy_registry(&registry).await;
    let mut watcher = monitor.observation_probe().hold_next();
    let mut split = (on_chain != statistics).then(|| monitor.hold_next_statistics_initialization());
    owner.bind(node.handle.clone());
    until(|| monitor.status().publishing).await;
    no_publication(&monitor);
    let account = |include| {
        if include {
            signer().public_key()
        } else {
            AccountPublicKey([42; 32])
        }
    };
    set_observer_filter(&node, account(on_chain));
    drop(credits);
    if let Some(mut reading) = split.take() {
        within(reading.entered()).await.unwrap();
        set_observer_filter(&node, account(statistics));
        reading.release().unwrap();
    }
    within(watcher.entered()).await.unwrap();
    // Restore the original account after both observers initialize and
    // before posting. Neither observer should follow subsequent changes.
    set_observer_filter(&node, signer().public_key());
    watcher.release().unwrap();
    until(|| monitor.status().revision.is_some()).await;
    assert!(!monitor.status().publishing);
    let hash = within(monitor.single_transaction()).await.unwrap();
    node.block(Kind::Key).await;
    node.block(Kind::Micro).await;
    node.block(Kind::Key).await;
    let revision = node.database.view().unwrap().status().revision;
    until(|| monitor.status().revision == Some(revision)).await;
    assert!(
        node.database
            .view()
            .unwrap()
            .location(hash)
            .unwrap()
            .is_some()
    );
    let status = monitor.status();
    let total = generation_max(&node, "total");
    let matching = generation_max(&node, "monitoring");
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert_eq!(
        (status.submitted, status.expired, status.statistics.restarts),
        (1, 0, 0)
    );
    assert_eq!(total, 1.into());
    assert!(monitor.status().joined && monitor.status().statistics.joined);
    (status.confirmed, status.queued, matching)
}

#[tokio::test]
async fn startup_observer_filter_on_chain_after_registration() {
    let (confirmed, queued, _) = observer_selection(false, false).await;
    assert_eq!(
        (confirmed, queued),
        (0, 1),
        "on-chain observer retained its prepared filter"
    );
}

#[tokio::test]
async fn startup_observer_filter_generation_after_registration() {
    let (_, _, matching) = observer_selection(false, false).await;
    assert_eq!(
        matching,
        0.into(),
        "generation observer retained its prepared filter"
    );
}

#[tokio::test]
async fn startup_observer_filter_on_chain_precedes_statistics_change() {
    assert_eq!(observer_selection(true, false).await, (1, 0, 0.into()));
}

#[tokio::test]
async fn startup_observer_filter_statistics_sees_later_change() {
    assert_eq!(observer_selection(false, true).await, (0, 1, 1.into()));
}

async fn observer_restart_at(publication: PublicationState, recovery: bool) {
    use test_support::StatisticsPoint;

    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let issuer = Issuer::default();
    if recovery {
        issuer.recovery().unwrap();
    }
    let permit = issuer.bind().unwrap();
    issuer.pending(&permit, recovery).unwrap();
    let mut owner = node.owner(settings(false, true), permit.clone(), &parent);
    let monitor = owner.handle();
    // The candidate is prepared for A while the published cache still belongs to B.
    set_observer_filter(&node, AccountPublicKey([42; 32]));
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    assert_eq!(monitor.status().publication, PublicationState::Pending);
    let mut initializing = monitor.hold_next_statistics_initialization();
    monitor
        .statistics_probe()
        .retire_next(StatisticsPoint::BeforeAcquisition);
    node.block(Kind::Key).await;
    within(initializing.entered()).await.unwrap();
    let revision = node.database.view().unwrap().status().revision;
    assert!(monitor.status().statistics.registering);
    assert_eq!(monitor.status().statistics.restarts, 1);
    if publication != PublicationState::Pending {
        issuer.ready(&permit).unwrap();
    }
    if publication == PublicationState::Active {
        // Commit before the restarted worker takes its snapshot. It must now use B.
        issuer.commit().unwrap();
    } else {
        assert_eq!(
            within(monitor.single_transaction()).await,
            Err(Error::Unavailable)
        );
    }
    assert_eq!(monitor.status().publication, publication);
    initializing.release().unwrap();
    until(|| {
        let status = monitor.status();
        status.revision == Some(revision) && !status.statistics.registering
    })
    .await;
    // Change the cache only after the worker captured its filter.
    set_observer_filter(&node, signer().public_key());
    if publication == PublicationState::Pending {
        issuer.ready(&permit).unwrap();
    }
    if publication != PublicationState::Active {
        issuer.commit().unwrap();
    }
    assert_eq!(monitor.status().publication, PublicationState::Active);
    let hash = within(monitor.single_transaction()).await.unwrap();
    node.block(Kind::Micro).await;
    node.block(Kind::Key).await;
    let revision = node.database.view().unwrap().status().revision;
    until(|| monitor.status().revision == Some(revision)).await;
    assert!(
        node.database
            .view()
            .unwrap()
            .location(hash)
            .unwrap()
            .is_some()
    );
    let status = monitor.status();
    let total = generation_max(&node, "total");
    let matching = generation_max(&node, "monitoring");
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert!(monitor.status().joined && monitor.status().statistics.joined);
    assert_eq!(
        (
            status.submitted,
            status.confirmed,
            status.queued,
            status.expired
        ),
        (1, 1, 0, 0)
    );
    assert_eq!(
        (
            status.statistics.restarts,
            status.statistics.initialization_failures
        ),
        (1, 0)
    );
    assert_eq!(total, 1.into());
    let expected = if publication == PublicationState::Active {
        0u64
    } else {
        1
    };
    assert_eq!(
        matching,
        expected.into(),
        "statistics used the wrong account at {publication:?} initialization"
    );
}

#[tokio::test]
async fn startup_observer_restart_pending_uses_staged_filter() {
    observer_restart_at(PublicationState::Pending, false).await;
}

#[tokio::test]
async fn startup_observer_restart_ready_uses_staged_filter() {
    observer_restart_at(PublicationState::Ready, false).await;
}

#[tokio::test]
async fn startup_observer_restart_recovery_uses_staged_filter() {
    observer_restart_at(PublicationState::Ready, true).await;
}

#[tokio::test]
async fn startup_observer_restart_active_reads_published_filter() {
    observer_restart_at(PublicationState::Active, false).await;
}

// Hold a real cache update during the final observer configuration read.
// The owner must continue draining commands and delivering independent casts.
async fn hold_observer_update(
    node: &Node,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let live = node.configuration.as_ref().unwrap().client();
    let (entered, blocked) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let update = tokio::task::spawn_blocking(move || {
        let patch = Configuration::from_value(json!({"monitoring":{"publisher":{
            "pubkey":api::encode(ApiType::AccountPubkey,&[42;32]),
            "autostart":false
        }}}))
        .unwrap();
        live.update(patch, false, None, || {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).is_ok()
        })
        .unwrap();
    });
    within(blocked).await.unwrap();
    (release, update)
}

#[tokio::test]
async fn observer_cache_wait_startup_drains_stop_before_filter_reply() {
    let node = Node::start_with_cache(false, true, Some(true)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut reading = monitor.hold_next_statistics_initialization();
    owner.bind(node.handle.clone());
    within(reading.entered()).await.unwrap();
    let (release, update) = hold_observer_update(&node).await;
    monitor.stop_publishing().unwrap();
    assert_eq!(monitor.status().outstanding_commands, 1);
    reading.release().unwrap();
    let drained = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| monitor.status().outstanding_commands == 0),
    )
    .await
    .is_ok();
    let waiting = monitor.status();
    release.send(()).unwrap();
    within(update).await.unwrap();
    until(|| monitor.status().revision.is_some()).await;
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert!(monitor.status().joined);
    assert!(drained, "Stop was held behind an observer setting read");
    assert_eq!((waiting.revision, waiting.submitted), (None, 0));
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn observer_cache_wait_restart_preserves_confirmation_and_queued_statistics() {
    use test_support::StatisticsPoint;
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let hash = within(monitor.single_transaction()).await.unwrap();
    let mut reading = monitor.hold_next_statistics_initialization();
    monitor
        .statistics_probe()
        .retire_next(StatisticsPoint::BeforeAcquisition);
    node.block(Kind::Key).await;
    within(reading.entered()).await.unwrap();
    node.block(Kind::Micro).await;
    node.block(Kind::Key).await;
    let revision = node.database.view().unwrap().status().revision;
    assert!(
        node.database
            .view()
            .unwrap()
            .location(hash)
            .unwrap()
            .is_some()
    );
    assert_eq!(monitor.status().queued, 1);
    let (release, update) = hold_observer_update(&node).await;
    reading.release().unwrap();
    let observed = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            let status = monitor.status();
            status.confirmed == 1 && status.queued == 0
        }),
    )
    .await
    .is_ok();
    let waiting = monitor.status();
    release.send(()).unwrap();
    within(update).await.unwrap();
    until(|| monitor.status().revision == Some(revision)).await;
    let total = generation_max(&node, "total");
    let matching = generation_max(&node, "monitoring");
    within(owner.finish()).await.unwrap();
    node.stop().await;
    let done = monitor.status();
    assert!(done.joined && done.statistics.joined);
    assert!(
        observed,
        "an initializing statistics child blocked on-chain confirmation"
    );
    assert!(waiting.statistics.registering);
    assert_eq!(
        (waiting.queued, waiting.expired, waiting.confirmed),
        (0, 0, 1)
    );
    assert_eq!(
        (
            done.statistics.restarts,
            done.statistics.initialization_failures
        ),
        (1, 0)
    );
    assert_eq!((done.submitted, done.queued, done.confirmed), (1, 0, 1));
    assert_eq!((total, matching), (1.into(), 0.into()));
}

#[tokio::test]
async fn observer_cache_wait_restart_joins_without_an_update_reply() {
    use test_support::StatisticsPoint;
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let mut reading = monitor.hold_next_statistics_initialization();
    monitor
        .statistics_probe()
        .retire_next(StatisticsPoint::BeforeAcquisition);
    node.block(Kind::Key).await;
    within(reading.entered()).await.unwrap();
    let (release, update) = hold_observer_update(&node).await;
    let mut turn = monitor.observation_probe().hold_next();
    reading.release().unwrap();
    within(turn.entered()).await.unwrap();
    assert!(monitor.status().statistics.registering);
    turn.release().unwrap();
    within(owner.finish()).await.unwrap();
    let closing = monitor.status();
    release.send(()).unwrap();
    within(update).await.unwrap();
    node.stop().await;
    assert!(closing.joined && closing.statistics.joined && !closing.statistics.registering);
    assert_eq!(
        (
            closing.statistics.restarts,
            closing.statistics.initialization_failures
        ),
        (1, 0)
    );
}

#[tokio::test]
async fn observer_cache_wait_on_chain_keeps_registration_order() {
    use ae_sync::{
        observe::registry,
        routing::{Name, Part},
    };
    let node = Node::start_with_cache(false, true, Some(true)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let client = node.handle.metrics().unwrap().registry().unwrap();
    let credits = occupy_registry(&client).await;
    owner.bind(node.handle.clone());
    until(|| monitor.status().publishing).await;
    let (release, update) = hold_observer_update(&node).await;
    drop(credits);
    let metric = |suffix: &str| -> Name {
        ["ae", "epoch", "aemon"]
            .into_iter()
            .chain(suffix.split('.'))
            .map(Part::atom)
            .collect()
    };
    let difficulty = metric("chain.top.difficulty");
    let statistics = metric("gen_stats.tx.total");
    until(|| client.metric_info(&difficulty).is_ok()).await;
    monitor.stop_publishing().unwrap();
    until(|| monitor.status().outstanding_commands == 0).await;
    assert_eq!(
        client.histogram_options(&statistics),
        Err(registry::Error::NotFound)
    );
    assert!(monitor.status().revision.is_none());
    release.send(()).unwrap();
    within(update).await.unwrap();
    until(|| monitor.status().revision.is_some()).await;
    assert!(client.histogram_options(&statistics).is_ok());
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert_eq!(
        (monitor.status().submitted, monitor.status().metric_errors),
        (0, 0)
    );
}

// A manual Start reads the current publisher settings. While a write is
// deciding whether to commit, independent observers and shutdown can run.
async fn start_waiting_for_cache(
    monitor: &Handle,
    node: &Node,
) -> (
    std::sync::mpsc::Sender<()>,
    tokio::task::JoinHandle<()>,
    bool,
) {
    let mut before = monitor.observation_probe().hold_next();
    within(before.entered()).await.unwrap();
    let (release, update) = hold_observer_update(node).await;
    let mut next = monitor.observation_probe().hold_next();
    monitor.start_publishing().unwrap();
    before.release().unwrap();
    // The next observer turn follows the drain that handles this Start.
    let advanced = matches!(
        tokio::time::timeout(Duration::from_secs(3), next.entered()).await,
        Ok(Ok(()))
    );
    drop(next);
    (release, update, advanced)
}

#[tokio::test]
async fn publisher_cache_wait_explicit_start_allows_observation_and_stop() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let (release, update, advanced) = start_waiting_for_cache(&monitor, &node).await;
    let reserved = monitor.timer_slots.load(Ordering::Acquire);
    monitor.stop_publishing().unwrap();
    let stopped = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            monitor.status().outstanding_commands == 0
                && monitor.timer_slots.load(Ordering::Acquire) == 0
        }),
    )
    .await
    .is_ok();
    let stopped_status = monitor.status();
    release.send(()).unwrap();
    within(update).await.unwrap();
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert!(advanced, "a waiting Start blocked the next observation");
    assert!(
        stopped,
        "Stop could not retire the waiting Start before the update"
    );
    assert_eq!(reserved, 1);
    let status = monitor.status();
    assert!(status.joined && status.statistics.joined);
    assert_eq!(
        (
            status.publication_attempts,
            status.submitted,
            status.publisher_restarts
        ),
        (0, 0, 0)
    );
    assert!(stopped_status.last_error.is_none());
}

#[tokio::test]
async fn publisher_cache_wait_explicit_start_joins_without_update_reply() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let (release, update, advanced) = start_waiting_for_cache(&monitor, &node).await;
    let mut closing = Box::pin(owner.finish());
    let result = tokio::time::timeout(Duration::from_secs(3), &mut closing).await;
    let joined = monitor.status();
    release.send(()).unwrap();
    within(update).await.unwrap();
    match result {
        Ok(v) => v.unwrap(),
        Err(_) => within(closing).await.unwrap(),
    }
    node.stop().await;
    assert!(
        joined.joined && joined.statistics.joined,
        "a waiting Start held shutdown behind an update"
    );
    assert!(advanced);
    assert_eq!(
        (
            joined.publication_attempts,
            joined.submitted,
            joined.publisher_restarts
        ),
        (0, 0, 0)
    );
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn publisher_cache_wait_explicit_start_keeps_single_ahead_of_self_post() {
    use ae_sync::observe::registry;
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let mut before = monitor.observation_probe().hold_next();
    within(before.entered()).await.unwrap();
    // This update leaves the publisher enabled and changes only its interval.
    let live = node.configuration.as_ref().unwrap().client();
    let (entered, blocked) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let update = tokio::task::spawn_blocking(move || {
        let patch = Configuration::from_value(json!({"monitoring":{"publisher":{
            "interval":3_600_001
        }}}))
        .unwrap();
        live.update(patch, false, None, || {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).is_ok()
        })
        .unwrap();
    });
    within(blocked).await.unwrap();
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let mut registration = monitor.hold_next_publisher_registration();
    let mut job = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforePreparation);
    let mut next = monitor.observation_probe().hold_next();
    monitor.start_publishing().unwrap();
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    before.release().unwrap();
    within(next.entered()).await.unwrap();
    assert_eq!(monitor.status().publication_attempts, 0);
    assert_eq!(
        registry.metric_info(&balance_metric()),
        Err(registry::Error::NotFound)
    );
    next.release().unwrap();
    until(|| monitor.status().publishing).await;
    assert!(!monitor.status().publisher_registering);
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    release.send(()).unwrap();
    within(update).await.unwrap();
    within(registration.entered()).await.unwrap();
    assert!(registry.metric_info(&balance_metric()).is_ok());
    assert_eq!(monitor.status().publication_attempts, 0);
    registration.release().unwrap();
    within(job.entered()).await.unwrap();
    // Start registered first. Its self-post still follows the queued Single.
    monitor.stop_publishing().unwrap();
    until(|| monitor.timer_slots.load(Ordering::Acquire) == 0).await;
    job.release().unwrap();
    let hash = within(single).await.unwrap();
    let pool = within(node.pool().peek(10, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(pool.len(), 1);
    assert_eq!(pool[0].hash(), hash);
    within(owner.finish()).await.unwrap();
    node.stop().await;
    let status = monitor.status();
    assert_eq!(
        (
            status.publication_attempts,
            status.submitted,
            status.metric_errors
        ),
        (1, 1, 0)
    );
}

#[tokio::test]
async fn publisher_cache_wait_explicit_start_reads_accepted_settings() {
    use ae_sync::observe::registry;
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let (release, update, advanced) = start_waiting_for_cache(&monitor, &node).await;
    release.send(()).unwrap();
    within(update).await.unwrap();
    until(|| monitor.timer_slots.load(Ordering::Acquire) == 0).await;
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    assert_eq!(
        registry.metric_info(&balance_metric()),
        Err(registry::Error::NotFound)
    );
    let status = monitor.status();
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert!(advanced);
    assert!(monitor.status().joined);
    assert_eq!(
        (
            status.publication_attempts,
            status.submitted,
            status.publisher_restarts
        ),
        (0, 0, 0)
    );
    assert!(matches!(status.last_error, Some(Error::Configuration(_))));
}

#[tokio::test]
async fn publisher_cache_wait_immediate_start_then_stop_records_errors() {
    for cached in [false, true] {
        let node = Node::start_with_cache(false, true, cached.then_some(false)).await;
        let parent = continuity::Parent::default();
        let mut owner = node.owner(settings(false, cached), Permit::immediate(), &parent);
        let monitor = owner.handle();
        owner.bind(node.handle.clone());
        until(|| monitor.status().revision.is_some()).await;
        let mut turn = monitor.observation_probe().hold_next();
        within(turn.entered()).await.unwrap();
        if cached {
            set_observer_filter(&node, AccountPublicKey([42; 32]));
        }
        monitor.start_publishing().unwrap();
        monitor.stop_publishing().unwrap();
        // Inspect this command drain before shutdown can record Closed
        // on a later observation.
        let mut next = monitor.observation_probe().hold_next();
        turn.release().unwrap();
        within(next.entered()).await.unwrap();
        let state = monitor.status();
        assert_eq!(state.outstanding_commands, 0);
        next.release().unwrap();
        within(owner.finish()).await.unwrap();
        node.stop().await;
        assert!(monitor.status().joined);
        if cached {
            assert!(matches!(state.last_error, Some(Error::Configuration(_))));
        } else {
            assert_eq!(state.last_error, Some(Error::NoSigningKey));
        }
        assert_eq!((state.publication_attempts, state.submitted), (0, 0));
        assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    }
}

// Hold a real interval update after the publisher child has joined and
// before the owner accounts for its receipt and reads the next interval.
async fn hold_interval_update(
    node: &Node,
    millis: u64,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let live = node.configuration.as_ref().unwrap().client();
    let (entered, blocked) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let update = tokio::task::spawn_blocking(move || {
        let patch = Configuration::from_value(json!({"monitoring":{"publisher":{
            "interval":millis
        }}}))
        .unwrap();
        live.update(patch, false, None, || {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).is_ok()
        })
        .unwrap();
    });
    within(blocked).await.unwrap();
    (release, update)
}

async fn hold_periodic_receipt(
    node: &Node,
    monitor: &Handle,
) -> (test_support::ObservationHold, Hash256) {
    until(|| monitor.status().revision.is_some()).await;
    let mut joined = monitor.hold_next_publisher_completion();
    monitor.start_publishing().unwrap();
    within(joined.entered()).await.unwrap();
    let status = monitor.status();
    assert!(status.publisher_joined);
    assert_eq!((status.publication_attempts, status.submitted), (1, 0));
    let pool = within(node.pool().peek(10, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(pool.len(), 1);
    (joined, pool[0].hash())
}

#[tokio::test]
async fn renewal_cache_wait_stop_releases_slot_before_update_reply() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let (joined, hash) = hold_periodic_receipt(&node, &monitor).await;
    let (release, update) = hold_interval_update(&node, 60_000).await;
    joined.release().unwrap();
    until(|| monitor.status().submitted == 1).await;
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    monitor.stop_publishing().unwrap();
    let stopped = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            let state = monitor.status();
            !state.publishing
                && !state.publication_in_flight
                && state.outstanding_commands == 0
                && monitor.timer_slots.load(Ordering::Acquire) == 0
        }),
    )
    .await
    .is_ok();
    release.send(()).unwrap();
    within(update).await.unwrap();
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert!(stopped, "Stop was held behind the interval read");
    let state = monitor.status();
    assert!(state.joined && state.publisher_joined);
    assert_eq!(state.last_transaction, Some(hash));
    assert_eq!(
        (state.publication_attempts, state.submitted, state.queued),
        (1, 1, 1)
    );
}

#[tokio::test]
async fn renewal_cache_wait_shutdown_joins_before_update_reply() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let (joined, hash) = hold_periodic_receipt(&node, &monitor).await;
    let (release, update) = hold_interval_update(&node, 60_000).await;
    joined.release().unwrap();
    until(|| monitor.status().submitted == 1).await;
    let mut closing = Box::pin(owner.finish());
    let result = tokio::time::timeout(Duration::from_secs(3), &mut closing).await;
    let state = monitor.status();
    let slots = monitor.timer_slots.load(Ordering::Acquire);
    release.send(()).unwrap();
    within(update).await.unwrap();
    match result {
        Ok(v) => v.unwrap(),
        Err(_) => within(closing).await.unwrap(),
    }
    node.stop().await;
    assert!(
        state.joined && state.publisher_joined && state.statistics.joined,
        "shutdown waited for a periodic interval"
    );
    assert_eq!(slots, 0);
    assert_eq!(state.last_transaction, Some(hash));
    assert_eq!(
        (state.publication_attempts, state.submitted, state.queued),
        (1, 1, 1)
    );
}

#[tokio::test]
async fn renewal_cache_wait_confirmation_progresses_after_receipt() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let (joined, hash) = hold_periodic_receipt(&node, &monitor).await;
    node.block(Kind::Key).await;
    node.block(Kind::Micro).await;
    node.block(Kind::Key).await;
    let revision = node.database.view().unwrap().status().revision;
    assert!(
        node.database
            .view()
            .unwrap()
            .location(hash)
            .unwrap()
            .is_some()
    );
    let (release, update) = hold_interval_update(&node, 60_000).await;
    joined.release().unwrap();
    let observed = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            let state = monitor.status();
            state.revision == Some(revision) && state.confirmed == 1 && state.queued == 0
        }),
    )
    .await
    .is_ok();
    let waiting = monitor.status();
    release.send(()).unwrap();
    within(update).await.unwrap();
    until(|| monitor.status().revision == Some(revision)).await;
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert!(
        observed,
        "an interval read blocked the independent observers"
    );
    assert!(waiting.publishing && !waiting.publication_in_flight);
    let state = monitor.status();
    assert_eq!(state.last_transaction, Some(hash));
    assert_eq!(
        (
            state.publication_attempts,
            state.submitted,
            state.confirmed,
            state.expired,
            state.queued
        ),
        (1, 1, 1, 0, 0)
    );
}

#[tokio::test]
async fn renewal_cache_wait_new_zero_interval_follows_an_earlier_single() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let (joined, first) = hold_periodic_receipt(&node, &monitor).await;
    let (release, update) = hold_interval_update(&node, 0).await;
    let mut observing = monitor.observation_probe().hold_next();
    joined.release().unwrap();
    within(observing.entered()).await.unwrap();
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let probe = monitor.publication_probe();
    let mut second = probe.hold_next(PublicationPoint::BeforeAdmission);
    // Force at least one whole command drain while the read is pending.
    let mut next = monitor.observation_probe().hold_next();
    observing.release().unwrap();
    within(next.entered()).await.unwrap();
    let state = monitor.status();
    assert!(state.publishing && !state.publication_in_flight);
    assert_eq!(
        (
            state.outstanding_commands,
            state.publication_attempts,
            state.submitted
        ),
        (1, 1, 1)
    );
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    next.release().unwrap();
    release.send(()).unwrap();
    within(update).await.unwrap();
    within(second.entered()).await.unwrap();
    let mut third = probe.hold_next(PublicationPoint::BeforeAdmission);
    second.release().unwrap();
    within(third.entered()).await.unwrap();
    let state = monitor.status();
    assert_eq!((state.outstanding_commands, state.submitted), (0, 2));
    let requested = within(single).await.unwrap();
    assert_eq!(state.last_transaction, Some(requested));
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    third.release().unwrap();
    until(|| monitor.status().submitted == 3 && !monitor.status().publication_in_flight).await;
    let state = monitor.status();
    assert_eq!(
        (
            state.publication_attempts,
            state.queued,
            state.publisher_restarts
        ),
        (3, 3, 0)
    );
    let pool = within(node.pool().peek(10, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(pool.len(), 3);
    for (nonce, hash) in [
        (1u64, first),
        (2, requested),
        (3, state.last_transaction.unwrap()),
    ] {
        let tx = pool.iter().find(|tx| tx.hash() == hash).unwrap();
        let TransactionLeaf::Spend(spend) = tx.transaction().leaf() else {
            panic!("monitor self-spend")
        };
        assert_eq!(spend.nonce(), &nonce.into());
    }
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
}

// Hold a live configuration update across the publisher's autostart read.
async fn hold_autostart_update(
    node: &Node,
    enabled: bool,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let live = node.configuration.as_ref().unwrap().client();
    let (entered, blocked) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let update = tokio::task::spawn_blocking(move || {
        let patch =
            Configuration::from_value(json!({"monitoring":{"publisher":{"autostart":enabled}}}))
                .unwrap();
        live.update(patch, false, None, || {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).is_ok()
        })
        .unwrap();
    });
    within(blocked).await.unwrap();
    (release, update)
}

async fn hold_autostart_replacement(
    node: &Node,
    monitor: &Handle,
) -> test_support::ObservationHold {
    use ae_sync::observe::registry::Kind;
    until(|| monitor.status().revision.is_some()).await;
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    let name = balance_metric();
    within(registry.create(&name, Kind::Counter, true).unwrap())
        .await
        .unwrap();
    let mut failed = monitor.hold_next_publisher_replacement();
    monitor.start_publishing().unwrap();
    within(failed.entered()).await.unwrap();
    within(registry.delete(&name).unwrap()).await.unwrap();
    failed
}

#[tokio::test]
async fn autostart_cache_wait_startup_stop_discards_reservation() {
    let node = Node::start_with_cache(false, true, Some(true)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    let (release, update) = hold_interval_update(&node, 60_000).await;
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    monitor.stop_publishing().unwrap();
    watcher.release().unwrap();
    let drained = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            let status = monitor.status();
            status.revision.is_some()
                && !status.publishing
                && status.outstanding_commands == 0
                && monitor.timer_slots.load(Ordering::Acquire) == 0
        }),
    )
    .await
    .is_ok();
    release.send(()).unwrap();
    within(update).await.unwrap();
    within(owner.finish()).await.unwrap();
    node.stop().await;
    let state = monitor.status();
    assert!(drained, "Stop was blocked by the initial autostart read");
    assert!(state.joined && state.statistics.joined);
    assert_eq!(
        (state.publication_attempts, state.publisher_restarts),
        (0, 0)
    );
}

#[tokio::test]
async fn autostart_cache_wait_restart_stop_cancels_only_replacement() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let failed = hold_autostart_replacement(&node, &monitor).await;
    // This caller belongs to the failed publisher, before the restart fence.
    let mut old = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(old.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let (release, update) = hold_autostart_update(&node, true).await;
    failed.release().unwrap();
    assert_eq!(
        within(old).await,
        Err(Error::PublisherMetricConflict("publisher.balance"))
    );
    until(|| monitor.status().publisher_restarts == 1).await;
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    monitor.stop_publishing().unwrap();
    let drained = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            let state = monitor.status();
            state.outstanding_commands == 0
                && !state.publishing
                && monitor.timer_slots.load(Ordering::Acquire) == 0
        }),
    )
    .await
    .is_ok();
    release.send(()).unwrap();
    within(update).await.unwrap();
    within(owner.finish()).await.unwrap();
    node.stop().await;
    let state = monitor.status();
    assert!(drained, "Stop was blocked by replacement autostart");
    assert!(state.joined && state.statistics.joined);
    assert_eq!(
        (
            state.publication_attempts,
            state.publisher_restarts,
            state.metric_errors
        ),
        (0, 1, 1)
    );
}

#[tokio::test]
async fn autostart_cache_wait_restart_join_releases_waiting_slot() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let failed = hold_autostart_replacement(&node, &monitor).await;
    let (release, update) = hold_autostart_update(&node, true).await;
    failed.release().unwrap();
    until(|| monitor.status().publisher_restarts == 1).await;
    let mut closing = Box::pin(owner.finish());
    let result = tokio::time::timeout(Duration::from_secs(3), &mut closing).await;
    let state = monitor.status();
    let slots = monitor.timer_slots.load(Ordering::Acquire);
    release.send(()).unwrap();
    within(update).await.unwrap();
    match result {
        Ok(v) => v.unwrap(),
        Err(_) => within(closing).await.unwrap(),
    }
    node.stop().await;
    assert!(
        state.joined && state.statistics.joined,
        "a replacement autostart read held shutdown"
    );
    assert_eq!(slots, 0);
    assert_eq!(
        (state.publication_attempts, state.publisher_restarts),
        (0, 1)
    );
}

#[tokio::test]
async fn autostart_cache_wait_restart_allows_confirmation() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    until(|| monitor.status().revision.is_some()).await;
    let hash = within(monitor.single_transaction()).await.unwrap();
    let failed = hold_autostart_replacement(&node, &monitor).await;
    node.block(Kind::Key).await;
    node.block(Kind::Micro).await;
    node.block(Kind::Key).await;
    let revision = node.database.view().unwrap().status().revision;
    assert!(
        node.database
            .view()
            .unwrap()
            .location(hash)
            .unwrap()
            .is_some()
    );
    let (release, update) = hold_interval_update(&node, 60_000).await;
    failed.release().unwrap();
    until(|| monitor.status().publisher_restarts == 1).await;
    let observed = tokio::time::timeout(
        Duration::from_secs(3),
        until(|| {
            let status = monitor.status();
            status.confirmed == 1 && status.queued == 0 && status.revision == Some(revision)
        }),
    )
    .await
    .is_ok();
    let waiting = monitor.status();
    release.send(()).unwrap();
    within(update).await.unwrap();
    until(|| {
        monitor.status().revision == Some(revision)
            && monitor.timer_slots.load(Ordering::Acquire) == 0
    })
    .await;
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert!(observed, "an autostart read blocked the observers");
    assert!(waiting.publishing && !waiting.publisher_registering);
    let state = monitor.status();
    assert_eq!(
        (
            state.submitted,
            state.confirmed,
            state.expired,
            state.publisher_restarts
        ),
        (1, 1, 0, 1)
    );
}

#[tokio::test]
async fn autostart_cache_wait_startup_late_enable_follows_waiting_single() {
    use ae_sync::observe::registry;
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    let (release, update) = hold_autostart_update(&node, true).await;
    let mut observing = monitor.observation_probe().hold_next();
    watcher.release().unwrap();
    within(observing.entered()).await.unwrap();
    let mut single = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(single.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let mut next = monitor.observation_probe().hold_next();
    observing.release().unwrap();
    within(next.entered()).await.unwrap();
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    assert_eq!(monitor.status().outstanding_commands, 1);
    assert_eq!(monitor.status().publication_attempts, 0);
    let probe = monitor.publication_probe();
    let mut first = probe.hold_next(PublicationPoint::BeforeAdmission);
    release.send(()).unwrap();
    within(update).await.unwrap();
    next.release().unwrap();
    within(first.entered()).await.unwrap();
    let registry = node.handle.metrics().unwrap().registry().unwrap();
    assert_eq!(
        registry.metric_info(&balance_metric()),
        Err(registry::Error::NotFound)
    );
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    let mut second = probe.hold_next(PublicationPoint::BeforeAdmission);
    first.release().unwrap();
    within(second.entered()).await.unwrap();
    let hash = within(single).await.unwrap();
    assert_eq!(monitor.status().last_transaction, Some(hash));
    assert!(registry.metric_info(&balance_metric()).is_ok());
    monitor.stop_publishing().unwrap();
    until(|| monitor.timer_slots.load(Ordering::Acquire) == 0).await;
    second.release().unwrap();
    until(|| monitor.status().submitted == 2).await;
    let state = monitor.status();
    let pool = within(node.pool().peek(10, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(pool.len(), 2);
    for (nonce, id) in [(1u64, hash), (2, state.last_transaction.unwrap())] {
        let tx = pool.iter().find(|tx| tx.hash() == id).unwrap();
        let TransactionLeaf::Spend(spend) = tx.transaction().leaf() else {
            panic!("monitor self-spend")
        };
        assert_eq!(spend.nonce(), &nonce.into());
    }
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert_eq!(
        (state.publication_attempts, state.publisher_restarts),
        (2, 0)
    );
}

#[tokio::test]
async fn autostart_cache_wait_startup_uses_committed_disable_once() {
    let node = Node::start_with_cache(false, true, Some(true)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    let (release, update) = hold_autostart_update(&node, false).await;
    let mut next = monitor.observation_probe().hold_next();
    watcher.release().unwrap();
    within(next.entered()).await.unwrap();
    assert!(monitor.status().publishing);
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    release.send(()).unwrap();
    within(update).await.unwrap();
    next.release().unwrap();
    until(|| monitor.timer_slots.load(Ordering::Acquire) == 0 && !monitor.status().publishing)
        .await;
    set_autostart(&node, true);
    let mut after = monitor.observation_probe().hold_next();
    within(after.entered()).await.unwrap();
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    after.release().unwrap();
    within(owner.finish()).await.unwrap();
    node.stop().await;
    let status = monitor.status();
    assert_eq!(
        (status.publication_attempts, status.publisher_restarts),
        (0, 0)
    );
    assert!(status.joined);
}

mod dispatch;

fn autostart_private_update(node: &Node, value: &str, autostart: bool) {
    let patch = Configuration::from_value(json!({"monitoring":{"publisher":{
        "privkey":value,"autostart":autostart
    }}}))
    .unwrap();
    node.configuration
        .as_ref()
        .unwrap()
        .client()
        .update(patch, false, None, || true)
        .unwrap();
}

fn autostart_private_error() -> Error {
    use crate::configuration::{
        resolution::Error::Field,
        updates::{CacheError, PublishError},
    };
    Error::Configuration(CacheError::Publication(PublishError::Resolution(Field(
        "monitoring_publisher_privkey",
    ))))
}

#[tokio::test]
async fn publisher_init_failure_first_child_closes_without_spending_restarts() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    // A valid launch configuration can change before publisher init.
    autostart_private_update(&node, "sg_1", false);
    let mut pending = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(pending.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    watcher.release().unwrap();
    let result = within(pending).await;
    let joined = within(owner.finish()).await;
    node.stop().await;
    assert_eq!(joined, Err(autostart_private_error()));
    assert_eq!(result, Err(Error::Closed));
    let state = monitor.status();
    assert_eq!(state.failure, Some(autostart_private_error()));
    assert_eq!(
        (state.publisher_restarts, state.publication_attempts),
        (0, 0)
    );
    assert_eq!((state.outstanding_commands, state.submitted), (0, 0));
    assert!(state.joined && state.statistics.joined);
}

#[tokio::test]
async fn publisher_init_failure_repeated_replacement_exhausts_shared_allowance() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let failed = hold_autostart_replacement(&node, &monitor).await;
    autostart_private_update(&node, "sg_1", false);
    failed.release().unwrap();
    until(|| {
        let state = monitor.status();
        state.failure.is_some()
            || (state.publisher_restarts > 0
                && !state.publishing
                && monitor.timer_slots.load(Ordering::Acquire) == 0)
    })
    .await;
    let joined = within(owner.finish()).await;
    node.stop().await;
    assert_eq!(joined, Err(Error::RestartExhausted));
    let state = monitor.status();
    assert_eq!(state.failure, Some(Error::RestartExhausted));
    assert_eq!(state.last_error, Some(autostart_private_error()));
    assert_eq!((state.publisher_restarts, state.metric_errors), (5, 1));
    assert_eq!((state.publication_attempts, state.submitted), (0, 0));
    assert_eq!(state.outstanding_commands, 0);
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    assert!(state.joined && state.statistics.joined);
}

#[tokio::test]
async fn publisher_init_failure_repair_uses_fresh_setting_without_a_manual_start() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let failed = hold_autostart_replacement(&node, &monitor).await;
    autostart_private_update(&node, "sg_1", false);
    // The owner returns to the independent watcher between init attempts.
    let mut observed = monitor.observation_probe().hold_next();
    failed.release().unwrap();
    within(observed.entered()).await.unwrap();
    let after = monitor.status();
    let mut bytes = vec![41; 32];
    bytes.extend(signer().public_key().0);
    autostart_private_update(&node, &api::encode(ApiType::Signature, &bytes), true);
    observed.release().unwrap();
    until(|| monitor.status().submitted > 0 || monitor.timer_slots.load(Ordering::Acquire) == 0)
        .await;
    let hash = monitor.status().last_transaction;
    if let Some(hash) = hash {
        node.check_spend_and_confirm(&monitor, hash).await;
    }
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert_eq!(after.last_error, Some(autostart_private_error()));
    assert_eq!(after.publisher_restarts, 2);
    let state = monitor.status();
    assert_eq!(state.failure, None);
    assert_eq!(
        (state.publisher_restarts, state.statistics.restarts),
        (2, 0)
    );
    assert_eq!((state.submitted, state.confirmed, state.queued), (1, 1, 0));
    assert_eq!(state.publication_attempts, 1);
    assert!(state.joined && state.statistics.joined);
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn publisher_init_failure_partial_pair_remains_a_local_start_error() {
    use crate::configuration::{
        resolution::Error::Field,
        updates::{CacheError, PublishError},
    };
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let failed = hold_autostart_replacement(&node, &monitor).await;
    autostart_private_update(&node, &api::encode(ApiType::Signature, &[0; 64]), true);
    let mut observed = monitor.observation_probe().hold_next();
    failed.release().unwrap();
    within(observed.entered()).await.unwrap();
    let state = monitor.status();
    let slots = monitor.timer_slots.load(Ordering::Acquire);
    observed.release().unwrap();
    within(owner.finish()).await.unwrap();
    node.stop().await;
    assert_eq!(
        state.last_error,
        Some(Error::Configuration(CacheError::Publication(
            PublishError::Resolution(Field("monitoring_publisher_key_pair"))
        )))
    );
    assert_eq!(
        (state.publisher_restarts, state.publication_attempts),
        (1, 0)
    );
    assert_eq!(slots, 0);
    assert!(monitor.status().joined && monitor.status().statistics.joined);
}

#[tokio::test]
async fn publisher_init_failure_retry_clears_the_failed_mailbox_and_accepts_stop() {
    let node = Node::start_with_cache(false, true, Some(false)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(false, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    owner.bind(node.handle.clone());
    let failed = hold_autostart_replacement(&node, &monitor).await;
    autostart_private_update(&node, "sg_1", false);
    let mut second = monitor.hold_next_publisher_replacement();
    failed.release().unwrap();
    within(second.entered()).await.unwrap();
    let mut pending = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(pending.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    monitor.start_publishing().unwrap();
    monitor.stop_publishing().unwrap();
    second.release().unwrap();
    assert_eq!(within(pending).await, Err(autostart_private_error()));
    until(|| monitor.status().outstanding_commands == 0 && !monitor.status().publishing).await;
    autostart_private_update(&node, "", true);
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(Error::NoSigningKey)
    );
    within(owner.finish()).await.unwrap();
    node.stop().await;
    let state = monitor.status();
    assert_eq!(state.failure, None);
    assert_eq!((state.publisher_restarts, state.metric_errors), (2, 1));
    assert_eq!((state.submitted, state.outstanding_commands), (0, 0));
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    assert!(state.joined && state.statistics.joined);
}

#[tokio::test]
async fn publisher_init_failure_first_child_pending_read_still_fails_startup() {
    let node = Node::start_with_cache(false, true, Some(true)).await;
    let parent = continuity::Parent::default();
    let mut owner = node.owner(settings(true, true), Permit::immediate(), &parent);
    let monitor = owner.handle();
    let mut watcher = monitor.observation_probe().hold_next();
    owner.bind(node.handle.clone());
    within(watcher.entered()).await.unwrap();
    let client = node.configuration.as_ref().unwrap().client();
    let (entered, blocked) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let update = tokio::task::spawn_blocking(move || {
        let patch = Configuration::from_value(json!({"monitoring":{"publisher":{
            "privkey":"sg_1"
        }}}))
        .unwrap();
        client
            .update(patch, false, None, || {
                entered.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(30)).is_ok()
            })
            .unwrap();
    });
    within(blocked).await.unwrap();
    let mut retry = monitor.observation_probe().hold_next();
    watcher.release().unwrap();
    within(retry.entered()).await.unwrap();
    assert!(monitor.status().revision.is_some());
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 1);
    let mut pending = Box::pin(monitor.single_transaction());
    poll_fn(|cx| {
        assert!(pending.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    release.send(()).unwrap();
    within(update).await.unwrap();
    retry.release().unwrap();
    assert_eq!(within(pending).await, Err(Error::Closed));
    assert_eq!(within(owner.finish()).await, Err(autostart_private_error()));
    node.stop().await;
    let state = monitor.status();
    assert_eq!(state.failure, Some(autostart_private_error()));
    assert_eq!(
        (state.publisher_restarts, state.publication_attempts),
        (0, 0)
    );
    assert_eq!(state.outstanding_commands, 0);
    assert_eq!(monitor.timer_slots.load(Ordering::Acquire), 0);
    assert!(state.joined && state.statistics.joined);
}
