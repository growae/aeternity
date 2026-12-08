use super::*;
use crate::{blocking, jobs, tx_pool_push};

async fn until(predicate: impl Fn() -> bool) {
    within(async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
fn queue() -> jobs::Owner {
    jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            rate: None,
            max_size: Some(3.into()),
            max_time_ms: None,
        },
        Default::default(),
    )
    .unwrap()
}
fn submit(
    driver: &tx_pool_push::Driver,
    jobs: &blocking::Pool,
    binding: &Binding,
    bytes: Vec<u8>,
    event: policy::Event,
) -> tx_pool_push::votes::Ticket {
    let size = bytes.len().checked_add(128).unwrap();
    let transaction = Arc::new(Signed::decode(&bytes).unwrap());
    driver
        .submit_vote(
            &tokio::runtime::Handle::current(),
            jobs.reserve(size).unwrap(),
            binding.clone(),
            transaction,
            event,
            None,
        )
        .unwrap()
}

#[tokio::test]
async fn managed_vote_origins_cache_once_before_wait_and_keep_mutation_owner_available() {
    let node = Node::new();
    let cache = GossipCache::default();
    let publications = Publications::new(&node.db, Default::default()).unwrap();
    let worker = spawn(&node, cache.clone(), Default::default(), &publications);
    let client = worker.client();
    let binding = Binding::fixed(&node.db, client.clone());
    let mut events = publications.listen().unwrap();
    let jobs = blocking::Pool::new(1, 3, 64 * 1024).unwrap();
    let queue = queue();
    let handle = queue.handle();
    let owner = tx_pool_push::Owner::new(tx_pool_push::Regulator::new(handle.clone()));
    let driver = owner.driver();
    let held = handle.ask().await.unwrap();
    let first = submit(&driver, &jobs, &binding, normal(), policy::Event::Created);
    until(|| handle.status().waiting == 1).await;
    assert_eq!(handle.status().active, 1);
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 0);
    // The same envelope in the other origin observes the completed native
    // miss even while its first callback has not acquired the queue.
    assert_eq!(
        within(submit(
            &driver,
            &jobs,
            &binding,
            normal(),
            policy::Event::Received
        ))
        .await
        .unwrap(),
        policy::PushOutcome::Cached
    );
    assert_eq!(handle.status().waiting, 1);
    drop(held);
    accepted(within(first).await.unwrap(), true, policy::Event::Created);
    let publication = within(events.recv()).await.unwrap();
    assert_eq!(publication.event, policy::Event::Created);
    assert_eq!(publication.transaction.encode(), normal());
    drop(publication);
    accepted(
        within(submit(
            &driver,
            &jobs,
            &binding,
            signed(9, 2),
            policy::Event::Received,
        ))
        .await
        .unwrap(),
        true,
        policy::Event::Received,
    );
    let publication = within(events.recv()).await.unwrap();
    assert_eq!(publication.event, policy::Event::Received);
    drop(publication);
    let invalid = Signed::new(
        Signed::decode(&signed(10, 2))
            .unwrap()
            .transaction()
            .clone(),
        vec![],
    )
    .encode();
    assert!(matches!(
        within(submit(
            &driver,
            &jobs,
            &binding,
            invalid.clone(),
            policy::Event::Received
        ))
        .await,
        Err(tx_pool_push::votes::Error::Vote(Error::Pool(
            policy::Error::Signature(_)
        )))
    ));
    assert_eq!(
        within(submit(
            &driver,
            &jobs,
            &binding,
            invalid,
            policy::Event::Created
        ))
        .await
        .unwrap(),
        policy::PushOutcome::Cached
    );
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 2);
    assert!(node.db.pool_view().unwrap().members(10).unwrap().is_empty());
    let held = handle.ask().await.unwrap();
    let abandoned = submit(
        &driver,
        &jobs,
        &binding,
        signed(11, 2),
        policy::Event::Created,
    );
    until(|| handle.status().waiting == 1).await;
    drop(abandoned);
    until(|| handle.status().waiting == 0).await;
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 2);
    assert_eq!(handle.status().active, 1);
    drop(held);
    owner.finish(&jobs).await;
    assert_eq!(handle.status().active, 0);
    jobs.stop();
    jobs.join().await;
    queue.finish().await;
    worker.shutdown().unwrap();
}

#[tokio::test]
async fn managed_independent_vote_token_cannot_mutate_a_replacement_generation() {
    let node = crate::test_support::hyperchain::Node::new(1);
    let cache = GossipCache::default();
    let publications = Publications::new(&node.db, Default::default()).unwrap();
    let hub =
        ae_hyperchain::eoe::pool::Hub::new(node.config.profile.network.clone(), Default::default())
            .unwrap();
    let mut relay = independent::Relay::new(hub.clone(), publications.clone()).unwrap();
    let worker = Worker::spawn_independent(
        node.db.clone(),
        cache.clone(),
        Default::default(),
        &relay,
        Default::default(),
    )
    .unwrap();
    let client = worker.client();
    let mut events = publications.listen().unwrap();
    let key = SigningKey::from_bytes(&[91; 32]);
    let tx = Transaction::new(TransactionLeaf::HcVote(HcVote::new(
        ae_types::AccountPublicKey(key.verifying_key().to_bytes()),
        7.into(),
        1.into(),
        Default::default(),
    )));
    let mut message = node.config.profile.network.network_id().to_vec();
    message.extend(tx.encode());
    let envelope = Arc::new(Signed::new(
        tx,
        vec![ae_types::Signature(key.sign(&message).to_bytes())],
    ));
    let prepared = within(
        client
            .prepare_managed(envelope.clone(), policy::Event::Created)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    let policy::admission::Prepared::Miss(miss) = prepared else {
        panic!("first native miss");
    };
    let prepared_call = within(client.validate_managed(miss).unwrap().wait())
        .await
        .unwrap();
    worker.shutdown().unwrap();
    let replacement = Worker::spawn_independent(
        node.db.clone(),
        cache,
        Default::default(),
        &relay,
        Default::default(),
    )
    .unwrap();
    assert!(matches!(
        prepared_call.submit(),
        Err(Error::Worker(Fault::Stopped))
    ));
    assert_eq!(
        within(replacement.client().stats().unwrap())
            .await
            .unwrap()
            .entries,
        0
    );
    assert_eq!(relay.step().unwrap(), independent::Progress::Idle);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), events.recv())
            .await
            .is_err()
    );
    // A separate request for the same envelope may cache-hit, but the old
    // non-Clone call is consumed and never submitted to the new generation.
    let cached = within(
        replacement
            .client()
            .prepare_managed(envelope, policy::Event::Received)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert!(matches!(cached, policy::admission::Prepared::Cached));
    replacement.shutdown().unwrap();
    drop(relay);
    hub.close();
}

#[tokio::test]
async fn managed_eoe_children_and_received_vote_share_one_gate_and_independent_hub() {
    use ae_hyperchain::eoe::{self, coordinator, local_host, pool, runtime};
    use ae_trie::MemoryStore;
    let node = crate::test_support::hyperchain::Node::new(1);
    let cache = GossipCache::default();
    let publications = Publications::new(&node.db, Default::default()).unwrap();
    let mut events = publications.listen().unwrap();
    let hub = pool::Hub::new(node.config.profile.network.clone(), Default::default()).unwrap();
    let mut relay = independent::Relay::new(hub.clone(), publications.clone()).unwrap();
    let worker = Worker::spawn_independent(
        node.db.clone(),
        cache.clone(),
        Default::default(),
        &relay,
        Default::default(),
    )
    .unwrap();
    let client = worker.client();
    let binding = Binding::fixed(&node.db, client.clone());
    let jobs = blocking::Pool::new(1, 3, 64 * 1024).unwrap();
    let queue = queue();
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let regulator = tx_pool_push::Regulator::new(handle.clone());
    let incoming = tx_pool_push::Owner::new(regulator.clone());
    let config = coordinator::Config::default();
    let deferred =
        runtime::publication::DeferredPort::new(config, super::super::publication::RESPONSE_BYTES)
            .unwrap();
    let capacity = deferred.capacity();
    let publisher = super::super::publication::Publisher::new(
        capacity.clone(),
        regulator,
        binding.clone(),
        tokio::runtime::Handle::current(),
    );
    let key = |n: u8| ae_crypto::Ed25519SecretKey::from_seed(&[n; 32]);
    let leader = key(12);
    let host = local_host::LocalHost::<MemoryStore, MemoryStore>::new(
        local_host::Config {
            network: node.config.profile.network.clone(),
            election_contract: node.config.profile.contracts.election,
            parent_epoch_length: 5.into(),
            parent_start_height: 1.into(),
            limits: Default::default(),
        },
        local_host::SelectedTip {
            trees: None,
            protocol: node.config.profile.network.protocol_at(0).unwrap(),
            consensus: ae_protocol::ConsensusType::Pos,
        },
        [(leader.public_key(), key(12))].into(),
    )
    .with_independent_pool(hub.clone())
    .unwrap();
    let mut coordinator = coordinator::Coordinator::new(host, 10000.into(), config);
    coordinator.set_live_gossip_cache(Some(Arc::new(cache)));
    let runtime_config = runtime::Config::default();
    let runtime = runtime::Runtime::spawn_managed_with_capacity(
        coordinator,
        node.config.profile.order.clone(),
        runtime_config,
        runtime::Capacity::new(runtime_config).unwrap(),
        deferred.clone(),
    )
    .unwrap();
    let live = runtime.client();
    let negotiation = eoe::Negotiation {
        epoch: 7.into(),
        height: 50.into(),
        hash: vec![9; 32],
        leader: leader.public_key(),
        validators: [
            (leader.public_key(), 4.into()),
            (key(13).public_key(), 3.into()),
            (key(14).public_key(), 3.into()),
        ]
        .into(),
        seed: Some(vec![8; 32]),
        current_length: 10.into(),
    };
    let mut call = live
        .call(runtime::Command::Negotiate(negotiation))
        .unwrap_or_else(|_| panic!("bounded negotiation"));
    within(async {
        loop {
            if let Some(result) = call.try_reply().unwrap() {
                assert_eq!(result.unwrap(), runtime::Applied::Unit);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    // Managed mode was selected before the actor started. A prepared frame
    // may wait for root binding, but cannot fall back to immediate publication.
    until(|| capacity.used() > 0).await;
    assert_eq!(handle.status().waiting, 0);
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 0);
    deferred.bind(publisher.port()).unwrap();
    // Each real EOE child has suspended on its own generated proposal. The
    // queue is shared and the independent mutation owner remains responsive.
    until(|| handle.status().waiting == 2).await;
    assert_eq!(handle.status().active, 1);
    assert!(capacity.used() > 0);
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 0);
    let tx = Transaction::new(TransactionLeaf::HcVote(HcVote::new(
        key(91).public_key(),
        9.into(),
        1.into(),
        Default::default(),
    )));
    let mut bytes = node.config.profile.network.network_id().to_vec();
    bytes.extend(tx.encode());
    let transaction = Arc::new(Signed::new(tx, vec![key(91).sign(&bytes)]));
    let received = incoming
        .driver()
        .submit_vote(
            &tokio::runtime::Handle::current(),
            jobs.reserve(transaction.encode().len() + 128).unwrap(),
            binding,
            transaction,
            policy::Event::Received,
            None,
        )
        .unwrap();
    until(|| handle.status().waiting == 3).await;
    assert!(matches!(live.info().health, runtime::Health::Running));
    drop(held);
    accepted(
        within(received).await.unwrap(),
        true,
        policy::Event::Received,
    );
    until(|| handle.status().waiting == 0 && handle.status().active == 0 && capacity.used() == 0)
        .await;
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 3);
    let mut origins = Vec::new();
    for _ in 0..3 {
        assert_eq!(relay.step().unwrap(), independent::Progress::Published);
        origins.push(within(events.recv()).await.unwrap().event);
    }
    assert_eq!(
        origins
            .iter()
            .filter(|&&e| e == policy::Event::Created)
            .count(),
        2
    );
    assert_eq!(
        origins
            .iter()
            .filter(|&&e| e == policy::Event::Received)
            .count(),
        1
    );
    assert_eq!(relay.step().unwrap(), independent::Progress::Idle);
    assert!(matches!(live.info().health, runtime::Health::Running));
    deferred.close();
    let retired = runtime.retire();
    assert!(retired.result.is_ok() && retired.callbacks.is_empty());
    publisher.finish().await;
    incoming.finish(&jobs).await;
    assert_eq!(capacity.used(), 0);
    jobs.stop();
    jobs.join().await;
    queue.finish().await;
    worker.shutdown().unwrap();
}

fn replacement_runtime(
    node: &crate::test_support::hyperchain::Node,
    hub: &ae_hyperchain::eoe::pool::Hub,
    cache: &GossipCache,
    port: Arc<dyn ae_hyperchain::eoe::runtime::publication::Port>,
) -> ae_hyperchain::eoe::runtime::Runtime {
    use ae_hyperchain::eoe::{coordinator, local_host, runtime};
    let leader = ae_crypto::Ed25519SecretKey::from_seed(&[12; 32]);
    let host = local_host::LocalHost::new(
        local_host::Config {
            network: node.config.profile.network.clone(),
            election_contract: node.config.profile.contracts.election,
            parent_epoch_length: 5.into(),
            parent_start_height: 1.into(),
            limits: Default::default(),
        },
        local_host::SelectedTip {
            trees: None,
            protocol: node.config.profile.network.protocol_at(0).unwrap(),
            consensus: ae_protocol::ConsensusType::Pos,
        },
        [(leader.public_key(), leader)].into(),
    )
    .with_independent_pool(hub.clone())
    .unwrap();
    let mut service = coordinator::Coordinator::new(host, 10000.into(), Default::default());
    service.set_live_gossip_cache(Some(Arc::new(cache.clone())));
    let config = runtime::Config::default();
    runtime::Runtime::spawn_managed_with_capacity(
        service,
        node.config.profile.order.clone(),
        config,
        runtime::Capacity::new(config).unwrap(),
        port,
    )
    .unwrap()
}
async fn begin_publications(live: &ae_hyperchain::eoe::runtime::Client, epoch: u64) {
    use ae_hyperchain::eoe::{self, runtime};
    let key = |n| ae_crypto::Ed25519SecretKey::from_seed(&[n; 32]).public_key();
    let mut call = live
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
            if let Some(result) = call.try_reply().unwrap() {
                assert_eq!(result.unwrap(), runtime::Applied::Unit);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn managed_eoe_retirement_keeps_charged_reports_and_shared_port_across_replacement() {
    use ae_hyperchain::eoe::{coordinator::managed, pool, runtime};
    let node = crate::test_support::hyperchain::Node::new(1);
    let cache = GossipCache::default();
    let publications = Publications::new(&node.db, Default::default()).unwrap();
    let mut events = publications.listen().unwrap();
    let hub = pool::Hub::new(node.config.profile.network.clone(), Default::default()).unwrap();
    let mut relay = independent::Relay::new(hub.clone(), publications).unwrap();
    let worker = Worker::spawn_independent(
        node.db.clone(),
        cache.clone(),
        Default::default(),
        &relay,
        Default::default(),
    )
    .unwrap();
    let client = worker.client();
    let queue = queue();
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let deferred = runtime::publication::DeferredPort::new(
        Default::default(),
        super::super::publication::RESPONSE_BYTES,
    )
    .unwrap();
    let capacity = deferred.capacity();
    let publisher = super::super::publication::Publisher::new(
        capacity.clone(),
        tx_pool_push::Regulator::new(handle.clone()),
        Binding::fixed(&node.db, client.clone()),
        tokio::runtime::Handle::current(),
    );
    deferred.bind(publisher.port()).unwrap();
    let first = replacement_runtime(&node, &hub, &cache, deferred.clone());
    begin_publications(&first.client(), 7).await;
    until(|| handle.status().waiting == 2).await;
    assert_eq!(publisher.outstanding(), 2);
    let old = first.retire();
    assert!(old.result.is_ok());
    assert_eq!(old.callbacks.len(), 2);
    for report in &old.callbacks {
        assert_eq!(report.completed, 0);
        assert!(report.waiting.is_some());
        assert_eq!(report.disposition, managed::Disposition::Retired);
    }
    until(|| handle.status().waiting == 0 && publisher.outstanding() == 0).await;
    assert_eq!(handle.status().active, 1);
    assert!(!handle.status().closed);
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 0);
    // Original terminal records keep their pre-reserved credit after their
    // signed callbacks cancel. A replacement shares, rather than resets it.
    let report_bytes = 2 * std::mem::size_of::<managed::Report>();
    assert_eq!(capacity.used(), report_bytes);
    let second = replacement_runtime(&node, &hub, &cache, deferred.clone());
    begin_publications(&second.client(), 8).await;
    until(|| handle.status().waiting == 2).await;
    assert_eq!(publisher.outstanding(), 2);
    assert!(capacity.used() > report_bytes);
    drop(held);
    until(|| {
        handle.status().active == 0
            && handle.status().waiting == 0
            && publisher.outstanding() == 0
            && capacity.used() == report_bytes
    })
    .await;
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 2);
    assert!(
        within(client.peek(7.into(), None, 3).unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        within(client.peek(8.into(), None, 3).unwrap())
            .await
            .unwrap()
            .len(),
        2
    );
    for _ in 0..2 {
        assert_eq!(relay.step().unwrap(), independent::Progress::Published);
        assert_eq!(
            within(events.recv()).await.unwrap().event,
            policy::Event::Created
        );
    }
    assert_eq!(relay.step().unwrap(), independent::Progress::Idle);
    deferred.close();
    let new = second.retire();
    assert!(new.result.is_ok() && new.callbacks.is_empty());
    assert_eq!(capacity.used(), report_bytes);
    drop(old);
    assert_eq!(capacity.used(), 0);
    publisher.finish().await;
    assert_eq!(publisher.outstanding(), 0);
    queue.finish().await;
    worker.shutdown().unwrap();
}

#[tokio::test]
async fn managed_legacy_eoe_processes_vote_commands_while_its_children_wait_for_the_shared_gate() {
    use ae_hyperchain::eoe::{coordinator, local_host, runtime};
    use ae_trie::MemoryStore;
    let node = crate::test_support::hyperchain::Node::new(1);
    let cache = GossipCache::default();
    let publications = Publications::new(&node.db, Default::default()).unwrap();
    let mut events = publications.listen().unwrap();
    let leader = ae_crypto::Ed25519SecretKey::from_seed(&[12; 32]);
    let host = local_host::LocalHost::<MemoryStore, MemoryStore>::new(
        local_host::Config {
            network: node.config.profile.network.clone(),
            election_contract: node.config.profile.contracts.election,
            parent_epoch_length: 5.into(),
            parent_start_height: 1.into(),
            limits: Default::default(),
        },
        local_host::SelectedTip {
            trees: None,
            protocol: node.config.profile.network.protocol_at(0).unwrap(),
            consensus: ae_protocol::ConsensusType::Pos,
        },
        [(leader.public_key(), leader)].into(),
    );
    let config = coordinator::Config::default();
    let deferred =
        runtime::publication::DeferredPort::new(config, super::super::publication::RESPONSE_BYTES)
            .unwrap();
    let capacity = deferred.capacity();
    let mut service = coordinator::Coordinator::new(host, 10000.into(), config);
    service.set_live_gossip_cache(Some(Arc::new(cache)));
    let runtime_config = runtime::Config::default();
    let runtime = runtime::Runtime::spawn_managed_with_capacity(
        service,
        node.config.profile.order.clone(),
        runtime_config,
        runtime::Capacity::new(runtime_config).unwrap(),
        deferred.clone(),
    )
    .unwrap();
    let mut outputs = eoe::Owner::new(runtime, publications)
        .unwrap_or_else(|_| panic!("one legacy output owner"));
    let live = outputs.client();
    let worker = Worker::attach_eoe(
        node.db.clone(),
        Default::default(),
        &outputs,
        Default::default(),
    )
    .unwrap();
    let client = worker.client();
    let queue = queue();
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let publisher = super::super::publication::Publisher::new(
        capacity.clone(),
        tx_pool_push::Regulator::new(handle.clone()),
        Binding::fixed(&node.db, client.clone()),
        tokio::runtime::Handle::current(),
    );
    deferred.bind(publisher.port()).unwrap();
    begin_publications(&live, 7).await;
    until(|| handle.status().waiting == 2).await;
    assert_eq!(publisher.outstanding(), 2);
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 0);
    assert!(matches!(live.info().health, runtime::Health::Running));
    drop(held);
    until(|| handle.status().waiting == 0 && handle.status().active == 0 && capacity.used() == 0)
        .await;
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 2);
    for _ in 0..2 {
        within(async {
            loop {
                match outputs.route().unwrap() {
                    eoe::Routed::Published => break,
                    eoe::Routed::Idle => tokio::task::yield_now().await,
                    other => panic!("unexpected legacy output: {other:?}"),
                }
            }
        })
        .await;
        assert_eq!(
            within(events.recv()).await.unwrap().event,
            policy::Event::Created
        );
    }
    assert_eq!(outputs.route().unwrap(), eoe::Routed::Idle);
    assert_eq!(publisher.outstanding(), 0);
    deferred.close();
    outputs.begin_retirement();
    publisher.finish().await;
    worker.shutdown().unwrap();
    assert!(outputs.retirement().unwrap().callbacks.is_empty());
    assert_eq!(capacity.used(), 0);
    outputs.shutdown().unwrap();
    queue.finish().await;
}

#[tokio::test]
async fn disabled_sampling_preserves_managed_eoe_and_received_vote_publication_receipts() {
    use ae_hyperchain::eoe::{self, coordinator, local_host, pool, runtime};
    use ae_trie::MemoryStore;
    let node = crate::test_support::hyperchain::Node::new(1);
    let cache = GossipCache::default();
    let publications = Publications::new(&node.db, Default::default()).unwrap();
    let mut events = publications.listen().unwrap();
    let hub = pool::Hub::new(node.config.profile.network.clone(), Default::default()).unwrap();
    let mut relay = independent::Relay::new(hub.clone(), publications.clone()).unwrap();
    let worker = Worker::spawn_independent(
        node.db.clone(),
        cache.clone(),
        Default::default(),
        &relay,
        Default::default(),
    )
    .unwrap();
    let client = worker.client();
    let binding = Binding::fixed(&node.db, client.clone());
    let jobs = blocking::Pool::new(1, 3, 64 * 1024).unwrap();
    let (_binding_owner, source) = crate::bindings::Owner::<crate::bindings::Pool>::new(&node.db);
    let mut queue = crate::tx_pool_feedback::Owner::new(
        source,
        crate::tx_pool_feedback::Config {
            sampling: crate::tx_pool_feedback::Sampling::Disabled,
            policy: jobs::Policy {
                counter: Some(1.into()),
                rate: None,
                max_size: Some(3.into()),
                max_time_ms: None,
            },
            ..Default::default()
        },
    )
    .unwrap();
    queue.start().unwrap();
    assert!(queue.status().sampler.is_none() && queue.status().group.is_none());
    let handle = queue.handle();
    let held = handle.ask().await.unwrap();
    let regulator = tx_pool_push::Regulator::with_feedback(handle.clone());
    let incoming = tx_pool_push::Owner::new(regulator.clone());
    let config = coordinator::Config::default();
    let deferred =
        runtime::publication::DeferredPort::new(config, super::super::publication::RESPONSE_BYTES)
            .unwrap();
    let capacity = deferred.capacity();
    let publisher = super::super::publication::Publisher::new(
        capacity.clone(),
        regulator,
        binding.clone(),
        tokio::runtime::Handle::current(),
    );
    let key = |n: u8| ae_crypto::Ed25519SecretKey::from_seed(&[n; 32]);
    let leader = key(12);
    let host = local_host::LocalHost::<MemoryStore, MemoryStore>::new(
        local_host::Config {
            network: node.config.profile.network.clone(),
            election_contract: node.config.profile.contracts.election,
            parent_epoch_length: 5.into(),
            parent_start_height: 1.into(),
            limits: Default::default(),
        },
        local_host::SelectedTip {
            trees: None,
            protocol: node.config.profile.network.protocol_at(0).unwrap(),
            consensus: ae_protocol::ConsensusType::Pos,
        },
        [(leader.public_key(), key(12))].into(),
    )
    .with_independent_pool(hub.clone())
    .unwrap();
    let mut coordinator = coordinator::Coordinator::new(host, 10000.into(), config);
    coordinator.set_live_gossip_cache(Some(Arc::new(cache)));
    let runtime_config = runtime::Config::default();
    let runtime = runtime::Runtime::spawn_managed_with_capacity(
        coordinator,
        node.config.profile.order.clone(),
        runtime_config,
        runtime::Capacity::new(runtime_config).unwrap(),
        deferred.clone(),
    )
    .unwrap();
    let live = runtime.client();
    let negotiation = eoe::Negotiation {
        epoch: 7.into(),
        height: 50.into(),
        hash: vec![9; 32],
        leader: leader.public_key(),
        validators: [
            (leader.public_key(), 4.into()),
            (key(13).public_key(), 3.into()),
            (key(14).public_key(), 3.into()),
        ]
        .into(),
        seed: Some(vec![8; 32]),
        current_length: 10.into(),
    };
    let mut call = live
        .call(runtime::Command::Negotiate(negotiation))
        .unwrap_or_else(|_| panic!("bounded negotiation"));
    within(async {
        loop {
            if let Some(result) = call.try_reply().unwrap() {
                assert_eq!(result.unwrap(), runtime::Applied::Unit);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    // Managed mode was selected before the actor started. A prepared frame
    // may wait for root binding, but cannot fall back to immediate publication.
    until(|| capacity.used() > 0).await;
    assert_eq!(handle.status().waiting, 0);
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 0);
    deferred.bind(publisher.port()).unwrap();
    // Each real EOE child has suspended on its own generated proposal. The
    // queue is shared and the independent mutation owner remains responsive.
    until(|| handle.status().waiting == 2).await;
    assert_eq!(handle.status().active, 1);
    assert!(capacity.used() > 0);
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 0);
    let tx = Transaction::new(TransactionLeaf::HcVote(HcVote::new(
        key(91).public_key(),
        9.into(),
        1.into(),
        Default::default(),
    )));
    let mut bytes = node.config.profile.network.network_id().to_vec();
    bytes.extend(tx.encode());
    let transaction = Arc::new(Signed::new(tx, vec![key(91).sign(&bytes)]));
    let received = incoming
        .driver()
        .submit_vote(
            &tokio::runtime::Handle::current(),
            jobs.reserve(transaction.encode().len() + 128).unwrap(),
            binding,
            transaction,
            policy::Event::Received,
            None,
        )
        .unwrap();
    until(|| handle.status().waiting == 3).await;
    assert!(matches!(live.info().health, runtime::Health::Running));
    drop(held);
    accepted(
        within(received).await.unwrap(),
        true,
        policy::Event::Received,
    );
    until(|| handle.status().waiting == 0 && handle.status().active == 0 && capacity.used() == 0)
        .await;
    assert_eq!(within(client.stats().unwrap()).await.unwrap().entries, 3);
    let mut origins = Vec::new();
    for _ in 0..3 {
        assert_eq!(relay.step().unwrap(), independent::Progress::Published);
        origins.push(within(events.recv()).await.unwrap().event);
    }
    assert_eq!(
        origins
            .iter()
            .filter(|&&e| e == policy::Event::Created)
            .count(),
        2
    );
    assert_eq!(
        origins
            .iter()
            .filter(|&&e| e == policy::Event::Received)
            .count(),
        1
    );
    assert_eq!(relay.step().unwrap(), independent::Progress::Idle);
    assert!(matches!(live.info().health, runtime::Health::Running));
    deferred.close();
    let retired = runtime.retire();
    assert!(retired.result.is_ok() && retired.callbacks.is_empty());
    publisher.finish().await;
    incoming.finish(&jobs).await;
    assert_eq!(capacity.used(), 0);
    jobs.stop();
    jobs.join().await;
    assert!(queue.status().sampler.is_none() && queue.status().group.is_none());
    within(queue.finish()).await.unwrap();
    assert_eq!(
        handle.status(),
        jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
    worker.shutdown().unwrap();
}
