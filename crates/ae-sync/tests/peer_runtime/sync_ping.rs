use super::*;
use ae_sync::{
    chain::sync,
    observe::{
        registry::{self, predefined},
        reporter::Points,
    },
    routing::Part,
};

fn counter(store: &registry::Store, suffix: &str, expected: u64) {
    assert_eq!(
        store
            .get_value(&predefined::name(suffix), &Points::One(Part::atom("value")))
            .unwrap(),
        registry::Reading::Values(vec![(
            Part::atom("value"),
            registry::Value::Integer(expected.into())
        )])
    );
}

#[tokio::test]
async fn scheduled_ping_suppression_reschedules_once_and_wire_pings_resume_after_sync() {
    let node = Node::new();
    let source = Node::new();
    chain_sync::seed(&source, 3).await;
    let store = Arc::new(registry::Store::new(Default::default()).unwrap());
    let _registry_owner = registry::Owner::spawn(store.clone()).unwrap();
    let feed = predefined::Feed::install(store.clone()).unwrap();
    let _binding = node.db.instrumentation().bind(feed.clone()).unwrap();
    let mut cfg = config();
    cfg.registry.policy.ping_interval = 1000;
    cfg.transport.runtime.minimum_ping = 2;
    let app = start(&node, cfg, Default::default()).await;
    let (remote, mut incoming, driver) = connect(&node, &app).await;
    let App {
        mut network,
        application,
        gossip,
        events,
        network_task,
        gossip_task,
        application_task,
        ..
    } = app;
    let (mut sync, mut forwarded, service) = sync::create(
        download_importer(&node, Default::default()),
        network.clone(),
        application.clone(),
        events,
        Default::default(),
    )
    .unwrap();
    let sync_task = tokio::spawn(service.run());
    let drain = tokio::spawn(async move { while forwarded.recv().await.is_some() {} });
    // The first v2 ping negotiates only; the second carries chain effects.
    response(&remote, &ping(&source, 2, false)).await;
    response(&remote, &ping(&source, 2, false)).await;
    let key = identities().1.public_key();
    let mut pending = vec![];
    within(async {
        while !sync.peers_in_sync().unwrap().contains(&key) {
            tokio::select! {
                result = sync.changed() => { result.unwrap(); },
                event = incoming.recv() => {
                    if let net::Event::Message(request) = event.unwrap() {
                        assert_ne!(request.message().kind(), Kind::Ping);
                        if request.message().kind() == Kind::GetHeaderByHash {
                            let reply = snapshot::serve(&source.db.pool_view().unwrap(), request.message(), Default::default()).unwrap().unwrap();
                            remote.send(&reply).unwrap().await.unwrap();
                        } else {
                            pending.push(request);
                        }
                    }
                },
            }
        }
        // Leave agreement/download requests unanswered while two independent
        // policy timers fire. A missing completion would lose the second timer.
        while network.status().counts.pings_completed < 2 {
            tokio::select! {
                result = network.changed() => { result.unwrap(); },
                event = incoming.recv() => {
                    if let net::Event::Message(request) = event.unwrap() {
                        assert_ne!(request.message().kind(), Kind::Ping, "sync member was pinged on wire");
                        pending.push(request);
                    }
                },
            }
        }
    }).await;
    assert_eq!(network.status().counts.pings_completed, 2);
    assert_eq!(network.status().counts.pings_failed, 0);
    assert_eq!(application.status().counts.outgoing_pings, 0);
    assert_eq!(application.status().counts.probes, 0);
    counter(&store, "peers.ping.success", 2);
    counter(&store, "peers.ping.failure", 0);
    assert!(!remote.is_closed());
    for request in pending {
        let reply = snapshot::serve(
            &source.db.pool_view().unwrap(),
            request.message(),
            Default::default(),
        )
        .unwrap()
        .unwrap();
        remote.send(&reply).unwrap().await.unwrap();
    }
    chain_sync::serve_until_finished(&mut sync, &remote, &mut incoming, &source, false, false)
        .await;
    within(async {
        while !sync.peers_in_sync().unwrap().is_empty() {
            sync.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(sync.status().counts.failed, 0);
    // The same connection sends an ordinary ping once it leaves the task.
    let before = network.status().counts.pings_completed;
    let request = within(async {
        loop {
            let net::Event::Message(request) = incoming.recv().await.unwrap() else {
                continue;
            };
            if request.message().kind() == Kind::Ping {
                break request;
            }
            if let Some(reply) = snapshot::serve(
                &source.db.pool_view().unwrap(),
                request.message(),
                Default::default(),
            )
            .unwrap()
            {
                remote.send(&reply).unwrap().await.unwrap();
            }
        }
    })
    .await;
    assert_eq!(request.message().version(), 2);
    let reply = Message::response_ok(&ping(&node, 2, true), Default::default()).unwrap();
    remote.send(&reply).unwrap().await.unwrap();
    within(async {
        while network.status().counts.pings_completed <= before {
            network.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(network.status().counts.pings_completed, before + 1);
    assert_eq!(network.status().counts.pings_failed, 0);
    counter(&store, "peers.ping.success", before + 1);
    counter(&store, "peers.ping.failure", 0);
    assert_eq!(application.status().counts.outgoing_pings, 1);
    // Closing sync also closes its application event receiver. The dependent
    // peer service joins; it must not retain the owner or invent a success.
    sync.shutdown();
    assert!(within(sync_task).await.unwrap().joined);
    within(drain).await.unwrap();
    assert_eq!(sync.peers_in_sync(), Err(sync::Error::Closed));
    assert_eq!(feed.info().rejected, 0);
    application.shutdown();
    let stopped = within(application_task).await.unwrap();
    assert!(stopped.joined);
    assert_eq!(stopped.counts.outgoing_pings, 1);
    counter(&store, "peers.ping.success", before + 1);
    gossip.shutdown();
    network.shutdown();
    assert!(!within(gossip_task).await.unwrap().running);
    assert!(within(network_task).await.unwrap().status.joined);
    within(driver).await.unwrap();
}

async fn regulated_start(node: &Node, queue: ae_sync::jobs::Handle) -> App {
    let mut cfg = config();
    cfg.registry.policy.ping_interval = 20;
    cfg.transport.runtime.minimum_ping = 2;
    cfg.ping_timeout = Duration::from_secs(1);
    regulated_start_with_config(node, queue, cfg).await
}

async fn regulated_start_with_config(
    node: &Node,
    queue: ae_sync::jobs::Handle,
    mut cfg: network::Config,
) -> App {
    let (identity, _) = identities();
    cfg.scheduled_ping_admission = true;
    let (mut network, scheduled, pool, service) = network::create(
        node.db.clone(),
        node.client(),
        identity.clone(),
        NetworkProfile::mainnet(),
        cfg,
    )
    .await
    .unwrap();
    let network_task = tokio::spawn(service.run());
    let (gossip, incoming, service) = gossip::create(
        node.db.clone(),
        node.client(),
        network.peers(),
        pool,
        NetworkProfile::mainnet(),
        ConsensusType::Pow,
        Default::default(),
    )
    .unwrap();
    let gossip_task = tokio::spawn(service.run());
    let (application, events, service) = peer::create_regulated(
        node.db.clone(),
        network.clone(),
        scheduled,
        incoming,
        Default::default(),
        queue,
    )
    .unwrap();
    let application_task = tokio::spawn(service.run());
    within(async {
        while !network.status().ready {
            network.changed().await.unwrap();
        }
    })
    .await;
    App {
        network,
        gossip,
        application,
        events,
        network_task,
        gossip_task,
        application_task,
        identity,
    }
}

async fn queue_waiting(queue: &ae_sync::jobs::Handle, expected: usize) {
    within(async {
        while queue.status().waiting != expected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn raw_ping_wait_keeps_incoming_live_and_holds_credit_through_callback() {
    use ae_sync::jobs;
    let node = Node::new();
    let owner = jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            ..peer::default_ping_regulator_policy()
        },
        Default::default(),
    )
    .unwrap();
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let mut app = regulated_start(&node, queue.clone()).await;
    let (remote, mut incoming, driver) = connect(&node, &app).await;
    response(&remote, &ping(&node, 2, false)).await;
    queue_waiting(&queue, 1).await;
    assert_eq!(app.application.status().counts.outgoing_pings, 0);
    // Ask waiting is outside the one-second callback deadline. The incoming
    // lane must continue to answer unrelated ordinary requests while it waits.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let reply = response(&remote, &message(Kind::GetNodeInfo, 1, &[])).await;
    assert_eq!(body(&reply).kind(), Kind::NodeInfo);
    assert_eq!(queue.status().waiting, 1);
    assert_eq!(app.network.status().counts.pings_failed, 0);
    assert_eq!(app.application.status().counts.failed_connections, 0);
    assert!(!remote.is_closed());
    drop(held);
    let request = within(async {
        loop {
            if let net::Event::Message(request) = incoming.recv().await.unwrap() {
                assert_eq!(request.message().kind(), Kind::Ping);
                break request;
            }
        }
    })
    .await;
    assert_eq!(request.message().version(), 2);
    assert_eq!(queue.status().active, 1);
    let mut follower = Box::pin(queue.ask());
    let pending = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(std::future::Future::poll(follower.as_mut(), cx))
    })
    .await;
    assert!(pending.is_pending());
    assert_eq!(queue.status().waiting, 1);
    let reply = Message::response_ok(&ping(&node, 2, false), Default::default()).unwrap();
    remote.send(&reply).unwrap().await.unwrap();
    within(async {
        while app.network.status().counts.pings_completed == 0 {
            app.network.changed().await.unwrap();
        }
    })
    .await;
    let follower = within(follower).await.unwrap();
    assert_eq!(app.network.status().counts.pings_completed, 1);
    assert_eq!(app.network.status().counts.pings_failed, 0);
    assert_eq!(app.application.status().counts.ping_admission_refusals, 0);
    drop(follower);
    stop(app).await;
    within(driver).await.unwrap();
    assert_eq!(queue.status().waiting, 0);
    assert_eq!(queue.status().active, 0);
    assert!(!queue.status().closed);
    owner.finish().await;
    assert!(queue.status().closed);
}

#[tokio::test]
async fn raw_ping_refusal_has_no_wire_outcome_or_reschedule() {
    use ae_sync::jobs;
    for expire in [false, true] {
        let node = Node::new();
        let owner = jobs::Owner::new(
            jobs::Policy {
                counter: Some(1.into()),
                rate: None,
                max_size: Some(1.into()),
                max_time_ms: expire.then(|| 20.into()),
            },
            Default::default(),
        )
        .unwrap();
        let queue = owner.handle();
        let held = queue.ask().await.unwrap();
        // For size refusal, a distinct ordinary waiter fills the sole slot.
        let mut blocker = Box::pin(queue.ask());
        if !expire {
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(
                    blocker.as_mut(),
                    cx
                )))
                .await
                .is_pending()
            );
        }
        let mut app = regulated_start(&node, queue.clone()).await;
        let (remote, mut incoming, driver) = connect(&node, &app).await;
        response(&remote, &ping(&node, 2, false)).await;
        // The initial v2 response also emits a local negotiation event.
        // Consume that exact event before checking for any later wire traffic.
        assert!(matches!(
            within(incoming.recv()).await,
            Some(net::Event::Ping {
                action: ae_p2p::requests::PingAction::Selected(2),
                ..
            })
        ));
        within(async {
            while app.application.status().counts.ping_admission_refusals == 0 {
                app.application.changed().await.unwrap();
            }
            while app.network.status().pings != 0 {
                app.network.changed().await.unwrap();
            }
        })
        .await;
        assert_eq!(app.application.status().counts.ping_admission_refusals, 1);
        assert_eq!(app.application.status().counts.outgoing_pings, 0);
        assert_eq!(app.network.status().counts.pings_completed, 0);
        assert_eq!(app.network.status().counts.pings_failed, 0);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), incoming.recv())
                .await
                .is_err()
        );
        assert_eq!(app.application.status().counts.ping_admission_refusals, 1);
        assert_eq!(
            body(&response(&remote, &message(Kind::GetNodeInfo, 1, &[])).await).kind(),
            Kind::NodeInfo
        );
        assert!(!remote.is_closed());
        stop(app).await;
        within(driver).await.unwrap();
        drop(blocker);
        assert_eq!(queue.status().waiting, 0);
        assert_eq!(queue.status().active, 1);
        drop(held);
        owner.finish().await;
        assert_eq!(queue.status().active, 0);
    }
}

#[tokio::test]
async fn raw_ping_shutdown_cancels_waiter_without_stealing_injected_credit() {
    use ae_sync::jobs;
    let node = Node::new();
    let owner = jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            ..peer::default_ping_regulator_policy()
        },
        Default::default(),
    )
    .unwrap();
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let app = regulated_start(&node, queue.clone()).await;
    let (remote, _incoming, driver) = connect(&node, &app).await;
    response(&remote, &ping(&node, 2, false)).await;
    queue_waiting(&queue, 1).await;
    assert_eq!(app.application.status().counts.outgoing_pings, 0);
    assert_eq!(app.application.status().counts.ping_admission_refusals, 0);
    stop(app).await;
    within(driver).await.unwrap();
    assert_eq!(queue.status().waiting, 0);
    assert_eq!(queue.status().active, 1);
    assert!(!queue.status().closed);
    drop(held);
    owner.finish().await;
    assert_eq!(queue.status().active, 0);
    assert!(queue.status().closed);
}

#[tokio::test]
async fn raw_ping_sync_member_bypasses_full_queue_then_resumes_wire() {
    let node = Node::new();
    let source = Node::new();
    chain_sync::seed(&source, 3).await;
    let store = Arc::new(registry::Store::new(Default::default()).unwrap());
    let _registry_owner = registry::Owner::spawn(store.clone()).unwrap();
    let feed = predefined::Feed::install(store.clone()).unwrap();
    let _binding = node.db.instrumentation().bind(feed.clone()).unwrap();
    let mut cfg = config();
    cfg.registry.policy.ping_interval = 1000;
    cfg.transport.runtime.minimum_ping = 2;
    let owner = ae_sync::jobs::Owner::new(
        ae_sync::jobs::Policy {
            counter: Some(1.into()),
            ..peer::default_ping_regulator_policy()
        },
        Default::default(),
    )
    .unwrap();
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let app = regulated_start_with_config(&node, queue.clone(), cfg).await;
    let (remote, mut incoming, driver) = connect(&node, &app).await;
    let App {
        mut network,
        application,
        gossip,
        events,
        network_task,
        gossip_task,
        application_task,
        ..
    } = app;
    let (mut sync, mut forwarded, service) = sync::create(
        download_importer(&node, Default::default()),
        network.clone(),
        application.clone(),
        events,
        Default::default(),
    )
    .unwrap();
    let sync_task = tokio::spawn(service.run());
    let drain = tokio::spawn(async move { while forwarded.recv().await.is_some() {} });
    // The first v2 ping negotiates only; the second carries chain effects.
    response(&remote, &ping(&source, 2, false)).await;
    response(&remote, &ping(&source, 2, false)).await;
    let key = identities().1.public_key();
    let mut pending = vec![];
    within(async {
        while !sync.peers_in_sync().unwrap().contains(&key) {
            tokio::select! {
                result = sync.changed() => { result.unwrap(); },
                event = incoming.recv() => {
                    if let net::Event::Message(request) = event.unwrap() {
                        assert_ne!(request.message().kind(), Kind::Ping);
                        if request.message().kind() == Kind::GetHeaderByHash {
                            let reply = snapshot::serve(&source.db.pool_view().unwrap(), request.message(), Default::default()).unwrap().unwrap();
                            remote.send(&reply).unwrap().await.unwrap();
                        } else {
                            pending.push(request);
                        }
                    }
                },
            }
        }
        // Leave agreement/download requests unanswered while two independent
        // policy timers fire. A missing completion would lose the second timer.
        while network.status().counts.pings_completed < 2 {
            tokio::select! {
                result = network.changed() => { result.unwrap(); },
                event = incoming.recv() => {
                    if let net::Event::Message(request) = event.unwrap() {
                        assert_ne!(request.message().kind(), Kind::Ping, "sync member was pinged on wire");
                        pending.push(request);
                    }
                },
            }
        }
    }).await;
    assert_eq!(network.status().counts.pings_completed, 2);
    assert_eq!(network.status().counts.pings_failed, 0);
    assert_eq!(application.status().counts.outgoing_pings, 0);
    assert_eq!(application.status().counts.probes, 0);
    counter(&store, "peers.ping.success", 2);
    counter(&store, "peers.ping.failure", 0);
    assert!(!remote.is_closed());
    assert_eq!(queue.status().active, 1);
    assert_eq!(queue.status().waiting, 0);
    assert_eq!(application.status().counts.ping_admission_refusals, 0);
    drop(held);
    for request in pending {
        let reply = snapshot::serve(
            &source.db.pool_view().unwrap(),
            request.message(),
            Default::default(),
        )
        .unwrap()
        .unwrap();
        remote.send(&reply).unwrap().await.unwrap();
    }
    chain_sync::serve_until_finished(&mut sync, &remote, &mut incoming, &source, false, false)
        .await;
    within(async {
        while !sync.peers_in_sync().unwrap().is_empty() {
            sync.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(sync.status().counts.failed, 0);
    // The same connection sends an ordinary ping once it leaves the task.
    let before = network.status().counts.pings_completed;
    let request = within(async {
        loop {
            let net::Event::Message(request) = incoming.recv().await.unwrap() else {
                continue;
            };
            if request.message().kind() == Kind::Ping {
                break request;
            }
            if let Some(reply) = snapshot::serve(
                &source.db.pool_view().unwrap(),
                request.message(),
                Default::default(),
            )
            .unwrap()
            {
                remote.send(&reply).unwrap().await.unwrap();
            }
        }
    })
    .await;
    assert_eq!(request.message().version(), 2);
    let reply = Message::response_ok(&ping(&node, 2, true), Default::default()).unwrap();
    remote.send(&reply).unwrap().await.unwrap();
    within(async {
        while network.status().counts.pings_completed <= before {
            network.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(network.status().counts.pings_completed, before + 1);
    assert_eq!(network.status().counts.pings_failed, 0);
    counter(&store, "peers.ping.success", before + 1);
    counter(&store, "peers.ping.failure", 0);
    assert_eq!(application.status().counts.outgoing_pings, 1);
    // Closing sync also closes its application event receiver. The dependent
    // peer service joins; it must not retain the owner or invent a success.
    sync.shutdown();
    assert!(within(sync_task).await.unwrap().joined);
    within(drain).await.unwrap();
    assert_eq!(sync.peers_in_sync(), Err(sync::Error::Closed));
    assert_eq!(feed.info().rejected, 0);
    application.shutdown();
    let stopped = within(application_task).await.unwrap();
    assert!(stopped.joined);
    assert_eq!(stopped.counts.outgoing_pings, 1);
    counter(&store, "peers.ping.success", before + 1);
    gossip.shutdown();
    network.shutdown();
    assert!(!within(gossip_task).await.unwrap().running);
    assert!(within(network_task).await.unwrap().status.joined);
    within(driver).await.unwrap();
    assert_eq!(queue.status().active, 0);
    assert_eq!(queue.status().waiting, 0);
    owner.finish().await;
    assert!(queue.status().closed);
}

#[tokio::test]
async fn raw_ping_shutdown_releases_accepted_callback_while_wire_reply_is_pending() {
    use ae_sync::jobs;
    let node = Node::new();
    let owner = jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            ..peer::default_ping_regulator_policy()
        },
        Default::default(),
    )
    .unwrap();
    let queue = owner.handle();
    let app = regulated_start(&node, queue.clone()).await;
    let mut application = app.application.clone();
    let (remote, mut incoming, driver) = connect(&node, &app).await;
    response(&remote, &ping(&node, 2, false)).await;
    let unanswered = within(async {
        loop {
            if let net::Event::Message(request) = incoming.recv().await.unwrap() {
                assert_eq!(request.message().kind(), Kind::Ping);
                break request;
            }
        }
    })
    .await;
    assert_eq!(unanswered.message().version(), 2);
    // This credit belongs to the actual scheduled wire callback. No caller
    // credit is held, and the remote deliberately has not sent its response.
    assert_eq!(queue.status().active, 1);
    assert_eq!(queue.status().waiting, 0);
    within(async {
        while application.status().counts.outgoing_pings != 1 {
            application.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(application.status().counts.outgoing_pings, 1);
    assert_eq!(app.network.status().counts.pings_completed, 0);
    stop(app).await;
    within(driver).await.unwrap();
    assert!(application.status().joined && !application.status().running);
    assert!(remote.is_closed());
    assert_eq!(queue.status().active, 0);
    assert_eq!(queue.status().waiting, 0);
    assert!(!queue.status().closed);
    drop(unanswered);
    owner.finish().await;
    assert!(queue.status().closed);
    assert_eq!(queue.status().active, 0);
}
