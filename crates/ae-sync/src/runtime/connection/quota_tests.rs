use super::*;
use crate::{
    quota::{ReadError, Selection},
    test_support::*,
};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

struct FinishGate(Arc<AtomicBool>, Handle);
impl Drop for FinishGate {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
        self.1.shutdown();
    }
}
fn input(node: &Node) -> Inputs {
    Inputs {
        database: node.db.clone(),
        admission: node.client(),
        gc: None,
        identity: Arc::new(noise::Identity::from_secret([79; 32])),
        execution: crate::test_support::ledger_fixtures::execution(
            &ae_protocol::NetworkProfile::mainnet(),
        ),
        rules: crate::test_support::ledger_fixtures::rules(
            node.db.view().unwrap().identity().genesis,
        ),
    }
}
fn settings() -> Config {
    let mut config = Config::default();
    config.network.listen = Some("127.0.0.1:0".parse().unwrap());
    config.network.startup.include_default_peers = false;
    config.network.registry.policy.maximum_outbound = 0.into();
    config.network.registry.policy.maximum_probes = 0.into();
    config.health_interval = Duration::from_millis(5);
    config.observer.interval = Duration::from_millis(10);
    config
}
async fn joined(mut task: tokio::task::JoinHandle<Status>, handle: &Handle) -> Status {
    match tokio::time::timeout(Duration::from_secs(5), &mut task).await {
        Ok(result) => result.unwrap(),
        Err(_) => {
            handle.shutdown();
            match tokio::time::timeout(Duration::from_secs(5), &mut task).await {
                Ok(result) => {
                    let _ = result;
                    panic!("owner exceeded completion bound");
                }
                Err(_) => {
                    task.abort();
                    let _ = task.await;
                    panic!("owner failed bounded joined shutdown");
                }
            }
        }
    }
}
#[tokio::test]
async fn pre_ready_quota_callbacks_restart_without_replay_and_shutdown_keeps_priority() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for (error, shutdown) in [
            (ReadError::Expansion, false),
            (ReadError::Unavailable, false),
            (ReadError::Value, true),
        ] {
            let node = Node::new();
            let reads = Arc::new(AtomicUsize::new(0));
            let handle_slot = Arc::new(Mutex::new(None::<Handle>));
            let count = reads.clone();
            let stop = handle_slot.clone();
            let mut config = settings();
            config.gossip_quota = Some(Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                if shutdown {
                    stop.lock().unwrap().as_ref().unwrap().shutdown();
                }
                Err(error)
            }));
            let client = node.client();
            let mut starts = 0;
            let (mut handle, mut service) = create(input(&node), config, move || {
                starts += 1;
                if starts == 1 {
                    client
                        .force_push(transaction())
                        .unwrap()
                        .wait_timeout(Duration::from_secs(2))
                        .unwrap();
                }
                Ok(Default::default())
            })
            .unwrap();
            *handle_slot.lock().unwrap() = Some(handle.clone());
            let gate = Arc::new(AtomicBool::new(false));
            service.ready_publication = Some(gate.clone());
            let _finish = FinishGate(gate.clone(), handle.clone());
            let task = tokio::spawn(service.run());
            let observation = if error == ReadError::Expansion {
                let before = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let status = handle.status();
                        if status.generation >= 2 {
                            break Ok(status);
                        }
                        if !status.running {
                            break Err(Error::Closed);
                        }
                        handle.changed().await?;
                    }
                })
                .await;
                gate.store(true, Ordering::SeqCst);
                let ready = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let status = handle.status();
                        if status.ready {
                            break Ok(status);
                        }
                        if !status.running {
                            break Err(Error::Closed);
                        }
                        handle.changed().await?;
                    }
                })
                .await;
                handle.shutdown();
                Some((before, ready))
            } else {
                None
            };
            // Always release the injected publication barrier and join before
            // asserting observations. A failed bounded join also joins abort.
            let ended = joined(task, &handle).await;
            if let Some((before, ready)) = observation {
                let before = before
                    .unwrap_or_else(|error| {
                        panic!("generation observation timed out: {error:?}; final {ended:?}")
                    })
                    .unwrap_or_else(|error| {
                        panic!("generation observation failed: {error:?}; final {ended:?}")
                    });
                let ready = ready
                    .unwrap_or_else(|error| {
                        panic!("ready observation timed out: {error:?}; final {ended:?}")
                    })
                    .unwrap_or_else(|error| {
                        panic!("ready observation failed: {error:?}; final {ended:?}")
                    });
                assert!(!before.ready);
                assert_eq!(before.terminated_generations, 1);
                assert_eq!(before.restart_attempts, 1);
                assert_eq!(before.last_failure.as_ref().unwrap().selection, Some(error));
                assert!(ready.ready);
                assert_eq!(reads.load(Ordering::SeqCst), 1, "old event must not replay");
                assert!(node.client().info().running);
            }
            assert!(ended.joined && !ended.running);
            assert_eq!(reads.load(Ordering::SeqCst), 1);
            if error == ReadError::Unavailable {
                assert_eq!(ended.error, Some(Error::Dependency(Child::Gossip)));
                assert_eq!(ended.restart_attempts, 0);
            } else if shutdown {
                assert_eq!(ended.error, None);
                assert_eq!(ended.restart_attempts, 0);
            } else {
                assert_eq!(ended.error, None);
                assert_eq!(ended.starts, 2);
            }
        }
        // Six newly admitted callback failures exhaust the inherited 5/10
        // window. Each event is published after that generation's fresh tail.
        let node = Node::new();
        let client = node.client();
        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let mut config = settings();
        config.gossip_quota = Some(Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Err(ReadError::Value)
        }));
        let (handle, mut service) = create(input(&node), config, move || {
            client
                .force_push(transaction())
                .unwrap()
                .wait_timeout(Duration::from_secs(2))
                .unwrap();
            Ok(Default::default())
        })
        .unwrap();
        let gate = Arc::new(AtomicBool::new(false));
        service.ready_publication = Some(gate.clone());
        let _finish = FinishGate(gate, handle.clone());
        let ended = joined(tokio::spawn(service.run()), &handle).await;
        assert!(ended.joined);
        assert_eq!(ended.error, Some(Error::RestartLimit));
        assert_eq!(
            (
                ended.starts,
                ended.terminated_generations,
                ended.restart_attempts
            ),
            (6, 6, 6)
        );
        assert_eq!(reads.load(Ordering::SeqCst), 6);
        // A real initial bind error keeps precedence without relying on a
        // temporarily reserved port: this owner retains the occupied listener.
        let node = Node::new();
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let std::net::SocketAddr::V4(address) = occupied.local_addr().unwrap() else {
            panic!("expected IPv4 loopback");
        };
        let mut config = settings();
        config.network.listen = Some(address);
        config.gossip_quota = Some(Arc::new(|| Selection::captured(1.into())));
        let (handle, service) = create(input(&node), config, || Ok(Default::default())).unwrap();
        let ended = joined(tokio::spawn(service.run()), &handle).await;
        assert!(ended.joined && !ended.running, "{ended:?}");
        assert!(
            matches!(ended.error, Some(Error::Startup(ref failure))
            if failure.child == Child::Network && failure.selection.is_none()),
            "{ended:?}"
        );
        assert_eq!(ended.restart_attempts, 0, "{ended:?}");
        assert!(handle.current().is_none(), "{ended:?}");
        drop(occupied);
        // An ordinary constructor failure is not relabelled as a callback.
        let node = Node::new();
        let mut config = settings();
        config.gossip.commands = 0;
        config.gossip_quota = Some(Arc::new(|| Selection::captured(1.into())));
        let (handle, service) = create(input(&node), config, || Ok(Default::default())).unwrap();
        let ended = within(service.run()).await;
        assert!(ended.joined && !ended.running);
        assert!(matches!(ended.error, Some(Error::Startup(_))));
        assert_eq!(ended.restart_attempts, 0);
        assert!(handle.current().is_none());
    })
    .await
    .unwrap();
}
