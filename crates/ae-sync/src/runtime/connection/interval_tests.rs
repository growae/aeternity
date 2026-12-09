use super::*;
use crate::{
    pool::interval::{ReadError, Reader},
    test_support::*,
};
use ae_mempool::sync::Snapshot;
use ae_p2p::{message, ping, pool as wire, runtime as net};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::{net::TcpStream, task::JoinHandle};

struct Cleanup(Arc<AtomicBool>, Handle);
impl Drop for Cleanup {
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
        identity: Arc::new(noise::Identity::from_secret([211; 32])),
        execution: ledger_fixtures::execution(&ae_protocol::NetworkProfile::mainnet()),
        rules: ledger_fixtures::rules(node.db.view().unwrap().identity().genesis),
    }
}
fn settings() -> Config {
    let mut c = Config::default();
    c.network.listen = Some("127.0.0.1:0".parse().unwrap());
    c.network.startup.include_default_peers = false;
    c.network.registry.policy.maximum_outbound = 0.into();
    c.network.registry.policy.maximum_probes = 0.into();
    c.health_interval = Duration::from_millis(5);
    c.observer.interval = Duration::from_millis(10);
    c
}
async fn state(handle: &mut Handle, wanted: impl Fn(&Status) -> bool) -> Result<Status, String> {
    loop {
        let s = handle.status();
        if wanted(&s) {
            return Ok(s);
        }
        if !s.running {
            return Err(format!("stopped before condition: {s:?}"));
        }
        handle.changed().await.map_err(|e| format!("{e:?}"))?;
    }
}
async fn join_owner(mut task: JoinHandle<Status>, handle: &Handle) -> Result<Status, &'static str> {
    if let Ok(v) = tokio::time::timeout(Duration::from_secs(5), &mut task).await {
        return v.map_err(|_| "owner task failed");
    }
    handle.shutdown();
    if tokio::time::timeout(Duration::from_secs(5), &mut task)
        .await
        .is_err()
    {
        task.abort();
        let _ = task.await;
    }
    Err("owner exceeded bounded joined shutdown")
}
async fn finish(
    node: &Node,
    network: &mut crate::network::Handle,
    remote: &mut Option<(net::Client, net::Events, JoinHandle<net::Exit>)>,
    phase: &mut &'static str,
) -> Result<(), String> {
    *phase = "network ready";
    while !network.status().ready {
        if !network.status().running {
            return Err("network stopped before ready".into());
        }
        network.changed().await.map_err(|e| format!("{e:?}"))?;
    }
    let address = network.status().listening.ok_or("missing owned listener")?;
    *phase = "owned TCP connect";
    let socket = TcpStream::connect(address)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let port = socket.local_addr().map_err(|e| format!("{e:?}"))?.port();
    let identity = noise::Identity::from_secret([212; 32]);
    let local = noise::Identity::from_secret([211; 32]);
    let chain = node
        .db
        .view()
        .map_err(|e| format!("{e:?}"))?
        .identity()
        .clone();
    let context =
        noise::Network::new(1, chain.genesis, &chain.network).map_err(|e| format!("{e:?}"))?;
    *phase = "owned Noise establish";
    let (client, events, driver) = net::establish(
        socket,
        &identity,
        &context,
        noise::Role::Initiator(local.public_key()),
        Default::default(),
    )
    .await
    .map_err(|e| format!("{e:?}"))?;
    // The Events receiver owns the live transport just as the driver does.
    // Retain it until the callback has been observed and shutdown has joined.
    *remote = Some((client.clone(), events, tokio::spawn(driver.run())));
    let mut facts =
        crate::peer::snapshot::local(&node.db.view().map_err(|e| format!("{e:?}"))?, false)
            .map_err(|e| format!("{e:?}"))?;
    // A lower-work different tip requests ordinary pool sync without a chain download.
    facts.best = ae_types::Hash256([213; 32]);
    facts.difficulty = 0.into();
    let hello = ping::encode(
        &facts,
        vec![],
        &[],
        ping::Encoding {
            version: 1,
            minimum_version: 1,
            port,
            share: 0.into(),
            limits: Default::default(),
        },
    )
    .map_err(|e| format!("{e:?}"))?;
    *phase = "ordinary initial ping";
    client
        .request(&hello, None)
        .map_err(|e| format!("{e:?}"))?
        .await
        .map_err(|e| format!("{e:?}"))?;
    let tree = Snapshot::build([], Default::default()).map_err(|e| format!("{e:?}"))?;
    for step in 0..4 {
        *phase = ["pool Init", "pool Unfold", "pool Get", "pool Finish"][step];
        let received = loop {
            match remote.as_mut().unwrap().1.recv().await {
                Some(net::Event::Message(value)) => break value,
                Some(_) => (),
                None => return Err("remote closed before Finish".into()),
            }
        };
        let request =
            wire::Request::from_message(received.message()).map_err(|e| format!("{e:?}"))?;
        let reply = match (step, request) {
            (0, wire::Request::Init) => wire::Reply::Init,
            (1, wire::Request::Unfold(values)) => wire::Reply::Unfold(
                tree.respond_wire(&values, Default::default())
                    .map_err(|e| format!("{e:?}"))?,
            ),
            (2, wire::Request::Get(values)) if values.is_empty() => {
                wire::Reply::Transactions(vec![])
            }
            (3, wire::Request::Finish(true)) => wire::Reply::Finished(false),
            (_, other) => return Err(format!("unexpected pool step {step}: {other:?}")),
        };
        let message = reply
            .into_response(message::Limits::default())
            .map_err(|e| format!("{e:?}"))?;
        client
            .send(&message)
            .map_err(|e| format!("{e:?}"))?
            .await
            .map_err(|e| format!("{e:?}"))?;
    }
    Ok(())
}
#[tokio::test]
async fn real_finish_failure_reaches_joined_group_before_ready_and_stop_keeps_priority() {
    for (error, stop_race, initial_ready) in [
        (ReadError::Expansion, false, false),
        (ReadError::TimerRange, false, false),
        (ReadError::Unavailable, false, false),
        (ReadError::Value, true, false),
        (ReadError::Value, false, true),
    ] {
        let node = Node::new();
        let facts = crate::peer::snapshot::local(&node.db.view().unwrap(), false).unwrap();
        assert!(facts.difficulty > 0.into());
        let reads = Arc::new(AtomicUsize::new(0));
        let calls = reads.clone();
        let slot = Arc::new(Mutex::new(None::<Handle>));
        let stop = slot.clone();
        let mut c = settings();
        c.network.pool_interval = Some(Reader::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            if stop_race {
                stop.lock().unwrap().as_ref().unwrap().shutdown();
            }
            Err(error)
        }));
        let (mut handle, mut service) = create(input(&node), c, || Ok(Default::default())).unwrap();
        *slot.lock().unwrap() = Some(handle.clone());
        let gate = Arc::new(AtomicBool::new(initial_ready));
        service.ready_publication = Some(gate.clone());
        let (send, mut observed) = tokio::sync::mpsc::channel(1);
        service.prepared_observer = Some(send);
        let cleanup = Cleanup(gate.clone(), handle.clone());
        let task = tokio::spawn(service.run());
        let mut remote = None;
        let mut pool = None;
        let mut before = None;
        let mut replacement = None;
        let mut phase = "prepared observation";
        let result = tokio::time::timeout(Duration::from_secs(10), async {
            let generation = observed.recv().await.ok_or("prepared observation absent")?;
            drop(observed); // No test observer or unrelated handles survive the input capture.
            let mut network = generation.network.clone();
            pool = Some(network.peers());
            drop(generation);
            before = Some((handle.status(), handle.current().is_some()));
            if initial_ready {
                phase = "initial connection ready";
                state(&mut handle, |s| s.ready).await?;
            }
            finish(&node, &mut network, &mut remote, &mut phase).await?;
            if !stop_race && error != ReadError::Unavailable {
                phase = "joined failed generation";
                let pending = state(&mut handle, |s| s.generation >= 2).await?;
                gate.store(true, Ordering::SeqCst);
                phase = "replacement ready";
                let ready = state(&mut handle, |s| s.ready).await?;
                replacement = Some((pending, ready));
            } else {
                phase = "terminal joined connection";
                state(&mut handle, |s| !s.running).await?;
            }
            Ok::<(), String>(())
        })
        .await;
        let observed_status = handle.status();
        let observed_pool = pool.as_ref().map(|pool| pool.status());
        gate.store(true, Ordering::SeqCst);
        handle.shutdown();
        if let Some((client, _, _)) = &remote {
            client.shutdown();
        }
        let ended = join_owner(task, &handle).await;
        let remote_join = if let Some((_, _events, mut task)) = remote {
            match tokio::time::timeout(Duration::from_secs(5), &mut task).await {
                Ok(value) => value.map(|_| ()).map_err(|_| "remote driver failed"),
                Err(_) => {
                    task.abort();
                    let _ = task.await;
                    Err("remote driver join timeout")
                }
            }
        } else {
            Ok(())
        };
        // All owned tasks are joined (or joined after bounded abort) before assertions.
        drop(cleanup);
        assert!(
            result.is_ok(),
            "Finish observation exceeded bound: error={error:?}, stop={stop_race}, initial_ready={initial_ready}, phase={phase}, connection={observed_status:?}, pool={observed_pool:?}, joined={ended:?}"
        );
        assert_eq!(
            result.unwrap(),
            Ok(()),
            "error={error:?}, stop={stop_race}, initial_ready={initial_ready}, phase={phase}, connection={observed_status:?}, pool={observed_pool:?}, joined={ended:?}"
        );
        assert_eq!(remote_join, Ok(()));
        let ended = ended.unwrap();
        assert!(ended.joined && !ended.running);
        let (before, visible) = before.unwrap();
        if !initial_ready {
            assert!(!before.ready && !visible);
        }
        let pool = pool.unwrap().status();
        assert!(!pool.running);
        assert_eq!(pool.interval_failure, Some(error));
        assert_eq!((pool.peers, pool.operations, pool.incoming), (0, 0, 0));
        assert_eq!((pool.counts.completed, pool.counts.interval_reads), (0, 1));
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        assert!(node.client().info().running);
        let cause = ended.last_failure.as_ref().unwrap();
        assert_eq!(cause.interval, Some(error));
        assert_eq!(cause.selection, None);
        assert_eq!(cause.child, Child::Network);
        if error == ReadError::Unavailable {
            assert_eq!(ended.error, Some(Error::Dependency(Child::Network)));
            assert_eq!(ended.restart_attempts, 0);
        } else if stop_race {
            assert_eq!(ended.error, None);
            assert_eq!(ended.restart_attempts, 0);
        } else {
            let (pending, ready) = replacement.unwrap();
            assert_eq!(pending.terminated_generations, 1);
            assert_eq!(pending.restart_attempts, 1);
            assert!(ready.ready);
            assert_eq!(ended.error, None);
            assert_eq!(ended.starts, 2);
        }
    }
}
