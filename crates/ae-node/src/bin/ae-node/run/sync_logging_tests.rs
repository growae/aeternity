use super::*;
use ae_node::operational_log::{Handle as Log, Level, Sink};
use ae_p2p::{
    message::{Details, Kind, Message, Value as WireValue},
    noise, ping, runtime as net,
};
use ae_sync::{chain::sync::metrics::Log as SyncEvent, events::Delivery};
use std::sync::Arc;

fn generation(active: &Active) -> ae_sync::runtime::connection::Generation {
    active
        .running
        .as_ref()
        .unwrap()
        .handle()
        .connections()
        .unwrap()
        .current()
        .unwrap()
}
fn messages(log: &Log) -> Vec<String> {
    std::fs::read_to_string(log.settings().root.join(Sink::Sync.filename()))
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            assert_eq!(row["sink"], Sink::Sync.filename());
            assert_eq!(row["level"], "info");
            row["message"].as_str().unwrap().to_owned()
        })
        .collect()
}

// Read already published scalar status only; no storage read or subscription.
struct CycleDiagnostics {
    seed: u8,
    network: ae_sync::network::Handle,
    sync: ae_sync::chain::sync::Handle,
    observer: ae_sync::observe::Handle,
    step: std::cell::Cell<&'static str>,
    received: std::cell::Cell<u64>,
    expected: std::cell::Cell<u64>,
}
impl CycleDiagnostics {
    fn new(seed: u8, current: &ae_sync::runtime::connection::Generation) -> Self {
        Self {
            seed,
            network: current.network.clone(),
            sync: current.sync.clone(),
            observer: current.observer.clone(),
            step: std::cell::Cell::new("entry"),
            received: std::cell::Cell::new(0),
            expected: std::cell::Cell::new(0),
        }
    }
    fn state(&self) -> String {
        let n = self.network.status();
        let s = self.sync.status();
        let o = self.observer.status();
        let first = s.active.first().map(|a| {
            (
                a.progress.phase,
                a.progress.task,
                a.progress.queries,
                a.progress.generations,
                a.progress.committed,
            )
        });
        let now = tokio::time::Instant::now();
        let next = s
            .metrics
            .next
            .map(|due| (due <= now, due.saturating_duration_since(now).as_millis()));
        format!(
            "seed={} step={} feed={}/{} network=(ready:{},joined:{},accepted:{},rejected:{},failure:{}) sync=(running:{},joined:{},active:{},queued:{},started:{},finished:{},failed:{},error:{},first:{first:?}) metrics=(ticks:{},gauges:{},logs:{},dropped:{},failures:{},next_due_and_ms:{next:?}) observer=(ready:{},joined:{},logs:{},missed:{},sample_errors:{},error:{})",
            self.seed,
            self.step.get(),
            self.received.get(),
            self.expected.get(),
            n.ready,
            n.joined,
            n.counts.accepted,
            n.counts.rejected,
            n.failure.is_some(),
            s.running,
            s.joined,
            s.active.len(),
            s.queued,
            s.counts.started,
            s.counts.finished,
            s.counts.failed,
            s.last_error.is_some(),
            s.metrics.ticks,
            s.metrics.gauges,
            s.metrics.logs,
            s.metrics.dropped_logs,
            s.metrics.failures,
            o.ready,
            o.joined,
            o.sync_logs,
            o.sync_logs_missed,
            o.sample_errors,
            o.last_error.is_some(),
        )
    }
    async fn within<T>(&self, stage: &'static str, future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(10), future)
            .await
            .unwrap_or_else(|error| panic!("cycle stage={stage}: {error}; {}", self.state()))
    }
}

// Hold one real ordinary request until the existing periodic producer samples
// its actual task. This advances Tokio's test clock only to that owner's next
// deadline; both existing request limits remain unchanged. No status event is made
// by the test. The peer and request are retired before any release reload.
async fn cycle(
    active: &Active,
    source: &ae_storage::Database,
    seed: u8,
    finish: bool,
) -> Vec<String> {
    let running = active.running.as_ref().unwrap();
    let h = running.handle();
    let mut current = generation(active);
    let diagnostics = CycleDiagnostics::new(seed, &current);
    diagnostics
        .within("network ready", async {
            while !current.network.status().ready {
                current.network.changed().await.unwrap();
            }
        })
        .await;
    // First finish an idle callback. Move close to its next due time before
    // creating any peer request, retaining at least 25 seconds of the unchanged
    // 30-second wire deadline after the real progress sample becomes due.
    let due = diagnostics
        .within("idle metrics deadline", async {
            loop {
                let status = current.sync.status();
                if status.metrics.ticks > 0
                    && let Some(due) = status.metrics.next
                    && due > tokio::time::Instant::now() + Duration::from_secs(5)
                {
                    break due;
                }
                current.sync.changed().await.unwrap();
            }
        })
        .await;
    let before = current.observer.status();
    assert_eq!((before.sync_logs, before.sync_logs_missed), (0, 0));
    let mut logs = current.sync.subscribe_logs(None).unwrap();
    let local = h
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .status()
        .keys
        .unwrap()
        .keys
        .peer;
    let identity = source.view().unwrap().identity().clone();
    let network = noise::Network::new(1, identity.genesis, &identity.network).unwrap();
    tokio::time::pause();
    tokio::time::advance(
        due.saturating_duration_since(tokio::time::Instant::now())
            .saturating_sub(Duration::from_secs(5)),
    )
    .await;
    tokio::time::resume();
    let (remote, mut events, driver, request, held) =
        tokio::time::timeout(Duration::from_secs(5), async {
            diagnostics.step.set("TCP connect");
            let socket =
                tokio::net::TcpStream::connect(current.network.status().listening.unwrap())
                    .await
                    .unwrap();
            diagnostics.step.set("Noise establish");
            let (remote, mut events, driver) = net::establish(
                socket,
                &noise::Identity::from_secret([seed; 32]),
                &network,
                noise::Role::Initiator(local),
                Default::default(),
            )
            .await
            .unwrap();
            let driver = tokio::spawn(driver.run());
            let request = ping::encode(
                &ae_sync::peer::snapshot::local(&source.view().unwrap(), false).unwrap(),
                vec![],
                &[],
                ping::Encoding {
                    version: 2,
                    minimum_version: 2,
                    port: 4321,
                    share: 0.into(),
                    limits: Default::default(),
                },
            )
            .unwrap();
            // Initial v2 negotiates but deliberately skips chain effects. The
            // second completed v2 exchange announces the actual peer tip.
            for phase in ["v2 negotiation", "sync announcement"] {
                diagnostics.step.set(phase);
                let net::Reply::Response(reply) =
                    remote.request(&request, None).unwrap().await.unwrap()
                else {
                    panic!("{phase}: missing response");
                };
                let Details::Response {
                    kind: Kind::Ping,
                    message: Some(Ok(body)),
                } = reply.message().details()
                else {
                    panic!(
                        "{phase}: successful Ping body required: {:?}",
                        reply.message()
                    );
                };
                assert_eq!(body.kind(), Kind::Ping, "{phase}");
                assert_eq!(body.version(), 2, "{phase}");
            }
            let held = loop {
                diagnostics.step.set("waiting for sync setup request");
                let Some(net::Event::Message(received)) = events.recv().await else {
                    continue;
                };
                match received.message().kind() {
                    Kind::Ping => {
                        diagnostics.step.set("reply to setup Ping");
                        remote
                            .send(&Message::response_ok(&request, Default::default()).unwrap())
                            .unwrap()
                            .await
                            .unwrap();
                    }
                    // Successor requests retain the sync read reservation.
                    // A backward generation uses the separate importer pool,
                    // leaving the real metrics callback free to read storage.
                    Kind::GetGeneration => {
                        let selected = source.view().unwrap().status().tip.unwrap();
                        assert_eq!(
                            received.message().fields()["hash"],
                            WireValue::Binary(selected.0.to_vec())
                        );
                        assert_eq!(
                            received.message().fields()["forward"],
                            WireValue::Boolean(false)
                        );
                        break received;
                    }
                    Kind::GetHeaderByHash | Kind::GetHeaderByHeight | Kind::GetSuccessors => {
                        diagnostics
                            .step
                            .set("reply to setup header/successor request");
                        let reply = ae_sync::peer::snapshot::serve(
                            &source.pool_view().unwrap(),
                            received.message(),
                            Default::default(),
                        )
                        .unwrap()
                        .unwrap();
                        remote.send(&reply).unwrap().await.unwrap();
                    }
                    other => panic!("unexpected sync setup request: {other:?}"),
                }
            };
            (remote, events, driver, request, held)
        })
        .await
        .unwrap_or_else(|error| {
            panic!(
                "bounded local peer/task setup: {error}; {}",
                diagnostics.state()
            )
        });
    assert_eq!(current.sync.status().active.len(), 1);
    assert!(current.sync.status().active[0].progress.task.is_some());
    assert_eq!(current.sync.status().counts.failed, 0);
    assert!(
        due > tokio::time::Instant::now(),
        "local setup exceeded next metrics deadline"
    );
    assert_eq!(current.sync.status().metrics.logs, 0);
    tokio::time::pause();
    tokio::time::advance(due.duration_since(tokio::time::Instant::now())).await;
    tokio::time::resume();
    // One total 10-second bound covers actual read completion, every retained
    // feed record and observer consumption. Independent waits could consume
    // the reserved wire margin cumulatively. Sending the held reply below has
    // the existing separate 10-second bound, still within the >=25s margin.
    let expected = diagnostics
        .within("sample/feed/observer", async {
            diagnostics.step.set("metrics completion");
            let count = loop {
                let status = current.sync.status();
                assert_eq!(status.counts.failed, 0, "{status:?}");
                if status.metrics.logs >= 2
                    && status
                        .metrics
                        .next
                        .is_some_and(|n| n > tokio::time::Instant::now() + Duration::from_secs(10))
                {
                    break status.metrics.logs;
                }
                current.sync.changed().await.unwrap();
            };
            diagnostics.expected.set(count);
            let mut expected = Vec::new();
            let mut task_id = None;
            for index in 0..count {
                diagnostics.step.set("retained sync feed");
                let Some(Delivery::Event(record)) = logs.recv().await else {
                    panic!("retained sync record")
                };
                diagnostics.received.set(index + 1);
                assert_eq!(record.cursor.sequence(), index + 1);
                match (&record.event, index % 2) {
                    (SyncEvent::Progress(value), 0) => assert_eq!(*value, 0.0),
                    (SyncEvent::Task(task), 1) => {
                        assert_eq!(task.task.target, 1);
                        assert!(!task.task.suspect);
                        assert_eq!(task.workers, 1);
                        if let Some(id) = task_id {
                            assert_eq!(task.task.id, id);
                        }
                        task_id = Some(task.task.id);
                    }
                    other => panic!("actual progress-before-task order: {other:?}"),
                }
                expected.push(format!(
                    "{} sequence={}",
                    record.event.text(),
                    record.cursor.sequence()
                ));
            }
            diagnostics.step.set("observer consumption");
            while current.observer.status().sync_logs < count {
                current.observer.changed().await.unwrap();
            }
            assert_eq!(current.observer.status().sync_logs, count);
            assert_eq!(current.observer.status().sync_logs_missed, 0);
            assert!(current.observer.status().last_error.is_none());
            expected
        })
        .await;
    if finish {
        let reply = ae_sync::peer::snapshot::serve(
            &source.pool_view().unwrap(),
            held.message(),
            Default::default(),
        )
        .unwrap()
        .unwrap();
        diagnostics
            .within("held reply", remote.send(&reply).unwrap())
            .await
            .unwrap();
        diagnostics.within("sync finish", async {
            loop {
                let status = current.sync.status();
                assert_eq!(status.counts.failed, 0, "{status:?}");
                if status.counts.finished == 1 { break; }
                tokio::select! {
                    _ = current.sync.changed() => (),
                    event = events.recv() => {
                        let Some(net::Event::Message(received)) = event else { continue; };
                        let reply = if received.message().kind() == Kind::Ping {
                            Some(Message::response_ok(&request, Default::default()).unwrap())
                        } else {
                            ae_sync::peer::snapshot::serve(&source.pool_view().unwrap(), received.message(), Default::default()).unwrap()
                        };
                        if let Some(reply) = reply { remote.send(&reply).unwrap().await.unwrap(); }
                    }
                }
            }
        }).await;
        assert_eq!(
            running.storage().database().view().unwrap().status().tip,
            source.view().unwrap().status().tip
        );
    } else {
        assert_ne!(
            running.storage().database().view().unwrap().status().tip,
            source.view().unwrap().status().tip
        );
    }
    remote.shutdown();
    drop(held);
    diagnostics
        .within("peer driver join", driver)
        .await
        .unwrap();
    diagnostics
        .within("active task retirement", async {
            while !current.sync.status().active.is_empty() {
                current.sync.changed().await.unwrap();
            }
        })
        .await;
    expected
}

#[tokio::test]
async fn release_sync_logs_follow_real_tasks_reload_recovery_and_closed_output() {
    let fixture = Fixture::new();
    let receiver = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (account, _) = identity(96);
    fixture.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    fixture.write("profile.json", &profile::default_value());
    let mut config = json!({
        "fork_management":{"network_id":"ae_application_tests"},
        "system":{"dev_mode":false,"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "mining":{"strictly_follow_top":true,"autostart":false,"beneficiary":account,"cuckoo":{"miners":[]}},
        "keys":{"dir":"keys","peer_password":"local-test"},"include_default_peers":false,
        "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false,"log_peer_connection_count_interval":3_600_000},
        "metrics":{"host":"127.0.0.1","port":receiver.local_addr().unwrap().port(),"rules":[{"name":"ae.**","actions":"none"}]},
        "websocket":{"channel":{"port":0}},
        "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0}},
        "logging":{"level":"info","hwm":50}
    });
    fixture.write("node.json", &config);
    let executable = std::env::current_exe().unwrap();
    let application::command::Command::Run(arguments) = application::command::Command::parse(
        [
            "--config",
            "node.json",
            "--execution-profile",
            "profile.json",
            "--database",
            "chain",
            "--resource-dir",
            "resources",
            "--release-home",
            ".",
        ]
        .map(OsString::from)
        .into_iter()
        .chain([
            OsString::from("--dry-run-worker"),
            executable.as_os_str().into(),
        ]),
    )
    .unwrap() else {
        panic!("runtime arguments")
    };
    let launch = Launch {
        arguments: *arguments,
        cwd: fixture.0.clone(),
        environment: BTreeMap::from([(OsString::from("HOME"), fixture.0.as_os_str().into())]),
        executable,
        logging: Default::default(),
    };
    let mut plan = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    // Produce the peer's one actual key through the ordinary command owner,
    // then join that full application before reusing its configured key files.
    let source_running = plan.clone().open().unwrap().launch().unwrap();
    let source = source_running.storage().database().clone();
    let source_handle = source_running.handle();
    within(async {
        while !source_handle.status().ready {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let command = source_handle
        .commands()
        .unwrap()
        .client
        .submit(ae_sync::chain::on_demand::control::Command::Key)
        .unwrap();
    let completed = within(async {
        let waiting = command.wait(); tokio::pin!(waiting);
        loop { tokio::select! {
            result = &mut waiting => break result.unwrap(),
            _ = tokio::time::sleep(Duration::from_millis(2)) => while source_handle.try_output().is_some() {},
        }}
    }).await;
    assert!(completed.result.as_ref().unwrap().command.result.is_ok());
    assert!(
        within(source_running.shutdown())
            .await
            .unwrap()
            .status()
            .joined
    );
    assert_eq!(
        source
            .view()
            .unwrap()
            .require_header(source.view().unwrap().status().tip.unwrap())
            .unwrap()
            .common()
            .height,
        1
    );
    config["system"]["offline_mode"] = json!(false);
    fixture.write("node.json", &config);
    plan = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    let mut logger = None;
    logging::prepare(&launch, &mut logger, &plan).unwrap();
    let log = launch.logging.get().unwrap().clone();
    let root = log.settings().root;
    let mut prepared = plan.clone().open().unwrap();
    logging::bind(&launch, &mut prepared).unwrap();
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();
    let mut active = Active::new(running);
    active.accepted(&launch);
    let mut owner = control::Owner::new();
    owner.ready().unwrap();
    let progress = Progress::default();
    let shutdown = std::future::pending::<()>();
    tokio::pin!(shutdown);
    let mut transition = Transition {
        launch: &launch,
        owner: &mut owner,
        control: None,
        progress: &progress,
        shutdown: shutdown.as_mut(),
    };
    let database = active
        .running
        .as_ref()
        .unwrap()
        .storage()
        .database()
        .clone();
    assert!(!Arc::ptr_eq(&database, &source));
    let expected = cycle(&active, &source, 81, false).await;
    within(log.flush()).await.unwrap();
    assert_eq!(messages(&log), expected);

    let old = generation(&active);
    config["logging"] = json!({"level":"error","hwm":70});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(
        old.observer.status().joined && old.sync.status().joined && old.network.status().joined
    );
    assert_eq!(log.settings().level, Some(Level::Error));
    let filtered = log.status().filtered;
    let excluded = cycle(&active, &source, 82, false).await;
    assert_eq!(log.status().filtered, filtered + excluded.len() as u64);
    let applied = log.settings();

    // An ordinary occupied HTTP endpoint rejects the candidate after the old
    // owner joined. Recovery must still install this logger on its observer.
    let old = generation(&active);
    let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    config["logging"] = json!({"level":"debug"});
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(old.observer.status().joined && old.sync.status().joined);
    assert_eq!(log.settings(), applied);
    assert!(Arc::ptr_eq(
        &database,
        active.running.as_ref().unwrap().storage().database()
    ));
    let filtered = log.status().filtered;
    let excluded = cycle(&active, &source, 83, false).await;
    assert_eq!(log.status().filtered, filtered + excluded.len() as u64);
    drop(occupied);

    let old = generation(&active);
    config["http"]["external"]["port"] = json!(0);
    config["logging"] = json!({});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert!(old.observer.status().joined && old.sync.status().joined);
    assert_eq!(log.settings().root, root);
    assert_eq!(log.settings().level, None);
    // Closing the shared diagnostic owner does not close the actual sync
    // service. Its final ordinary exchange still commits the peer's key.
    let done = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(done.joined && !done.accepting);
    let accepted = done.accepted;
    cycle(&active, &source, 84, true).await;
    assert_eq!(log.status().accepted, accepted);
    assert_eq!(messages(&log), expected);
    let old = generation(&active);
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(
        old.observer.status().joined && old.sync.status().joined && old.network.status().joined
    );
    assert!(active.runtime_joined);
    owner.close();
}
