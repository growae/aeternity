use super::*;
use serde_json::{Value as Json, json};
fn fixture() -> Json {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_peer_analytics.json"
    ))
    .unwrap()
}
fn bytes(v: &Json) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn unsigned(v: &Json) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}
fn host(v: &Json) -> Host {
    match v.get("binary") {
        Some(b) => Host::Binary(bytes(b)),
        None => Host::List(
            v["list"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| i.as_i64().unwrap())
                .collect(),
        ),
    }
}
fn info(v: &Json) -> PeerInfo {
    match v.as_str() {
        Some("unresolved") => PeerInfo::Unresolved,
        Some("unknown") => PeerInfo::Unknown,
        _ => PeerInfo::Resolved(NodeInfo {
            network_id: bytes(&v["network_id"]),
            version: bytes(&v["version"]),
            os: bytes(&v["os"]),
            revision: bytes(&v["revision"]),
            vendor: bytes(&v["vendor"]),
        }),
    }
}
fn stat(v: &Json) -> Stat {
    Stat {
        host: host(&v["host"]),
        port: unsigned(&v["port"]),
        first_seen: v["first_seen"].as_i64().unwrap(),
        last_seen: v["last_seen"].as_i64().unwrap(),
        genesis: bytes(&v["genesis"]),
        top: bytes(&v["top"]),
        difficulty: unsigned(&v["difficulty"]),
        info: info(&v["info"]),
    }
}
fn stats(v: &Json) -> BTreeMap<PeerPublicKey, Stat> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                PeerPublicKey(bytes(&r["peer"]).try_into().unwrap()),
                stat(&r["stat"]),
            )
        })
        .collect()
}
fn engine(v: &Json) -> Engine {
    let mut e = Engine::new(Config {
        enabled: v["enabled"].as_bool().unwrap(),
        ..Default::default()
    })
    .unwrap();
    e.stats = stats(&v["stats"]);
    if v["pending"] == 1 {
        e.pending.insert(peer(7), 0);
    }
    e
}
fn peer(n: u8) -> PeerPublicKey {
    let mut b = [0; 32];
    b[31] = n;
    PeerPublicKey(b)
}
fn announcement(p: u8, temporary: bool) -> Announcement {
    Announcement {
        peer: peer(p),
        host: Host::Binary(b"new.host".to_vec()),
        port: 1234u64.into(),
        genesis: peer(3).0.to_vec(),
        top: peer(4).0.to_vec(),
        difficulty: Unsigned::from_field_bytes(&{
            let mut b = vec![0; 26];
            b[0] = 1;
            b
        })
        .unwrap(),
        temporary,
    }
}
fn snapshot(v: &Json) -> Snapshot {
    Snapshot {
        enabled: v["enabled"].as_bool().unwrap(),
        stats: stats(&v["stats"]),
        pending: v["pending"].as_u64().unwrap() as usize,
    }
}
#[test]
fn status_decisions_match_original_enabled_temporary_age_and_pending_rules() {
    for (i, row) in fixture()["rows"].as_array().unwrap().iter().enumerate() {
        let mut e = engine(&row["before"]);
        let r = e
            .record(
                announcement(7, row["temporary"].as_bool().unwrap()),
                90000,
                100000 + row["age"].as_i64().unwrap(),
            )
            .unwrap();
        assert_eq!(
            r.probe.is_some(),
            row["scheduled"].as_bool().unwrap(),
            "{i}"
        );
        assert!(!r.deferred);
        assert_eq!(e.snapshot(), snapshot(&row["after_state"]), "{i}");
    }
}
#[test]
fn sweep_retains_native_age_boundary_and_pending_requests_even_after_removal() {
    for row in fixture()["sweeps"].as_array().unwrap() {
        let mut e = engine(&row["before"]);
        e.sweep();
        assert_eq!(e.snapshot(), snapshot(&row["after_state"]));
        assert_eq!(
            e.update_info(peer(7), PeerInfo::Unknown).is_ok(),
            row["late_info_succeeds"].as_bool().unwrap()
        );
    }
}
fn value(v: &Value) -> Json {
    match v {
        Value::Binary(b) => json!({"binary":hex::encode(b)}),
        Value::Integer(i) => json!({"integer":i.to_string()}),
        Value::List(l) => json!({"list":l}),
    }
}
#[test]
fn original_client_fields_preserve_raw_host_forms_big_numbers_and_info_states() {
    for row in fixture()["clients"].as_array().unwrap() {
        let s = stat(&row["stat"]);
        let fields = json!(
            s.for_client()
                .iter()
                .map(|(k, v)| json!([hex::encode(k.as_bytes()), value(v)]))
                .collect::<Vec<_>>()
        );
        assert_eq!(fields, row["fields"]);
        let snap = Snapshot {
            enabled: true,
            stats: BTreeMap::from([(peer(7), s)]),
            pending: 0,
        };
        assert_eq!(
            snap.for_client().keys().next().unwrap(),
            row["peer"].as_str().unwrap()
        );
    }
}
#[test]
fn probe_outcomes_match_actual_original_server_coalescing_and_restart() {
    for row in fixture()["servers"].as_array().unwrap() {
        let mut e = Engine::new(Config {
            enabled: true,
            ..Default::default()
        })
        .unwrap();
        let mut a = announcement(9, false);
        a.genesis = peer(1).0.to_vec();
        a.top = peer(2).0.to_vec();
        a.difficulty = 5u64.into();
        let p = e.record(a.clone(), 10, 11).unwrap().probe.unwrap();
        assert_eq!(e.stats, stats(&row["before"]));
        a.top = peer(3).0.to_vec();
        a.difficulty = 6u64.into();
        assert!(e.record(a, 12, 13).unwrap().probe.is_none());
        let expected = stats(&row["after_stats"]);
        let result = match row["outcome"].as_str().unwrap() {
            "no_connection" => ProbeResult::NoConnection,
            "unknown" => ProbeResult::Unknown,
            "success" => match &expected[&peer(9)].info {
                PeerInfo::Resolved(i) => ProbeResult::Resolved(i.clone()),
                _ => panic!(),
            },
            _ => panic!(),
        };
        e.complete(p, result).unwrap();
        assert_eq!(e.stats, expected);
        assert_eq!(e.snapshot().pending, 0);
    }
}
#[test]
fn operational_limits_roll_back_records_and_bound_probes_without_replaying_stale_completions() {
    let mut e = Engine::new(Config {
        enabled: true,
        limits: Limits {
            peers: 2,
            probes: 1,
            ..Default::default()
        },
    })
    .unwrap();
    let p = e
        .record(announcement(1, false), 10, 11)
        .unwrap()
        .probe
        .unwrap();
    let second = e.record(announcement(2, false), 20, 21).unwrap();
    assert!(second.deferred && second.probe.is_none());
    let before = e.snapshot();
    assert_eq!(e.record(announcement(3, false), 30, 31), Err(Error::Limit));
    assert_eq!(e.snapshot(), before);
    e.complete(p, ProbeResult::NoConnection).unwrap();
    let p2 = e
        .record(announcement(1, false), 12, 13)
        .unwrap()
        .probe
        .unwrap();
    assert_eq!(e.complete(p, ProbeResult::Unknown), Err(Error::Stale));
    assert_eq!(e.stats[&peer(1)].info, PeerInfo::Unresolved);
    let oversized = NodeInfo {
        network_id: vec![0; 5000],
        version: vec![],
        os: vec![],
        revision: vec![],
        vendor: vec![],
    };
    assert_eq!(
        e.complete(p2, ProbeResult::Resolved(oversized)),
        Err(Error::Limit)
    );
    assert_eq!(e.snapshot().pending, 0);
    assert_eq!(e.stats[&peer(1)].info, PeerInfo::Unresolved);
    let p3 = e
        .record(announcement(1, false), 50, 100000)
        .unwrap()
        .probe
        .unwrap();
    assert_eq!(e.sweep(), 1);
    assert_eq!(e.complete(p3, ProbeResult::Unknown), Err(Error::Missing));
    assert_eq!(e.snapshot().pending, 0);
    let mut limited = Engine::new(Config {
        enabled: true,
        limits: Limits {
            retained_bytes: 1,
            ..Default::default()
        },
    })
    .unwrap();
    assert_eq!(
        limited.record(announcement(1, true), 0, 0),
        Err(Error::Limit)
    );
    assert!(limited.snapshot().stats.is_empty());
}
#[test]
fn worker_drains_accepted_queue_and_dropped_replies_before_join() {
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };
    let clock = Arc::new(AtomicI64::new(100));
    let now = clock.clone();
    let worker = Worker::with_clock(
        Config {
            enabled: true,
            limits: Limits {
                requests: 4,
                ..Default::default()
            },
        },
        Arc::new(move || Ok(now.fetch_add(1, Ordering::SeqCst))),
    )
    .unwrap();
    let client = worker.client();
    let (entered, release) = worker::pause(&client);
    entered.recv().unwrap();
    let first = client.log(announcement(7, true), None).unwrap();
    drop(client.log(announcement(7, true), None).unwrap());
    let snapshot = client.snapshot().unwrap();
    assert!(matches!(client.snapshot(), Err(Error::Busy)));
    assert_eq!(client.info().pending, 4);
    worker.request_shutdown();
    assert!(matches!(client.sweep(), Err(Error::Closed)));
    release.send(()).unwrap();
    worker.shutdown().unwrap();
    first.blocking_wait().unwrap();
    let stat = &snapshot.blocking_wait().unwrap().stats[&peer(7)];
    assert_eq!((stat.first_seen, stat.last_seen), (100, 103));
    assert_eq!(clock.load(Ordering::SeqCst), 104);
    assert_eq!(client.info().pending_bytes, 0);
    assert!(client.info().joined);
}
#[test]
fn worker_restart_resets_ephemeral_state_and_clock_failures_leave_it_unchanged() {
    use std::sync::Arc;
    let worker = Worker::with_clock(
        Config {
            enabled: true,
            ..Default::default()
        },
        Arc::new(|| Err(Error::Clock)),
    )
    .unwrap();
    let client = worker.client();
    assert_eq!(
        client
            .log(announcement(1, false), None)
            .unwrap()
            .blocking_wait(),
        Err(Error::Clock)
    );
    assert!(
        client
            .snapshot()
            .unwrap()
            .blocking_wait()
            .unwrap()
            .stats
            .is_empty()
    );
    worker::fail(&client);
    assert_eq!(worker.shutdown(), Err(Error::Panicked));
    assert!(matches!(client.snapshot(), Err(Error::Closed)));
    let next = Worker::spawn(Config {
        enabled: true,
        ..Default::default()
    })
    .unwrap();
    let current = next.client();
    assert!(
        current
            .snapshot()
            .unwrap()
            .blocking_wait()
            .unwrap()
            .stats
            .is_empty()
    );
    current
        .log(announcement(1, false), None)
        .unwrap()
        .blocking_wait()
        .unwrap();
    next.shutdown().unwrap();
    assert_eq!(current.info().probe_completions, 1);
    assert_eq!(current.info().probes, 0);
    let disabled = Worker::with_clock(
        Config::default(),
        Arc::new(|| panic!("disabled analytics must not read clock")),
    )
    .unwrap();
    assert!(
        !disabled
            .client()
            .log(announcement(1, false), None)
            .unwrap()
            .blocking_wait()
            .unwrap()
            .deferred
    );
    disabled.shutdown().unwrap();
}

#[test]
fn retained_environment_is_written_by_successful_init_and_fresh_application_owners_are_isolated() {
    let owner = Owner::default();
    let mut invalid = Config {
        enabled: true,
        ..Default::default()
    };
    invalid.limits.requests = 0;
    assert!(matches!(owner.spawn(invalid), Err(Error::Configuration)));
    let baseline = || ae_p2p::registry::Config {
        maximum_inbound: 17.into(),
        maximum_outbound: 19.into(),
        ..Default::default()
    };
    let disabled = owner.spawn(Default::default()).unwrap();
    let mut config = baseline();
    disabled
        .client()
        .configure_network(&mut config, Default::default());
    assert_eq!(
        (config.maximum_inbound, config.maximum_outbound),
        (17.into(), 19.into())
    );
    disabled.shutdown().unwrap();
    let enabled = owner
        .spawn(Config {
            enabled: true,
            ..Default::default()
        })
        .unwrap();
    enabled
        .client()
        .log(announcement(1, false), None)
        .unwrap()
        .blocking_wait()
        .unwrap();
    assert_eq!(
        enabled
            .client()
            .snapshot()
            .unwrap()
            .blocking_wait()
            .unwrap()
            .stats
            .len(),
        1
    );
    enabled.shutdown().unwrap();
    let next = owner.spawn(Default::default()).unwrap();
    let mut config = baseline();
    assert!(next.client().configure_network(
        &mut config,
        NetworkLimits {
            inbound: Some(7.into()),
            outbound: None,
        },
    ));
    assert_eq!(
        (config.maximum_inbound, config.maximum_outbound),
        (7.into(), NATIVE_CONNECTION_LIMIT.into())
    );
    assert!(!config.analytics);
    assert!(
        next.client()
            .snapshot()
            .unwrap()
            .blocking_wait()
            .unwrap()
            .stats
            .is_empty()
    );
    next.shutdown().unwrap();
    let fresh = Owner::default().spawn(Default::default()).unwrap();
    let mut config = baseline();
    assert!(
        !fresh
            .client()
            .configure_network(&mut config, Default::default())
    );
    assert_eq!(
        (config.maximum_inbound, config.maximum_outbound),
        (17.into(), 19.into())
    );
    fresh.shutdown().unwrap();
}

#[test]
fn configured_activation_failure_never_falls_back_or_initializes_defaults() {
    use std::sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    };
    struct Source(AtomicU8);
    impl activation::Source for Source {
        fn enabled(&self) -> Result<bool, activation::Unavailable> {
            match self.0.load(Ordering::Acquire) {
                0 => Ok(false),
                1 => Ok(true),
                _ => Err(activation::Unavailable),
            }
        }
    }
    let source = Arc::new(Source(AtomicU8::new(2)));
    let owner = Owner::configured(source.clone());
    assert!(matches!(
        owner.spawn(Config {
            enabled: true,
            ..Default::default()
        }),
        Err(Error::ConfigurationUnavailable)
    ));
    assert!(!owner.environment().initialized());
    source.0.store(0, Ordering::Release);
    let worker = owner
        .spawn(Config {
            enabled: true,
            ..Default::default()
        })
        .unwrap();
    assert!(!worker.client().enabled());
    source.0.store(1, Ordering::Release);
    assert!(!worker.client().enabled());
    worker.shutdown().unwrap();
    let mut invalid = Config::default();
    invalid.limits.requests = 0;
    assert!(matches!(owner.spawn(invalid), Err(Error::Configuration)));
    assert!(!owner.environment().initialized());
    let worker = owner.spawn(Default::default()).unwrap();
    assert!(worker.client().enabled());
    assert!(owner.environment().initialized());
    worker.shutdown().unwrap();
    source.0.store(2, Ordering::Release);
    assert!(matches!(
        owner.spawn(Default::default()),
        Err(Error::ConfigurationUnavailable)
    ));
    assert!(owner.environment().initialized());
}

#[test]
fn native_enabled_direction_limits_preserve_separate_operational_connection_capacity() {
    let mut config = ae_p2p::registry::Config::default();
    let capacity = config.maximum_connections;
    configure_network(&mut config, true);
    assert_eq!(config.maximum_inbound, NATIVE_CONNECTION_LIMIT);
    assert_eq!(config.maximum_outbound, NATIVE_CONNECTION_LIMIT);
    assert_eq!(config.maximum_connections, capacity);
    assert!(config.analytics);
    assert!(ae_p2p::registry::Registry::new(peer(1), config.clone()).is_ok());
    config.maximum_inbound = (NATIVE_CONNECTION_LIMIT + 1).into();
    assert!(ae_p2p::registry::Registry::new(peer(1), config.clone()).is_ok());
    config.maximum_connections = 65_537;
    assert!(ae_p2p::registry::Registry::new(peer(1), config).is_err());
    let mut disabled = ae_p2p::registry::Config::default();
    let limits = (
        disabled.maximum_inbound.clone(),
        disabled.maximum_outbound.clone(),
    );
    configure_network(&mut disabled, false);
    assert!(!disabled.analytics);
    assert_eq!(
        (disabled.maximum_inbound, disabled.maximum_outbound),
        limits
    );
}

#[test]
fn bounded_analytics_snapshots_preflight_and_retain_credits_across_cancel_and_shutdown() {
    let worker = Worker::spawn(Config {
        enabled: true,
        limits: Limits {
            retained_bytes: 4096,
            ..Default::default()
        },
    })
    .unwrap();
    let client = worker.client();
    client
        .log(announcement(7, true), None)
        .unwrap()
        .blocking_wait()
        .unwrap();
    assert!(matches!(
        client.snapshot_bounded(0, 4096).unwrap().blocking_wait(),
        Err(Error::Limit)
    ));
    assert!(matches!(
        client.snapshot_bounded(1, 128).unwrap().blocking_wait(),
        Err(Error::Limit)
    ));
    assert_eq!(client.info().snapshot_bytes, 0);
    let held = client
        .snapshot_bounded(1, 4096)
        .unwrap()
        .blocking_wait()
        .unwrap();
    assert_eq!(held.value.stats.len(), 1);
    assert!(matches!(client.snapshot_bounded(1, 4096), Err(Error::Busy)));
    assert_eq!(client.info().snapshot_bytes, 4096);
    assert_eq!(client.info().pending, 0);
    drop(held);
    let (entered, release) = worker::pause(&client);
    entered.recv().unwrap();
    let ticket = client.snapshot_bounded(1, 4096).unwrap();
    drop(ticket);
    assert_eq!(client.info().snapshot_bytes, 4096);
    release.send(()).unwrap();
    client.snapshot().unwrap().blocking_wait().unwrap();
    assert_eq!(client.info().snapshots, 0);
    let held = client
        .snapshot_bounded(1, 4096)
        .unwrap()
        .blocking_wait()
        .unwrap();
    worker.shutdown().unwrap();
    assert_eq!(client.info().snapshot_bytes, 4096);
    assert!(matches!(
        client.snapshot_bounded(1, 4096),
        Err(Error::Closed)
    ));
    drop(held);
    assert_eq!(client.info().snapshot_bytes, 0);
}

#[tokio::test]
async fn late_probe_after_sweep_preserves_other_peers_and_releases_worker_capacity() {
    use crate::peer::info;
    use ae_p2p::{
        message::{Kind, Message},
        noise, runtime as net,
    };
    use ae_types::Hash256;
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };
    use tokio::net::{TcpListener, TcpStream};

    tokio::time::timeout(Duration::from_secs(20), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (second, _) = listener.accept().await.unwrap();
        drop(listener);
        let a = noise::Identity::from_secret([61; 32]);
        let b = noise::Identity::from_secret([62; 32]);
        let network = noise::Network::new(1, Hash256([0; 32]), b"ae_dev").unwrap();
        let (local, remote) = tokio::join!(
            net::establish(
                first,
                &a,
                &network,
                noise::Role::Initiator(b.public_key()),
                Default::default()
            ),
            net::establish(
                second,
                &b,
                &network,
                noise::Role::Responder,
                Default::default()
            )
        );
        let (target, _local_events, local_driver) = local.unwrap();
        let (remote, mut events, remote_driver) = remote.unwrap();
        let local_task = tokio::spawn(local_driver.run());
        let remote_task = tokio::spawn(remote_driver.run());
        let metadata = info::Metadata::current();
        let success = info::response(
            Some(&metadata),
            b"ae_dev",
            &1u64.into(),
            &0u64.into(),
            Default::default(),
        )
        .unwrap()
        .unwrap();
        let refused =
            Message::response_error(Kind::NodeInfo, b"refused".to_vec(), Default::default())
                .unwrap();

        let resolved = PeerInfo::Resolved(NodeInfo {
            network_id: b"ae_dev".to_vec(),
            version: metadata.version,
            revision: metadata.revision,
            vendor: metadata.vendor,
            os: metadata.os,
        });
        for (reply, reannounced) in [
            (&success, None),
            (&refused, None),
            (&success, Some(resolved)),
            (&refused, Some(PeerInfo::Unknown)),
        ] {
            let time = Arc::new(AtomicI64::new(0));
            let now = time.clone();
            let worker = Worker::with_clock(
                Config {
                    enabled: true,
                    limits: Limits {
                        probes: 1,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Arc::new(move || Ok(now.load(Ordering::SeqCst))),
            )
            .unwrap();
            let client = worker.client();
            let mut original = announcement(7, true);
            original.peer = target.peer();
            client.log(original.clone(), None).unwrap().await.unwrap();
            client
                .log(announcement(8, true), None)
                .unwrap()
                .await
                .unwrap();
            let before = client.snapshot().unwrap().await.unwrap();

            time.store(SWEEP_AGE_SECONDS + 1, Ordering::SeqCst);
            original.temporary = false;
            let log = || client.log(original.clone(), Some(target.clone())).unwrap();
            assert_eq!(log().await.unwrap().probe.unwrap().peer, target.peer());
            let net::Event::Message(request) = events.recv().await.unwrap() else {
                panic!("expected version probe");
            };
            assert_eq!(request.message().kind(), Kind::GetNodeInfo);
            drop(request);
            assert_eq!(client.sweep().unwrap().await.unwrap(), 1);
            let swept = client.snapshot().unwrap().await.unwrap();
            assert_eq!(swept.pending, 1);
            assert_eq!(
                swept.stats,
                BTreeMap::from([(peer(8), before.stats[&peer(8)].clone())])
            );
            if reannounced.is_some() {
                // The original pending probe still owns this peer until completion.
                assert_eq!(log().await.unwrap(), Recorded::default());
            }
            remote.send(reply).unwrap().await.unwrap();
            // A snapshot command would replace the transient probe diagnostic.
            let status = loop {
                let status = client.info();
                assert!(status.running && status.accepting && status.failure.is_none());
                if status.probes == 0 {
                    break status;
                }
                tokio::task::yield_now().await;
            };
            assert_eq!(status.probe_completions, 1);
            assert_eq!(
                status.last_error,
                reannounced.is_none().then_some(Error::Missing)
            );
            let after = client.snapshot().unwrap().await.unwrap();
            assert_eq!(after.pending, 0);
            assert_eq!(after.stats[&peer(8)], before.stats[&peer(8)]);
            if let Some(expected) = reannounced {
                let stat = &after.stats[&target.peer()];
                assert_eq!(stat.first_seen, SWEEP_AGE_SECONDS + 1);
                assert_eq!(stat.info, expected);
            } else {
                assert_eq!(after.stats, swept.stats);
            }
            let next = client
                .log(announcement(9, false), None)
                .unwrap()
                .await
                .unwrap();
            assert!(!next.deferred);
            assert_eq!(next.probe.unwrap().peer, peer(9));
            worker.shutdown().unwrap();
            let retired = client.info();
            assert!(retired.joined && !retired.running);
            assert_eq!(
                (
                    retired.probe_completions,
                    retired.probes,
                    retired.pending_bytes
                ),
                (2, 0, 0)
            );
        }
        target.shutdown();
        remote.shutdown();
        local_task.await.unwrap();
        remote_task.await.unwrap();
    })
    .await
    .expect("bounded sweep and late probe completion");
}
