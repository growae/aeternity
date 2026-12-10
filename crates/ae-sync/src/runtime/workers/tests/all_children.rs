use super::*;
use std::sync::atomic::Ordering;

const CHILDREN: [Child; 10] = [
    Child::Upnp,
    Child::Routing,
    Child::Keys,
    Child::Admission,
    Child::Analytics,
    Child::PoolMaintenance,
    Child::Resilience,
    Child::Capabilities,
    Child::GarbageCollection,
    Child::Votes,
];

fn generations(s: &Status) -> [u64; 10] {
    [
        s.upnp_generation,
        s.routing_generation,
        s.keys_generation,
        s.admission_generation,
        s.analytics_generation,
        s.pool_gc_generation,
        s.resilience_generation,
        s.capabilities_generation,
        s.gc_generation,
        s.votes_generation,
    ]
}

fn live_clients(b: &Bindings) -> Vec<Box<dyn Fn() -> bool>> {
    let upnp = b.upnp.as_ref().unwrap().current().unwrap();
    let routing = b.routing.as_ref().unwrap().current().unwrap();
    let keys = b.keys.as_ref().unwrap().current().unwrap();
    let pool = b.admission.current().unwrap().client;
    let analytics = b.analytics.as_ref().unwrap().current().unwrap();
    let maintenance = b.pool_gc.as_ref().unwrap().current().unwrap();
    let resilience = b.resilience.as_ref().unwrap().current().unwrap();
    let capabilities = b.capabilities.as_ref().unwrap().current().unwrap();
    let gc = b.gc.as_ref().unwrap().current().unwrap();
    let votes = b.votes.as_ref().and_then(votes::Binding::current);
    vec![
        Box::new(move || upnp.info().running),
        Box::new(move || routing.info().running),
        Box::new(move || keys.info().running),
        Box::new(move || pool.info().running),
        Box::new(move || analytics.info().running),
        Box::new(move || maintenance.info().running),
        Box::new(move || resilience.info().running),
        Box::new(move || capabilities.info().running),
        Box::new(move || gc.info().is_some_and(|info| info.running)),
        Box::new(move || votes.as_ref().is_some_and(|client| client.info().running)),
    ]
}

struct Directory(std::path::PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn all_worker_roles_share_one_sliding_budget_in_pow_and_pos() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_worker_owner.json"
    ))
    .unwrap();
    assert_eq!(native["policy"]["intensity"], 5);
    assert_eq!(native["policy"]["period"], 10);
    let mut cases = 0;
    let mut attempts = 0;
    for consensus in [ConsensusType::Pow, ConsensusType::Pos] {
        for reverse in [false, true] {
            for expired in [false, true] {
                let directory = Directory(
                    std::env::temp_dir()
                        .join(format!("ae-all-workers-{}-{cases}", std::process::id())),
                );
                std::fs::create_dir(&directory.0).unwrap();
                let mut node = Node::new();
                node.stop_worker();
                let (upnp, _socket) = upnp_settings().await;
                let mut config = settings();
                config.upnp = Some(upnp);
                config.routing = Some(Default::default());
                config.keys = Some(crate::keys::Config::new(
                    directory.0.join("keys"),
                    b"all worker roles fixture".to_vec(),
                ));
                config.analytics = Some(analytics::Config {
                    enabled: true,
                    ..Default::default()
                });
                config.pool.consensus = consensus;
                let (mut handle, mut service) = create(
                    node.db.clone(),
                    NetworkProfile::mainnet(),
                    config,
                    Default::default(),
                )
                .unwrap();
                let (group, clock) = crate::runtime::restart::workers::Group::controlled();
                service.group = group;
                let task = tokio::spawn(service.run());
                ready(&mut handle).await;
                let bindings = handle.bindings();
                let pos = consensus == ConsensusType::Pos;
                assert_eq!(bindings.votes.is_some(), pos);
                let mut expected = [1; 10];
                expected[9] = u64::from(pos);
                assert_eq!(generations(&handle.status()), expected);
                let peer = bindings
                    .keys
                    .as_ref()
                    .unwrap()
                    .current()
                    .unwrap()
                    .info()
                    .keys
                    .peer;
                let initial = node.db.view().unwrap().status();
                let mut order: Vec<_> = (0..if pos { 10 } else { 9 }).collect();
                if reverse {
                    order.reverse();
                }
                let seconds = [0, 2, 4, 6, 8, 11, 13, 15, 17, 19];
                let boundary = seconds[order.len() - 5] + 10;
                for index in 0..=order.len() {
                    let target = order[index % order.len()];
                    let last = index == order.len();
                    let second = if last {
                        boundary + u64::from(expired)
                    } else {
                        seconds[index]
                    };
                    clock.store(second, Ordering::Release);
                    let old = live_clients(&bindings);
                    stopped_child(&handle, CHILDREN[target], expected[target]).await;
                    let exhausted = last && !expired;
                    if !exhausted {
                        expected[target] += 1;
                    }
                    within(async {
                        loop {
                            let s = handle.status();
                            if exhausted {
                                assert!(s.error.as_ref().is_none_or(|e| *e == Error::RestartLimit));
                                if !s.running {
                                    break;
                                }
                            } else {
                                assert!(s.running && s.error.is_none(), "{s:?}");
                                if s.ready && generations(&s) == expected {
                                    break;
                                }
                            }
                            handle.changed().await.unwrap();
                        }
                    })
                    .await;
                    assert_eq!(handle.status().restart_attempts, index as u64 + 1);
                    assert_eq!(generations(&handle.status()), expected);
                    for (child, live) in old.iter().enumerate() {
                        assert_eq!(live(), !exhausted && child != target && (child != 9 || pos));
                    }
                    if !exhausted {
                        assert_eq!(
                            bindings
                                .keys
                                .as_ref()
                                .unwrap()
                                .current()
                                .unwrap()
                                .info()
                                .keys
                                .peer,
                            peer
                        );
                    }
                    let current = node.db.view().unwrap().status();
                    assert_eq!(
                        (current.tip, current.revision),
                        (initial.tip, initial.revision)
                    );
                    attempts += 1;
                }
                handle.shutdown();
                let status = within(task).await.unwrap();
                assert_eq!(status.error, (!expired).then_some(Error::RestartLimit));
                assert!(status.joined && !status.running && !status.ready);
                assert!(bindings.admission.is_closed());
                assert!(
                    bindings
                        .votes
                        .as_ref()
                        .is_none_or(votes::Binding::is_closed)
                );
                assert!(bindings.upnp.as_ref().unwrap().is_closed());
                assert!(bindings.routing.as_ref().unwrap().is_closed());
                assert!(bindings.keys.as_ref().unwrap().is_closed());
                assert!(bindings.analytics.as_ref().unwrap().is_closed());
                assert!(bindings.pool_gc.as_ref().unwrap().is_closed());
                assert!(bindings.resilience.as_ref().unwrap().is_closed());
                assert!(bindings.capabilities.as_ref().unwrap().is_closed());
                assert!(bindings.gc.as_ref().unwrap().is_closed());
                cases += 1;
            }
        }
    }
    assert_eq!((cases, attempts), (8, 84));
    println!("All worker roles: 8 PoW/PoS traces and 84 restart attempts");
}
