use super::*;
use crate::registry::configuration::Operational;

fn policy(v: &Value) -> Operational {
    Operational {
        maximum_inbound: v["inbound"].as_u64().unwrap() as usize,
        maximum_outbound: v["outbound"].as_u64().unwrap() as usize,
        maximum_probes: v["probes"].as_u64().unwrap() as usize,
        ping_interval: v["ping"].as_u64().unwrap(),
        unblock_interval: Config::default().unblock_interval,
        single_outbound_per_group: v["group"].as_bool().unwrap(),
        resolver_retries: v["retries"].as_u64().unwrap(),
        resolver_backoff: serde_json::from_value(v["backoff"].clone()).unwrap(),
    }
}
fn copy(r: &Registry) -> Registry {
    Registry {
        revision: r.revision,
        state: r.state.clone(),
    }
}
fn live(r: &mut Registry, p: &Operational, command: Command) -> Change {
    let prepared = r.prepare_with_policy(0, command, p).unwrap();
    r.commit(prepared).unwrap()
}
fn base() -> Registry {
    let mut r = registry(config());
    add_connected(&mut r, 0, peer(1, false));
    let mut second = peer(5, false);
    second.address = Ipv4Addr::new(10, 1, 1, 5);
    add_connected(&mut r, 0, second);
    for n in [6, 7] {
        let p = peer(n, false);
        let token = reserve(&mut r, 0, p.address);
        apply(
            &mut r,
            0,
            Command::Accept {
                token,
                peer: Info::from(&p),
            },
        );
    }
    for n in [8, 9] {
        apply(&mut r, 0, Command::Add(peer(n, false)));
        assert!(matches!(
            apply(&mut r, 0, Command::Probe(Class::Unverified)).result,
            Outcome::Selected(_)
        ));
    }
    let timer = r.state.connections.get_mut(&key(1)).unwrap().timer.take();
    if let Some(t) = timer {
        r.state.timers.remove(&t);
    }
    assert_eq!(
        (r.counts().inbound, r.counts().outbound, r.counts().probes),
        (2, 2, 2)
    );
    r
}
fn checks(r: &Registry, p: &Operational) -> Value {
    let mut inbound = copy(r);
    let other = peer(2, false);
    let token = reserve(&mut inbound, 0, other.address);
    let admitted = live(
        &mut inbound,
        p,
        Command::Accept {
            token,
            peer: Info::from(&other),
        },
    );
    let mut outgoing = copy(r);
    live(&mut outgoing, p, Command::Add(other.clone()));
    let outbound = matches!(
        live(&mut outgoing, p, Command::Connect(Some(other.id))).result,
        Outcome::Selected(_)
    );
    let mut probe = copy(r);
    live(&mut probe, p, Command::Add(other));
    let probes = matches!(
        live(&mut probe, p, Command::Probe(Class::Unverified)).result,
        Outcome::Selected(_)
    );
    let group = |same| {
        let mut candidate = peer(2, false);
        if same {
            candidate.address = Ipv4Addr::new(10, 1, 1, 2);
        }
        let mut test = copy(r);
        // Inspect the grouping filter independently of the direction gate.
        let mut settings = p.clone();
        settings.maximum_outbound = 10;
        live(&mut test, &settings, Command::Add(candidate));
        matches!(
            live(&mut test, &settings, Command::Connect(None)).result,
            Outcome::Selected(_)
        )
    };
    let mut state = r.state.clone();
    p.apply(&mut state.config);
    for timer in state.probe_timers.iter_mut() {
        if let Some(t) = timer.take() {
            state.timers.remove(&t);
        }
    }
    state.start_probes().unwrap();
    let probe_delay = state.timers[&state.probe_timers[0].unwrap()].at;
    json!({"inbound":admitted.result == Outcome::Accepted(Kind::Permanent),"outbound":outbound,"probes":probes,"grouped":group(true),"other":group(false),"probe_delay":probe_delay})
}

#[test]
fn native_live_policy_keeps_existing_timers_and_changes_only_later_decisions() {
    let data: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_peer_policy.json"
    ))
    .unwrap();
    let mut steps = 0;
    for scenario in data["scenarios"].as_array().unwrap() {
        let mut r = base();
        for row in scenario["rows"].as_array().unwrap() {
            let p = policy(&row["policy"]);
            let old_ping = r.state.connections[&key(1)].timer;
            let old_resolve = r.state.hosts.get(b"shared".as_slice()).map(|h| h.timer);
            match row["op"].as_str().unwrap() {
                "ping" => {
                    let token = r.connection(key(1)).unwrap().token;
                    live(
                        &mut r,
                        &p,
                        Command::PingDone {
                            peer: key(1),
                            token,
                        },
                    );
                }
                "resolve" => {
                    if !r.state.hosts.contains_key(b"shared".as_slice()) {
                        for (n, trusted) in [(1, false), (3, true)] {
                            live(
                                &mut r,
                                &p,
                                Command::Resolve {
                                    peer: Info {
                                        id: key(n),
                                        host: b"shared".to_vec(),
                                        port: 3015,
                                    },
                                    source: None,
                                    trusted,
                                },
                            );
                        }
                    } else {
                        r.state
                            .start_resolution(b"shared".to_vec(), &mut vec![])
                            .unwrap();
                    }
                    let token = r.state.hosts[b"shared".as_slice()].attempt.unwrap();
                    live(
                        &mut r,
                        &p,
                        Command::Resolved {
                            token,
                            address: None,
                        },
                    );
                }
                "config" | "patch" | "env" => (),
                other => panic!("{other}"),
            }
            let ping = r.state.connections[&key(1)].timer;
            let resolver = r.state.hosts.get(b"shared".as_slice()).map(|h| {
                json!({
                    "delay":r.state.timers[&h.timer].at, "retry":h.retries,
                    "peers":h.peers.keys().copied().map(number).collect::<Vec<_>>(),
                    "unchanged":Some(h.timer)==old_resolve
                })
            });
            assert_eq!(
                json!({"checks":checks(&r,&p),"ping_delay":ping.map(|t|r.state.timers[&t].at),"ping_unchanged":ping==old_ping,"resolver":resolver}),
                row["state"],
                "{} {steps}",
                scenario["name"]
            );
            steps += 1;
        }
    }
    assert_eq!(steps, 19);
}

#[test]
fn staged_policy_is_atomic_and_preserves_hard_resource_limits() {
    let mut r = base();
    let mut p = Operational::from(r.configuration());
    p.maximum_inbound = usize::MAX;
    p.maximum_outbound = usize::MAX;
    p.maximum_probes = usize::MAX;
    p.ping_interval = 123;
    let before = r.configuration().clone();
    let token = r.connection(key(1)).unwrap().token;
    let command = Command::PingDone {
        peer: key(1),
        token,
    };
    let prepared = r.prepare_with_policy(0, command.clone(), &p).unwrap();
    assert_eq!(r.configuration().ping_interval, before.ping_interval);
    drop(prepared);
    assert_eq!(r.configuration().ping_interval, before.ping_interval);
    let prepared = r.prepare_with_policy(0, command, &p).unwrap();
    r.commit(prepared).unwrap();
    assert_eq!(r.configuration().maximum_outbound, usize::MAX);
    assert_eq!(
        r.configuration().maximum_connections,
        before.maximum_connections
    );
    let rev = r.revision();
    p.resolver_backoff.clear();
    assert!(matches!(
        r.prepare_with_policy(0, Command::IsBlocked(key(90)), &p),
        Err(Error::Configuration)
    ));
    assert_eq!(r.revision(), rev);
    assert_eq!(r.configuration().ping_interval, 123);
}
