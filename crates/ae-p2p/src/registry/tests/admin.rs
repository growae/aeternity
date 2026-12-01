use super::*;
use crate::{
    address::{Address, Port},
    registry::admin::{Query, Selection as Select, Snapshot},
};

fn query(selection: Select) -> Query {
    Query {
        selection,
        count: false,
        entries: 100,
        bytes: 65536,
    }
}
fn raw(n: u64, port: Option<&str>) -> Address {
    Address {
        id: key(n),
        host: b"::1".to_vec(),
        port: port.map(|s| Port::from_decimal(s).unwrap()),
    }
}
fn mixed() -> Registry {
    let mut r = registry(config());
    for n in 1..=10 {
        r.state.pool.update(1, peer(n, n % 2 == 0)).unwrap();
    }
    r.state.pool.verify(2, key(7)).unwrap();
    for n in 1..=8 {
        r.state.pool.select(3, key(n)).unwrap();
    }
    for n in [3, 4] {
        r.state.pool.reject(4, key(n)).unwrap();
    }
    // Match the native capture's controlled connection records. Full
    // lifecycle construction is covered by the registry and network tests.
    for (n, status, direction, kind, probe) in [
        (
            1,
            Status::Connecting,
            Direction::Outbound,
            Kind::Permanent,
            None,
        ),
        (
            2,
            Status::Connected,
            Direction::Outbound,
            Kind::Permanent,
            None,
        ),
        (
            5,
            Status::Connected,
            Direction::Inbound,
            Kind::Temporary,
            None,
        ),
        (
            6,
            Status::Connected,
            Direction::Inbound,
            Kind::Permanent,
            None,
        ),
        (
            7,
            Status::Connecting,
            Direction::Outbound,
            Kind::Permanent,
            Some(Class::Verified),
        ),
        (
            8,
            Status::Connecting,
            Direction::Inbound,
            Kind::Temporary,
            None,
        ),
    ] {
        r.state.connections.insert(
            key(n),
            OwnedConnection {
                connection: Connection {
                    peer: peer(n, n % 2 == 0),
                    token: Token {
                        registry: r.state.registry,
                        sequence: n,
                    },
                    direction,
                    status,
                    kind,
                    probe,
                },
                timer: None,
            },
        );
    }
    r.state
        .blocked
        .insert(key(20), raw(20, Some("123456789012345678901234567890")));
    let mut absent = raw(21, None);
    absent.host = b"empty-port".to_vec();
    r.state.blocked.insert(key(21), absent);
    r.state.next_unblock = unblock::Deadline::Integer(std::sync::Arc::new(1.into()));
    r.state.now = 4;
    r
}
fn selected(name: &str) -> Select {
    match name {
        "connected-all" => Select::Connected(None),
        "connected-inbound" => Select::Connected(Some(Direction::Inbound)),
        "connected-outbound" => Select::Connected(Some(Direction::Outbound)),
        "available-both" => Select::Available(Target::Both),
        "available-verified" => Select::Available(Target::Verified),
        "available-unverified" => Select::Available(Target::Unverified),
        "blocked" => Select::Blocked,
        _ => panic!(),
    }
}
#[test]
fn exact_queries_match_native_membership_counts_and_leave_expiry_unchanged() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_admin_peer_queries.json"
    ))
    .unwrap();
    for scenario in fixture["scenarios"].as_array().unwrap() {
        let mut r = if scenario["name"] == "empty" {
            registry(config())
        } else {
            mixed()
        };
        if scenario["name"] == "elapsed-without-standby-or-block-expiry" {
            r.state.pool.select(1_000_005, key(9)).unwrap();
            r.state.now = 1_000_005;
        }
        let before = (
            r.revision(),
            r.state.now,
            r.state.next_unblock.clone(),
            r.state.sequence,
            r.state.random.clone().next_u64(),
        );
        for row in scenario["queries"].as_array().unwrap() {
            let q = query(selected(row["selection"].as_str().unwrap()));
            let Snapshot::Peers(peers) = r.admin_peers(q).unwrap() else {
                panic!()
            };
            let actual: Vec<_> = peers.iter().map(|p| json!({"id":number(p.id),"host":hex::encode(&p.host),"port":p.port.as_ref().map(Port::as_decimal)})).collect();
            assert_eq!(json!(actual), row["peers"], "{scenario}");
            assert_eq!(
                r.admin_peers(Query {
                    count: true,
                    entries: 0,
                    bytes: 0,
                    ..q
                })
                .unwrap(),
                Snapshot::Count(row["count"].as_u64().unwrap() as usize)
            );
        }
        assert_eq!(
            before,
            (
                r.revision(),
                r.state.now,
                r.state.next_unblock.clone(),
                r.state.sequence,
                r.state.random.clone().next_u64()
            )
        );
    }
}
#[test]
fn list_limits_are_complete_or_error_and_counts_need_no_list_budget() {
    let mut r = registry(config());
    let address = raw(20, Some(&"9".repeat(4096)));
    apply(&mut r, 1, Command::BlockAddress(address.clone()));
    let bytes = std::mem::size_of::<Snapshot>()
        + std::mem::size_of::<Address>()
        + address.host.len()
        + 4096;
    let q = Query {
        selection: Select::Blocked,
        count: false,
        entries: 1,
        bytes,
    };
    assert_eq!(r.admin_peers(q).unwrap(), Snapshot::Peers(vec![address]));
    assert_eq!(
        r.admin_peers(Query {
            bytes: bytes - 1,
            ..q
        }),
        Err(Error::ResourceLimit)
    );
    assert_eq!(
        r.admin_peers(Query { entries: 0, ..q }),
        Err(Error::ResourceLimit)
    );
    assert_eq!(
        r.admin_peers(Query {
            count: true,
            entries: usize::MAX,
            bytes: usize::MAX,
            ..q
        })
        .unwrap(),
        Snapshot::Count(1)
    );
    apply(&mut r, 2, Command::Unblock(key(20)));
    assert_eq!(
        r.admin_peers(Query {
            bytes: std::mem::size_of::<Snapshot>(),
            entries: 0,
            ..q
        })
        .unwrap(),
        Snapshot::Peers(vec![])
    );
    assert_eq!(
        r.admin_peers(Query { bytes: 0, ..q }),
        Err(Error::ResourceLimit)
    );
    apply(&mut r, 3, Command::Shutdown);
    assert_eq!(r.admin_peers(q), Err(Error::Closed));
    assert_eq!(
        r.admin_peers(Query { count: true, ..q }),
        Err(Error::Closed)
    );
}
#[test]
fn blocking_raw_addresses_preserves_native_trust_and_known_address_precedence() {
    let mut r = registry(config());
    apply(&mut r, 1, Command::Add(peer(1, true)));
    assert_eq!(
        apply(&mut r, 2, Command::BlockAddress(raw(1, None))).result,
        Outcome::Ignored
    );
    assert_eq!(r.blocked().count(), 0);
    let token = add_connected(&mut r, 3, peer(2, false));
    let change = apply(
        &mut r,
        4,
        Command::BlockAddress(raw(2, Some("99999999999999999"))),
    );
    assert!(change.effects.contains(&Effect::Close(token)));
    assert_eq!(
        r.blocked().next().unwrap(),
        &Address {
            id: key(2),
            host: b"peer2".to_vec(),
            port: Some(3002u16.into())
        }
    );
    let mut huge = raw(3, None);
    huge.host = vec![0; config().pool.maximum_host_bytes + 1];
    let before = r.revision();
    assert!(matches!(
        r.prepare(5, Command::BlockAddress(huge)),
        Err(Error::ResourceLimit)
    ));
    assert_eq!(r.revision(), before);
    apply(&mut r, 5, Command::BlockAddress(raw(3, None)));
    assert_eq!(
        r.admin_peers(Query {
            count: true,
            ..query(Select::Blocked)
        })
        .unwrap(),
        Snapshot::Count(2)
    );
}

#[test]
fn status_counts_include_selected_standby_and_connecting_but_exclude_probes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_status_peer_counts.json"
    ))
    .unwrap();
    for scenario in fixture["scenarios"].as_array().unwrap() {
        let mut r = if scenario["name"] == "empty" {
            registry(config())
        } else {
            mixed()
        };
        if scenario["name"] == "elapsed-without-standby-or-block-expiry" {
            r.state.pool.select(1_000_005, key(9)).unwrap();
        }
        let counts = r.counts();
        for q in scenario["queries"].as_array().unwrap() {
            let actual = match q["selection"].as_str().unwrap() {
                "peers" => r.pool().count(crate::discovery::Count::All, Target::Both),
                "verified" => r
                    .pool()
                    .count(crate::discovery::Count::All, Target::Verified),
                "unverified" => r
                    .pool()
                    .count(crate::discovery::Count::All, Target::Unverified),
                "available" => r
                    .pool()
                    .count(crate::discovery::Count::Available, Target::Both),
                "standby" => r
                    .pool()
                    .count(crate::discovery::Count::Standby, Target::Both),
                "inbound" => counts.inbound,
                "outbound" => counts.outbound,
                "connections" => counts.inbound + counts.outbound,
                "blocked" => r.blocked().count(),
                _ => panic!(),
            };
            assert_eq!(actual as u64, q["count"].as_u64().unwrap(), "{scenario}");
        }
    }
}

#[test]
fn block_by_key_is_atomic_preserves_metadata_trust_and_rejects_unknown_without_fabrication() {
    let mut r = registry(config());
    apply(&mut r, 1, Command::Add(peer(1, true)));
    let token = add_connected(&mut r, 2, peer(2, false));
    let before = r.admin_peers(query(Select::Connected(None))).unwrap();
    assert_eq!(
        apply(&mut r, 3, Command::BlockId(key(99))).result,
        Outcome::Bool(false)
    );
    assert_eq!(
        r.admin_peers(query(Select::Connected(None))).unwrap(),
        before
    );
    assert_eq!(r.blocked().count(), 0);
    assert_eq!(
        apply(&mut r, 4, Command::BlockId(key(1))).result,
        Outcome::Bool(true)
    );
    assert_eq!(r.blocked().count(), 0);
    let prepared = r.prepare(5, Command::BlockId(key(2))).unwrap();
    drop(prepared);
    assert_eq!(
        r.admin_peers(query(Select::Connected(None))).unwrap(),
        before
    );
    let blocked = apply(&mut r, 5, Command::BlockId(key(2)));
    assert_eq!(blocked.result, Outcome::Bool(true));
    assert!(blocked.effects.contains(&Effect::Close(token)));
    assert!(blocked.effects.contains(&Effect::Blocked(key(2))));
    let address = r.blocked().next().unwrap().clone();
    assert_eq!(address.host, b"peer2");
    assert_eq!(address.port, Some(3002u16.into()));
    assert_eq!(
        apply(&mut r, 6, Command::BlockId(key(2))).result,
        Outcome::Bool(true)
    );
    assert_eq!(r.blocked().next().unwrap(), &address);
    apply(&mut r, 7, Command::Unblock(key(2)));
    assert_eq!(
        apply(&mut r, 8, Command::BlockId(key(2))).result,
        Outcome::Bool(false)
    );
    assert_eq!(r.blocked().count(), 0);
}

#[test]
fn keyed_connection_reads_match_original_full_map_universe_and_selected_addresses() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_peer_http_selection.json"
    ))
    .unwrap();
    let mut comparisons = 0;
    for row in fixture["rows"].as_array().unwrap() {
        let input = &fixture["inputs"][row["id"].as_u64().unwrap() as usize];
        for (i, expected) in row["snapshots"].as_array().unwrap().iter().enumerate() {
            let input = input.get("states").map_or(input, |s| &s[i]);
            // Undefined connected ports are native fault injection, outside
            // the typed live Peer domain. Raw blocked ports remain supported.
            if input["connections"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["port"].is_null())
            {
                continue;
            }
            let mut r = registry(config());
            for (n, p) in input["connections"].as_array().unwrap().iter().enumerate() {
                let id = PeerPublicKey(
                    hex::decode(p["id"].as_str().unwrap())
                        .unwrap()
                        .try_into()
                        .unwrap(),
                );
                r.state.connections.insert(
                    id,
                    OwnedConnection {
                        connection: Connection {
                            peer: Peer {
                                id,
                                address: std::net::Ipv4Addr::LOCALHOST,
                                source: std::net::Ipv4Addr::LOCALHOST,
                                host: hex::decode(p["host"].as_str().unwrap()).unwrap(),
                                port: p["port"].as_str().unwrap().parse().unwrap(),
                                trusted: false,
                            },
                            token: Token {
                                registry: r.state.registry,
                                sequence: n as u64,
                            },
                            direction: if p["direction"] == "inbound" {
                                Direction::Inbound
                            } else {
                                Direction::Outbound
                            },
                            status: if p["state"] == "connected" {
                                Status::Connected
                            } else {
                                Status::Connecting
                            },
                            kind: if p["kind"] == "temporary" {
                                Kind::Temporary
                            } else {
                                Kind::Permanent
                            },
                            probe: p["probe"].as_bool().unwrap().then_some(Class::Verified),
                        },
                        timer: None,
                    },
                );
            }
            for p in input["blocked"].as_array().unwrap() {
                let id = PeerPublicKey(
                    hex::decode(p["id"].as_str().unwrap())
                        .unwrap()
                        .try_into()
                        .unwrap(),
                );
                r.state.blocked.insert(
                    id,
                    Address {
                        id,
                        host: hex::decode(p["host"].as_str().unwrap()).unwrap(),
                        // The capture input describes an Erlang integer;
                        // its leading plus is absent from the canonical Port.
                        port: p["port"]
                            .as_str()
                            .map(|p| Port::from_decimal(p.strip_prefix('+').unwrap_or(p)).unwrap()),
                    },
                );
            }
            let selection = [
                Select::ConnectedWithKeys(None),
                Select::ConnectedWithKeys(Some(Direction::Inbound)),
                Select::ConnectedWithKeys(Some(Direction::Outbound)),
                Select::Blocked,
            ][i];
            let before = (
                r.revision(),
                r.state.now,
                r.state.sequence,
                r.state.random.clone().next_u64(),
            );
            let snap = r
                .admin_peers(Query {
                    selection,
                    count: false,
                    entries: 1024,
                    bytes: 1 << 20,
                })
                .unwrap();
            let (keys, peers) = match snap {
                Snapshot::Connected { keys, peers } => (
                    json!(
                        keys.iter()
                            .map(|k| hex::encode(k.as_ref()))
                            .collect::<Vec<_>>()
                    ),
                    peers,
                ),
                Snapshot::Peers(peers) => (Value::Null, peers),
                _ => panic!("list snapshot"),
            };
            assert_eq!(keys, expected["keys"], "{} read {i}", input["scenario"]);
            let peers:Vec<_>=peers.iter().map(|p|json!({"id":hex::encode(p.id.as_ref()),"host":hex::encode(&p.host),"port":p.port.as_ref().map(Port::as_decimal)})).collect();
            assert_eq!(json!(peers), expected["peers"], "read {i}");
            assert_eq!(
                before,
                (
                    r.revision(),
                    r.state.now,
                    r.state.sequence,
                    r.state.random.clone().next_u64()
                )
            );
            comparisons += 1;
        }
    }
    assert!(comparisons >= 80, "{comparisons}");
}

#[test]
fn keyed_projection_charges_unselected_connections_before_allocating_and_keeps_count_queries_scalar()
 {
    let mut r = mixed();
    let selection = Select::ConnectedWithKeys(Some(Direction::Outbound));
    let q = Query {
        selection,
        count: false,
        entries: 6,
        bytes: 65536,
    };
    let Snapshot::Connected { keys, peers } = r.admin_peers(q).unwrap() else {
        panic!()
    };
    assert_eq!(keys.len(), 6);
    assert_eq!(peers.len(), 1);
    assert!(matches!(
        r.admin_peers(Query { entries: 5, ..q }),
        Err(Error::ResourceLimit)
    ));
    let bytes = std::mem::size_of::<Snapshot>()
        + keys.len() * std::mem::size_of::<PeerPublicKey>()
        + std::mem::size_of::<Address>()
        + peers[0].host.len()
        + 5;
    assert!(r.admin_peers(Query { bytes, ..q }).is_ok());
    assert!(matches!(
        r.admin_peers(Query {
            bytes: bytes - 1,
            ..q
        }),
        Err(Error::ResourceLimit)
    ));
    assert_eq!(
        r.admin_peers(Query {
            count: true,
            entries: 0,
            bytes: 0,
            ..q
        })
        .unwrap(),
        Snapshot::Count(1)
    );
    for c in r.state.connections.values_mut() {
        c.connection.status = Status::Connecting;
    }
    assert!(matches!(
        r.admin_peers(Query {
            bytes: std::mem::size_of::<Snapshot>(),
            ..q
        }),
        Err(Error::ResourceLimit)
    ));
    assert!(
        matches!(r.admin_peers(q).unwrap(),Snapshot::Connected{keys,peers} if keys.len()==6 && peers.is_empty())
    );
    apply(&mut r, 5, Command::Shutdown);
    assert!(matches!(r.admin_peers(q), Err(Error::Closed)));
}
