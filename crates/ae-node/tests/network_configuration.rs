use ae_node::configuration::{
    Configuration,
    network::{Error, Network},
    resolution::{Context, Directories},
};
use serde_json::{Value, json};
use std::time::Duration;
fn context() -> Context {
    Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap()
}
#[test]
fn native_live_registry_getters_preserve_user_application_precedence() {
    let data: Value = serde_json::from_str(include_str!(
        "../../ae-p2p/tests/fixtures/erlang_peer_policy.json"
    ))
    .unwrap();
    let mut steps = 0;
    for scenario in data["scenarios"].as_array().unwrap() {
        let mut ctx = context();
        let mut config = Configuration::from_value(json!({})).unwrap();
        for row in scenario["rows"].as_array().unwrap() {
            match row["op"].as_str().unwrap() {
                "env" => ctx
                    .set(
                        "aecore".into(),
                        row["key"].as_str().unwrap().into(),
                        row["value"].clone(),
                    )
                    .unwrap(),
                "config" => config = Configuration::from_value(row["value"].clone()).unwrap(),
                "patch" => {
                    config = config
                        .update(
                            Configuration::from_value(row["value"].clone()).unwrap(),
                            false,
                        )
                        .unwrap()
                        .into_configuration()
                }
                "ping" | "resolve" => (),
                op => panic!("{op}"),
            }
            let network = Network::resolve(&config.resolve(&ctx).unwrap()).unwrap();
            let p = network.peers();
            assert_eq!(
                json!({"inbound":ae_sync::registry::limit::json(&p.maximum_inbound),"outbound":ae_sync::registry::limit::json(&p.maximum_outbound),"probes":ae_sync::registry::limit::json(&p.maximum_probes),"ping":p.ping_interval,"group":p.single_outbound_per_group,"retries":p.resolver_retries,"backoff":p.resolver_backoff}),
                row["policy"],
                "{} {steps}",
                scenario["name"]
            );
            steps += 1;
        }
    }
    assert_eq!(steps, 19);
}
fn network(value: Value) -> Result<Network, Error> {
    let config = Configuration::from_value(value).unwrap();
    let ctx = context();
    Network::resolve(&config.resolve(&ctx).unwrap())
}

#[test]
fn original_ping_minimum_preserves_integer_and_defers_wire_version_selection() {
    use ae_node::configuration::Format;
    use ae_p2p::{
        message::{self, Kind, Message, Value as Field},
        ping,
        requests::{Error as RequestError, Requests},
    };
    use ae_types::Hash256;
    use std::{collections::BTreeMap, time::Instant};

    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/erlang_ping_minimum.json")).unwrap();
    assert_eq!(rows.len(), 10);
    let mut ctx = context();
    ctx.set("aecore".into(), "minimum_ping_version".into(), json!(2))
        .unwrap();
    let mut best = Hash256::ZERO;
    best.0[31] = 1;
    let local = ping::Local {
        genesis: Hash256::ZERO,
        best,
        height: 101,
        difficulty: 1000.into(),
        temporary: false,
    };
    for row in rows {
        let raw = serde_json::to_vec(&row["config"]).unwrap();
        let config = Configuration::parse(&raw, Format::Json).unwrap();
        let policy = Network::resolve(&config.resolve(&ctx).unwrap()).unwrap();
        assert_eq!(
            policy.configured_minimum_ping(),
            row["minimum"].as_number().unwrap()
        );
        let mut applied = ae_sync::runtime::connection::Config::default();
        policy.apply(&mut applied);
        let runtime = applied.network.transport.runtime;
        runtime.validate().unwrap();
        let minimum = runtime.minimum_ping;
        assert_eq!(
            json!(message::ping_versions(minimum.into())),
            row["advertised"]
        );
        let encode = |version| {
            ping::encode(
                &local,
                vec![],
                &[],
                ping::Encoding {
                    version,
                    minimum_version: minimum,
                    port: 3015,
                    share: 0.into(),
                    limits: runtime.messages,
                },
            )
        };
        let bytes = |m: &Message| hex::encode(m.encode(runtime.messages).unwrap());
        let mut initial = Requests::new(runtime.requests, minimum).unwrap();
        match encode(initial.ping_version()) {
            Ok(m) => assert_eq!(bytes(&m), row["first"].as_str().unwrap()),
            Err(ping::Error::Configuration) => assert!(row["first"].is_null()),
            Err(error) => panic!("unexpected ping error {error:?}"),
        }
        let v1 = encode(1).unwrap();
        let v2 = encode(2).unwrap();
        assert_eq!(bytes(&v1), row["v1"].as_str().unwrap());
        assert_eq!(bytes(&v2), row["v2"].as_str().unwrap());
        let incoming = initial.receive_ping(&v1, Instant::now());
        assert_eq!(incoming.error, None);
        assert_eq!(initial.selected_ping_version(), None);

        // Missing and repeated ping entries use a remote offer of version 2.
        let offers: [&[&[u64]]; 5] = [&[], &[&[1]], &[&[2]], &[&[1, 2]], &[&[1], &[2]]];
        let selected = row["selected"].as_array().unwrap();
        assert_eq!(offers.len(), selected.len());
        for (offer, expected) in offers.into_iter().zip(selected) {
            let mut fields = v2.fields().clone();
            let versions = offer
                .iter()
                .map(|vs| {
                    Field::Record(BTreeMap::from([
                        ("protocol".into(), Field::Binary(b"ping".to_vec())),
                        (
                            "vsns".into(),
                            Field::List(vs.iter().map(|&v| Field::Integer(v.into())).collect()),
                        ),
                    ]))
                })
                .collect();
            fields.insert("versions".into(), Field::List(versions));
            let remote = Message::new(Kind::Ping, 2, fields, runtime.messages).unwrap();
            let mut owner = Requests::new(runtime.requests, minimum).unwrap();
            let staged = owner.receive_ping_deferred(&remote, Instant::now());
            assert_eq!(staged.error, None);
            assert_eq!(owner.selected_ping_version(), None);
            let result = owner.finish_ping(&staged.ping_deferred.unwrap()).unwrap();
            assert_eq!(json!(owner.selected_ping_version()), *expected);
            if expected.is_null() {
                assert_eq!(result.error, Some(RequestError::NoCommonPingVersion));
                assert!(owner.is_closed());
            } else {
                assert_eq!(result.error, None);
                assert_eq!(json!(owner.ping_version()), *expected);
                assert!(!owner.is_closed());
            }
        }
    }
}

#[test]
fn native_network_lookup_precedence_matches_all_schema_valid_cases() {
    let data: Value =
        serde_json::from_str(include_str!("fixtures/erlang_network_runtime_config.json")).unwrap();
    for case in data["cases"].as_array().unwrap() {
        let mut ctx = context();
        for (key, value) in case["application"].as_object().unwrap() {
            ctx.set("aecore".into(), key.clone(), value.clone())
                .unwrap();
        }
        let config = Configuration::from_value(case["user"].clone()).unwrap();
        let resolved = config.resolve(&ctx).unwrap();
        let got = Network::resolve(&resolved).unwrap();
        let listener = got.listener();
        let transport = got.transport();
        let peers = got.peers();
        let actual = json!({
            "listener":{"sync_port":got.listen().port(),"ext_sync_port":got.advertised_port(),"sync_listen_address":got.listen().ip().octets(),"acceptors":listener.acceptors,"max_inbound_hard":ae_sync::registry::limit::json(&listener.maximum_connections)},
            "transport":{"connect_timeout":transport.connect_timeout.finite().unwrap().as_millis(),"first_ping_timeout":transport.first_ping_timeout.as_millis(),"noise_hs_timeout":transport.noise_handshake_timeout.finite().unwrap().as_millis(),"close_timeout":transport.close_timeout.as_millis(),"gossiped_peers_count":got.ping().share,"max_gossiped_peers_count":32,"ping_connected_peer_percentage":got.ping().connected_percent,"is_node_info_sharing_enabled":got.share_node_info()},
            "peers":{"ping_interval":peers.ping_interval,"unblock_interval":u64::try_from(peers.unblock_interval.as_integer().unwrap()).unwrap(),"max_inbound":ae_sync::registry::limit::json(&peers.maximum_inbound),"max_outbound":ae_sync::registry::limit::json(&peers.maximum_outbound),"max_tcp_probes":ae_sync::registry::limit::json(&peers.maximum_probes),"single_outbound_per_group":peers.single_outbound_per_group,"resolve_max_retries":peers.resolver_retries,"resolve_backoff_times":peers.resolver_backoff,"log_peer_connection_count_interval":got.peer_count_interval().as_millis()},
            "minimum_ping_version":got.minimum_ping(),"pool_sync_interval":got.pool_sync_ms()
        });
        assert_eq!(actual, case["result"], "{}", case["name"]);
    }
    assert_eq!(data["cases"].as_array().unwrap().len(), 68);
}
#[test]
fn network_application_preserves_resources_bindings_and_unrelated_policy() {
    let mut config = ae_sync::runtime::connection::Config::default();
    config.network.transport.connections = 67;
    config.network.registry.policy.maximum_connections = 66;
    config.network.registry.policy.maximum_pending_inbound = 7;
    config.network.registry.policy.admission_timeout = 123;
    config.network.startup.defaults = Some(vec![b"explicit-seed-override".to_vec()]);
    config.network.startup.addresses.host_bytes = 73;
    config.peer.ping.sync_start = -41;
    config.observer.interval = Duration::from_secs(71);
    config.sync.resilience.depth = 31;
    let policy=network(json!({"sync":{"port":3100,"external_port":3200,"max_inbound_hard":2,"acceptors":3,"provide_node_info":false,"minimum_ping_version":2,"log_peer_connection_count_interval":23},"include_default_peers":false})).unwrap();
    policy.apply(&mut config);
    assert_eq!(config.network.listen.unwrap().port(), 3100);
    assert_eq!(config.peer.port, 3200);
    assert_eq!(config.network.listener.maximum_connections, 2);
    assert_eq!(config.network.listener.acceptors, 3);
    assert_eq!(
        config.network.transport.runtime.handshake_timeout,
        Duration::from_secs(5).into()
    );
    assert_eq!(config.network.transport.runtime.minimum_ping, 2);
    assert!(config.peer.node_info.is_none());
    assert_eq!(
        config.observer.peer_count_interval,
        Some(Duration::from_millis(23))
    );
    assert_eq!(config.network.transport.connections, 67);
    assert_eq!(config.network.registry.policy.maximum_connections, 66);
    assert_eq!(config.network.registry.policy.maximum_pending_inbound, 7);
    assert_eq!(config.network.registry.policy.admission_timeout, 123);
    assert_eq!(
        config.network.startup.defaults,
        Some(vec![b"explicit-seed-override".to_vec()])
    );
    assert_eq!(config.network.startup.addresses.host_bytes, 73);
    assert!(!config.network.startup.include_default_peers);
    assert_eq!(config.peer.ping.sync_start, -41);
    assert_eq!(config.observer.interval, Duration::from_secs(71));
    assert_eq!(config.sync.resilience.depth, 31);
    assert_eq!(config.network.pool.session.resync_ms, 1_800_000);
    network(json!({})).unwrap().apply(&mut config);
    assert!(config.peer.node_info.is_some());
}
#[test]
fn network_domain_errors_are_explicit_and_zero_listener_threshold_is_retained() {
    for (field, value) in [
        ("port", json!(-1)),
        ("external_port", json!(65536)),
        ("acceptors", json!(65537)),
    ] {
        assert!(
            matches!(network(json!({"sync":{field:value}})), Err(Error::Range(_))),
            "{field}"
        );
    }
    assert!(matches!(
        network(json!({"sync":{"listen_address":"::1"}})),
        Err(Error::UnsupportedAddress)
    ));
    assert!(matches!(
        network(json!({"sync":{"listen_address":"invalid"}})),
        Err(Error::Address)
    ));
    let policy=network(json!({"sync":{"port":0,"max_inbound_hard":0,"acceptors":0,"max_inbound":0,"max_outbound":0,"log_peer_connection_count_interval":0}})).unwrap();
    assert_eq!(policy.listener().maximum_connections, 0);
    assert_eq!(policy.listener().acceptors, 0);
    assert_eq!(policy.advertised_port(), 0);
    assert_eq!(policy.peer_count_interval(), Duration::ZERO);
}

mod limit_capture {
    include!("../../ae-p2p/tests/common/limits.rs");
}
#[test]
fn native_limit_values_and_getter_precedence_survive_projection() {
    use ae_p2p::registry::limit::Value as Native;
    let data: Value = serde_json::from_str(include_str!(
        "../../ae-p2p/tests/fixtures/erlang_peer_limits.json"
    ))
    .unwrap();
    let mut values = 0;
    for row in data["logging"].as_array().unwrap() {
        let limit = limit_capture::native(&row["input"]);
        // Raw application snapshots currently expose the JSON term subset.
        if matches!(limit.value(), Native::Tuple(_))
            || matches!(limit.value(), Native::Atom(s) if s == "infinity")
        {
            continue;
        }
        let value = ae_sync::registry::limit::json(&limit);
        let mut ctx = context();
        for key in [
            "sync_max_inbound",
            "sync_max_outbound",
            "sync_max_tcp_probes",
        ] {
            ctx.set("aecore".into(), key.into(), value.clone()).unwrap();
        }
        let configuration = Configuration::empty();
        let resolved = configuration.resolve(&ctx).unwrap();
        let network = Network::resolve(&resolved).unwrap();
        let p = network.peers();
        assert_eq!(
            (&p.maximum_inbound, &p.maximum_outbound, &p.maximum_probes),
            (&limit, &limit, &limit)
        );
        if matches!(limit.value(), Native::Integer(_)) {
            let configuration = Configuration::from_value(
                json!({"sync":{"max_inbound": value, "max_outbound": value}}),
            )
            .unwrap();
            let empty_context = context();
            let resolved = configuration.resolve(&empty_context).unwrap();
            assert_eq!(
                Network::resolve(&resolved).unwrap().peers().maximum_inbound,
                limit
            );
        }
        values += 1;
    }
    assert_eq!(values, 22);
    let mut ctx = context();
    for key in [
        "sync_max_inbound",
        "sync_max_outbound",
        "sync_max_tcp_probes",
    ] {
        ctx.set("aecore".into(), key.into(), json!(-1)).unwrap();
    }
    for row in data["precedence"].as_array().unwrap() {
        let field = match row["direction"].as_str().unwrap() {
            "inbound" => "max_inbound",
            "outbound" => "max_outbound",
            _ => "max_tcp_probes",
        };
        let baseline = network(json!({})).unwrap();
        let raw = Configuration::empty();
        let application = Network::resolve(&raw.resolve(&ctx).unwrap()).unwrap();
        let pick = |network: &Network| match field {
            "max_inbound" => network.peers().maximum_inbound.clone(),
            "max_outbound" => network.peers().maximum_outbound.clone(),
            _ => network.peers().maximum_probes.clone(),
        };
        assert_eq!(pick(&baseline), limit_capture::native(&row["default"]));
        assert_eq!(
            pick(&application),
            limit_capture::native(&row["application"])
        );
        let cfg = Configuration::from_value(json!({"sync":{field:1}}));
        if row["user"]["result"] == "schema_rejected" {
            assert!(cfg.is_err());
            continue;
        }
        let cfg = cfg.unwrap();
        let network = Network::resolve(&cfg.resolve(&ctx).unwrap()).unwrap();
        let limit = if field == "max_inbound" {
            &network.peers().maximum_inbound
        } else {
            &network.peers().maximum_outbound
        };
        assert_eq!(limit, &limit_capture::native(&row["user"]["effective"]));
        assert_eq!(limit.allows(0), row["user"]["allowed"].as_bool().unwrap());
    }
}

#[path = "network_configuration/operator.rs"]
mod operator;

#[path = "network_configuration/registry.rs"]
mod operator_registry;

#[path = "network_configuration/startup_peers.rs"]
mod startup_peers;

#[test]
fn configured_pool_sync_start_reaches_the_runtime_ping_threshold() {
    for (start, expected) in [
        (None, -41),
        (Some(151), 151),
        (Some(-51), -51),
        (Some(0), 0),
    ] {
        let input = start.map_or_else(
            || json!({}),
            |value| json!({"mempool":{"sync_start":value}}),
        );
        let network = network(input).unwrap();
        let mut config = ae_sync::runtime::connection::Config::default();
        config.peer.ping.sync_start = -41;
        network.apply(&mut config);
        assert_eq!(config.peer.ping.sync_start, expected);
        assert_eq!(network.ping().sync_start, start.unwrap_or(-100));
        assert!(!ae_p2p::ping::pool_ready(150, 0, expected));
    }
}

#[test]
fn pool_sync_start_compares_wide_values_at_the_actual_sync_decision() {
    use ae_p2p::ping::{self, Effect};
    use ae_types::Hash256;
    let local = ping::Local {
        genesis: Hash256::ZERO,
        best: Hash256([1; 32]),
        height: 150,
        difficulty: 10.into(),
        temporary: false,
    };
    let remote = ping::Local {
        best: Hash256([2; 32]),
        difficulty: 20.into(),
        ..local.clone()
    };
    let message = ping::encode(
        &remote,
        vec![],
        &[],
        ping::Encoding {
            version: 1,
            minimum_version: 1,
            port: 3015,
            share: 0.into(),
            limits: Default::default(),
        },
    )
    .unwrap();
    let mut config = ae_sync::runtime::connection::Config::default();
    let wide = "1000000000000000000000000000000000000000000000000000";
    for (raw, height, target, expected) in [
        ("151", 150, 202, false),
        ("151", 151, 202, true),
        ("-51", 150, 202, false),
        ("-51", 151, 202, true),
        ("0", 0, 202, true),
        ("0", 150, 0, false),
        ("9223372036854775808", i64::MAX as u64, u64::MAX, false),
        ("18446744073709551615", u64::MAX, u64::MAX, true),
        ("18446744073709551616", u64::MAX, u64::MAX, false),
        ("-18446744073709551615", 0, u64::MAX, true),
        (wide, u64::MAX, u64::MAX, false),
        (
            "-1000000000000000000000000000000000000000000000000000",
            0,
            u64::MAX,
            true,
        ),
        ("151", 150, 202, false),
    ] {
        let value: Value = serde_json::from_str(raw).unwrap();
        let policy = network(json!({"mempool":{"sync_start":value}})).unwrap();
        assert_eq!(policy.configured_pool_sync_start().unwrap().as_str(), raw);
        policy.apply(&mut config);
        let view = ping::Local {
            height,
            ..local.clone()
        };
        let decision = config
            .peer
            .evaluate_ping(&view, &message, Some(1), target)
            .unwrap();
        assert!(
            decision
                .effects
                .iter()
                .any(|e| matches!(e, Effect::Sync { .. }))
        );
        assert_eq!(decision.effects.contains(&Effect::Pool), expected, "{raw}");
    }

    let replacement =
        network(json!({"sync":{"gossiped_peers_count":4,"ping":{"peer_percentage":35}}})).unwrap();
    replacement.apply(&mut config);
    let reader = config.peer.connection_policy.as_ref().unwrap();
    assert_eq!(reader.share().unwrap(), 4.into());
    assert_eq!(reader.connected_percent(), Ok(35));
    assert_eq!(reader.pool_sync_start(), Ok(Some(151)));

    // A failed getter cannot affect a branch where the native FSM never reads it.
    for (view, target, expected) in [
        (local.clone(), 0, false),
        (remote.clone(), 202, true),
        (
            ping::Local {
                difficulty: 30.into(),
                ..local
            },
            202,
            true,
        ),
    ] {
        let decision = ping::evaluate_with_pool_start::<ping::Error>(
            &view,
            &message,
            Some(1),
            target,
            config.peer.ping,
            || panic!("unexpected read"),
        )
        .unwrap();
        assert_eq!(decision.effects.contains(&Effect::Pool), expected);
    }
}
