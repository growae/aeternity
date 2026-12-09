use super::*;
use ae_node::configuration::{application_input::Snapshot, resolution};
use ae_p2p::registry::{
    limit::{Limit, Value as Native},
    unblock::Interval,
};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

const KEYS: [&str; 8] = [
    "ping_interval",
    "sync_max_inbound",
    "sync_max_outbound",
    "sync_max_tcp_probes",
    "sync_single_outbound_per_group",
    "sync_resolver_max_retries",
    "sync_resolver_backoff_times",
    "peer_unblock_interval",
];
struct Input(PathBuf);
impl Input {
    fn new(text: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-registry-input-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let result = Self(path);
        result.write(text);
        result
    }
    fn write(&self, text: &str) {
        std::fs::write(self.0.join("registry.config"), text).unwrap();
    }
    fn capture(&self) -> Snapshot {
        Snapshot::capture(
            &["registry.config".into()],
            &self.0,
            &self.0,
            &BTreeMap::new(),
        )
        .unwrap()
    }
    fn environment(&self, env: &BTreeMap<String, Value>) -> Snapshot {
        fn term(v: &Value) -> String {
            match v {
                Value::Number(_) | Value::Bool(_) => v.to_string(),
                Value::Array(rows) => {
                    format!("[{}]", rows.iter().map(term).collect::<Vec<_>>().join(","))
                }
                _ => panic!("finite fixture scalar/list expected"),
            }
        }
        let fields = env
            .iter()
            .map(|(k, v)| format!("{{{k},{}}}", term(v)))
            .collect::<Vec<_>>();
        self.write(&format!("[{{aecore,[{}]}}].", fields.join(",")));
        self.capture()
    }
}
impl Drop for Input {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn resolve(snapshot: &Snapshot, user: Value) -> Result<Network, Error> {
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    Network::resolve(
        &Configuration::from_value(user)
            .unwrap()
            .resolve(&ctx)
            .unwrap(),
    )
}
fn network_value(got: &Network) -> Value {
    let listener = got.listener();
    let transport = got.transport();
    let peers = got.peers();
    json!({
        "listener":{"sync_port":got.listen().port(),"ext_sync_port":got.advertised_port(),"sync_listen_address":got.listen().ip().octets(),"acceptors":listener.acceptors,"max_inbound_hard":ae_sync::registry::limit::json(&listener.maximum_connections)},
        "transport":{"connect_timeout":transport.connect_timeout.finite().unwrap().as_millis(),"first_ping_timeout":transport.first_ping_timeout.as_millis(),"noise_hs_timeout":transport.noise_handshake_timeout.finite().unwrap().as_millis(),"close_timeout":transport.close_timeout.as_millis(),"gossiped_peers_count":got.ping().share,"max_gossiped_peers_count":32,"ping_connected_peer_percentage":got.ping().connected_percent,"is_node_info_sharing_enabled":got.share_node_info()},
        "peers":{"ping_interval":peers.ping_interval,"unblock_interval":u64::try_from(peers.unblock_interval.as_integer().unwrap()).unwrap(),"max_inbound":ae_sync::registry::limit::json(&peers.maximum_inbound),"max_outbound":ae_sync::registry::limit::json(&peers.maximum_outbound),"max_tcp_probes":ae_sync::registry::limit::json(&peers.maximum_probes),"single_outbound_per_group":peers.single_outbound_per_group,"resolve_max_retries":peers.resolver_retries,"resolve_backoff_times":peers.resolver_backoff,"log_peer_connection_count_interval":got.peer_count_interval().as_millis()},
        "minimum_ping_version":got.minimum_ping(),"pool_sync_interval":got.pool_sync_ms()
    })
}

#[test]
fn captured_registry_policy_matches_nineteen_native_steps() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../ae-p2p/tests/fixtures/erlang_peer_policy.json"
    ))
    .unwrap();
    let input = Input::new("[].");
    let mut steps = 0;
    for scenario in fixture["scenarios"].as_array().unwrap() {
        let mut env = BTreeMap::new();
        let mut config = Configuration::from_value(json!({})).unwrap();
        for row in scenario["rows"].as_array().unwrap() {
            match row["op"].as_str().unwrap() {
                "env" => {
                    let key = row["key"].as_str().unwrap();
                    assert!(KEYS.contains(&key));
                    env.insert(key.into(), row["value"].clone());
                }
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
                other => panic!("{other}"),
            }
            // Each native environment state becomes an explicit new capture;
            // file edits do not mutate an already running Rust generation.
            let snapshot = input.environment(&env);
            let mut ctx = context();
            snapshot.apply(&mut ctx).unwrap();
            let got = Network::resolve(&config.resolve(&ctx).unwrap()).unwrap();
            let p = got.peers();
            assert_eq!(
                json!({"inbound":ae_sync::registry::limit::json(&p.maximum_inbound),"outbound":ae_sync::registry::limit::json(&p.maximum_outbound),"probes":ae_sync::registry::limit::json(&p.maximum_probes),"ping":p.ping_interval,"group":p.single_outbound_per_group,"retries":p.resolver_retries,"backoff":p.resolver_backoff}),
                row["policy"]
            );
            assert!(snapshot.retained_only().is_empty());
            steps += 1;
        }
    }
    assert_eq!(steps, 19);
}

#[test]
fn captured_registry_routes_preserve_all_sixty_eight_network_controls() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../fixtures/erlang_network_runtime_config.json"
    ))
    .unwrap();
    let input = Input::new("[].");
    let mut wholly_captured = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let mut env = BTreeMap::new();
        let mut ctx = context();
        let mut mixed = false;
        for (key, value) in case["application"].as_object().unwrap() {
            if KEYS.contains(&key.as_str()) {
                env.insert(key.clone(), value.clone());
            } else {
                ctx.set("aecore".into(), key.clone(), value.clone())
                    .unwrap();
                mixed = true;
            }
        }
        // Other application consumers retain their existing embedding route;
        // this test does not claim they all gained operator-file support.
        let snapshot = input.environment(&env);
        snapshot.apply(&mut ctx).unwrap();
        let config = Configuration::from_value(case["user"].clone()).unwrap();
        let got = Network::resolve(&config.resolve(&ctx).unwrap()).unwrap();
        assert_eq!(network_value(&got), case["result"], "{}", case["name"]);
        wholly_captured += usize::from(!mixed);
    }
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 68);
    assert_eq!(wholly_captured, 37);
}

#[test]
fn captured_registry_limits_keep_native_types_without_json_coercion() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../ae-p2p/tests/fixtures/erlang_peer_limits.json"
    ))
    .unwrap();
    let input = Input::new("[].");
    let mut compared = 0;
    for row in fixture["logging"].as_array().unwrap() {
        let raw = row["input"]["value"].as_str().unwrap();
        input.write(&format!("[{{aecore,[{{sync_max_inbound,{raw}}},{{sync_max_outbound,{raw}}},{{sync_max_tcp_probes,{raw}}}]}}]."));
        let got = resolve(&input.capture(), json!({})).unwrap();
        let want = super::limit_capture::native(&row["input"]);
        for limit in [
            &got.peers().maximum_inbound,
            &got.peers().maximum_outbound,
            &got.peers().maximum_probes,
        ] {
            assert_eq!(limit, &want);
            assert_eq!(limit.allows(2), want.allows(2));
            compared += 1;
        }
        assert_eq!(
            ae_sync::registry::limit::message(
                2,
                &got.peers().maximum_outbound,
                1,
                &got.peers().maximum_inbound,
                0,
                0,
                0
            )
            .unwrap(),
            row["text"]
        );
    }
    assert_eq!(compared, 72);
    for (raw, want) in [
        ("undefined", Native::Atom("undefined".into())),
        ("<<\"infinity\">>", Native::Binary(b"infinity".to_vec())),
        (
            "[1|tail]",
            Native::Improper(
                vec![Native::Integer(1.into())],
                Box::new(Native::Atom("tail".into())),
            ),
        ),
        (
            "<<1:1>>",
            Native::Bits {
                bytes: vec![128],
                length: 1,
            },
        ),
        (
            "fun erlang:abs/1",
            Native::ExternalFun {
                module: "erlang".into(),
                function: "abs".into(),
                arity: 1,
            },
        ),
    ] {
        input.write(&format!("[{{aecore,[{{sync_max_inbound,{raw}}}]}}]."));
        let got = resolve(&input.capture(), json!({})).unwrap();
        assert_eq!(got.peers().maximum_inbound.value(), &want);
        assert!(got.peers().maximum_inbound.allows(usize::MAX));
        if matches!(
            want,
            Native::Improper(..) | Native::Bits { .. } | Native::ExternalFun { .. }
        ) {
            // The existing optional counter formatter reports a sample error
            // for these forms; it does not change admission or startup values.
            assert!(ae_sync::registry::limit::text(&got.peers().maximum_inbound, 1).is_err());
        }
    }
    input.write(&format!(
        "[{{aecore,[{{sync_max_inbound,[{}]}}]}}].",
        vec!["0"; 4097].join(",")
    ));
    assert!(matches!(
        resolve(&input.capture(), json!({})),
        Err(Error::Resolution(resolution::Error::Limit))
    ));
    input.write("[].");
    assert_eq!(
        resolve(&input.capture(), json!({}))
            .unwrap()
            .peers()
            .maximum_inbound,
        100
    );
    assert!(
        Limit::new(Native::Atom("infinity".into()))
            .unwrap()
            .allows(0)
    );
}

#[test]
fn captured_registry_expanded_and_raw_values_preserve_precedence_and_generation() {
    let input = Input::new(
        r#"[{setup,[{vars,[{"PING",{value,1}}]}]},{aecore,[{'$setup_vars',[{"PING",{value,6000}}]},{flag,false},{retry,0},{times,[1,5]},{ping_interval,{'$value',"$PING"}},{sync_single_outbound_per_group,{'$value',"$env(flag)"}},{sync_resolver_max_retries,{'$value',"$env(retry)"}},{sync_resolver_backoff_times,{'$value',"$env(times)"}},{sync_max_inbound,{'$value',"$env(retry)"}},{peer_unblock_interval,{'$value',"$env(missing)"}}]}]."#,
    );
    let captured = input.capture();
    let got = resolve(&captured, json!({})).unwrap();
    assert_eq!(
        (got.peers().ping_interval, got.peers().resolver_retries),
        (6000, 0)
    );
    assert_eq!(got.peers().resolver_backoff, [1, 5]);
    assert!(!got.peers().single_outbound_per_group);
    assert_eq!(got.peers().maximum_inbound, 0);
    assert_eq!(got.peers().unblock_interval, Interval::non_numeric());
    let mut ctx = context();
    captured.apply(&mut ctx).unwrap();
    for (key, value) in [
        ("ping_interval", json!(7000)),
        ("sync_max_inbound", json!(4)),
        ("peer_unblock_interval", json!(-1)),
    ] {
        ctx.set("aecore".into(), key.into(), value).unwrap();
    }
    let config =
        Configuration::from_value(json!({"sync":{"ping_interval":8000,"max_inbound":5}})).unwrap();
    let selected = Network::resolve(&config.resolve(&ctx).unwrap()).unwrap();
    assert_eq!(selected.peers().ping_interval, 8000);
    assert_eq!(selected.peers().maximum_inbound, 5);
    assert_eq!(selected.peers().unblock_interval, (-1).into());
    for (raw, want) in [
        ("0", Interval::from(0)),
        ("0.0", Interval::float(0.0).unwrap()),
        ("-0.5", Interval::float(-0.5).unwrap()),
        (
            "18446744073709551616",
            Interval::from(
                "18446744073709551616"
                    .parse::<num_bigint::BigInt>()
                    .unwrap(),
            ),
        ),
        ("undefined", Interval::non_numeric()),
        ("\"$env(missing)\"", Interval::non_numeric()),
    ] {
        input.write(&format!("[{{aecore,[{{peer_unblock_interval,{raw}}}]}}]."));
        assert_eq!(
            resolve(&input.capture(), json!({}))
                .unwrap()
                .peers()
                .unblock_interval,
            want
        );
    }
    assert_ne!(Interval::from(0), Interval::float(0.0).unwrap());
    for (key, raw) in [
        ("ping_interval", "0"),
        ("ping_interval", "18446744073709551615"),
        ("sync_resolver_max_retries", "-1"),
        ("sync_resolver_backoff_times", "[]"),
        ("sync_resolver_backoff_times", "[0]"),
        ("sync_resolver_backoff_times", "[1|tail]"),
        ("sync_resolver_backoff_times", "[1.0]"),
        ("sync_single_outbound_per_group", "<<\"false\">>"),
        ("sync_single_outbound_per_group", "undefined"),
    ] {
        input.write(&format!("[{{aecore,[{{{key},{raw}}}]}}]."));
        assert!(resolve(&input.capture(), json!({})).is_err(), "{key} {raw}");
    }
    input.write(r#"[{aecore,[{loop,{'$value',"$env(loop)"}},{sync_max_inbound,{1,{'$value',"$env(loop)"}}}]}]."#);
    let cycle = input.capture();
    assert!(matches!(
        resolve(&cycle, json!({})),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    assert_eq!(
        resolve(&cycle, json!({"sync":{"max_inbound":7}}))
            .unwrap()
            .peers()
            .maximum_inbound,
        7
    );
    assert_eq!(resolve(&captured, json!({})).unwrap().peers(), got.peers());
    input.write("[{aecore,[{ping_interval,9000}]}].");
    assert_eq!(
        resolve(&input.capture(), json!({}))
            .unwrap()
            .peers()
            .ping_interval,
        9000
    );
    assert_eq!(
        resolve(&captured, json!({})).unwrap().peers().ping_interval,
        6000
    );
}
