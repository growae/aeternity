use ae_codec::headers::Header;
use ae_node::configuration::{
    Configuration,
    chain::Settings,
    consensus::{self, Kind, Schedule},
    protocols::{self, Protocols},
    resolution::{Context, Definition, Directories, Variable},
};
use ae_protocol::ConsensusType;
use ae_types::Hash256;
use num_bigint::BigInt;
use serde_json::{Value, json};

fn context() -> Context {
    Context::new(Directories {
        home: "/release".into(),
        data: "/data".into(),
        log: "/log".into(),
    })
    .unwrap()
}
fn int(value: &Value) -> BigInt {
    value.to_string().parse().unwrap()
}
fn kind(value: &Value) -> Kind {
    match value.as_str().unwrap() {
        "pow_cuckoo" => Kind::PowCuckoo,
        "on_demand" => Kind::OnDemand,
        "hyperchain" => Kind::Hyperchain,
        _ => panic!("fixture consensus"),
    }
}

#[test]
fn configured_cuckoo_graph_matches_native_precedence_and_actual_proof_verification() {
    let rows: Value =
        serde_json::from_str(include_str!("fixtures/erlang_cuckoo_graph.json")).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 11);
    for row in rows.as_array().unwrap() {
        let cfg = Configuration::from_value(json!({"mining":{"cuckoo":row["cuckoo"]}})).unwrap();
        let mut ctx = context();
        if !row["application"].is_null() {
            ctx.set(
                "aecore".into(),
                "aec_mining".into(),
                row["application"].clone(),
            )
            .unwrap();
        }
        let resolved = cfg.resolve(&ctx).unwrap();
        let result = Settings::resolve(&resolved, Some(b"ae_graph_test"));
        if row["result"]["class"] == "error" {
            assert!(result.is_err(), "{row}");
            continue;
        }
        let bits = result.unwrap().cuckoo_edge_bits();
        assert_eq!(u64::from(bits.get()), row["effective"].as_u64().unwrap());
        let miners = resolved.mining(&Default::default());
        if row["name"] == "unused_application_miner_value" {
            // Verification ignores the list; actual miner selection consumes it.
            assert!(miners.is_err());
        } else {
            assert_eq!(miners.unwrap().edge_bits, bits.get().into());
        }
        let proof: Vec<_> = row["proof"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_u64().unwrap())
            .collect();
        assert_eq!(
            ae_consensus::cuckoo::verify(
                &hex::decode(row["data"].as_str().unwrap()).unwrap(),
                row["nonce"].as_u64().unwrap(),
                &proof,
                ae_consensus::target::Target(row["target"].as_u64().unwrap() as u32),
                bits.get(),
            ),
            row["result"]["accepted"].as_bool().unwrap(),
            "{row}"
        );
    }
}

#[test]
fn graph_configuration_is_captured_per_owner_and_unused_by_other_consensus_families() {
    let cfg = Configuration::empty();
    let mut ctx = context();
    let original = Settings::resolve(&cfg.resolve(&ctx).unwrap(), None).unwrap();
    ctx.set("aecore".into(), "aec_mining".into(), json!([15, []]))
        .unwrap();
    let next = Settings::resolve(&cfg.resolve(&ctx).unwrap(), None).unwrap();
    assert_eq!(original.cuckoo_edge_bits().get(), 29);
    assert_eq!(next.cuckoo_edge_bits().get(), 15);
    for bits in [0, 64, 256] {
        let cfg =
            Configuration::from_value(json!({"mining":{"cuckoo":{"edge_bits":bits}}})).unwrap();
        assert!(Settings::resolve(&cfg.resolve(&ctx).unwrap(), Some(b"ae_graph_test")).is_err());
        for family in ["on_demand", "hyperchain"] {
            let cfg = Configuration::from_value(json!({"mining":{"cuckoo":{"edge_bits":bits}},"chain":{"consensus":{"0":{"type":family}}}})).unwrap();
            assert_eq!(
                Settings::resolve(&cfg.resolve(&ctx).unwrap(), Some(b"ae_graph_test"))
                    .unwrap()
                    .cuckoo_edge_bits()
                    .get(),
                29
            );
        }
    }
}
#[test]
fn expected_mine_rate_preserves_precedence_large_integers_and_chain_identity() {
    let empty = Configuration::empty();
    let mut ctx = context();
    let default =
        Settings::resolve(&empty.resolve(&ctx).unwrap(), Some(b"mine-rate-test")).unwrap();
    assert_eq!(
        default.expected_mine_rate().unwrap().json().unwrap(),
        json!(180_000)
    );
    assert_eq!(
        default.retarget_rate(),
        ae_consensus::target::MineRate::default()
    );
    let identity = default.identity(Hash256::ZERO, Hash256::ZERO).unwrap();
    for value in [
        json!(7),
        serde_json::from_str::<Value>(
            "100000000000000000000000000000000000000000000000000000000000000000000000000000000",
        )
        .unwrap(),
        json!(0),
    ] {
        ctx.set("aecore".into(), "expected_mine_rate".into(), value.clone())
            .unwrap();
        let app =
            Settings::resolve(&empty.resolve(&ctx).unwrap(), Some(b"mine-rate-test")).unwrap();
        assert_eq!(app.expected_mine_rate().unwrap().json().unwrap(), value);
        assert_eq!(
            app.retarget_rate(),
            ae_consensus::target::MineRate::Integer(int(&value))
        );
        assert_eq!(
            app.identity(Hash256::ZERO, Hash256::ZERO).unwrap(),
            identity
        );
        let user =
            Configuration::from_value(json!({"mining":{"expected_mine_rate":1234}})).unwrap();
        let chosen =
            Settings::resolve(&user.resolve(&ctx).unwrap(), Some(b"mine-rate-test")).unwrap();
        assert_eq!(
            chosen.expected_mine_rate().unwrap().json().unwrap(),
            json!(1234)
        );
        assert_eq!(
            chosen.retarget_rate(),
            ae_consensus::target::MineRate::Integer(1234.into())
        );
        assert_eq!(
            chosen.identity(Hash256::ZERO, Hash256::ZERO).unwrap(),
            identity
        );
    }
}
#[test]
fn original_consensus_selection_and_startup_checks() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/erlang_node_consensus.json")).unwrap();
    let mut checked = 0;
    for c in fixture["cases"].as_array().unwrap() {
        let name = &c["name"];
        let schedule = Schedule::select(
            c["network"].as_str().unwrap().as_bytes(),
            c.get("application").or(c.get("user")),
        );
        assert_eq!(
            schedule.is_ok(),
            c["result"]["ok"] == true,
            "{name}: {schedule:?}"
        );
        let Ok(schedule) = schedule else {
            assert_eq!(c["check"]["ok"], false);
            continue;
        };
        let actual:Vec<_>=schedule.entries().iter().map(|(h,s)|json!({"height":serde_json::from_str::<Value>(&h.to_string()).unwrap(),"module":s.kind().module(),"config":s.config()})).collect();
        assert_eq!(json!(actual), c["result"]["value"]["schedule"], "{name}");
        assert_eq!(
            if schedule.family() == ConsensusType::Pow {
                "pow"
            } else {
                "pos"
            },
            c["result"]["value"]["type"].as_str().unwrap(),
            "{name}"
        );
        for query in c["result"]["value"]["selections"].as_array().unwrap() {
            let got = schedule.at(&int(&query["height"]));
            assert_eq!(got.is_ok(), query["result"]["ok"] == true, "{name}");
            if let Ok(spec) = got {
                assert_eq!(
                    json!({"module":spec.kind().module(),"config":spec.config()}),
                    query["result"]["value"],
                    "{name}"
                );
            }
        }
        let got = schedule.check();
        assert_eq!(got.is_ok(), c["check"]["ok"] == true, "{name}: {got:?}");
        if let Ok(got) = got {
            assert_eq!(got.at(&BigInt::from(-1)), got.genesis());
            checked += 1;
        }
    }
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 380);
    assert_eq!(checked, 244);
    println!("Node chain: 380 native consensus scenarios; 244 successful startup checks");
}
// Native application settings allow values outside the execution core's
// supported protocol/height widths. Keep these cases explicit and counted.
fn boundary(name: &str) -> Option<protocols::Error> {
    for network in ["ae_dev", "private"] {
        for app in 0..3 {
            for (index, error) in [
                (10, protocols::Error::UnsupportedProtocol),
                (11, protocols::Error::Limit),
                (14, protocols::Error::Height),
            ] {
                if name == format!("{network}-{index}-{app}") {
                    return Some(error);
                }
            }
        }
    }
    match name {
        "hyperchain-10" => Some(protocols::Error::UnsupportedProtocol),
        "hyperchain-11" => Some(protocols::Error::Limit),
        "hyperchain-14" => Some(protocols::Error::Height),
        "fork-private-10" | "fork-private-13" | "fork-private-14" => Some(protocols::Error::Fork),
        _ => None,
    }
}
#[test]
fn original_protocol_tables_fork_checks_and_genesis_bytes() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/erlang_node_protocols.json")).unwrap();
    let mut built = 0;
    let mut boundaries = 0;
    let mut genesis = 0;
    for c in fixture["cases"].as_array().unwrap() {
        let name = c["name"].as_str().unwrap();
        let network = c["network"].as_str().unwrap().as_bytes();
        let selected = Protocols::select(network, c.get("user").or(c.get("application")));
        assert_eq!(
            selected.is_ok(),
            c["protocols"]["ok"] == true,
            "{name}: {selected:?}"
        );
        let Ok(selected) = selected else {
            assert_eq!(c["check"]["ok"], false);
            continue;
        };
        let table: Vec<_> = selected
            .entries()
            .iter()
            .map(|(v, h)| json!([serde_json::from_str::<Value>(&v.to_string()).unwrap(), h]))
            .collect();
        assert_eq!(json!(table), c["protocols"]["value"], "{name}");
        let profile = selected.build(kind(&c["consensus"]), c.get("fork"));
        if let Some(error) = boundary(name) {
            assert_eq!(c["check"]["ok"], true);
            assert_eq!(profile.unwrap_err(), error, "{name}");
            boundaries += 1;
            continue;
        }
        assert_eq!(
            profile.is_ok(),
            c["check"]["ok"] == true,
            "{name}: {profile:?}"
        );
        let Ok(profile) = profile else { continue };
        built += 1;
        let fork=profile.community_fork().map(|f|json!({"signalling_start_height":f.start,"signalling_end_height":f.end,"signalling_block_count":f.threshold,"info_field":f.info,"version":f.version})).unwrap_or(Value::Null);
        assert_eq!(fork, c["installed_fork"], "{name}");
        for query in c["queries"].as_array().unwrap() {
            if let Some(h) = query["height"].as_u64() {
                assert_eq!(
                    profile.scheduled_protocol_at(h) as u32,
                    query["result"]["value"].as_u64().unwrap() as u32,
                    "{name}"
                );
            }
        }
        // Raw native genesis serializes wide/negative timestamps modulo 2^64
        // and rejects a raw float. File validation and Rust startup bound it.
        if c.get("genesis_time").is_some_and(|v| v.as_u64().is_none()) {
            continue;
        }
        let mut ctx = context();
        let hard_forks: serde_json::Map<String, Value> = selected
            .entries()
            .iter()
            .map(|(v, h)| (v.to_string(), h.clone()))
            .collect();
        ctx.set(
            "aecore".into(),
            "hard_forks".into(),
            Value::Object(hard_forks),
        )
        .unwrap();
        let cfg=Configuration::from_value(json!({"chain":{"consensus":{"0":{"type":c["consensus"],"config":{"genesis_start_time":c.get("genesis_time").cloned().unwrap_or(json!(0))}}}}})).unwrap();
        let settings = Settings::resolve(&cfg.resolve(&ctx).unwrap(), Some(network)).unwrap();
        let header = Header::Key(settings.genesis_header(Hash256([0; 32])));
        assert_eq!(
            hex::encode_upper(header.encode().unwrap()),
            c["genesis"]["value"].as_str().unwrap(),
            "{name}"
        );
        genesis += 1;
    }
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 664);
    assert_eq!((built, boundaries, genesis), (523, 24, 520));
    println!(
        "Node chain: 664 native protocol scenarios; 523 profiles; 24 explicit raw-input boundaries; 520 native genesis byte comparisons"
    );
}
#[test]
fn resolved_precedence_fixed_networks_and_fresh_fork_state() {
    let user=Configuration::from_value(json!({"fork_management":{"network_id":"private"},"chain":{"consensus":{"0":{"type":"pow_cuckoo"}},"hard_forks":{"1":0,"6":3}}})).unwrap();
    let mut ctx = context();
    ctx.set(
        "aecore".into(),
        "consensus".into(),
        json!({"0":{"type":"hyperchain","config":{"genesis_start_time":999}}}),
    )
    .unwrap();
    ctx.set("aecore".into(), "hard_forks".into(), json!({"7":0}))
        .unwrap();
    let s = Settings::resolve(&user.resolve(&ctx).unwrap(), None).unwrap();
    assert_eq!(s.consensus().family(), ConsensusType::Pos);
    assert_eq!(s.profile().activations()[1].height, 3);
    assert_eq!(s.genesis_header(Hash256([0; 32])).time, 0); // user-only HC getter
    // Invalid application expansion is not evaluated for fixed network rules.
    ctx.set_global_variables(vec![
        Definition::new("LOOP".into(), Variable::Expand(json!("$LOOP"))).unwrap(),
    ])
    .unwrap();
    ctx.set("aecore".into(), "consensus".into(), json!("$LOOP"))
        .unwrap();
    ctx.set("aecore".into(), "hard_forks".into(), json!("$LOOP"))
        .unwrap();
    for network in [b"ae_mainnet".as_slice(), b"ae_uat"] {
        let s = Settings::resolve(&user.resolve(&ctx).unwrap(), Some(network)).unwrap();
        assert_eq!(s.consensus().genesis().kind(), Kind::PowCuckoo);
        assert_eq!(s.profile().activations().len(), 6);
    }
    assert!(Settings::resolve(&user.resolve(&ctx).unwrap(), None).is_err());
    ctx.remove("aecore", "consensus");
    ctx.remove("aecore", "hard_forks");
    let fork = json!({"enabled":true,"signalling_start_height":5,"signalling_end_height":10,"signalling_block_count":4,"info_field":17,"version":7});
    let enabled =
        Configuration::from_value(json!({"fork_management":{"network_id":"private","fork":fork}}))
            .unwrap();
    let old = Settings::resolve(&enabled.resolve(&ctx).unwrap(), None).unwrap();
    assert!(old.profile().community_fork().is_some());
    let fresh = Settings::resolve(&user.resolve(&ctx).unwrap(), None).unwrap();
    assert!(fresh.profile().community_fork().is_none());
    assert!(old.profile().community_fork().is_some());
    let development = Settings::resolve(
        &Configuration::empty().resolve(&ctx).unwrap(),
        Some(b"ae_dev"),
    )
    .unwrap();
    assert_eq!(development.consensus().genesis().kind(), Kind::OnDemand);
    assert_eq!(development.genesis_header(Hash256([0; 32])).target, 1338);
}
#[test]
fn finite_boundaries_redaction_and_hyperchain_adapter() {
    assert_eq!(
        Schedule::select(b"private", Some(&json!({"x":{"type":"pow_cuckoo"}}))),
        Err(consensus::Error::Height)
    );
    let huge: serde_json::Map<String, Value> = (0..1025)
        .map(|n| (n.to_string(), json!({"type":"pow_cuckoo"})))
        .collect();
    assert_eq!(
        Schedule::select(b"private", Some(&Value::Object(huge))),
        Err(consensus::Error::Limit)
    );
    let raw = json!({"0":{"type":"hyperchain","config":{"password":"do-not-log","election_contract":"ct_1111111111111111111111111111111237x6p1","parent_chain":{}}}});
    let schedule = Schedule::select(b"private", Some(&raw))
        .unwrap()
        .check()
        .unwrap();
    assert!(!format!("{schedule:?}").contains("do-not-log"));
    assert_eq!(schedule.genesis().hyperchain().unwrap().election[31], 9);
    assert!(matches!(
        Schedule::select(b"private", None)
            .unwrap()
            .check()
            .unwrap()
            .genesis()
            .hyperchain(),
        Err(consensus::Error::Kind)
    ));
    let ctx = context();
    let cfg=Configuration::from_value(json!({"chain":{"hard_forks":{"7":0},"consensus":{"0":{"type":"hyperchain","config":{"genesis_start_time":18446744073709551616u128}}}}})).unwrap();
    assert!(matches!(
        Settings::resolve(&cfg.resolve(&ctx).unwrap(), Some(b"private")),
        Err(ae_node::configuration::chain::Error::GenesisTime)
    ));
    assert_eq!(
        Protocols::select(&vec![0; 65537], None),
        Err(protocols::Error::Limit)
    );
}

fn consensus_aliases() -> Value {
    serde_json::from_str(include_str!("fixtures/erlang_consensus_aliases.json")).unwrap()
}

fn consensus_family(row: &Value) -> ConsensusType {
    match row["family"].as_str().unwrap() {
        "pos" => ConsensusType::Pos,
        "pow" => ConsensusType::Pow,
        _ => panic!("fixture family"),
    }
}

#[test]
fn original_consensus_aliases_fold_before_numeric_height_normalization() {
    // OTP switches binary map traversal at 33 raw keys, even if the
    // resulting integer schedule has 32 or fewer distinct heights.
    let fixture = consensus_aliases();
    let cfg = Configuration::from_value(json!({"chain":{"consensus":fixture["user"]}})).unwrap();
    let mut ctx = context();
    let cases = fixture["aliases"].as_array().unwrap();
    assert_eq!(cases.len(), 20);
    for row in cases {
        let count = row["count"].as_u64().unwrap();
        let mut input = serde_json::Map::new();
        for n in 0..count {
            input.insert(
                n.to_string(),
                json!({"type":"pow_cuckoo","config":{"key":n.to_string()}}),
            );
        }
        for (key, value) in row["patch"].as_object().unwrap() {
            input.insert(key.clone(), json!({"type":value,"config":{"key":key}}));
        }
        assert_eq!(input.len() as u64, row["raw"].as_u64().unwrap());
        let input = Value::Object(input);
        ctx.set("aecore".into(), "consensus".into(), input.clone())
            .unwrap();
        let resolved = cfg.resolve(&ctx).unwrap();
        let schedule = resolved.consensus(b"private").unwrap();
        assert_eq!(
            schedule,
            Schedule::select(b"private", Some(&input)).unwrap()
        );
        assert_eq!(schedule.family(), consensus_family(row), "{row}");
        assert_eq!(schedule.entries().len() as u64, count);
        let winner = row["winner"].as_str().unwrap();
        let at = winner.parse::<u64>().unwrap();
        for (index, (height, spec)) in schedule.entries().iter().enumerate() {
            assert_eq!(*height, BigInt::from(index));
            let key = if index as u64 == at {
                winner.to_owned()
            } else {
                index.to_string()
            };
            let value = &input[&key];
            assert_eq!(*spec.config(), value["config"], "{row}");
            let expected = if value["type"] == "invalid" {
                Kind::Unknown
            } else {
                kind(&value["type"])
            };
            assert_eq!(spec.kind(), expected, "{row}");
            assert_eq!(schedule.at(height).unwrap(), spec);
        }
        let checked = schedule.check();
        match row["check"].as_str().unwrap() {
            "ok" => assert!(checked.is_ok(), "{row}"),
            "cannot_turn_off_consensus" => {
                assert_eq!(checked, Err(consensus::Error::CannotDisable), "{row}")
            }
            "unknown_consensus" => assert_eq!(checked, Err(consensus::Error::Unknown), "{row}"),
            _ => panic!("fixture check"),
        }
    }
}

#[test]
fn original_consensus_family_refreshes_with_each_application_snapshot() {
    // set_consensus/0 updates both the schedule and the cached genesis
    // family. Rust retains earlier owners and resolves a fresh one per input.
    let fixture = consensus_aliases();
    let cfg = Configuration::from_value(json!({"chain":{"consensus":fixture["user"]}})).unwrap();
    let mut ctx = context();
    let rows = fixture["snapshots"].as_array().unwrap();
    assert_eq!(rows.len(), 9);
    let mut owners = Vec::new();
    for row in rows {
        if row["application"].is_null() {
            ctx.remove("aecore", "consensus");
        } else {
            ctx.set(
                "aecore".into(),
                "consensus".into(),
                row["application"].clone(),
            )
            .unwrap();
        }
        let network = row["network"].as_str().unwrap().as_bytes();
        let resolve = || Settings::resolve(&cfg.resolve(&ctx).unwrap(), Some(network)).unwrap();
        let current = resolve();
        assert_eq!(current, resolve());
        owners.push(current);
    }
    for (owner, row) in owners.iter().zip(rows) {
        let schedule = owner.consensus();
        assert_eq!(schedule.family(), consensus_family(row), "{row}");
        let expected = row["schedule"].as_array().unwrap();
        assert_eq!(schedule.entries().len(), expected.len());
        assert_eq!(schedule.genesis(), schedule.at(&0.into()));
        for ((at, spec), entry) in schedule.entries().iter().zip(expected) {
            assert_eq!(*at, int(&entry[0]));
            assert_eq!(spec.kind().module(), entry[1].as_str().unwrap());
            assert_eq!(*spec.config(), entry[2]);
        }
        for h in 0..=100u64 {
            let entry = expected
                .iter()
                .rev()
                .find(|e| e[0].as_u64().unwrap() <= h)
                .unwrap();
            let active = schedule.at(&h.into());
            assert_eq!(active.kind().module(), entry[1].as_str().unwrap());
            assert_eq!(*active.config(), entry[2]);
        }
    }
}
