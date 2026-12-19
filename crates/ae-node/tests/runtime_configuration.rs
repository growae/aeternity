use ae_node::{
    configuration::{
        Configuration,
        resolution::{Context, Directories},
        runtime::{Core, Error},
    },
    runtime::{self, Settings},
};
use ae_storage::pool::worker::{CacheConfigurationError, GossipCache, LifecycleError};
use ae_types::{Hash256, Unsigned};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};

fn context() -> Context {
    Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap()
}
fn core(value: Value) -> Core {
    Configuration::from_value(value)
        .unwrap()
        .resolve(&context())
        .map(|r| Core::resolve(&r, Path::new("/startup")).unwrap())
        .unwrap()
}
#[test]
fn native_pool_configuration_reads_follow_silent_patches_and_application_fallbacks() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/erlang_pool_configuration.json")).unwrap();
    let mut compared = 0;
    for case in fixture["scenarios"].as_array().unwrap() {
        let mut ctx = context();
        for (key, value) in case["environment"].as_object().unwrap() {
            ctx.set("aecore".into(), key.clone(), value.clone())
                .unwrap();
        }
        for row in std::iter::once(&case["initial"])
            .chain(case["rows"].as_array().unwrap().iter().map(|r| &r["state"]))
        {
            let configuration = Configuration::from_value(row["cache"].clone()).unwrap();
            let resolved = configuration.resolve(&ctx).unwrap();
            let p = ae_node::configuration::runtime::pool_policy(&resolved);
            let p = p.unwrap();
            for (got, key) in [
                (&p.tx_ttl, "tx_ttl"),
                (&p.future_nonce_ttl, "future_nonce_ttl"),
                (&p.nonce_baseline, "nonce_baseline"),
                (&p.nonce_offset, "nonce_offset"),
                (&p.invalid_tx_ttl, "invalid_tx_ttl"),
            ] {
                assert_eq!(got.to_string(), row[key].to_string());
            }
            assert_eq!(p.allow_reentry, row["allow_reentry"].as_bool().unwrap());
            for (got, key) in [
                (&p.minimum_miner_gas_price, "minimum_miner_gas_price"),
                (&p.maximum_auth_gas, "maximum_auth_gas"),
            ] {
                assert_eq!(
                    got,
                    &Unsigned::from_decimal(row[key].as_number().unwrap().as_str()).unwrap()
                );
            }
            assert_eq!(
                json!([
                    p.tx_ttl.to_string().parse::<serde_json::Number>().unwrap(),
                    p.tx_ttl
                        .min(p.future_nonce_ttl.max(0.into()))
                        .to_string()
                        .parse::<serde_json::Number>()
                        .unwrap()
                ]),
                row["effective_ttls"]
            );
            // Native failure thresholds are separately cached after first read;
            // a generic config patch does not reload that ETS-owned snapshot.
            assert_eq!(row["failure_enabled"], true);
            assert_eq!(row["failure_fallback"], case["initial"]["failure_fallback"]);
            compared += 1;
        }
    }
    assert_eq!(compared, 16);
}
#[test]
fn original_core_consumer_defaults_precedence_merges_and_tree_expansion() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/erlang_core_runtime_config.json")).unwrap();
    let mut comparisons = 0;
    let mut schema_boundaries = 0;
    for c in fixture["cases"].as_array().unwrap() {
        let name = c["name"].as_str().unwrap();
        let mut ctx = context();
        for (key, value) in c["application"].as_object().unwrap() {
            ctx.set("aecore".into(), key.clone(), value.clone())
                .unwrap();
        }
        // The reference captures consumer lookup after cache_config, not
        // file validation. The real schema forbids zero mining gas settings.
        if name == "zero-policies" {
            assert!(matches!(
                Configuration::from_value(c["user"].clone()),
                Err(ae_node::configuration::Error::Schema { .. })
            ));
            schema_boundaries += 1;
            continue;
        }
        let user = Configuration::from_value(c["user"].clone()).unwrap();
        let resolved = user.resolve(&ctx).unwrap();
        let got = Core::resolve(&resolved, Path::new("/startup"));
        let got = got.unwrap_or_else(|e| panic!("{name}: {e:?}"));
        let want = &c["result"];
        let p = got.pool();
        let q = &want["policy"];
        assert_eq!(
            p.tx_ttl,
            q["tx_ttl"]
                .to_string()
                .parse::<num_bigint::BigInt>()
                .unwrap(),
            "{name}"
        );
        assert_eq!(
            p.invalid_tx_ttl,
            q["invalid_tx_ttl"]
                .to_string()
                .parse::<num_bigint::BigInt>()
                .unwrap(),
            "{name}"
        );
        assert_eq!(
            p.future_nonce_ttl,
            q["future_nonce_tx_ttl"]
                .to_string()
                .parse::<num_bigint::BigInt>()
                .unwrap(),
            "{name}"
        );
        assert_eq!(
            p.allow_reentry,
            q["allow_reentry"].as_bool().unwrap(),
            "{name}"
        );
        for (actual, key) in [
            (&p.minimum_miner_gas_price, "minimum_miner_gas_price"),
            (&p.maximum_auth_gas, "maximum_auth_fun_gas"),
        ] {
            assert_eq!(
                actual,
                &Unsigned::from_decimal(q[key].as_number().unwrap().as_str()).unwrap(),
                "{name}/{key}"
            );
        }
        for (value, key) in [
            (&p.nonce_baseline, "nonce_baseline"),
            (&p.nonce_offset, "nonce_offset"),
        ] {
            assert_eq!(value.to_string(), q[key].to_string(), "{name}/{key}");
        }
        let failures = got.failures();
        let mut expected = want["failures"].as_object().unwrap().clone();
        assert_eq!(
            json!(failures.enabled),
            expected.remove("enabled").unwrap(),
            "{name}"
        );
        assert_eq!(
            thresholds(&failures.common),
            expected.remove("common").unwrap(),
            "{name}"
        );
        assert_eq!(
            Value::Object(
                failures
                    .transactions
                    .iter()
                    .map(|(k, v)| (k.clone(), thresholds(v)))
                    .collect()
            ),
            Value::Object(expected),
            "{name}"
        );
        assert_eq!(
            got.cache_size().unwrap().to_string(),
            want["cache_size"].to_string(),
            "{name}"
        );
        let gc = got.garbage_collection();
        let q = &want["gc"];
        assert_eq!(gc.enabled, q["enabled"].as_bool().unwrap());
        assert_eq!(gc.history, q["history"].as_u64().unwrap());
        assert_eq!(gc.minimum_height, q["minimum_height"].as_u64().unwrap());
        assert_eq!(gc.during_sync, q["during_sync"].as_bool().unwrap());
        for (i, tree) in [
            "accounts",
            "calls",
            "channels",
            "contracts",
            "ns",
            "oracles",
            "ns_cache",
            "oracles_cache",
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                gc.trees.contains(i),
                q["trees"].as_array().unwrap().contains(&json!(tree)),
                "{name}/{tree}"
            );
        }
        comparisons += 1;
    }
    assert_eq!((comparisons, schema_boundaries), (44, 1));
    println!(
        "Core configuration: 43 native policy/merge/GC comparisons, one typed-owner boundary and one schema rejection"
    );
}
#[test]
fn resilience_schema_rules_and_key_paths_use_explicit_startup_context() {
    let mut ctx = context();
    ctx.set(
        "aecore".into(),
        "sync_allowed_height_from_top".into(),
        json!(77),
    )
    .unwrap();
    ctx.set(
        "aecore".into(),
        "resist_forks_from_start".into(),
        json!(true),
    )
    .unwrap();
    ctx.set(
        "aecore".into(),
        "keys_dir".into(),
        json!("$DATA_DIR/peer-keys"),
    )
    .unwrap();
    ctx.set(
        "aecore".into(),
        "peer_password".into(),
        json!("private-test-value"),
    )
    .unwrap();
    let user = Configuration::empty();
    let resolved = user.resolve(&ctx).unwrap();
    let got = Core::resolve(&resolved, Path::new("/original/startup")).unwrap();
    assert_eq!(got.resilience().depth, 20);
    assert!(!got.resilience().from_start);
    assert_eq!(
        got.keys().directory,
        Path::new("/original/startup/data/peer-keys")
    );
    assert!(!format!("{got:?}").contains("private-test-value"));
    assert!(matches!(
        Core::resolve(&resolved, Path::new("relative")),
        Err(Error::WorkingDirectory)
    ));
    for depth in [-10, 0, 37] {
        let c = core(
            json!({"sync":{"sync_allowed_height_from_top":depth,"resist_forks_from_start":true},"keys":{"dir":"/fixed/keys"}}),
        );
        assert_eq!(c.resilience().depth, depth.max(0) as u64);
        assert!(c.resilience().from_start);
        assert_eq!(c.keys().directory, Path::new("/fixed/keys"));
    }
}
#[test]
fn applying_core_is_atomic_and_keeps_resource_and_consensus_settings() {
    let invalid = Configuration::from_value(json!({"mempool":{"cache_size":0}})).unwrap();
    assert_eq!(
        Core::resolve(&invalid.resolve(&context()).unwrap(), Path::new("/startup"))
            .unwrap()
            .cache_size()
            .unwrap(),
        0.into()
    );
    let core = core(
        json!({"mempool":{"tx_ttl":73,"cache_size":7},"chain":{"garbage_collection":{"history":55}}}),
    );
    let mut cfg = ae_node::pow::Config {
        cache_limit: 0,
        ..Default::default()
    };
    cfg.workers.pool.limits.entries = 123;
    cfg.workers.pool.events = 19;
    cfg.workers.pool.consensus = ae_protocol::ConsensusType::Pos;
    cfg.workers.keys = Some(ae_sync::keys::Config::new("original-keys".into(), vec![]));
    cfg.workers.keys.as_mut().unwrap().requests = 17;
    cfg.workers.gc.as_mut().unwrap().limits.rows = 37;
    let mut s = Settings::Cuckoo(Box::new(runtime::Cuckoo {
        config: cfg,
        clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
    }));
    assert_eq!(
        s.apply_core(&core),
        Err(Error::Cache(ae_mempool::gossip::Error::ResourceLimit))
    );
    let Settings::Cuckoo(v) = &mut s else {
        unreachable!()
    };
    assert_eq!(v.config.workers.pool.policy.tx_ttl, 6720.into());
    assert_eq!(
        v.config.workers.keys.as_ref().unwrap().directory,
        Path::new("original-keys")
    );
    v.config.cache_limit = 10;
    s.apply_core(&core).unwrap();
    let Settings::Cuckoo(v) = s else {
        unreachable!()
    };
    assert_eq!(
        *v.config.cache_source.as_ref().unwrap().capacity().unwrap(),
        7.into()
    );
    assert_eq!(v.config.workers.pool.policy.tx_ttl, 73.into());
    assert_eq!(v.config.workers.pool.limits.entries, 123);
    assert_eq!(v.config.workers.pool.events, 19);
    assert_eq!(
        v.config.workers.pool.consensus,
        ae_protocol::ConsensusType::Pos
    );
    assert_eq!(v.config.workers.keys.as_ref().unwrap().requests, 17);
    assert_eq!(v.config.workers.gc.unwrap().limits.rows, 37);
    assert_eq!(v.config.workers.resilience.unwrap().initial.depth, 20);
    assert_eq!(v.config.connections.sync.resilience.depth, 20);
}
#[test]
fn idle_cache_configuration_keeps_binding_hard_limit_and_incarnation_rules() {
    let (cache, mut control) = GossipCache::managed(3, 5).unwrap();
    let retained = cache.clone();
    control.configure_idle(2).unwrap();
    assert!(control.uses_cache(&retained));
    assert_eq!(
        control.configure_idle(6),
        Err(CacheConfigurationError::Capacity(
            ae_mempool::gossip::Error::ResourceLimit
        ))
    );
    let owner = control.start().unwrap();
    let a = Hash256([1; 32]);
    let b = Hash256([2; 32]);
    let c = Hash256([3; 32]);
    assert!(!cache.check(a));
    assert!(retained.check(a));
    assert_eq!(
        control.configure_idle(4),
        Err(CacheConfigurationError::Lifecycle(
            LifecycleError::AlreadyRunning
        ))
    );
    assert!(cache.check(a));
    assert!(!cache.check(b));
    assert!(!cache.check(c));
    assert!(!cache.check(a));
    drop(owner);
    control.configure_idle(1).unwrap();
    let next = control.start().unwrap();
    assert!(!retained.check(a));
    assert!(!retained.check(b));
    assert!(!retained.check(a));
    drop(next);
    control.shutdown();
    assert_eq!(
        control.configure_idle(1),
        Err(CacheConfigurationError::Lifecycle(LifecycleError::Closed))
    );
}

fn thresholds(
    values: &std::collections::BTreeMap<String, ae_mempool::pool::FailureThreshold>,
) -> Value {
    Value::Object(
        values
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    serde_json::from_str(&v.as_integer().unwrap().to_string()).unwrap(),
                )
            })
            .collect(),
    )
}

#[test]
fn signed_failure_thresholds_match_native_merging_and_transaction_eviction() {
    use ae_mempool::pool::{Location, Pool};
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/erlang_pool_failures.json")).unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 27);
    for row in rows {
        let settings = core(json!({"mempool":{"tx_failures":{
            "enabled":row["enabled"],
            "common":{"fallback":91,"custom":row["threshold"],"invalid_name":row["threshold"]},
            "spend_tx":row["specific"]
        }}}));
        let limit = settings
            .failures()
            .limit("spend_tx", row["reason"].as_str().unwrap());
        assert_eq!(
            limit
                .and_then(ae_mempool::pool::FailureThreshold::as_integer)
                .map(ToString::to_string),
            (!row["limit"].is_null()).then(|| row["limit"].to_string())
        );
        let mut spend = ae_tx::Spend::new(
            ae_types::AccountPublicKey([1; 32]),
            ae_types::Id::new(ae_types::IdTag::Account, [2; 32]),
        )
        .unwrap();
        spend.set_nonce(1.into());
        spend.set_fee(1_000_000_000_000u64.into());
        let tx = Arc::new(ae_tx::SignedTransaction::new(
            ae_tx::Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
            vec![],
        ));
        let mut pool = Pool::new(settings.pool().clone(), Default::default(), 0);
        pool.force_push(tx.clone(), Default::default()).unwrap();
        let count = row["count"].as_u64().unwrap();
        for _ in 1..count {
            assert!(!pool.record_failure(tx.hash(), None).unwrap());
        }
        let removed = pool.record_failure(tx.hash(), limit).unwrap();
        assert_eq!(removed, row["removed"].as_bool().unwrap(), "{row}");
        if !removed {
            assert_eq!(
                pool.inspect(tx.hash(), Location::Pool).unwrap().failures,
                count
            );
        } else {
            assert!(pool.is_empty());
            assert_eq!(pool.retained_record_bytes(), 0);
        }
    }
    // The node's bounded configuration parser accepts its maximum integer
    // magnitude without narrowing the failure policy to a machine integer.
    for sign in ["", "-"] {
        let decimal = format!("{sign}{}", "9".repeat(4096 - sign.len()));
        let value: Value = serde_json::from_str(&decimal).unwrap();
        let settings = core(json!({"mempool":{"tx_failures":{"spend_tx":{"fallback":value}}}}));
        assert_eq!(
            settings
                .failures()
                .limit("spend_tx", "unknown")
                .unwrap()
                .as_integer()
                .unwrap()
                .to_string(),
            decimal
        );
    }
}

#[test]
fn configured_signed_nonce_and_custom_failure_values_match_native() {
    let data: Value =
        serde_json::from_str(include_str!("fixtures/erlang_pool_nonce_boundaries.json")).unwrap();
    let mut pairs = std::collections::BTreeSet::new();
    for row in data["rows"].as_array().unwrap() {
        if pairs.insert((row["baseline"].to_string(), row["offset"].to_string())) {
            let settings = core(
                json!({"mempool":{"nonce_baseline":row["baseline"],"nonce_offset":row["offset"]}}),
            );
            assert_eq!(
                settings.pool().nonce_baseline.to_string(),
                row["baseline"].to_string()
            );
            assert_eq!(
                settings.pool().nonce_offset.to_string(),
                row["offset"].to_string()
            );
        }
    }
    assert_eq!(pairs.len(), 10);
    let rows = data["thresholds"].as_array().unwrap();
    assert_eq!(rows.len(), 304);
    for row in rows {
        let failure = if row["specific"] == true {
            json!({"common":{"custom":-1},"spend_tx":{"custom":row["value"]}})
        } else {
            json!({"common":{"custom":row["value"]}})
        };
        let settings = core(json!({"mempool":{"tx_failures":failure}}));
        let threshold = settings.failures().limit("spend_tx", "custom").unwrap();
        assert_eq!(
            threshold.as_float().map(|f| f.to_bits()),
            row["float_bits"]
                .as_str()
                .map(|s| u64::from_str_radix(s, 16).unwrap()),
            "{row}"
        );
        let count: num_bigint::BigInt = row["count"].to_string().parse().unwrap();
        assert_eq!(
            threshold.reached(&count),
            row["removed"].as_bool().unwrap(),
            "{row}"
        );
    }
    assert!(ae_mempool::pool::FailureThreshold::float(f64::NAN).is_none());
    assert!(ae_mempool::pool::FailureThreshold::float(f64::INFINITY).is_none());
    assert!(ae_mempool::pool::FailureThreshold::float(f64::NEG_INFINITY).is_none());
}

#[path = "runtime_configuration/operator.rs"]
mod operator;

#[test]
fn each_declared_pool_threshold_resolves_for_every_native_transaction_kind() {
    use ae_mempool::pool::FailureThreshold;
    let expected: Value =
        serde_json::from_str(include_str!("fixtures/erlang_pool_thresholds.json")).unwrap();
    let schema: Value =
        serde_json::from_str(include_str!("../src/configuration/schema.json")).unwrap();
    let properties = schema
        .pointer("/properties/mempool/properties/tx_failures/properties")
        .unwrap()
        .as_object()
        .unwrap();
    // Give each setting a distinct value so equal defaults cannot hide a
    // mistaken family, reason or fallback. Match the fixture's sorted order.
    let mut fields = Vec::new();
    for (family, group) in properties {
        if family == "enabled" {
            continue;
        }
        for reason in group["properties"].as_object().unwrap().keys() {
            fields.push((family.as_str(), reason.as_str()));
        }
    }
    fields.sort_unstable();
    assert_eq!(fields.len(), 148);
    let mut overrides = json!({});
    for (i, (family, reason)) in fields.iter().copied().enumerate() {
        overrides[family][reason] = json!(1001 + i);
    }
    let defaults = core(json!({}));
    let configured = core(json!({"mempool":{"tx_failures":overrides}}));
    let disabled = core(json!({"mempool":{"tx_failures":{"enabled":false}}}));
    let kinds = expected["kinds"].as_array().unwrap();
    let reasons = expected["reasons"].as_array().unwrap();
    assert_eq!((kinds.len(), reasons.len()), (28, 57));
    for (i, kind) in kinds.iter().enumerate() {
        let kind = kind.as_str().unwrap();
        for (j, reason) in reasons.iter().enumerate() {
            let reason = reason.as_str().unwrap();
            for (mode, core) in [("defaults", &defaults), ("overrides", &configured)] {
                let want = FailureThreshold::from(expected[mode][i][j].as_u64().unwrap());
                assert_eq!(
                    core.failures().limit(kind, reason),
                    Some(&want),
                    "{mode}/{kind}/{reason}"
                );
            }
            assert_eq!(
                disabled.failures().limit(kind, reason),
                None,
                "disabled/{kind}/{reason}"
            );
        }
    }
}
