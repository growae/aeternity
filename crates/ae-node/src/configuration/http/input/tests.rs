use super::*;
use crate::configuration::{
    Configuration,
    application_input::Environment,
    dry_run::{self, Timeout},
    http::{self, cache::Policy},
    resolution::Directories,
};
use ae_execution::dry_run::Profile;

fn context(settings: &[(&str, &str)]) -> Context {
    let mut environment = Environment::default();
    for (key, value) in settings {
        environment = environment
            .with_arguments("aehttp", &[vec![(*key).into(), (*value).into()]])
            .unwrap();
    }
    let mut context = Context::new(Directories {
        home: "/http-scalar-fixture".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    context.set_operator_environment(Arc::new(environment));
    context
}

#[test]
fn captured_http_scalar_fields_keep_user_embedding_capture_and_default_precedence() {
    let empty = Configuration::empty();
    let mut captured = context(&[
        (
            "internal",
            "[{debug_endpoints,true},{debug_endpoints,false}]",
        ),
        ("external", "[{gas_limit,71}]"),
        (
            "gas_price",
            "[{min_relay_gas_price,73},{reporting_utilization_override,79}]",
        ),
        (
            "dry_run",
            "[{timeout_ms,83},{replay_timeout_ms,89},{max_heap_words,97},{store_read_gas_metering,false}]",
        ),
        (
            "cache",
            "[{enabled,true},{aged_blocks_time,101},{aged_blocks_cache_time,103}]",
        ),
    ]);
    let fields = [
        Field::Debug,
        Field::GasLimit,
        Field::Price,
        Field::Utilization,
        Field::Timeout,
        Field::ReplayTimeout,
        Field::Heap,
        Field::Metering,
        Field::CacheEnabled,
        Field::CacheAge,
        Field::CacheTime,
    ];
    let values = [
        json!(true),
        json!(71),
        json!(73),
        json!(79),
        json!(83),
        json!(89),
        json!(97),
        json!(false),
        json!(true),
        json!(101),
        json!(103),
    ];
    for (field, value) in fields.into_iter().zip(values) {
        let resolved = empty.resolve(&captured).unwrap();
        let input = Input::select(&resolved, field);
        assert!(input.captured());
        assert_eq!(input.json().unwrap(), value);
        assert_eq!(
            resolved
                .find(
                    &[],
                    &[Strategy::ApplicationPath {
                        app: "aehttp",
                        path: field.application()
                    }]
                )
                .unwrap(),
            Some(value)
        );
    }
    captured
        .set(
            "aehttp".into(),
            "external".into(),
            json!([["gas_limit", 107]]),
        )
        .unwrap();
    assert_eq!(
        http::external_dry_run_gas_limit(&empty.resolve(&captured).unwrap()).unwrap(),
        json!(107)
    );
    let user = Configuration::from_value(json!({"http":{"external":{"gas_limit":109}}})).unwrap();
    assert_eq!(
        http::external_dry_run_gas_limit(&user.resolve(&captured).unwrap()).unwrap(),
        json!(109)
    );
    captured
        .set("aehttp".into(), "external".into(), json!([]))
        .unwrap();
    assert_eq!(
        http::external_dry_run_gas_limit(&empty.resolve(&captured).unwrap()).unwrap(),
        json!(6_000_000)
    );
    let missing = context(&[]);
    for field in fields {
        assert_eq!(
            Input::select(&empty.resolve(&missing).unwrap(), field)
                .json()
                .unwrap(),
            field.fallback()
        );
    }
    for top in ["[]", "#{gas_limit => 17}", "[{<<\"gas_limit\">>,19}]"] {
        let captured = context(&[("external", top)]);
        assert_eq!(
            http::external_dry_run_gas_limit(&empty.resolve(&captured).unwrap()).unwrap(),
            json!(6_000_000)
        );
    }
    let captured = context(&[("external", "[{gas_limit,23}|tail]")]);
    assert_eq!(
        http::external_dry_run_gas_limit(&empty.resolve(&captured).unwrap()).unwrap(),
        json!(23)
    );
    let captured = context(&[("external", "[{unrelated,23}|tail]")]);
    assert!(http::external_dry_run_gas_limit(&empty.resolve(&captured).unwrap()).is_err());
}

#[test]
fn captured_http_boolean_atoms_are_distinct_from_binary_and_compound_values() {
    let empty = Configuration::empty();
    for value in [
        "true",
        "false",
        "<<\"true\">>",
        "undefined",
        "[]",
        "#{enabled => true}",
    ] {
        let text = format!("[{{debug_endpoints,{value}}}]");
        let captured = context(&[("internal", &text)]);
        let result = http::internal_debug_endpoints(&empty.resolve(&captured).unwrap());
        match value {
            "true" => assert_eq!(result, Ok(true)),
            "false" => assert_eq!(result, Ok(false)),
            _ => assert_eq!(result, Err(Error::Field("debug_endpoints"))),
        }
        let user = Configuration::from_value(json!({"http":{"internal":{"debug_endpoints":true}}}))
            .unwrap();
        assert!(http::internal_debug_endpoints(&user.resolve(&captured).unwrap()).unwrap());
    }
}

#[test]
fn captured_reporting_preserves_guard_fallthrough_and_lazy_leaf_selection() {
    let empty = Configuration::empty();
    for price in [
        "0",
        "-1",
        "17.0",
        "<<\"17\">>",
        "undefined",
        "[]",
        "{arbitrary,17}",
        "#{x => 17}",
    ] {
        let text = format!("[{{min_relay_gas_price,{price}}},{{reporting_utilization_override}}]");
        let captured = context(&[("gas_price", &text)]);
        let resolved = empty.resolve(&captured).unwrap();
        assert_eq!(http::reporting_floor(&resolved).unwrap(), None, "{price}");
        assert_eq!(
            http::GasReporting::resolve(&resolved).unwrap(),
            http::GasReporting::default()
        );
    }
    let huge = "184467440737095516170";
    for (util, expected) in [
        ("0", 0),
        ("100", 100),
        ("71", 71),
        ("101", 0),
        ("-1", 0),
        ("71.0", 0),
        ("true", 0),
        ("<<\"71\">>", 0),
        ("{}", 0),
    ] {
        let text =
            format!("[{{min_relay_gas_price,{huge}}},{{reporting_utilization_override,{util}}}]");
        let captured = context(&[("gas_price", &text)]);
        let resolved = empty.resolve(&captured).unwrap();
        assert_eq!(
            http::GasReporting::resolve(&resolved).unwrap(),
            http::GasReporting {
                price: Some(huge.parse().unwrap()),
                utilization: expected
            }
        );
        assert!(http::reporting_floor(&resolved).unwrap().is_some());
    }
    let captured = context(&[(
        "gas_price",
        "[{min_relay_gas_price,17},{reporting_utilization_override}]",
    )]);
    let resolved = empty.resolve(&captured).unwrap();
    assert!(http::reporting_floor(&resolved).unwrap().is_some());
    assert!(http::GasReporting::resolve(&resolved).is_err());
    // setup expansion precedes selection of any leaf and visits siblings.
    let captured = context(&[(
        "gas_price",
        "[{min_relay_gas_price,0},{unused,{'$value',\"$env(gas_price)\"}}]",
    )]);
    assert!(http::reporting_floor(&empty.resolve(&captured).unwrap()).is_err());
}

#[test]
fn captured_dry_run_timeout_profiles_keep_infinity_zero_and_unused_read_timing() {
    let empty = Configuration::empty();
    let captured = context(&[("dry_run", "[{timeout_ms,infinity},{replay_timeout_ms}]")]);
    let resolved = empty.resolve(&captured).unwrap();
    assert_eq!(
        dry_run::timeout(&resolved, Profile::Public, None).unwrap(),
        Timeout::Unbounded
    );
    assert!(dry_run::timeout(&resolved, Profile::Replay, None).is_err());
    assert_eq!(
        dry_run::timeout(&resolved, Profile::Internal, None).unwrap(),
        Timeout::Unbounded
    );
    assert_eq!(
        dry_run::timeout(&resolved, Profile::Public, Some(&json!(0))).unwrap(),
        Timeout::Milliseconds(json!(0))
    );
    for value in ["0", "infinity", "<<\"infinity\">>", "-1", "17.0", "17"] {
        let text = format!("[{{timeout_ms,{value}}},{{replay_timeout_ms,{value}}}]");
        let captured = context(&[("dry_run", &text)]);
        for profile in [Profile::Public, Profile::Replay] {
            let timeout =
                dry_run::timeout(&empty.resolve(&captured).unwrap(), profile, None).unwrap();
            if matches!(value, "0" | "infinity") {
                assert_eq!(timeout, Timeout::Unbounded);
            } else {
                assert!(matches!(timeout, Timeout::Milliseconds(_)));
            }
            assert_eq!(
                timeout.runtime().is_ok(),
                matches!(value, "0" | "infinity" | "17")
            );
        }
    }
}

#[test]
fn captured_heap_guard_and_metering_use_their_separate_native_domains() {
    use crate::dry_run_worker::pipeline::configuration::Settings;
    let empty = Configuration::empty();
    for value in [
        "0",
        "-1",
        "17.0",
        "undefined",
        "[]",
        "<<255>>",
        "#{x => 17}",
    ] {
        let text = format!("[{{max_heap_words,{value}}},{{store_read_gas_metering,false}}]");
        let settings =
            Settings::capture(&empty, Arc::new(context(&[("dry_run", &text)])), 8).unwrap();
        assert_eq!(settings.heap().unwrap(), None, "{value}");
        assert!(!settings.metering().unwrap());
    }
    let captured = context(&[(
        "dry_run",
        "[{max_heap_words,17},{store_read_gas_metering,true}]",
    )]);
    let settings = Settings::capture(&empty, Arc::new(captured), 8).unwrap();
    assert_eq!(settings.heap().unwrap(), Some(136));
    assert!(settings.metering().unwrap());
    let captured = context(&[(
        "dry_run",
        "[{max_heap_words,184467440737095516170},{store_read_gas_metering,<<\"false\">>}]",
    )]);
    let settings = Settings::capture(&empty, Arc::new(captured), 8).unwrap();
    assert!(settings.heap().is_err());
    assert!(settings.metering().is_err());
}

#[test]
fn captured_cache_comparison_keeps_float_and_term_order_without_json_coercion() {
    let empty = Configuration::empty();
    for (value, below, above) in [
        ("2.5", 2i64, 3i64),
        ("-2.5", -3, -2),
        ("2", 2, 3),
        ("0.0", 0, 1),
        ("-0.0", 0, 1),
        ("9007199254740992.0", 9007199254740992, 9007199254740993),
    ] {
        let text = format!(
            "[{{enabled,true}},{{aged_blocks_time,{value}}},{{aged_blocks_cache_time,-7}}]"
        );
        let captured = context(&[("cache", &text)]);
        let policy = Policy::resolve(&empty.resolve(&captured).unwrap());
        assert!(policy.enabled().unwrap());
        assert!(!policy.is_aged(&below.into()).unwrap());
        assert!(policy.is_aged(&above.into()).unwrap());
        assert_eq!(policy.aged_cache_time().unwrap(), (-7).into());
    }
    for value in ["undefined", "[]", "<<255>>", "{x,2}", "#{x => 2}"] {
        let text =
            format!("[{{enabled,true}},{{aged_blocks_time,{value}}},{{aged_blocks_cache_time}}]");
        let captured = context(&[("cache", &text)]);
        let policy = Policy::resolve(&empty.resolve(&captured).unwrap());
        assert!(!policy.is_aged(&BigInt::from(i64::MAX)).unwrap());
        assert!(policy.aged_cache_time().is_err());
    }
    let captured = context(&[(
        "cache",
        "[{enabled,false},{aged_blocks_time},{aged_blocks_cache_time}]",
    )]);
    let policy = Policy::resolve(&empty.resolve(&captured).unwrap());
    assert!(!policy.enabled().unwrap());
    assert!(policy.is_aged(&0.into()).is_err());
    let unrelated =
        Configuration::from_value(json!({"http":{"endpoints":{"debug":true}}})).unwrap();
    assert_eq!(
        policy
            .reflect(unrelated.clone(), &captured)
            .unwrap()
            .user_map(),
        unrelated.user_map(),
        "an unused age error must not fail unrelated publication"
    );
}

#[test]
fn captured_cache_reflection_preserves_raw_origin_and_requires_coherent_context() {
    let empty = Configuration::empty();
    let one = context(&[
        ("value", "-7"),
        (
            "cache",
            "[{enabled,true},{aged_blocks_time,-1},{aged_blocks_cache_time,{'$value',\"$env(value)\"}}]",
        ),
    ]);
    let two = context(&[(
        "cache",
        "[{enabled,true},{aged_blocks_time,-1},{aged_blocks_cache_time,-7}]",
    )]);
    let first = Policy::resolve(&empty.resolve(&one).unwrap());
    let second = Policy::resolve(&empty.resolve(&two).unwrap());
    assert_eq!(
        first.aged_cache_time().unwrap(),
        second.aged_cache_time().unwrap()
    );
    assert_ne!(
        first, second,
        "expanded equality must not erase captured origin"
    );
    assert_eq!(
        first.reflect(empty.clone(), &one).unwrap().user_map(),
        empty.user_map()
    );
    assert!(first.reflect(empty.clone(), &two).is_err());
    let user = Configuration::from_value(json!({"http":{"cache":{"aged_blocks_cache_time":-11}}}))
        .unwrap();
    let current = Policy::resolve(&user.resolve(&one).unwrap());
    let same = Policy::file_changes(&first, &first, &current);
    assert_eq!(same.aged_cache_time().unwrap(), (-11).into());
    assert_eq!(
        same.reflect(empty.clone(), &one).unwrap().user_map()["http"]["cache"]["aged_blocks_cache_time"],
        -11
    );
    let changed = Policy::file_changes(&first, &second, &current);
    assert_eq!(changed, second);
    assert!(changed.reflect(empty, &one).is_err());
}
