use super::*;
use crate::configuration::{
    Configuration,
    application_input::Environment,
    http::cache::Policy,
    resolution::{Context, Directories},
};
use ae_codec::headers::HeaderMode;
use ae_consensus::{
    headers,
    target::{MineRate, Target, TargetError},
};
use serde_json::{Value, json};
use std::sync::Arc;

fn captured(settings: &[(&str, &str)]) -> Context {
    let mut environment = Environment::default();
    for (key, value) in settings {
        environment = environment
            .with_arguments("aecore", &[vec![(*key).into(), (*value).into()]])
            .unwrap();
    }
    let mut context = Context::new(Directories {
        home: "/mine-rate-fixture".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    context.set_operator_environment(Arc::new(environment));
    context
}
fn settings(configuration: &Configuration, context: &Context) -> Settings {
    Settings::resolve(&configuration.resolve(context).unwrap(), None).unwrap()
}

#[test]
fn captured_mine_rate_preserves_precedence_expansion_and_chain_identity() {
    let empty = Configuration::empty();
    let genesis = Hash256(
        ae_state::genesis::header(ae_state::genesis::Network::Mainnet)
            .unwrap()
            .common()
            .state_hash,
    );
    let default = settings(&empty, &captured(&[]));
    assert_eq!(
        default.expected_mine_rate().unwrap().json().unwrap(),
        json!(180_000)
    );
    assert_eq!(
        default.retarget_rate().resolved().unwrap(),
        MineRate::default()
    );
    let identity = default.identity(genesis, Hash256::ZERO).unwrap();
    let mut context = captured(&[
        ("rate_value", "47000"),
        ("expected_mine_rate", r#"{'$value',"$env(rate_value)"}"#),
    ]);
    let selected = settings(&empty, &context);
    assert_eq!(
        selected.expected_mine_rate().unwrap().json().unwrap(),
        json!(47_000)
    );
    assert_eq!(
        selected.retarget_rate().resolved().unwrap(),
        MineRate::Integer(47_000.into())
    );
    assert_eq!(selected.identity(genesis, Hash256::ZERO).unwrap(), identity);
    context
        .set("aecore".into(), "expected_mine_rate".into(), json!(61_000))
        .unwrap();
    assert_eq!(
        settings(&empty, &context)
            .expected_mine_rate()
            .unwrap()
            .json()
            .unwrap(),
        json!(61_000)
    );
    let user = Configuration::from_value(json!({"mining":{"expected_mine_rate":73_000}})).unwrap();
    assert_eq!(
        settings(&user, &context)
            .expected_mine_rate()
            .unwrap()
            .json()
            .unwrap(),
        json!(73_000)
    );
    let mut failed = captured(&[(
        "expected_mine_rate",
        r#"{'$value',"$env(expected_mine_rate)"}"#,
    )]);
    let deferred = Settings::resolve(&empty.resolve(&failed).unwrap(), None).unwrap();
    assert!(deferred.expected_mine_rate().is_err());
    assert_eq!(
        deferred.retarget_rate().resolved(),
        Err(TargetError::RateRead)
    );
    assert_eq!(
        settings(&user, &failed)
            .expected_mine_rate()
            .unwrap()
            .json()
            .unwrap(),
        json!(73_000)
    );
    failed
        .set("aecore".into(), "expected_mine_rate".into(), json!(89_000))
        .unwrap();
    assert_eq!(
        settings(&empty, &failed)
            .expected_mine_rate()
            .unwrap()
            .json()
            .unwrap(),
        json!(89_000)
    );
}

#[test]
fn captured_mine_rate_keeps_integer_domain_and_lazy_cache_arithmetic() {
    let empty = Configuration::empty();
    let genesis = Hash256(
        ae_state::genesis::header(ae_state::genesis::Network::Mainnet)
            .unwrap()
            .common()
            .state_hash,
    );
    let identity = settings(&empty, &captured(&[]))
        .identity(genesis, Hash256::ZERO)
        .unwrap();
    for text in [
        "-1999",
        "0",
        "500",
        "1500",
        "1000000000000000000000000000000",
    ] {
        let context = captured(&[("expected_mine_rate", text)]);
        let resolved = empty.resolve(&context).unwrap();
        let selected = Settings::resolve(&resolved, None).unwrap();
        let integer = text.parse::<num_bigint::BigInt>().unwrap();
        assert_eq!(
            selected.retarget_rate().resolved().unwrap(),
            MineRate::Integer(integer.clone())
        );
        assert_eq!(
            selected.expected_mine_rate().unwrap().json().unwrap(),
            serde_json::from_str::<Value>(text).unwrap()
        );
        assert_eq!(selected.identity(genesis, Hash256::ZERO).unwrap(), identity);
        let policy = Policy::resolve(&resolved);
        assert!(!policy.enabled().unwrap());
        assert_eq!(policy.rate(false).unwrap(), integer / 1000);
        assert_eq!(policy.rate(true).unwrap(), 3.into());
    }
    for (term, expected) in [("1.5", json!(1.5)), (r#"<<"rate">>"#, json!("rate"))] {
        let context = captured(&[("expected_mine_rate", term)]);
        let resolved = empty.resolve(&context).unwrap();
        let selected = Settings::resolve(&resolved, None).unwrap();
        assert_eq!(
            selected.expected_mine_rate().unwrap().json().unwrap(),
            expected
        );
        assert_eq!(
            selected.retarget_rate().resolved().unwrap(),
            MineRate::NonInteger
        );
        let policy = Policy::resolve(&resolved);
        assert!(!policy.enabled().unwrap());
        assert_eq!(policy.rate(true).unwrap(), 3.into());
        assert!(policy.rate(false).is_err());
    }
    let failed = captured(&[(
        "expected_mine_rate",
        r#"{'$value',"$env(expected_mine_rate)"}"#,
    )]);
    let policy = Policy::resolve(&empty.resolve(&failed).unwrap());
    assert!(!policy.enabled().unwrap());
    assert_eq!(policy.rate(true).unwrap(), 3.into());
    assert!(policy.rate(false).is_err());
    // Raw terms now survive capture. Only a requested JSON metadata projection
    // rejects them; integer consumers observe a noninteger at their read point.
    for term in ["undefined", "true", "{rate,17}", "[17]", "<<255>>"] {
        let context = captured(&[("expected_mine_rate", term)]);
        let selected = settings(&empty, &context);
        let raw = selected.expected_mine_rate().unwrap();
        assert_eq!(
            raw,
            mine_rate::Value::Native(
                context
                    .operator_environment()
                    .unwrap()
                    .get("aecore", "expected_mine_rate")
                    .unwrap()
                    .clone()
            )
        );
        assert!(raw.json().is_err(), "{term}");
        assert_eq!(
            selected.retarget_rate().resolved().unwrap(),
            MineRate::NonInteger
        );
        let user =
            Configuration::from_value(json!({"mining":{"expected_mine_rate":1234}})).unwrap();
        assert_eq!(
            settings(&user, &context)
                .expected_mine_rate()
                .unwrap()
                .json()
                .unwrap(),
            json!(1234)
        );
    }
}

#[test]
fn captured_invalid_mine_rate_is_unused_until_the_historical_adjustment_boundary() {
    let empty = Configuration::empty();
    let default = settings(&empty, &captured(&[]));
    let mut keys = vec![default.genesis_header(Hash256::ZERO)];
    for height in 1..=19 {
        let previous = Header::Key(keys.last().unwrap().clone()).hash().unwrap();
        let mut key = keys[0].clone();
        key.common.height = height;
        key.common.previous_hash = previous.0;
        key.common.previous_key_hash = previous.0;
        key.time = height * 180_000;
        keys.push(key);
    }
    for term in [
        "0",
        "1.5",
        r#"<<"rate">>"#,
        "undefined",
        "{rate,17}",
        r#"{'$value',"$env(expected_mine_rate)"}"#,
    ] {
        let rate = settings(&empty, &captured(&[("expected_mine_rate", term)])).retarget_rate();
        for height in [1usize, 11, 12, 18, 19] {
            let previous = Header::Key(keys[height - 1].clone());
            let context = headers::Context {
                previous: &previous,
                previous_key: &keys[height - 1],
                recent_keys: &keys[..height],
            };
            let actual = headers::validate_context_with_rate(
                &Header::Key(keys[height].clone()),
                &context,
                &Default::default(),
                &rate,
            );
            assert_eq!(
                actual,
                if height <= 18 {
                    Ok(())
                } else {
                    Err(headers::Error::Target(if term.contains("$env") {
                        TargetError::RateRead
                    } else {
                        TargetError::InvalidRate
                    }))
                },
                "height={height}, rate={term}"
            );
        }
    }
}

fn decode(row: &Value) -> Header {
    Header::decode(
        &hex::decode(row["hex"].as_str().unwrap()).unwrap(),
        HeaderMode::ProofOfWork,
    )
    .unwrap()
}

#[test]
fn captured_mine_rates_reach_saved_mainnet_header_and_native_retarget_expectations() {
    let saved: Value = serde_json::from_str(include_str!(
        "../../../../ae-consensus/tests/fixtures/mainnet_context.json"
    ))
    .unwrap();
    let native: Value = serde_json::from_str(include_str!(
        "../../../../ae-consensus/tests/fixtures/erlang_retarget_rate.json"
    ))
    .unwrap();
    let keys: Vec<_> = saved["keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let Header::Key(key) = decode(row) else {
                panic!("key")
            };
            key
        })
        .collect();
    let previous = decode(&saved["previous"]);
    let context = headers::Context {
        previous: &previous,
        previous_key: &keys[17],
        recent_keys: &keys[..18],
    };
    let candidate = Header::Key(keys[18].clone());
    let configuration = Configuration::empty();
    let mut checked = 0;
    for row in native["rows"].as_array().unwrap().iter().filter(|row| {
        row["input"]["case"] == "mainnet_ceres"
            && row["input"]["order"] == "ascending"
            && row["input"]["rate"].is_number()
    }) {
        let text = row["input"]["rate"].to_string();
        let selected = settings(&configuration, &captured(&[("expected_mine_rate", &text)]));
        let actual = headers::validate_header_with_rate(
            &candidate,
            &NetworkProfile::mainnet(),
            keys[18].time,
            &context,
            &Default::default(),
            &selected.retarget_rate(),
        );
        let expected = if let Some(target) = row["recalculate"]["ok"].as_u64() {
            if target == u64::from(keys[18].target) {
                Ok(())
            } else {
                Err(headers::Error::WrongTarget {
                    actual: Target(keys[18].target),
                    expected: Target(target.try_into().unwrap()),
                })
            }
        } else {
            Err(headers::Error::Target(TargetError::InvalidRate))
        };
        assert_eq!(actual, expected, "captured rate={text}");
        checked += 1;
    }
    assert_eq!(checked, 13);
}

#[test]
fn raw_mine_rate_cache_identity_reflects_only_coherent_sources() {
    let empty = Configuration::empty();
    for term in [
        "undefined",
        "{rate,17}",
        r#"{'$value',"$env(expected_mine_rate)"}"#,
    ] {
        let context = captured(&[("expected_mine_rate", term)]);
        let resolved = empty.resolve(&context).unwrap();
        let selected = Settings::resolve(&resolved, None).unwrap();
        let cloned = selected.clone();
        assert_eq!(selected.retarget_rate(), cloned.retarget_rate());
        let recaptured = Settings::resolve(&resolved, None).unwrap();
        assert_eq!(selected, recaptured);
        assert_ne!(selected.retarget_rate(), recaptured.retarget_rate());
        let policy = Policy::resolve(&resolved);
        assert!(!policy.enabled().unwrap());
        assert_eq!(policy.rate(true).unwrap(), 3.into());
        assert!(policy.rate(false).is_err());
        assert_eq!(
            policy.reflect(empty.clone(), &context).unwrap().user_map(),
            empty.user_map()
        );
        let other = captured(&[("expected_mine_rate", "other")]);
        assert!(policy.reflect(empty.clone(), &other).is_err());
        let changed =
            Configuration::from_value(json!({"http":{"cache":{"enabled":true}}})).unwrap();
        let after = Policy::resolve(&changed.resolve(&context).unwrap());
        let kept = Policy::file_changes(&policy, &after, &policy);
        let reflected = kept.reflect(changed.clone(), &context).unwrap();
        assert_eq!(reflected.user_map(), changed.user_map());
        assert!(
            Policy::resolve(&reflected.resolve(&context).unwrap())
                .rate(false)
                .is_err()
        );
    }
}
