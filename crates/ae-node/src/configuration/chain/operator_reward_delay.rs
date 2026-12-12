use super::*;
use crate::configuration::{
    Configuration,
    application_input::Environment,
    resolution::{Context, Directories},
};
use serde_json::json;
use std::sync::Arc;
fn captured(values: &[(&str, &str)]) -> Context {
    let mut environment = Environment::default();
    for (key, value) in values {
        environment = environment
            .with_arguments("aecore", &[vec![(*key).into(), (*value).into()]])
            .unwrap();
    }
    let mut context = Context::new(Directories {
        home: "/reward-delay-fixture".into(),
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
fn configured_reward_delay_preserves_precedence_expansion_and_retained_settings_identity() {
    let empty = Configuration::empty();
    let default = settings(&empty, &captured(&[]));
    assert_eq!(default.reward_delay(), 180);
    let mut context = captured(&[
        ("delay_value", "2"),
        (
            "beneficiary_reward_delay",
            r#"{'$value',"$env(delay_value)"}"#,
        ),
    ]);
    let two = settings(&empty, &context);
    assert_eq!(two.reward_delay(), 2);
    assert_ne!(two, default);
    let genesis_state = Hash256(
        ae_state::genesis::header(ae_state::genesis::Network::Mainnet)
            .unwrap()
            .common()
            .state_hash,
    );
    assert_eq!(
        two.identity(genesis_state, Hash256::ZERO).unwrap(),
        default.identity(genesis_state, Hash256::ZERO).unwrap()
    );
    context
        .set("aecore".into(), "beneficiary_reward_delay".into(), json!(7))
        .unwrap();
    assert_eq!(settings(&empty, &context).reward_delay(), 7);
    let user =
        Configuration::from_value(json!({"mining":{"beneficiary_reward_delay":11}})).unwrap();
    assert_eq!(settings(&user, &context).reward_delay(), 11);
    let broken = captured(&[(
        "beneficiary_reward_delay",
        r#"{'$value',"$env(beneficiary_reward_delay)"}"#,
    )]);
    assert!(matches!(
        Settings::resolve(&empty.resolve(&broken).unwrap(), None),
        Err(Error::Resolution(_))
    ));
    assert_eq!(settings(&user, &broken).reward_delay(), 11);
}
#[test]
fn configured_reward_delay_enforces_fraud_window_and_bounded_integral_domain() {
    let empty = Configuration::empty();
    for value in ["2", "180", "18446744073709551615"] {
        assert_eq!(
            settings(&empty, &captured(&[("beneficiary_reward_delay", value)])).reward_delay(),
            value.parse::<u64>().unwrap()
        );
    }
    // Integral valid schema values are the supported prepared execution domain;
    // fractional/raw Erlang terms do not gain implicit numeric coercion.
    for value in ["-1", "0", "1", "2.0", "18446744073709551616", r#"<<"2">>"#] {
        assert_eq!(
            Settings::resolve(
                &empty
                    .resolve(&captured(&[("beneficiary_reward_delay", value)]))
                    .unwrap(),
                None
            )
            .unwrap_err(),
            Error::RewardDelay,
            "{value}"
        );
    }
}

#[test]
fn native_reward_delay_getter_matches_the_supported_configured_domain() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-chain/tests/fixtures/split_check_native.json"
    )))
    .unwrap();
    let mut integral = 0;
    let mut native_only = 0;
    for row in fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["operation"] == "beneficiary_reward_delay")
    {
        let input = &row["inputs"];
        let app = input.get("application").map(|v| {
            if v.is_object() {
                assert_eq!(v["binary"], "32");
                r#"<<"2">>"#.to_owned()
            } else {
                v.to_string()
            }
        });
        let values = app
            .as_ref()
            .map_or_else(Vec::new, |v| vec![("beneficiary_reward_delay", v.as_str())]);
        let context = captured(&values);
        let config = if let Some(user) = input.get("user") {
            Configuration::from_value(json!({"mining":{"beneficiary_reward_delay":user}})).unwrap()
        } else {
            Configuration::empty()
        };
        let result = Settings::resolve(&config.resolve(&context).unwrap(), None);
        let outcome = &row["outcome"];
        if row["rust_domain"] == "native-only arbitrary-term getter behavior" {
            // The raw original getter accepts these terms; the prepared Rust
            // configuration deliberately requires a bounded integral delay.
            assert_eq!(outcome["kind"], "returned");
            assert_eq!(result.unwrap_err(), Error::RewardDelay);
            native_only += 1;
        } else if outcome["kind"] == "returned" {
            assert_eq!(
                result.unwrap().reward_delay(),
                outcome["value"]["integer"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            );
            integral += 1;
        } else {
            assert_eq!(outcome["class"], "error");
            assert_eq!(
                outcome["reason"]["tuple"][0]["atom"],
                "beneficiary_reward_delay_too_low"
            );
            assert_eq!(result.unwrap_err(), Error::RewardDelay);
            integral += 1;
        }
    }
    assert_eq!((integral, native_only), (7, 2));
}
