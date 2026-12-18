use super::*;
use crate::configuration::{
    Configuration,
    application_input::Environment,
    dry_run::{self, Timeout},
    http::cache::Policy,
    resolution::{Context, Directories},
};
use ae_execution::dry_run::Profile;
use serde_json::json;
use std::sync::Arc;

fn captured(settings: &[(&str, &str)]) -> Context {
    let mut environment = Environment::default();
    for (key, value) in settings {
        environment = environment
            .with_arguments("aecore", &[vec![(*key).into(), (*value).into()]])
            .unwrap();
    }
    let mut context = Context::new(Directories {
        home: "/micro-cycle-fixture".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    context.set_operator_environment(Arc::new(environment));
    context
}

#[test]
fn captured_micro_cycle_preserves_user_embedding_snapshot_and_default_precedence() {
    let empty = Configuration::empty();
    let missing = captured(&[]);
    assert_eq!(
        micro_block_cycle(&empty.resolve(&missing).unwrap()).unwrap(),
        json!(3000)
    );
    let mut context = captured(&[
        ("cycle_value", "17"),
        ("micro_block_cycle", r#"{'$value',"$env(cycle_value)"}"#),
        ("expected_mine_rate", "37"),
        ("name_claim_bid_timeout", "41"),
    ]);
    assert_eq!(
        micro_block_cycle(&empty.resolve(&context).unwrap()).unwrap(),
        json!(17)
    );
    assert_eq!(
        Settings::resolve(&empty.resolve(&context).unwrap(), None)
            .unwrap()
            .expected_mine_rate()
            .unwrap()
            .json()
            .unwrap(),
        json!(37)
    );
    assert_eq!(
        context
            .application("aecore", "name_claim_bid_timeout")
            .unwrap(),
        Some(json!(41))
    );
    context
        .set("aecore".into(), "micro_block_cycle".into(), json!(31))
        .unwrap();
    assert_eq!(
        micro_block_cycle(&empty.resolve(&context).unwrap()).unwrap(),
        json!(31)
    );
    let user = Configuration::from_value(json!({"mining":{"micro_block_cycle":47}})).unwrap();
    assert_eq!(
        micro_block_cycle(&user.resolve(&context).unwrap()).unwrap(),
        json!(47)
    );
    let failed = captured(&[(
        "micro_block_cycle",
        r#"{'$value',"$env(micro_block_cycle)"}"#,
    )]);
    assert!(micro_block_cycle(&empty.resolve(&failed).unwrap()).is_err());
    assert_eq!(
        micro_block_cycle(&user.resolve(&failed).unwrap()).unwrap(),
        json!(47)
    );
}

#[test]
fn captured_auction_timeout_preserves_governance_defaults_and_input_precedence() {
    use crate::configuration::execution::name_claim_bid_timeout;
    use ae_types::Unsigned;

    let empty = Configuration::empty();
    let read = |c: &Context| name_claim_bid_timeout(&empty.resolve(c).unwrap()).unwrap();
    assert_eq!(read(&captured(&[])), None);
    for (term, expected) in [
        ("undefined", None),
        ("0", Some(0.into())),
        ("17", Some(17.into())),
        (
            "18446744073709551616",
            Some(Unsigned::from_decimal("18446744073709551616").unwrap()),
        ),
    ] {
        assert_eq!(
            read(&captured(&[("name_claim_bid_timeout", term)])),
            expected
        );
        let expanded = captured(&[
            ("auction_blocks", term),
            (
                "name_claim_bid_timeout",
                r#"{'$value',"$env(auction_blocks)"}"#,
            ),
        ]);
        assert_eq!(read(&expanded), expected);
    }
    let mut context = captured(&[("name_claim_bid_timeout", "41")]);
    context
        .set("aecore".into(), "name_claim_bid_timeout".into(), json!(23))
        .unwrap();
    assert_eq!(read(&context), Some(23.into()));
    let user = Configuration::from_value(json!({"mining":{"name_claim_bid_timeout":0}})).unwrap();
    assert_eq!(
        name_claim_bid_timeout(&user.resolve(&context).unwrap()).unwrap(),
        Some(0.into())
    );
}

#[test]
fn captured_auction_timeout_validates_only_the_selected_value() {
    use crate::configuration::execution::{Error as ExecutionError, name_claim_bid_timeout};

    let empty = Configuration::empty();
    let user = Configuration::from_value(json!({"mining":{"name_claim_bid_timeout":17}})).unwrap();
    for term in ["-1", "17.0", r#"<<"17">>"#] {
        let context = captured(&[("name_claim_bid_timeout", term)]);
        assert_eq!(
            name_claim_bid_timeout(&empty.resolve(&context).unwrap()),
            Err(ExecutionError::Field("name_claim_bid_timeout")),
            "{term}"
        );
        assert_eq!(
            name_claim_bid_timeout(&user.resolve(&context).unwrap()).unwrap(),
            Some(17.into())
        );
    }
    let mut cycle = captured(&[(
        "name_claim_bid_timeout",
        r#"{'$value',"$env(name_claim_bid_timeout)"}"#,
    )]);
    assert!(matches!(
        name_claim_bid_timeout(&empty.resolve(&cycle).unwrap()),
        Err(ExecutionError::Resolution(_))
    ));
    assert_eq!(
        name_claim_bid_timeout(&user.resolve(&cycle).unwrap()).unwrap(),
        Some(17.into())
    );
    cycle
        .set("aecore".into(), "name_claim_bid_timeout".into(), json!(0))
        .unwrap();
    assert_eq!(
        name_claim_bid_timeout(&empty.resolve(&cycle).unwrap()).unwrap(),
        Some(0.into())
    );
}

#[test]
fn captured_micro_cycle_drives_chain_timeout_and_cache_with_existing_numeric_bounds() {
    let configuration = Configuration::empty();
    for value in [0, 17, 4700, 86_400_000u64] {
        let context = captured(&[("micro_block_cycle", &value.to_string())]);
        let resolved = configuration.resolve(&context).unwrap();
        assert_eq!(
            Settings::resolve(&resolved, None).unwrap().micro_cycle_ms(),
            value
        );
        assert_eq!(
            dry_run::timeout(&resolved, Profile::Public, None).unwrap(),
            if value == 0 {
                Timeout::Unbounded
            } else {
                Timeout::Milliseconds(json!(value))
            }
        );
        assert_eq!(
            Policy::resolve(&resolved).rate(true).unwrap(),
            (value / 1000).into()
        );
    }
    for value in [
        "-1",
        "86400001",
        "18446744073709551616",
        "17.0",
        r#"<<"17">>"#,
    ] {
        let context = captured(&[("micro_block_cycle", value)]);
        let resolved = configuration.resolve(&context).unwrap();
        assert!(
            micro_block_cycle(&resolved).is_ok(),
            "getter remains distinct from chain validation: {value}"
        );
        assert_eq!(
            Settings::resolve(&resolved, None).unwrap_err(),
            Error::MicroCycle,
            "{value}"
        );
    }
    let context = captured(&[("micro_block_cycle", "undefined")]);
    let resolved = configuration.resolve(&context).unwrap();
    assert!(micro_block_cycle(&resolved).is_err());
    assert!(matches!(
        Settings::resolve(&resolved, None),
        Err(Error::Resolution(_))
    ));
}

#[test]
fn captured_micro_cycle_keeps_public_timeout_evaluation_and_explicit_bypass_order() {
    let context = captured(&[(
        "micro_block_cycle",
        r#"{'$value',"$env(micro_block_cycle)"}"#,
    )]);
    let configuration =
        Configuration::from_value(json!({"http":{"dry_run":{"timeout_ms":23}}})).unwrap();
    let resolved = configuration.resolve(&context).unwrap();
    // Native evaluates governance before cfg_timeout's public override, but
    // explicit per-call timeout and Replay never evaluate that default.
    assert!(dry_run::timeout(&resolved, Profile::Public, None).is_err());
    assert_eq!(
        dry_run::timeout(&resolved, Profile::Public, Some(&json!(29))).unwrap(),
        Timeout::Milliseconds(json!(29))
    );
    assert_eq!(
        dry_run::timeout(&resolved, Profile::Replay, None).unwrap(),
        Timeout::Milliseconds(json!(10000))
    );
    assert!(Policy::resolve(&resolved).rate(true).is_err());
    assert_eq!(Policy::resolve(&resolved).rate(false).unwrap(), 180.into());
    let user = Configuration::from_value(
        json!({"mining":{"micro_block_cycle":17},"http":{"dry_run":{"timeout_ms":23}}}),
    )
    .unwrap();
    assert_eq!(
        dry_run::timeout(&user.resolve(&context).unwrap(), Profile::Public, None).unwrap(),
        Timeout::Milliseconds(json!(23))
    );
}
