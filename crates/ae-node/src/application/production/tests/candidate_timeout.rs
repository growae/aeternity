use super::*;
use ae_chain::hyperchain::candidate::{Deadlines, Timeout};
use configuration::application_input::Environment;

const KEY: &str = "micro_block_candidate_timeout";

fn captured(value: &str) -> Context {
    let mut ctx = context();
    let environment = Environment::default()
        .with_arguments("aecore", &[vec!["chosen".into(), "17".into()]])
        .unwrap()
        .with_arguments("aecore", &[vec![KEY.into(), value.into()]])
        .unwrap();
    ctx.set_operator_environment(Arc::new(environment));
    ctx
}

fn resolve(config: &Configuration, ctx: &Context, family: runtime::Family) -> Plan {
    Plan::resolve(&config.resolve(ctx).unwrap(), family, false).unwrap()
}

#[test]
fn user_embedding_operator_and_default_precedence_reach_the_production_plan() {
    let empty = Configuration::empty();
    let user = Configuration::from_value(json!({"mining":{(KEY):9}})).unwrap();
    for family in [
        runtime::Family::Cuckoo,
        runtime::Family::OnDemand,
        runtime::Family::Hyperchain,
    ] {
        let plan = resolve(&empty, &context(), family);
        assert_eq!(plan.candidate.timeout(), Timeout::Default);
        assert!(plan.candidate_warning(1000).is_some());
        assert!(plan.candidate_warning(1001).is_none());
        let mut ctx = captured(r#"{'$value',"$env(chosen)"}"#);
        assert_eq!(
            resolve(&empty, &ctx, family).candidate.timeout(),
            Timeout::Milliseconds(17)
        );
        ctx.set("aecore".into(), KEY.into(), json!(31)).unwrap();
        assert_eq!(
            resolve(&empty, &ctx, family).candidate.timeout(),
            Timeout::Milliseconds(31)
        );
        let plan = resolve(&user, &ctx, family);
        assert_eq!(plan.candidate.timeout(), Timeout::Milliseconds(9));
        assert!(plan.candidate_warning(9).is_some());
        assert!(plan.candidate_warning(10).is_none());
    }
}

#[test]
fn invalid_operator_terms_warn_instead_of_disabling_the_limit() {
    let config = Configuration::empty();
    for value in [
        "-1",
        "17.0",
        r#"<<"infinity">>"#,
        "undefined",
        "false",
        "[]",
    ] {
        let plan = resolve(&config, &captured(value), runtime::Family::Cuckoo);
        assert_eq!(plan.candidate.timeout(), Timeout::Default, "{value}");
        for cycle in [0, 1000, 3000] {
            assert!(
                plan.candidate_warning(cycle).unwrap().contains("Invalid"),
                "{value}"
            );
        }
        assert_eq!(
            Deadlines::new(5, plan.candidate.timeout(), 3000)
                .unwrap()
                .bound,
            Some(1005)
        );
    }
    for value in [json!(-1), json!("infinity")] {
        assert!(Configuration::from_value(json!({"mining":{(KEY):value}})).is_err());
    }
}

#[test]
fn zero_and_operator_infinity_disable_both_deadlines() {
    let config = Configuration::empty();
    for value in ["0", "infinity"] {
        let plan = resolve(&config, &captured(value), runtime::Family::Hyperchain);
        assert_eq!(plan.candidate.timeout(), Timeout::Disabled);
        assert!(plan.candidate_warning(0).is_none());
        assert_eq!(
            Deadlines::new(99, plan.candidate.timeout(), 0).unwrap(),
            Deadlines {
                bound: None,
                ceiling: None
            }
        );
    }
    let user = Configuration::from_value(json!({"mining":{(KEY):0}})).unwrap();
    assert_eq!(
        resolve(&user, &captured("55"), runtime::Family::OnDemand)
            .candidate
            .timeout(),
        Timeout::Disabled
    );
}

#[test]
fn production_window_caps_the_bound_and_never_starts_expired() {
    let config = Configuration::empty();
    for (value, window, bound, ceiling) in [
        ("47", 3000, 47, 3000),
        ("47", 12, 12, 12),
        ("47", 0, 1, 1),
        ("18446744073709551616", 1200, 1200, 1200),
    ] {
        let plan = resolve(&config, &captured(value), runtime::Family::Hyperchain);
        assert_eq!(
            Deadlines::new(5, plan.candidate.timeout(), window).unwrap(),
            Deadlines {
                bound: Some(5 + bound),
                ceiling: Some(5 + ceiling)
            }
        );
    }
}
