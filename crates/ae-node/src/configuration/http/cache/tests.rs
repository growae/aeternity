use super::*;
use crate::configuration::http::GasReporting;
use crate::configuration::resolution::Directories;

fn reporting(policy: &Policy) -> Result<GasReporting, Error> {
    GasReporting::from_price(policy.gas_price()?.cloned(), || policy.utilization())
}

fn context() -> Context {
    Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap()
}
#[test]
fn signed_settings_are_lazy_and_keep_original_precedence() {
    let mut context = context();
    context
        .set(
            "aehttp".into(),
            "cache".into(),
            json!([
                ["enabled", false],
                ["aged_blocks_time", "unused"],
                ["aged_blocks_cache_time", -7],
            ]),
        )
        .unwrap();
    context
        .set("aecore".into(), "expected_mine_rate".into(), json!(-1999))
        .unwrap();
    let configuration =
        Configuration::from_value(json!({"http":{"cache":{"enabled":true,"aged_blocks_time":-2}}}))
            .unwrap();
    let policy = Policy::resolve(&configuration.resolve(&context).unwrap());
    assert!(policy.enabled().unwrap());
    assert_eq!(policy.aged_time().unwrap(), BigInt::from(-2));
    assert_eq!(policy.aged_cache_time().unwrap(), BigInt::from(-7));
    assert_eq!(policy.rate(false).unwrap(), BigInt::from(-1));
    assert_eq!(policy.rate(true).unwrap(), BigInt::from(3));
    let disabled = Configuration::empty();
    let policy = Policy::resolve(&disabled.resolve(&context).unwrap());
    assert!(!policy.enabled().unwrap());
    assert!(policy.aged_time().is_err());
    // Resolution itself did not eagerly parse the unused application value.
    assert_eq!(
        policy
            .reflect(disabled.clone(), &context)
            .unwrap()
            .user_map(),
        disabled.user_map()
    );
}

#[test]
fn changed_file_fields_preserve_other_cache_overrides_and_raw_values() {
    let context = context();
    let before = Configuration::from_value(json!({"http":{"cache":{"enabled":true}}})).unwrap();
    let after = Configuration::from_value(json!({"http":{"cache":{"enabled":false}}})).unwrap();
    let current = before
        .clone()
        .update(
            Configuration::from_value(
                json!({"http":{"cache":{"aged_blocks_time":-5,"aged_blocks_cache_time":-11}}}),
            )
            .unwrap(),
            false,
        )
        .unwrap()
        .into_configuration();
    let chosen = Policy::file_changes(
        &Policy::resolve(&before.resolve(&context).unwrap()),
        &Policy::resolve(&after.resolve(&context).unwrap()),
        &Policy::resolve(&current.resolve(&context).unwrap()),
    );
    let installed = chosen.reflect(after, &context).unwrap();
    let actual = Policy::resolve(&installed.resolve(&context).unwrap());
    assert!(!actual.enabled().unwrap());
    assert_eq!(actual.aged_time().unwrap(), BigInt::from(-5));
    assert_eq!(actual.aged_cache_time().unwrap(), BigInt::from(-11));
}

#[test]
fn reporting_keeps_lazy_errors_and_independent_price_overrides() {
    let mut ctx = context();
    ctx.set(
        "aehttp".into(),
        "gas_price".into(),
        json!([
            ["min_relay_gas_price", 173],
            ["reporting_utilization_override", 79],
        ]),
    )
    .unwrap();
    let configure = |fields: serde_json::Value| {
        Configuration::from_value(json!({"http":{"gas_price":fields}})).unwrap()
    };
    let mut config =
        configure(json!({"min_relay_gas_price":17,"reporting_utilization_override":41}));
    // The observed 1000/17 is unchanged. A zero price hides both overrides,
    // but the configured utilization becomes visible again on reactivation.
    let check = |config: &Configuration, ctx: &Context, price: i32, utilization: i32| {
        let policy = Policy::resolve(&config.resolve(ctx).unwrap());
        let mut summary = ae_chain::gas_prices::Summary {
            minutes: 1,
            minimum: 1000.into(),
            utilization: 17.into(),
        };
        let reporting = reporting(&policy).unwrap();
        reporting.apply(&mut summary);
        assert_eq!(summary.minimum, BigInt::from(price));
        assert_eq!(summary.utilization, BigInt::from(utilization));
        assert_eq!(
            reporting.apply_price(1000.into()),
            BigInt::from(price.max(1000))
        );
    };
    check(&config, &ctx, 17, 41);
    for (patch, price, utilization) in [
        (json!({"min_relay_gas_price":9}), 9, 41),
        (json!({"min_relay_gas_price":0}), 1000, 17),
        (json!({}), 1000, 17),
        (json!({"min_relay_gas_price":17}), 17, 41),
        (json!({"min_relay_gas_price":2000}), 2000, 41),
        (json!({"reporting_utilization_override":0}), 2000, 17),
        (
            json!({"min_relay_gas_price":9,"reporting_utilization_override":41}),
            9,
            41,
        ),
    ] {
        config = config
            .update(configure(patch), false)
            .unwrap()
            .into_configuration();
        check(&config, &ctx, price, utilization);
        if price == 1000 {
            assert_eq!(
                config.user_map()["http"]["gas_price"],
                json!({"min_relay_gas_price":0,"reporting_utilization_override":41})
            );
        }
    }
    let only = configure(json!({"min_relay_gas_price":9}));
    check(&only, &ctx, 9, 79);
    check(&only, &context(), 9, 17);
    let empty = configure(json!({}));
    check(&empty, &context(), 1000, 17);
    let absent = Policy::resolve(&empty.resolve(&context()).unwrap());
    let suppressed = absent.reflect(only, &context()).unwrap();
    assert_eq!(
        suppressed.user_map()["http"]["gas_price"]["min_relay_gas_price"],
        0
    );

    ctx.set(
        "aehttp".into(),
        "gas_price".into(),
        json!([
            ["min_relay_gas_price", 17],
            ["reporting_utilization_override"]
        ]),
    )
    .unwrap();
    let enabled = Configuration::from_value(json!({"http":{"cache":{"enabled":true}}})).unwrap();
    let bad = Policy::resolve(&enabled.resolve(&ctx).unwrap());
    assert!(bad.enabled().unwrap());
    assert_eq!(reporting(&bad), Err(Error::Lookup));
    assert_eq!(bad.reporting_floor().unwrap(), Some(17u64.into()));
    let disabled = configure(json!({"min_relay_gas_price":0}));
    let current = Policy::resolve(&disabled.resolve(&ctx).unwrap());
    assert_eq!(reporting(&current).unwrap(), GasReporting::default());
    assert_eq!(current.reporting_floor().unwrap(), None);
    let chosen = Policy::file_changes(&bad, &bad, &current);
    let reflected = chosen.reflect(enabled, &ctx).unwrap();
    assert_eq!(
        reflected.user_map()["http"]["gas_price"],
        json!({"min_relay_gas_price":0})
    );
    assert!(reporting(&Policy::resolve(&reflected.resolve(&ctx).unwrap())).is_ok());
}
