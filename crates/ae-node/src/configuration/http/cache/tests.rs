use super::*;
use crate::configuration::resolution::Directories;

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
