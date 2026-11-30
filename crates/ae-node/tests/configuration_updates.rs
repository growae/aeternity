use ae_node::configuration::{Configuration, updates::Update};
use serde_json::{Value, json};

#[test]
fn native_patch_merge_notification_and_full_replacement_are_distinct() {
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/erlang_configuration_publication.json"
    ))
    .unwrap();
    for scenario in fixture["scenarios"].as_array().unwrap() {
        let mut cache = Configuration::from_value(scenario["base"].clone()).unwrap();
        for row in scenario["rows"].as_array().unwrap() {
            let operation = row["op"].as_str().unwrap();
            if matches!(operation, "sync" | "restart") {
                continue;
            }
            let old = cache.clone();
            let result = Configuration::from_value(row["value"].clone()).and_then(|input| {
                let notify = row["notify"].as_bool().unwrap();
                match operation {
                    "patch" => cache.update(input, notify),
                    "replace" => Ok(input.replacement(notify)),
                    _ => unreachable!(),
                }
            });
            assert_eq!(result.is_ok(), row["ok"], "{}: {result:?}", row["name"]);
            if let Ok(update) = result {
                assert_eq!(
                    update.notification().map(Configuration::user_map),
                    row.get("notice").filter(|v| !v.is_null()),
                    "{}",
                    row["name"]
                );
                if update.notification().is_some() {
                    assert_eq!(update.configuration().user_map(), &row["cache_at_notice"]);
                }
                cache = Update::into_configuration(update);
            } else {
                assert_eq!(cache, old);
            }
            assert_eq!(cache.user_map(), &row["state"]["cache"], "{}", row["name"]);
        }
    }
}

#[test]
fn merged_cache_is_bounded_and_debug_keeps_configuration_values_private() {
    let a = "a".repeat((ae_node::configuration::MAX_BYTES / 2) + 1);
    let base = Configuration::from_value(json!({"keys":{"dir":a}})).unwrap();
    let patch = Configuration::from_value(json!({"keys":{"peer_password":a}})).unwrap();
    assert!(matches!(
        base.update(patch, true),
        Err(ae_node::configuration::Error::Limit(_))
    ));
    let secret = "never-print-this-password";
    let input = Configuration::from_value(json!({"keys":{"peer_password":secret}})).unwrap();
    let update = Configuration::empty().update(input, true).unwrap();
    assert!(!format!("{update:?}").contains(secret));
    assert_eq!(Configuration::empty().user_map(), &json!({}));
}
