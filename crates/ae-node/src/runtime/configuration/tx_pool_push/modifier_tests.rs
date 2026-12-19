use super::*;
use crate::configuration::{
    Configuration, Error as SchemaError,
    resolution::{Context, Directories},
};
use num_traits::ToPrimitive;
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_tx_pool_push_modifiers.json"
    ))
    .unwrap()
}

fn outcome(result: Result<Value, Error>) -> Value {
    match result {
        Ok(value) => value,
        Err(Error::Configuration) => json!("badmatch_false"),
        Err(Error::UnsupportedModifier) => json!("function_clause"),
        Err(other) => panic!("unexpected local error {other:?}"),
    }
}

fn indicators(items: &[(Indicator, BigInt)]) -> Value {
    Value::Array(
        items
            .iter()
            .map(|(name, value)| {
                let value = value.to_u64().unwrap();
                match name {
                    Indicator::Binary(b) => json!({"binary": hex::encode(b), "value": value}),
                    Indicator::Cpu => json!({"atom": "cpu", "value": value}),
                }
            })
            .collect(),
    )
}

fn parsed(input: &str) -> Value {
    outcome(modifiers(input, Bounds::default()).map(|items| indicators(&items)))
}

#[test]
fn native_pairs_preserve_label_bytes_order_and_error_precedence() {
    let data = fixture();
    let rows = data["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 38);
    for row in rows {
        let input = row["input"].as_str().unwrap();
        let raw = modifier_pairs(input, Bounds::default()).map(|pairs| {
            Value::Array(
                pairs
                    .into_iter()
                    .map(|(key, value)| {
                        let value = value.to_u64().unwrap();
                        match key {
                            Label::Binary(b) => json!({"binary": hex::encode(b), "value": value}),
                            Label::Integer(n) => json!({"integer": n.to_string(), "value": value}),
                        }
                    })
                    .collect(),
            )
        });
        assert_eq!(outcome(raw), row["pairs"], "{}", row["label"]);
        assert_eq!(parsed(input), row["modifiers"], "{}", row["label"]);
    }
}

fn regulators(settings: Value) -> Result<Value, SchemaError> {
    let input = Configuration::from_value(json!({"regulators":{"tx_pool_push":settings}}))?;
    let context = Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let resolved = input.resolve(&context).unwrap();
    Ok(outcome(resolve(&resolved, None).map(|config| {
        assert_eq!(config.policy.max_size, Some(5000.into()));
        assert_eq!(config.policy.max_time_ms, None);
        let mut rows = Vec::new();
        for (kind, limit, items) in [
            ("rate", config.policy.rate, config.feedback.rate_modifiers),
            (
                "counter",
                config.policy.counter,
                config.feedback.counter_modifiers,
            ),
        ] {
            if let Some(limit) = limit {
                rows.push(json!({
                    "kind":kind,
                    "limit":limit.to_u64().unwrap(),
                    "modifiers":indicators(&items)
                }));
            } else {
                assert!(items.is_empty());
            }
        }
        Value::Array(rows)
    })))
}

#[test]
fn native_schema_and_resolved_regulators_use_only_enabled_modifiers() {
    let data = fixture();
    assert_eq!(data["schema"], 1);
    assert_eq!(data["queue"], "tx_pool_push");
    assert_eq!(regulators(json!({})).unwrap(), data["defaults"]);
    assert_eq!(regulators(json!({"rate":11})).unwrap(), data["enabled"]);
    for row in data["cases"].as_array().unwrap() {
        for (index, field, schema) in [
            (0, "rate_modifiers", "rate_schema"),
            (1, "counter_modifiers", "counter_schema"),
        ] {
            let mut settings = json!({"rate":11,"counter":5,"max_size":5000,"max_time":0});
            settings[field] = row["input"].clone();
            let active = regulators(settings);
            let inactive = if index == 0 {
                regulators(json!({"rate_modifiers":row["input"]}))
            } else {
                regulators(json!({"rate":11,"counter":0,"counter_modifiers":row["input"]}))
            };
            if !row[schema].as_bool().unwrap() {
                assert!(matches!(active, Err(SchemaError::Schema { .. })));
                assert!(matches!(inactive, Err(SchemaError::Schema { .. })));
                continue;
            }
            let expected = if row["modifiers"].is_array() {
                let mut enabled = data["enabled"].clone();
                enabled[index]["modifiers"] = row["modifiers"].clone();
                enabled
            } else {
                row["modifiers"].clone()
            };
            assert_eq!(active.unwrap(), expected, "{} {field}", row["label"]);
            let default = if index == 0 {
                data["defaults"].clone()
            } else {
                json!([data["enabled"][0]])
            };
            assert_eq!(inactive.unwrap(), default, "{} {field}", row["label"]);
        }
    }
}

#[test]
fn native_rate_is_evaluated_before_counter_and_omitted_fields_are_skipped() {
    let data = fixture();
    let rows = data["paired"].as_array().unwrap();
    assert_eq!(rows.len(), 12);
    for row in rows {
        assert_eq!(row["schema"], true);
        assert_eq!(
            parsed(row["rate_modifiers"].as_str().unwrap()),
            row["rate_result"]
        );
        assert_eq!(
            parsed(row["counter_modifiers"].as_str().unwrap()),
            row["counter_result"]
        );
        let settings = json!({
            "rate":row["rate"], "counter":row["counter"],
            "rate_modifiers":row["rate_modifiers"], "counter_modifiers":row["counter_modifiers"],
            "max_size":5000, "max_time":0
        });
        assert_eq!(
            regulators(settings).unwrap(),
            row["paired"],
            "{}",
            row["label"]
        );
    }
}

#[test]
fn byte_trimming_preserves_local_limits_and_fallback_rate() {
    let text = "a: 1, già: 3";
    let exact = Bounds {
        text_bytes: text.len(),
        entries: 2,
        integer_bits: 2,
    };
    assert_eq!(
        modifiers(text, exact).unwrap(),
        vec![
            (Indicator::Binary(b"a".to_vec()), 1.into()),
            (Indicator::Binary(b"gi\xc3".to_vec()), 3.into()),
        ]
    );
    for bounds in [
        Bounds {
            text_bytes: text.len() - 1,
            ..exact
        },
        Bounds {
            entries: 1,
            ..exact
        },
        Bounds {
            integer_bits: 1,
            ..exact
        },
    ] {
        assert_eq!(modifiers(text, bounds), Err(Error::Limit));
    }
    let settings = json!({
        "counter":0, "rate":0, "counter_modifiers":"17: 1", "rate_modifiers":text
    });
    assert_eq!(
        regulators(settings).unwrap(),
        json!([{
            "kind":"rate", "limit":10,
            "modifiers":[{"binary":"61","value":1},{"binary":"6769c3","value":3}]
        }])
    );
}
