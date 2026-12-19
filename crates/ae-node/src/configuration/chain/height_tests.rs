use super::child_timing;
use crate::configuration::{
    Configuration, Error, Format,
    consensus::{self, Kind},
    resolution::{Context, Directories},
};
use ae_protocol::ConsensusType;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const FIELDS: [&str; 18] = [
    "genesis_start_time",
    "child_block_time",
    "child_block_production_time",
    "child_epoch_length",
    "pinning_reward_value",
    "parent_pin_sync_margin",
    "default_pinning_behavior",
    "fixed_coinbase",
    "fee_distribution",
    "fee_distribution.items",
    "parent_chain.start_height",
    "parent_chain.finality",
    "parent_chain.parent_epoch_length",
    "parent_chain.acceptable_sync_offset",
    "parent_chain.polling",
    "parent_chain.polling.fetch_interval",
    "parent_chain.polling.retry_interval",
    "parent_chain.polling.cache_size",
];

fn field_config(field: &str, value: Option<&Value>) -> Value {
    // The item probe supplies the entire array. No item means an empty array.
    if field == "fee_distribution.items" {
        return json!({"fee_distribution":value.cloned().unwrap_or_else(||json!([]))});
    }
    let mut names = field.rsplit('.');
    let leaf = names.next().unwrap();
    let mut config = json!({});
    if let Some(value) = value {
        config[leaf] = value.clone();
    }
    for parent in names {
        config = json!({(parent): config});
    }
    config
}

#[test]
fn original_schedule_schema_outcomes_at_literal_zero_and_positive_height() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_hc_height_policy.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 310);
    let mut rejected = 0;
    let mut positive_only = BTreeSet::new();
    let mut pairs: BTreeMap<(&str, &str), [Option<&Value>; 2]> = BTreeMap::new();
    for row in rows {
        let field = row["field"].as_str().unwrap();
        let height = row["height"].as_str().unwrap();
        let case = row["case"].as_str().unwrap();
        assert!(FIELDS.contains(&field), "{field}");
        assert_eq!(
            row.get("value").is_none(),
            case == "missing",
            "{field} {case}"
        );
        let slot = match height {
            "0" => 0,
            "7" => 1,
            _ => panic!("unexpected height {height}"),
        };
        assert!(
            pairs.entry((field, case)).or_default()[slot]
                .replace(row)
                .is_none(),
            "duplicate {field} {case} at height {height}"
        );
        let config = field_config(field, row.get("value"));
        let input = json!({"chain":{"consensus":{(height):{"type":"hyperchain","config":config}}}});
        let result = Configuration::parse(&serde_json::to_vec(&input).unwrap(), Format::Json);
        let accepted = match result {
            Ok(parsed) => {
                assert_eq!(
                    parsed.get(&["chain", "consensus", height, "config"]),
                    Some(&config),
                    "{field} {case} at height {height}"
                );
                true
            }
            Err(Error::Schema { .. }) => false,
            Err(other) => panic!("{field} {case} at height {height}: {other:?}"),
        };
        if !accepted {
            // Only positive height labels match the original schema's pattern.
            assert_eq!(height, "7", "{field} {case}");
            rejected += 1;
            positive_only.insert(field);
        }
        assert_eq!(
            accepted,
            row["accepted"].as_bool().unwrap(),
            "{field} {case} at height {height}"
        );
    }
    assert_eq!(rejected, 41);
    for field in FIELDS {
        assert!(
            positive_only.contains(field),
            "no contrasting case for {field}"
        );
        for case in ["ordinary", "missing"] {
            assert!(pairs.contains_key(&(field, case)), "missing {field} {case}");
        }
    }
    for ((field, case), pair) in pairs {
        let [Some(zero), Some(seven)] = pair else {
            panic!("unpaired {field} {case}")
        };
        assert_eq!(zero.get("value"), seven.get("value"), "{field} {case}");
    }
}

#[test]
fn selected_activation_and_literal_user_timing_have_distinct_inputs() {
    let context = Context::new(Directories {
        home: "/release".into(),
        data: "/data".into(),
        log: "/log".into(),
    })
    .unwrap();
    let activation = json!({"type":"hyperchain","config":{
        "child_block_time":23, "child_block_production_time":5
    }});
    // Schema validation can accept a positive entry before the schedule
    // loader checks that a genesis entry exists.
    let only_later =
        Configuration::from_value(json!({"chain":{"consensus":{"7":activation}}})).unwrap();
    let selected = only_later
        .resolve(&context)
        .unwrap()
        .consensus(b"private")
        .unwrap();
    assert_eq!(selected.check(), Err(consensus::Error::Genesis));

    for (config, interval, production) in [
        (json!({}), None, None),
        (
            json!({"child_block_time":17, "child_block_production_time":3}),
            Some(17),
            Some(3),
        ),
    ] {
        let user = Configuration::from_value(json!({"chain":{"consensus":{
            "0":{"type":"pow_cuckoo","config":config},
            "7":activation
        }}}))
        .unwrap();
        let resolved = user.resolve(&context).unwrap();
        let schedule = resolved.consensus(b"private").unwrap().check().unwrap();
        assert_eq!(schedule.family(), ConsensusType::Pow);
        assert_eq!(schedule.at(&6.into()).kind(), Kind::PowCuckoo);
        assert_eq!(schedule.at(&7.into()).kind(), Kind::Hyperchain);
        assert_eq!(schedule.at(&7.into()).config(), &activation["config"]);
        let literal = child_timing::Input::resolve(&resolved).unwrap();
        assert_eq!(literal.interval, interval);
        assert_eq!(literal.production, production);
    }
}
