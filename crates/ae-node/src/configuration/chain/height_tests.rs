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
    let empty = json!([]);
    let (field, value) = match field.strip_suffix(".items") {
        Some(parent) => (parent, value.or(Some(&empty))),
        None => (field, value),
    };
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
    check_schema(rows, &FIELDS, 41);
}

fn check_schema(rows: &[Value], fields: &[&str], expected_rejections: usize) {
    let mut rejected = 0;
    let mut positive_only = BTreeSet::new();
    let mut pairs: BTreeMap<(&str, &str), [Option<&Value>; 2]> = BTreeMap::new();
    for row in rows {
        let field = row["field"].as_str().unwrap();
        let height = row["height"].as_str().unwrap();
        let case = row["case"].as_str().unwrap();
        assert!(fields.contains(&field), "{field}");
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
    assert_eq!(rejected, expected_rejections);
    for &field in fields {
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

fn parent_network() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_hc_parent_network.json"
    ))
    .unwrap()
}

#[test]
fn original_parent_network_shapes_at_genesis_and_positive_height() {
    let fixture = parent_network();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 104);
    let fields = [
        "parent_chain",
        "parent_chain.consensus",
        "parent_chain.consensus.network_id",
        "parent_chain.consensus.type",
        "parent_chain.polling.nodes",
        "parent_chain.polling.nodes.items",
    ];
    check_schema(rows, &fields, 29);
}

#[test]
fn parent_polling_preserves_origin_order_and_discards_relative_suffixes() {
    use ae_sync::{chain::hyperchain::configuration::Configuration as Parent, parent_pins::Chain};
    let fixture = parent_network();
    let expected = fixture["urls"].as_array().unwrap();
    assert_eq!(expected.len(), 20);
    let urls: Vec<_> = expected
        .iter()
        .map(|r| r["input"].as_str().unwrap())
        .collect();
    let contract = ae_codec::api::encode(ae_codec::api::ApiType::ContractPubkey, &[42; 32]);
    for (kind, chain) in [
        ("AE2AE", Chain::Aeternity),
        ("AE2BTC", Chain::Bitcoin),
        ("AE2DOGE", Chain::Dogecoin),
    ] {
        let mut config = json!({"parent_chain":{"consensus":{"type":kind,"network_id":"test-parent"},"polling":{"nodes":urls}},"election_contract":contract});
        let settings = Parent::parse(&serde_json::to_vec(&config).unwrap()).unwrap();
        assert_eq!(settings.network, b"test-parent");
        assert_eq!(settings.chain, chain);
        assert_eq!(settings.nodes.len(), expected.len());
        for (node, case) in settings.nodes.iter().zip(expected) {
            let url = node.origin();
            assert_eq!(node.chain(), chain);
            assert!(
                url.scheme()
                    .eq_ignore_ascii_case(case["scheme"].as_str().unwrap())
            );
            assert!(
                url.host_str()
                    .unwrap()
                    .eq_ignore_ascii_case(case["host"].as_str().unwrap())
            );
            if let Some(port) = case["port"].as_u64() {
                assert_eq!(
                    url.port_or_known_default(),
                    Some(u16::try_from(port).unwrap())
                );
            } else {
                assert_eq!(url.port(), None);
            }
            assert_eq!(url.path(), "/");
            assert!(url.query().is_none() && url.fragment().is_none());
        }
        config["parent_chain"]
            .as_object_mut()
            .unwrap()
            .remove("consensus");
        let defaults = Parent::parse(&serde_json::to_vec(&config).unwrap()).unwrap();
        assert_eq!(defaults.chain, Chain::Aeternity);
        assert_eq!(defaults.network, b"ae_mainnet");
        assert_eq!(defaults.nodes.len(), 20);
        assert!(
            defaults
                .nodes
                .iter()
                .all(|node| node.chain() == Chain::Aeternity)
        );
    }
}
