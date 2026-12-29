use super::*;
use crate::configuration::{
    Configuration, Error as ConfigError, Format,
    chain::Settings as Chain,
    resolution::{Context, Directories},
};
use ae_hyperchain::consensus_contract::Contract;
use ae_types::Unsigned;
use serde_json::json;
use std::collections::BTreeSet;

fn context() -> Context {
    Context::new(Directories {
        home: "/release".into(),
        data: "/data".into(),
        log: "/log".into(),
    })
    .unwrap()
}
fn user(config: Value) -> Configuration {
    Configuration::from_value(json!({"chain":{
        "consensus":{"0":{"type":"hyperchain","config":config}},
        "hard_forks":{"7":0}
    }}))
    .unwrap()
}
fn account(byte: u8) -> String {
    api::encode(ApiType::AccountPubkey, &[byte; 32])
}
fn contract(byte: u8) -> String {
    api::encode(ApiType::ContractPubkey, &[byte; 32])
}
fn fields() -> Value {
    json!({
        "contract_owner":account(1),"election_contract":contract(2),
        "staking_contract":contract(3),"rewards_contract":contract(4),
        "child_epoch_length":3
    })
}

#[test]
fn original_validator_and_contract_schema_at_zero_and_positive_height() {
    check_schedule_schema(
        include_str!("../../../../tests/fixtures/erlang_hc_initial_validators.json"),
        120,
        52,
    );
}

#[test]
fn original_staker_and_pinner_schema_at_zero_and_positive_height() {
    check_schedule_schema(
        include_str!("../../../../tests/fixtures/erlang_hc_account_lists.json"),
        98,
        53,
    );
}

fn check_schedule_schema(fixture: &str, expected_cases: usize, expected_failures: usize) {
    let cases: Vec<Value> = serde_json::from_str(fixture).unwrap();
    assert_eq!(cases.len(), expected_cases);
    let mut pairs = BTreeSet::new();
    let mut rejected = BTreeSet::new();
    let mut failures = 0;
    for row in &cases {
        let field = row["field"].as_str().unwrap();
        let case = row["case"].as_str().unwrap();
        assert!(pairs.insert((field, case)));
        for (height, expected) in [("0", "zero"), ("7", "positive")] {
            let obj = json!({"chain":{"consensus":{(height):{"type":"hyperchain","config":row["config"]}}}});
            let result = Configuration::parse(&serde_json::to_vec(&obj).unwrap(), Format::Json);
            let accepted = match result {
                Ok(parsed) => {
                    assert_eq!(parsed.user_map(), &obj);
                    true
                }
                Err(ConfigError::Schema { .. }) => {
                    assert_eq!(height, "7");
                    rejected.insert(field);
                    failures += 1;
                    false
                }
                Err(e) => panic!("{field} {case} {height} {e:?}"),
            };
            assert_eq!(
                accepted,
                row[expected].as_bool().unwrap(),
                "{field} {case} {height}"
            );
        }
    }
    assert_eq!(failures, expected_failures);
    assert_eq!(rejected.len(), 11);
    for field in rejected {
        assert!(pairs.contains(&(field, "missing")));
    }
}

#[test]
fn validator_defaults_order_and_public_ids_reach_the_genesis_plan() {
    let context = context();
    let resolve = |config| {
        Settings::resolve(&user(config).resolve(&context).unwrap(), Limits::default()).unwrap()
    };
    let mut config = fields();
    assert!(resolve(config.clone()).validators.is_empty());
    config["initial_validators"] = json!([]);
    assert!(resolve(config.clone()).validators.is_empty());
    let large: Value = serde_json::from_str("18446744073709551616").unwrap();
    config["initial_validators"] = json!([
        {"owner":account(5)},
        {"owner":account(8),"sign_key":account(7),"caller":account(6),"stake":large,"restake":true},
        {"owner":account(5),"caller":account(9),"stake":17,"restake":false},
        {"owner":account(10),"sign_key":account(11)}
    ]);
    let config = user(config);
    let resolved = config.resolve(&context).unwrap();
    assert_eq!(
        Settings::resolve(
            &resolved,
            Limits {
                validators: 3,
                ..Default::default()
            }
        )
        .unwrap_err(),
        Error::Limit
    );
    let limits = Limits {
        validators: 4,
        ..Default::default()
    };
    let settings = Settings::resolve(&resolved, limits).unwrap();
    let plan = settings
        .plan(br#"{"contracts":[],"calls":[]}"#, limits)
        .unwrap();
    assert_eq!(plan.contracts, settings.contracts);
    assert_eq!(plan.contracts.owner, AccountPublicKey([1; 32]));
    for (role, expected) in [
        (Contract::Election, 2),
        (Contract::Staking, 3),
        (Contract::Rewards, 4),
    ] {
        assert_eq!(plan.contracts.public_key(role), [expected; 32]);
    }
    let expected = [
        (5, 5, 5, "0", false),
        (8, 7, 6, "18446744073709551616", true),
        (5, 5, 9, "17", false),
        (10, 11, 10, "0", false),
    ];
    assert_eq!(plan.validators.len(), expected.len());
    for (v, (owner, sign, caller, stake, restake)) in plan.validators.iter().zip(expected) {
        assert_eq!(v.owner, AccountPublicKey([owner; 32]));
        assert_eq!(v.sign_key, AccountPublicKey([sign; 32]));
        assert_eq!(v.caller, AccountPublicKey([caller; 32]));
        assert_eq!(v.stake, Unsigned::from_decimal(stake).unwrap());
        assert_eq!(v.restake, restake);
    }
}

#[test]
fn height_zero_requires_typed_contract_and_validator_ids_at_use() {
    let context = context();
    let reject = |config: Value| {
        let user = user(config);
        let resolved = user.resolve(&context).unwrap();
        Settings::resolve(&resolved, Limits::default()).unwrap_err()
    };
    for name in [
        "contract_owner",
        "staking_contract",
        "rewards_contract",
        "election_contract",
    ] {
        let mut config = fields();
        config.as_object_mut().unwrap().remove(name);
        assert_eq!(reject(config.clone()), Error::Configuration(name));
        config[name] = json!(if name == "contract_owner" {
            contract(1)
        } else {
            account(1)
        });
        assert_eq!(reject(config), Error::Configuration(name));
    }
    for (input, error) in [
        (json!(42), Error::Configuration("initial_validators")),
        (json!([42]), Error::Configuration("validator")),
        (json!([{}]), Error::Configuration("owner")),
        (
            json!([{"owner":contract(1)}]),
            Error::Configuration("owner"),
        ),
        (
            json!([{"owner":format!("{}:1",account(1))}]),
            Error::Configuration("owner"),
        ),
        (
            json!([{"owner":account(1),"caller":contract(2)}]),
            Error::Configuration("caller"),
        ),
        (
            json!([{"owner":account(1),"sign_key":null}]),
            Error::Configuration("sign_key"),
        ),
        (json!([{"owner":account(1),"stake":-1}]), Error::Balance),
        (json!([{"owner":account(1),"stake":"1"}]), Error::Balance),
        (
            json!([{"owner":account(1),"restake":1}]),
            Error::Configuration("restake"),
        ),
    ] {
        let mut config = fields();
        config["initial_validators"] = input;
        assert_eq!(reject(config), error);
    }
}

#[test]
fn selected_plugin_cannot_supply_or_override_user_contract_ids() {
    let mut cfg = fields();
    cfg["initial_validators"] = json!([{"owner":account(5)}]);
    cfg["parent_chain"] = json!({"parent_epoch_length":37});
    for election in [None, Some(json!(contract(33))), Some(json!(false))] {
        let mut ctx = context();
        let mut application = json!({
            "parent_chain":{"parent_epoch_length":11},
            "contract_owner":account(11),"staking_contract":contract(12),
            "rewards_contract":contract(13),"initial_validators":[{}]
        });
        if let Some(value) = election {
            application["election_contract"] = value;
        }
        ctx.set(
            "aecore".into(),
            "consensus".into(),
            json!({"0":{"type":"hyperchain","config":application}}),
        )
        .unwrap();
        let chain =
            |cfg| Chain::resolve(&user(cfg).resolve(&ctx).unwrap(), Some(b"ae_hc_test")).unwrap();
        let settings = chain(cfg.clone());
        let genesis =
            Settings::resolve(&user(cfg.clone()).resolve(&ctx).unwrap(), Limits::default())
                .unwrap();
        let ids = settings.hyperchain_contracts().unwrap().unwrap();
        assert_eq!(ids, genesis.contracts);
        assert_eq!(genesis.validators[0].owner, AccountPublicKey([5; 32]));
        let selected = settings.consensus().genesis();
        let plugin = settings.configured_hyperchain(ids.election).unwrap();
        assert_eq!(plugin.election, [2; 32]);
        assert_eq!(plugin.parent_epoch_length, Some(37u64.into()));
        assert_eq!(selected.config(), &application);
        assert_eq!(settings, chain(cfg.clone()));
        for name in [
            "contract_owner",
            "election_contract",
            "staking_contract",
            "rewards_contract",
        ] {
            let mut other = cfg.clone();
            other[name] = json!(if name == "contract_owner" {
                account(51)
            } else {
                contract(52)
            });
            assert_ne!(settings, chain(other.clone()));
            other.as_object_mut().unwrap().remove(name);
            assert_eq!(
                chain(other).hyperchain_contracts(),
                Err(Error::Configuration(name))
            );
        }
    }
}

#[test]
fn configured_pinning_uses_user_defaults_and_explicit_values_with_same_election() {
    let mut ctx = context();
    let application = json!({
        "election_contract":contract(2),
        "default_pinning_behavior":true,
        "parent_pin_sync_margin":17,
        "parent_chain":{"parent_epoch_length":37}
    });
    ctx.set(
        "aecore".into(),
        "consensus".into(),
        json!({"0":{"type":"hyperchain","config":application}}),
    )
    .unwrap();
    let bind = |cfg| {
        let settings =
            Chain::resolve(&user(cfg).resolve(&ctx).unwrap(), Some(b"ae_hc_test")).unwrap();
        let plugin = settings.configured_hyperchain([2; 32]);
        assert_eq!(settings.consensus().genesis().config(), &application);
        plugin.map(|p| (p.default_pinning, p.pin_sync_margin))
    };
    let mut cfg = fields();
    assert_eq!(bind(cfg.clone()), Ok((false, 0.into())));
    cfg["default_pinning_behavior"] = json!(true);
    cfg["parent_pin_sync_margin"] = serde_json::from_str("18446744073709551616").unwrap();
    let wide = Unsigned::from_field_bytes(&[1, 0, 0, 0, 0, 0, 0, 0, 0]).unwrap();
    assert_eq!(bind(cfg.clone()), Ok((true, wide.clone())));
    cfg["default_pinning_behavior"] = json!(false);
    assert_eq!(bind(cfg.clone()), Ok((false, wide)));
    for field in ["default_pinning_behavior", "parent_pin_sync_margin"] {
        let mut invalid = cfg.clone();
        invalid[field] = json!("invalid");
        assert_eq!(
            bind(invalid),
            Err(crate::configuration::consensus::Error::Hyperchain(
                ae_sync::chain::hyperchain::configuration::Error::Field(field)
            ))
        );
    }
}

#[test]
fn parent_consensus_and_cache_inputs_have_independent_owners() {
    use crate::configuration::consensus::Error::Hyperchain;
    use ae_sync::chain::hyperchain::configuration::Error::Field;
    let bind = |parent: Value, selected: Value| {
        let mut ctx = context();
        ctx.set(
            "aecore".into(),
            "consensus".into(),
            json!({"0":{"type":"hyperchain","config":{"parent_chain":selected}}}),
        )
        .unwrap();
        let mut cfg = fields();
        cfg["parent_chain"] = parent;
        let chain = Chain::resolve(&user(cfg).resolve(&ctx).unwrap(), Some(b"ae_hc_test")).unwrap();
        let plugin = chain.configured_hyperchain([2; 32]);
        (chain, plugin)
    };
    let selected = json!({"start_height":17,"finality":7,"parent_epoch_length":"ignored"});
    let input = json!({"parent_epoch_length":0});
    let (bound, result) = bind(input.clone(), selected.clone());
    let plugin = result.unwrap();
    assert_eq!(plugin.parent_start(), &0.into());
    assert_eq!(plugin.parent_finality(), &5.into());
    assert_eq!(plugin.parent_epoch_length, Some(0.into()));
    assert_eq!(plugin.cache.child_start_height, 17.into());
    assert_eq!(plugin.cache.finality, 7.into());
    for name in ["parent_epoch_length", "start_height", "finality"] {
        let mut changed = input.clone();
        changed[name] = json!(11);
        let (other, plugin) = bind(changed.clone(), selected.clone());
        assert!(plugin.is_ok());
        assert_eq!(bound.consensus(), other.consensus());
        assert_ne!(bound, other);
        changed[name] = json!("invalid");
        assert_eq!(
            bind(changed, selected.clone()).1.err(),
            Some(Hyperchain(Field(name)))
        );
    }
    for name in ["start_height", "finality"] {
        let mut bad = selected.clone();
        bad[name] = json!("invalid");
        assert_eq!(
            bind(input.clone(), bad).1.err(),
            Some(Hyperchain(Field(name)))
        );
    }
    assert_eq!(
        bind(input, json!(false)).1.err(),
        Some(Hyperchain(Field("parent_chain")))
    );
    let absent = bind(json!({}), json!({"parent_epoch_length":37}))
        .1
        .unwrap();
    assert!(absent.parent_epoch_length.is_none());
    let wide: Value = serde_json::from_str("18446744073709551616").unwrap();
    let parent = json!({"parent_epoch_length":wide,"start_height":wide,"finality":wide});
    let plugin = bind(parent, json!({})).1.unwrap();
    let value = Unsigned::from_field_bytes(&[1, 0, 0, 0, 0, 0, 0, 0, 0]).unwrap();
    assert_eq!(plugin.parent_start(), &value);
    assert_eq!(plugin.parent_finality(), &value);
    assert_eq!(plugin.parent_epoch_length, Some(value));
}
