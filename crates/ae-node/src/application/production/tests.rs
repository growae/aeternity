use super::*;

mod candidate_timeout;
use configuration::{
    Configuration,
    resolution::{Context, Directories},
};
use num_bigint::BigInt;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_conductor_startup.json"
    ))
    .unwrap()
}
fn context() -> Context {
    Context::new(Directories {
        home: "/release".into(),
        data: "/data".into(),
        log: "/log".into(),
    })
    .unwrap()
}
fn number(n: &BigInt) -> Value {
    serde_json::from_str(&n.to_string()).unwrap()
}
fn definition(m: &mining::Miner, bits: &BigInt) -> Value {
    json!({"executable":m.executable,"executable_group":m.executable_group,"extra_args":m.extra_args,"hex_encoded_header":m.hex_encoded_header,"repeats":number(&m.repeats),"edge_bits":number(bits),"addressed_instances":m.addressed_instances.as_ref().map(|xs|xs.iter().map(number).collect::<Vec<_>>())})
}

#[test]
fn development_strict_top_is_visible_and_matches_producer_precedence() {
    use configuration::dev_mode::suggest_mining_defaults;
    const KEY: &str = "strictly_follow_top";
    for (user, application, visible, effective) in [
        (json!({}), None, None, false),
        // App settings alone must not enable development or populate user fields.
        (json!({}), Some(true), None, true),
        (json!({"system":{"dev_mode":true}}), None, Some(true), true),
        (
            json!({"fork_management":{"network_id":"ae_dev"}}),
            Some(false),
            Some(true),
            true,
        ),
        (
            json!({"system":{"dev_mode":false},"fork_management":{"network_id":"ae_dev"}}),
            Some(false),
            None,
            false,
        ),
        (
            json!({"system":{"dev_mode":true,"offline_mode":true}}),
            Some(false),
            Some(true),
            true,
        ),
        (
            json!({"system":{"dev_mode":true,"maintenance_mode":true}}),
            Some(false),
            Some(true),
            true,
        ),
        (
            json!({"system":{"dev_mode":true},"mining":{"strictly_follow_top":false}}),
            Some(true),
            Some(false),
            false,
        ),
        (
            json!({"system":{"dev_mode":true},"mining":{"strictly_follow_top":true}}),
            Some(false),
            Some(true),
            true,
        ),
    ] {
        let mut ctx = context();
        if let Some(value) = application {
            ctx.set("aecore".into(), "network_id".into(), json!("ae_dev"))
                .unwrap();
            ctx.set("aecore".into(), KEY.into(), json!(value)).unwrap();
        }
        let ctx = std::sync::Arc::new(ctx);
        let input = Configuration::from_value(user.clone()).unwrap();
        let config = suggest_mining_defaults(&input, &ctx).unwrap();
        assert_eq!(input.user_map(), &user);
        assert_eq!(suggest_mining_defaults(&config, &ctx).unwrap(), config);
        let expected = visible.map(Value::Bool);
        assert_eq!(config.get(&["mining", KEY]), expected.as_ref(), "{user}");
        let snapshot = config.capture(ctx).unwrap();
        let resolved = snapshot.resolved();
        assert_eq!(
            resolved.get(&["mining", KEY]).unwrap(),
            expected.as_ref(),
            "{user}"
        );
        let plan = Plan::resolve(&resolved, runtime::Family::OnDemand, false).unwrap();
        assert_eq!(plan.strict, effective, "{user}");
        assert_eq!(
            plan.beneficiary.is_some(),
            resolved.mode().unwrap().development,
            "{user}"
        );
    }
}

#[test]
fn native_constructor_consumes_selected_instances_in_every_pow_mode() {
    let data = fixture();
    let mut compared = 0;
    let mut accepted = 0;
    let mut schema_rejected = 0;
    for row in data["constructors"].as_array().unwrap() {
        let mut user = json!({"mining":{"cuckoo":row["user"],"autostart":row["options"][0][1],"strictly_follow_top":false}});
        if row["beneficiary"] == true {
            user["mining"]["beneficiary"] = json!(ae_codec::api::encode(
                ae_codec::api::ApiType::AccountPubkey,
                &[7; 32]
            ));
        }
        let cfg = match Configuration::from_value(user) {
            Ok(cfg) => cfg,
            Err(_) => {
                // These raw native function inputs do not pass the user-file
                // schema. Keep that boundary separate from constructor parity.
                assert!(matches!(
                    row["name"].as_str().unwrap(),
                    "zero_instances"
                        | "missing_executable"
                        | "bad_addresses"
                        | "unused_unknown_group"
                        | "deprecated_zero"
                ));
                schema_rejected += 1;
                continue;
            }
        };
        let mut ctx = context();
        if !row["system"].is_null() {
            ctx.set("aecore".into(), "aec_mining".into(), row["system"].clone())
                .unwrap();
        }
        let resolved = cfg.resolve(&ctx).unwrap();
        let family = if row["consensus"] == "aec_consensus_on_demand" {
            runtime::Family::OnDemand
        } else {
            runtime::Family::Cuckoo
        };
        let plan = Plan::resolve(&resolved, family, row["stratum"].as_bool().unwrap()).unwrap();
        assert_eq!(plan.autostart, row["options"][0][1] == true);
        assert!(!plan.strict);
        assert_eq!(
            plan.beneficiary.is_some(),
            row["beneficiary"] == true && row["stratum"] == false
        );
        let parsed = Plan::miners(&resolved);
        let native = &row["result"]["constructor"];
        compared += 1;
        if native["status"] == "exception" {
            let error = parsed.unwrap_err();
            assert_eq!(error.phase, "miner configuration", "{row}");
            continue;
        }
        let parsed = parsed.unwrap_or_else(|e| panic!("{e:?}: {row}"));
        let instances: Vec<_> = parsed.instances().unwrap().iter().map(|i|json!({"id":i.native_id,"device":i.device.as_ref().map(number),"config":definition(&parsed.miners[i.configuration_index],&parsed.edge_bits)})).collect();
        assert_eq!(json!(instances), native["state"]["instances"], "{row}");
        assert_eq!(native["state"]["leader"], false);
        assert_eq!(native["state"]["keys_ready"], false);
        assert_eq!(native["init_continue_queued"], true);
        accepted += 1;
    }
    assert_eq!((compared, accepted, schema_rejected), (144, 112, 80));
}

#[test]
fn native_constructor_options_precede_mode_and_instance_consumption() {
    let data = fixture();
    let mut compared = 0;
    for row in data["options"].as_array().unwrap() {
        if row["name"] == "first_option_wins" {
            // The typed Rust input is a map, not an Erlang proplist with duplicates.
            continue;
        }
        let mut user = json!({"mining":{"cuckoo":{"miners":[]},"beneficiary":ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey,&[7;32])}});
        let mut ctx = context();
        for entry in row["application"].as_array().unwrap() {
            ctx.set(
                "aecore".into(),
                entry[0].as_str().unwrap().into(),
                entry[1].clone(),
            )
            .unwrap();
        }
        for entry in row["options"].as_array().unwrap() {
            let key = entry[0].as_str().unwrap();
            if entry[1].is_boolean() {
                user["mining"][key] = entry[1].clone();
            } else {
                // Invalid user-file booleans fail schema validation earlier.
                // The application source reaches the native set_option guard.
                ctx.set("aecore".into(), key.into(), entry[1].clone())
                    .unwrap();
            }
        }
        let cfg = Configuration::from_value(user).unwrap();
        let resolved = cfg.resolve(&ctx).unwrap();
        let result = Plan::resolve(
            &resolved,
            runtime::Family::OnDemand,
            row["stratum"].as_bool().unwrap(),
        );
        let native = &row["result"]["constructor"];
        if native["status"] == "exception" {
            let error = match result {
                Ok(_) => panic!("{row}"),
                Err(e) => e,
            };
            assert_eq!(error.phase, "production configuration");
            assert!(
                !native["effects"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|e| e == "stratum_config" || e == "reward_keys")
            );
        } else {
            let plan = result.unwrap();
            assert_eq!(plan.autostart, native["state"]["producing"] == "running");
            assert_eq!(
                plan.strict,
                native["state"]["options"]["strictly_follow_top"] == true
            );
        }
        compared += 1;
    }
    assert_eq!(compared, 10);
}

#[test]
fn stratum_keeps_native_manual_beneficiary_resolution_separate_from_pool_work() {
    let data: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_stratum_beneficiary.json"
    ))
    .unwrap();
    let mut compared = 0;
    for row in data["rows"].as_array().unwrap() {
        let cfg = Configuration::from_value(json!({})).unwrap();
        let mut ctx = context();
        if !row["configured"].is_null() {
            ctx.set(
                "aecore".into(),
                "beneficiary".into(),
                row["configured"].clone(),
            )
            .unwrap();
        }
        let resolved = cfg.resolve(&ctx).unwrap();
        let plan = Plan::resolve(&resolved, runtime::Family::Cuckoo, true).unwrap();
        assert!(plan.beneficiary.is_none());
        let actual = match Plan::command_beneficiary(&resolved).unwrap() {
            Ok(Some(key)) => json!({"result":"ok","beneficiary":hex::encode(key.0)}),
            Ok(None) => json!({"result":"{error,beneficiary_not_configured}"}),
            Err(ae_codec::api::SafeDecodeError::InvalidEncoding) => {
                json!({"result":"{error,{beneficiary_error,invalid_encoding}}"})
            }
            Err(ae_codec::api::SafeDecodeError::InvalidPrefix) => {
                json!({"result":"{error,{beneficiary_error,invalid_prefix}}"})
            }
        };
        assert_eq!(actual, row["next"], "{row}");
        assert_eq!(row["pending_beneficiary"], format!("{:064x}", 42));
        compared += 1;
    }
    assert_eq!(compared, 32);
}

mod operator_production {
    use super::*;
    use configuration::application_input::{AecoreArguments, Snapshot};

    fn address(byte: u8) -> String {
        ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &[byte; 32])
    }

    fn capture(pairs: &[(&str, &str)]) -> (Context, Snapshot) {
        let mut args = AecoreArguments::default();
        for &(key, value) in pairs {
            args.push(&[key.into(), value.into()]).unwrap();
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let snapshot =
            Snapshot::capture_with_aecore(&[], root, root, &Default::default(), &args).unwrap();
        let mut ctx = context();
        snapshot.apply(&mut ctx).unwrap();
        (ctx, snapshot)
    }

    #[test]
    fn operator_startup_uses_raw_flags_and_expanded_beneficiary_and_timeout() {
        let (ctx, snapshot) = capture(&[
            ("autostart", "true"),
            ("destination", &format!("<<\"{}\">>", address(7))),
            ("beneficiary", r#"{'$value',"$env(destination)"}"#),
            ("delay", "250"),
            ("mining_attempt_timeout", r#"{'$value',"$env(delay)"}"#),
        ]);
        let cfg = Configuration::empty();
        let resolved = cfg.resolve(&ctx).unwrap();
        for family in [runtime::Family::Cuckoo, runtime::Family::OnDemand] {
            let plan = Plan::resolve(&resolved, family, false).unwrap();
            assert!(plan.autostart);
            assert_eq!(plan.beneficiary, Some(AccountPublicKey([7; 32])));
        }
        assert_eq!(
            Plan::command_beneficiary(&resolved).unwrap(),
            Ok(Some(AccountPublicKey([7; 32])))
        );
        assert_eq!(
            Plan::timeout(&resolved).unwrap(),
            Some(Duration::from_millis(250))
        );
        assert_eq!(
            snapshot.retained_only(),
            vec![("aecore", "delay"), ("aecore", "destination")]
        );
    }

    #[test]
    fn operator_timeout_distinguishes_infinity_from_text_and_integers() {
        let cfg = Configuration::empty();
        for (term, expected) in [
            ("infinity", None),
            ("1", Some(Duration::from_millis(1))),
            ("37000", Some(Duration::from_millis(37000))),
        ] {
            let (ctx, _) = capture(&[("mining_attempt_timeout", term)]);
            assert_eq!(
                Plan::timeout(&cfg.resolve(&ctx).unwrap()).unwrap(),
                expected
            );
        }
        for term in [
            "0",
            "-1",
            "1.0",
            "undefined",
            "<<\"infinity\">>",
            "\"infinity\"",
            "18446744073709551616",
        ] {
            let (ctx, _) = capture(&[("mining_attempt_timeout", term)]);
            assert!(
                Plan::timeout(&cfg.resolve(&ctx).unwrap()).is_err(),
                "{term}"
            );
        }
    }

    #[test]
    fn operator_beneficiary_rejects_lists_and_preserves_manual_decode_errors() {
        let cfg = Configuration::empty();
        for term in [
            format!("\"{}\"", address(3)),
            "<<\"bad\">>".to_owned(),
            "undefined".to_owned(),
            "<<255>>".to_owned(),
        ] {
            let (ctx, _) = capture(&[("beneficiary", &term)]);
            let resolved = cfg.resolve(&ctx).unwrap();
            assert!(
                Plan::resolve(&resolved, runtime::Family::Cuckoo, false).is_err(),
                "{term}"
            );
            assert!(Plan::command_beneficiary(&resolved).unwrap().is_err());
            assert!(
                Plan::resolve(&resolved, runtime::Family::Hyperchain, false)
                    .unwrap()
                    .beneficiary
                    .is_none()
            );
        }
    }

    #[test]
    fn operator_autostart_is_not_expanded_and_overrides_are_lazy() {
        let empty = Configuration::empty();
        let (mut ctx, _) = capture(&[
            ("enabled", "true"),
            ("autostart", r#"{'$value',"$env(enabled)"}"#),
            ("beneficiary", "false"),
            ("mining_attempt_timeout", "false"),
        ]);
        assert!(
            Plan::resolve(
                &empty.resolve(&ctx).unwrap(),
                runtime::Family::Hyperchain,
                false
            )
            .is_err()
        );
        ctx.set("aecore".into(), "autostart".into(), json!(true))
            .unwrap();
        ctx.set("aecore".into(), "beneficiary".into(), json!(address(8)))
            .unwrap();
        ctx.set("aecore".into(), "mining_attempt_timeout".into(), json!(33))
            .unwrap();
        let embedded = empty.resolve(&ctx).unwrap();
        let plan = Plan::resolve(&embedded, runtime::Family::Cuckoo, false).unwrap();
        assert!(plan.autostart);
        assert_eq!(plan.beneficiary, Some(AccountPublicKey([8; 32])));
        assert_eq!(
            Plan::timeout(&embedded).unwrap(),
            Some(Duration::from_millis(33))
        );
        let cfg = Configuration::from_value(
            json!({"mining":{"autostart":false,"beneficiary":address(9),"attempt_timeout":12}}),
        )
        .unwrap();
        let user = cfg.resolve(&ctx).unwrap();
        let plan = Plan::resolve(&user, runtime::Family::Cuckoo, false).unwrap();
        assert!(!plan.autostart);
        assert_eq!(plan.beneficiary, Some(AccountPublicKey([9; 32])));
        assert_eq!(
            Plan::timeout(&user).unwrap(),
            Some(Duration::from_millis(12))
        );
    }
}
