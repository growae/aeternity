use super::*;
use ae_node::{application, configuration};
use std::sync::Arc;

fn context(lab: &Lab, miners: Value) -> configuration::resolution::Context {
    let mut context =
        configuration::resolution::Context::new(configuration::resolution::Directories {
            home: lab.0.to_str().unwrap().into(),
            data: lab.0.join("resources").to_str().unwrap().into(),
            log: lab.0.join("log").to_str().unwrap().into(),
        })
        .unwrap();
    context
        .set("aecore".into(), "aec_mining".into(), json!([15, miners]))
        .unwrap();
    context
}
fn config(lab: &Lab, stratum: bool, user: Value) -> Value {
    let mut value = lab.config();
    value["mining"]
        .as_object_mut()
        .unwrap()
        .remove("beneficiary");
    value["mining"]["cuckoo"] = user;
    if stratum {
        value["stratum"] = json!({"enabled":true,"session":{"edge_bits":15},"reward":{"keys":{"dir":"pool-keys"},"beneficiaries":[]}});
    }
    value
}
fn load(
    lab: &Lab,
    user: Value,
    context: configuration::resolution::Context,
) -> Result<application::Prepared, application::Error> {
    application::Prepared::load(
        &configuration::Configuration::from_value(user).unwrap(),
        Arc::new(context),
        &configuration::execution::Specification::from_value(&profile::default_value()).unwrap(),
        application::Options::new(
            lab.0.clone(),
            lab.0.join("chain"),
            ae_node::http::DryRunConfig::new(
                PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
                lab.0.join("dry-run"),
            ),
        ),
    )
}

#[test]
fn application_consumes_miner_configuration_without_local_mining() {
    let native: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_conductor_startup.json")).unwrap();
    let selected = native["constructors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "selected_bad_system" && r["stratum"] == true)
        .unwrap();
    assert_eq!(selected["result"]["constructor"]["status"], "exception");
    assert!(
        selected["result"]["constructor"]["effects"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e == "reward_keys")
    );
    for (kind, stratum) in [
        ("on_demand", false),
        ("pow_cuckoo", false),
        ("pow_cuckoo", true),
    ] {
        let oversized = json!([
            [
                "unused-a",
                "",
                false,
                1,
                (0..40).collect::<Vec<_>>(),
                "aecuckoo"
            ],
            [
                "unused-b",
                "",
                false,
                1,
                (0..40).collect::<Vec<_>>(),
                "aecuckoo"
            ]
        ]);
        for (name, user, system, phase) in [
            (
                "selected",
                json!({}),
                json!("bad_system_list"),
                Some("miner configuration"),
            ),
            (
                "shadowed",
                json!({"miners":[]}),
                json!("bad_system_list"),
                None,
            ),
            (
                "unused-executable",
                json!({}),
                json!([["never-executed", "", false, 900000, [2, 2], "unused-group"]]),
                None,
            ),
            (
                "bounded-expansion",
                json!({}),
                oversized,
                Some("miner configuration"),
            ),
        ] {
            let lab = Lab::new(kind, true);
            let cfg = config(&lab, stratum, user);
            let mut ctx = context(&lab, system);
            // No local work can be dispatched in these modes. Native reads
            // this timeout when dispatching a mining worker, not at init.
            ctx.set(
                "aecore".into(),
                "mining_attempt_timeout".into(),
                json!("unused-invalid-timeout"),
            )
            .unwrap();
            match (load(&lab, cfg, ctx), phase) {
                (Ok(prepared), None) => {
                    if kind == "pow_cuckoo" {
                        assert_eq!(
                            prepared
                                .configured()
                                .chain()
                                .settings()
                                .cuckoo_edge_bits()
                                .get(),
                            15
                        );
                    }
                    drop(prepared);
                }
                (Err(error), Some(phase)) => {
                    assert_eq!(error.phase, phase, "{kind}/{stratum}/{name}: {error:?}")
                }
                (Err(error), None) => panic!("{kind}/{stratum}/{name}: {error:?}"),
                (Ok(_), Some(phase)) => panic!("{kind}/{stratum}/{name}: expected {phase}"),
            }
            let directory = lab.0.join("resources/aestratum/pool-keys");
            assert_eq!(directory.is_dir(), stratum, "{kind}/{name}");
        }
    }
}

#[test]
fn application_missing_beneficiary_autostart_fails_after_instance_consumption() {
    let native: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_conductor_startup.json")).unwrap();
    for (kind, consensus) in [
        ("on_demand", "aec_consensus_on_demand"),
        ("pow_cuckoo", "aec_consensus_bitcoin_ng"),
    ] {
        let observed = native["constructors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["name"] == "unselected_bad_system"
                    && r["consensus"] == consensus
                    && r["stratum"] == false
                    && r["beneficiary"] == false
                    && r["options"][0][1] == true
            })
            .unwrap();
        assert_eq!(observed["result"]["constructor"]["status"], "ok");
        assert_eq!(observed["result"]["continuation"]["status"], "exception");
        assert_eq!(
            observed["result"]["continuation"]["at"],
            json!(["aec_conductor", "start_block_production_", 1])
        );
        let lab = Lab::new(kind, true);
        let mut cfg = config(&lab, false, json!({}));
        cfg["mining"]["autostart"] = json!(true);
        let ctx = context(&lab, json!("bad_system_list"));
        let error = match load(&lab, cfg.clone(), ctx.clone()) {
            Err(e) => e,
            Ok(_) => panic!("invalid miners accepted"),
        };
        assert_eq!(error.phase, "miner configuration");
        cfg["mining"]["cuckoo"] = json!({"miners":[]});
        let error = match load(&lab, cfg, ctx) {
            Err(e) => e,
            Ok(_) => panic!("missing beneficiary accepted"),
        };
        assert_eq!(error.phase, "autostart: beneficiary not configured");
        assert!(!lab.0.join("keys").exists());
    }
}

#[test]
fn application_checks_options_before_reward_keys_and_instances_after_them() {
    let native: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_conductor_startup.json")).unwrap();
    for (option, name) in [
        ("autostart", "malformed_autostart"),
        ("strictly_follow_top", "malformed_strict"),
    ] {
        let observed = native["options"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == name && r["stratum"] == true)
            .unwrap();
        assert_eq!(observed["result"]["constructor"]["status"], "exception");
        assert!(
            !observed["result"]["constructor"]["effects"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e == "reward_keys")
        );
        let lab = Lab::new("pow_cuckoo", true);
        let mut cfg = config(&lab, true, json!({}));
        cfg["mining"].as_object_mut().unwrap().remove(option);
        let mut ctx = context(&lab, json!("bad_system_list"));
        ctx.set("aecore".into(), option.into(), json!("bad_boolean"))
            .unwrap();
        let error = match load(&lab, cfg.clone(), ctx.clone()) {
            Err(e) => e,
            Ok(_) => panic!("invalid option accepted"),
        };
        assert_eq!(error.phase, "production configuration", "{error:?}");
        let directory = lab.0.join("resources/aestratum/pool-keys");
        assert!(!directory.exists());
        ctx.set("aecore".into(), option.into(), json!(false))
            .unwrap();
        let error = match load(&lab, cfg.clone(), ctx.clone()) {
            Err(e) => e,
            Ok(_) => panic!("selected invalid miners accepted"),
        };
        assert_eq!(error.phase, "miner configuration", "{error:?}");
        let public = std::fs::read(directory.join("sign_key.pub")).unwrap();
        let secret = std::fs::read(directory.join("sign_key")).unwrap();
        assert_eq!((public.len(), secret.len()), (32, 64));
        cfg["mining"]["cuckoo"] = json!({"miners":[]});
        let prepared = load(&lab, cfg, ctx).unwrap();
        assert_eq!(
            std::fs::read(directory.join("sign_key.pub")).unwrap(),
            public
        );
        assert_eq!(std::fs::read(directory.join("sign_key")).unwrap(), secret);
        drop(prepared);
    }
}
