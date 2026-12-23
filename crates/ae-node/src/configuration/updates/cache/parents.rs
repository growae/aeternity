use super::*;
use crate::configuration::Format;
use resolution::{ApplicationMode, Context, Directories};
use serde_json::json;
use std::path::Path;

#[test]
fn empty_parents_preserve_absence_of_user_leaves() {
    let empty = Configuration::parse(b"system: {}\nchain: {}\n", Format::Yaml).unwrap();
    let absent = Configuration::empty();
    for key in ["system", "chain"] {
        assert_eq!(absent.get_or_schema_default(&[key]), None);
        assert_eq!(empty.get(&[key]), Some(&json!({})));
        let name = format!("AE__{}", key.to_uppercase());
        for value in ["false", r#"{"unknown_child":true}"#] {
            assert!(
                empty
                    .with_environment(&[(name.clone(), value.into())].into())
                    .is_err()
            );
        }
    }
    for (key, default) in [
        ("db_direct_access", true),
        ("db_commit_bypass", true),
        ("db_safe_access", false),
    ] {
        let path = ["chain", key];
        assert_eq!(empty.get(&path), None);
        assert_eq!(empty.get_or_schema_default(&path), Some(&json!(default)));
    }
}

#[test]
fn nested_overrides_survive_patches_but_not_replacement() {
    let context = Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let configuration = Configuration::from_value(json!({
        "system":{"dev_mode":true},
        "chain":{"db_direct_access":false,"garbage_collection":{"minimum_height":45,"trees":["calls"]}}
    })).unwrap().with_environment(&[
        ("AE__SYSTEM".into(), r#"{"maintenance_mode":true,"offline_mode":true}"#.into()),
        ("AE__SYSTEM__MAINTENANCE_MODE".into(), "false".into()),
        ("AE__CHAIN".into(), r#"{"db_commit_bypass":false,"db_safe_access":false,"garbage_collection":{"enabled":true}}"#.into()),
        ("AE__CHAIN__DB_SAFE_ACCESS".into(), "true".into()),
        ("AE__CHAIN__GARBAGE_COLLECTION".into(), r#"{"history":100,"trees":["accounts"]}"#.into()),
        ("AE__CHAIN__GARBAGE_COLLECTION__HISTORY".into(), "200".into()),
    ].into()).unwrap();
    let inspect = |cfg: &Configuration| {
        let r = cfg.resolve(&context).unwrap();
        let gc = runtime::Core::resolve(&r, Path::new("/workspace"))
            .unwrap()
            .garbage_collection();
        (
            r.mode().unwrap().application(),
            gc.enabled,
            gc.history,
            gc.minimum_height,
        )
    };
    assert_eq!(
        inspect(&configuration),
        (ApplicationMode::Offline, true, 200, 45)
    );
    assert_eq!(
        configuration.get(&["chain"]),
        Some(&json!({
            "db_direct_access":false,"db_commit_bypass":false,"db_safe_access":true,
            "garbage_collection":{"enabled":true,"history":200,"minimum_height":45,"trees":["accounts"]}
        }))
    );

    let network = ae_protocol::NetworkProfile::custom(
        b"ae_config_settings".to_vec(),
        vec![ae_protocol::Activation {
            height: 0,
            protocol: ae_protocol::Protocol::Roma,
        }],
    )
    .unwrap();
    let db = ae_storage::Database::open_in_memory(
        ae_chain::repository::Identity::new(
            &network,
            ae_types::Hash256::ZERO,
            ae_types::Hash256::ZERO,
        ),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let parent = resilience::Parent::new(
        Arc::new(db),
        resilience::Config {
            initial: policy(&configuration, &context).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let cache = Owner::new(configuration, Arc::new(context.clone()), parent.source()).unwrap();
    let client = cache.client();
    let current = || client.snapshot().unwrap().configuration;
    let patch = || {
        Configuration::from_value(
            json!({"system":{"offline_mode":false},"chain":{"garbage_collection":{}}}),
        )
        .unwrap()
    };
    assert_eq!(
        client.update(patch(), false, Some(0), || false),
        Err(Error::Closed)
    );
    assert_eq!(
        inspect(&current()),
        (ApplicationMode::Offline, true, 200, 45)
    );
    client.update(patch(), false, Some(0), || true).unwrap();
    let previous = current();
    let empty = Configuration::from_value(json!({"system":{},"chain":{}})).unwrap();
    cache
        .install_service_inputs(empty.clone(), Arc::new(context.clone()))
        .unwrap();
    assert_eq!(current().user_map(), empty.user_map());
    assert_eq!(
        inspect(&current()),
        (ApplicationMode::Normal, false, 15000, 0)
    );
    assert_eq!(
        inspect(&previous),
        (ApplicationMode::Development, true, 200, 45)
    );
}
