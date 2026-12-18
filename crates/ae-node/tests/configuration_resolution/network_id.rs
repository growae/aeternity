use super::*;
use ae_node::configuration::{
    application_input::{AecoreArguments, Snapshot},
    chain::Settings,
};
use ae_protocol::{NetworkProfile, Protocol};
use std::sync::Arc;

const FILE: &str = r#"{network_id,<<"ae_file">>}"#;
const SETUP: &str = r#"{alias,<<"ae_setup">>},{network_id,{'$value',"$env(alias)"}}"#;

fn captured(fields: &str, argument: Option<&str>) -> Context {
    let directory = Directory::new();
    fs::write(
        directory.0.join("input.config"),
        format!("[{{aecore,[{fields}]}}].\n"),
    )
    .unwrap();
    let mut arguments = AecoreArguments::default();
    if let Some(value) = argument {
        arguments
            .push(&["network_id".into(), value.into()])
            .unwrap();
    }
    let snapshot = Snapshot::capture_with_aecore(
        &["input.config".into()],
        &directory.0,
        &directory.0,
        &Default::default(),
        &arguments,
    )
    .unwrap();
    assert!(!snapshot.retained_only().contains(&("aecore", "network_id")));
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    ctx
}

#[test]
fn binary_or_undefined_and_development_inference_match_governance() {
    let dev = json!({"system":{"dev_mode":true}});
    let user_dev = json!({"fork_management":{"network_id":"ae_dev"}});
    let explicit_false =
        json!({"fork_management":{"network_id":"ae_dev"},"system":{"dev_mode":false}});
    let cases: &[(&str, Value, &[u8], bool)] = &[
        ("", json!({}), b"ae_mainnet", false),
        ("", dev.clone(), b"ae_dev", true),
        (FILE, json!({}), b"ae_file", false),
        (SETUP, json!({}), b"ae_setup", false),
        (r#"{network_id,<<"ae_dev">>}"#, json!({}), b"ae_dev", false),
        (FILE, dev.clone(), b"ae_file", true),
        ("{network_id,undefined}", dev, b"ae_dev", true),
        (
            r#"{network_id,{'$value',"$env(absent)"}}"#,
            json!({}),
            b"ae_mainnet",
            false,
        ),
        ("{network_id,<<0,255,17>>}", json!({}), &[0, 255, 17], false),
        ("{network_id,<<>>}", json!({}), b"", false),
        (FILE, explicit_false, b"ae_dev", false),
        (FILE, user_dev, b"ae_dev", true),
    ];
    for (fields, user, expected, development) in cases {
        let ctx = captured(fields, None);
        let cfg = Configuration::from_value(user.clone()).unwrap();
        let resolved = cfg.resolve(&ctx).unwrap();
        assert_eq!(
            resolved.network_id(None).unwrap(),
            *expected,
            "{fields} {user}"
        );
        assert_eq!(
            resolved.mode().unwrap().development,
            *development,
            "{fields} {user}"
        );
    }
}

#[test]
fn command_user_embedding_argument_and_file_are_ordered_and_lazy() {
    let empty = Configuration::empty();
    let user =
        Configuration::from_value(json!({"fork_management":{"network_id":"ae_user"}})).unwrap();
    for fields in [FILE, "{network_id,17}", r#"{network_id,"ae_list"}"#] {
        let ctx = captured(fields, None);
        let resolved = user.resolve(&ctx).unwrap();
        assert_eq!(resolved.network_id(None).unwrap(), b"ae_user");
        assert_eq!(resolved.network_id(Some(b"ae_cli")).unwrap(), b"ae_cli");
        let resolved = empty.resolve(&ctx).unwrap();
        assert_eq!(resolved.network_id(Some(b"ae_cli")).unwrap(), b"ae_cli");
        if fields != FILE {
            assert_eq!(resolved.network_id(None), Err(Error::Field("network_id")));
        }
    }
    let mut ctx = captured(FILE, Some(r#"<<"ae_argument">>"#));
    assert_eq!(
        empty.resolve(&ctx).unwrap().network_id(None).unwrap(),
        b"ae_argument"
    );
    ctx.set("aecore".into(), "network_id".into(), json!("ae_embedded"))
        .unwrap();
    assert_eq!(
        empty.resolve(&ctx).unwrap().network_id(None).unwrap(),
        b"ae_embedded"
    );
    assert_eq!(
        user.resolve(&ctx).unwrap().network_id(None).unwrap(),
        b"ae_user"
    );
}

#[test]
fn captured_id_selects_chain_profile_and_preserves_fixed_schedules() {
    let custom = Configuration::from_value(json!({"chain":{
        "hard_forks":{"1":0,"5":12},"consensus":{"0":{"type":"on_demand"}}
    }}))
    .unwrap();
    let pinned = custom.capture(Arc::new(captured(SETUP, None))).unwrap();
    let public = Configuration::from_value(json!({"chain":{"hard_forks":{"1":0,"5":12}}})).unwrap();
    for profile in [NetworkProfile::mainnet(), NetworkProfile::uat()] {
        let name = std::str::from_utf8(profile.network_id()).unwrap();
        let ctx = captured(&format!(r#"{{network_id,<<"{name}">>}}"#), None);
        let settings = Settings::resolve(&public.resolve(&ctx).unwrap(), None).unwrap();
        assert_eq!(settings.profile(), &profile);
    }
    let settings = Settings::resolve(&pinned.resolved(), None).unwrap();
    assert_eq!(settings.profile().network_id(), b"ae_setup");
    assert_eq!(settings.profile().scheduled_protocol_at(11), Protocol::Roma);
    assert_eq!(settings.profile().scheduled_protocol_at(12), Protocol::Iris);
}

#[test]
fn binary_capture_uses_the_same_bound_as_command_line() {
    let cfg = Configuration::empty();
    let ctx = captured("{network_id,<<0:524288>>}", None);
    assert_eq!(
        cfg.resolve(&ctx).unwrap().network_id(None).unwrap().len(),
        65536
    );
    let ctx = captured("{network_id,<<0:524296>>}", None);
    assert_eq!(
        cfg.resolve(&ctx).unwrap().network_id(None),
        Err(Error::Limit)
    );
}
