use super::*;
use crate::configuration::{Configuration, application_input::Snapshot};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct InputFile(PathBuf);
impl InputFile {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-gossip-quota-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn context(&self, fields: &str) -> resolution::Context {
        std::fs::write(
            self.0.join("input.config"),
            format!("[{{aecore,[{fields}]}}]."),
        )
        .unwrap();
        let snapshot =
            Snapshot::capture(&["input.config".into()], &self.0, &self.0, &BTreeMap::new())
                .unwrap();
        let mut context = resolution::Context::new(resolution::Directories {
            home: "release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        snapshot.apply(&mut context).unwrap();
        assert!(
            !snapshot
                .retained_only()
                .contains(&("aecore", "sync_max_gossip"))
        );
        context
    }
}
impl Drop for InputFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn policy(context: &resolution::Context, user: Value) -> Policy {
    let configuration = Configuration::from_value(user).unwrap();
    Policy::resolve(&configuration.resolve(context).unwrap()).unwrap()
}
#[test]
fn captured_gossip_quota_keeps_native_getter_values_and_late_positive_integer_domain() {
    let input = InputFile::new();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_discovery_runtime_config.json"
    ))
    .unwrap();
    let mut observed = 0;
    for case in fixture["cases"].as_array().unwrap() {
        if ![
            "defaults",
            "user-gossip",
            "application-gossip",
            "user-precedence-gossip",
            "zero-gossip",
        ]
        .contains(&case["name"].as_str().unwrap())
        {
            continue;
        }
        let fields = case["application"]
            .get("sync_max_gossip")
            .map(|n| format!("{{sync_max_gossip,{n}}}"))
            .unwrap_or_default();
        let selected = policy(&input.context(&fields), case["user"].clone());
        assert_eq!(
            json!(selected.finite().unwrap()),
            case["result"]["max_gossip"]
        );
        observed += 1;
    }
    assert_eq!(observed, 5); // Existing captures observe the getter, not invalid callback execution.
    let huge = (num_bigint::BigInt::from(1u8) << 256usize).to_string();
    let wide = policy(
        &input.context(&format!("{{sync_max_gossip,{huge}}}")),
        json!({}),
    );
    assert_eq!(wide.read().unwrap().count_for(17), 17);
    assert_eq!(wide.finite(), Err(Error::Range("max_gossip")));
    for value in [
        "0",
        "-1",
        "1.0",
        "infinity",
        "undefined",
        "false",
        "[]",
        "[1]",
        "{}",
        "#{a=>1}",
        "<<1>>",
        "<<1:1>>",
        "fun erlang:length/1",
    ] {
        let context = input.context(&format!("{{sync_max_gossip,{value}}}"));
        let selected = policy(&context, json!({}));
        assert_eq!(selected.read(), Err(ReadError::Value), "{value}");
        // Candidate creation leaves invalid captured callbacks unused.
        let configuration = Configuration::from_value(json!({})).unwrap();
        Discovery::resolve(&configuration.resolve(&context).unwrap()).unwrap();
        assert!(
            policy(&context, json!({"sync":{"max_gossip":0}}))
                .read()
                .unwrap()
                .is_legacy_zero()
        );
    }
    let mut context = input
        .context(r#"{sync_max_gossip,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}"#);
    let captured = policy(&context, json!({}));
    assert_eq!(captured.read(), Err(ReadError::Expansion));
    assert!(matches!(
        captured.finite(),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    context
        .set("aecore".into(), "sync_max_gossip".into(), json!(0))
        .unwrap();
    assert!(policy(&context, json!({})).read().unwrap().is_legacy_zero());
    assert_eq!(captured.read(), Err(ReadError::Expansion));
    context
        .set("aecore".into(), "sync_max_gossip".into(), json!(1.5))
        .unwrap();
    let configuration = Configuration::from_value(json!({})).unwrap();
    assert!(Policy::resolve(&configuration.resolve(&context).unwrap()).is_err());
    assert_eq!(policy(&input.context(""), json!({})).finite(), Ok(16));
}
#[test]
fn captured_gossip_quota_identity_includes_origin_raw_type_and_selected_expansion() {
    let input = InputFile::new();
    let integer = policy(&input.context("{sync_max_gossip,1}"), json!({}));
    let float = policy(&input.context("{sync_max_gossip,1.0}"), json!({}));
    assert_ne!(integer, float);
    assert_ne!(
        integer,
        policy(&input.context(""), json!({"sync":{"max_gossip":1}}))
    );
    let a = policy(
        &input.context(r#"{sync_max_gossip,{'$value',"$env(n)"}},{n,2},{unrelated,a}"#),
        json!({}),
    );
    let b = policy(
        &input.context(r#"{sync_max_gossip,{'$value',"$env(n)"}},{n,2},{unrelated,b}"#),
        json!({}),
    );
    let c = policy(
        &input.context(r#"{sync_max_gossip,{'$value',"$env(n)"}},{n,3},{unrelated,b}"#),
        json!({}),
    );
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_eq!(a.read().unwrap().count_for(10), 2);
    assert_eq!(c.read().unwrap().count_for(10), 3);
    let a = policy(&input.context("{sync_max_gossip,bad_a}"), json!({}));
    let b = policy(&input.context("{sync_max_gossip,bad_b}"), json!({}));
    assert_ne!(a, b);
    assert_eq!(a.read(), b.read());
    let cycle = r#"{sync_max_gossip,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}"#;
    assert_eq!(
        policy(&input.context(cycle), json!({})),
        policy(&input.context(cycle), json!({}))
    );
}
