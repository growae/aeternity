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
            "ae-pool-interval-{}-{}",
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
                .contains(&("aecore", "mempool_sync_interval"))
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
fn captured_interval_matches_native_getters_and_defers_only_captured_domain_errors() {
    let input = InputFile::new();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_network_runtime_config.json"
    ))
    .unwrap();
    for index in [0, 55, 56, 57] {
        let row = &fixture["cases"][index];
        let fields = row["application"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| format!("{{{key},{value}}}"))
            .collect::<Vec<_>>()
            .join(",");
        let context = input.context(&fields);
        let configuration = Configuration::from_value(row["user"].clone()).unwrap();
        let resolved = configuration.resolve(&context).unwrap();
        let selected = Policy::resolve(&resolved).unwrap();
        let expected = row["result"]["pool_sync_interval"].as_u64().unwrap();
        assert_eq!(Source::read(&selected).unwrap().millis(), expected);
        assert_eq!(
            Network::resolve(&resolved).unwrap().pool_sync_ms(),
            expected
        );
    }
    for (term, expected) in [
        ("0", 0),
        ("1", 1),
        ("9223372035000", ae_sync::pool::interval::CAPTURED_MAX_MS),
    ] {
        let context = input.context(&format!("{{mempool_sync_interval,{term}}}"));
        assert_eq!(
            Source::read(&policy(&context, json!({}))).unwrap().millis(),
            expected
        );
    }
    for term in [
        "-1",
        "0.0",
        "infinity",
        "undefined",
        "false",
        "[]",
        "\"12\"",
        "<<\"12\">>",
        "#{a=>1}",
    ] {
        let context = input.context(&format!("{{mempool_sync_interval,{term}}}"));
        let configuration = Configuration::empty();
        let resolved = configuration.resolve(&context).unwrap();
        let selected = Policy::resolve(&resolved).unwrap();
        assert_eq!(Source::read(&selected), Err(ReadError::Value), "{term}");
        assert!(Network::resolve(&resolved).is_err());
        let live = Network::resolve_live(&resolved).unwrap();
        let mut config = ae_sync::runtime::connection::Config::default();
        live.apply(&mut config);
        assert_eq!(
            config.network.pool_interval.unwrap().read(),
            Err(ReadError::Value)
        );
        assert_eq!(
            Source::read(&policy(&context, json!({"mempool":{"sync_interval":0}})))
                .unwrap()
                .millis(),
            0
        );
    }
    for term in ["9223372035001", "340282366920938463463374607431768211456"] {
        let context = input.context(&format!("{{mempool_sync_interval,{term}}}"));
        assert_eq!(
            Source::read(&policy(&context, json!({}))),
            Err(ReadError::TimerRange)
        );
    }
    let mut context = input.context(
        r#"{mempool_sync_interval,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}"#,
    );
    let selected = policy(&context, json!({}));
    assert_eq!(Source::read(&selected), Err(ReadError::Expansion));
    assert!(Network::resolve(&Configuration::empty().resolve(&context).unwrap()).is_err());
    Network::resolve_live(&Configuration::empty().resolve(&context).unwrap()).unwrap();
    context
        .set("aecore".into(), "mempool_sync_interval".into(), json!(0))
        .unwrap();
    assert_eq!(
        Source::read(&policy(&context, json!({}))).unwrap().millis(),
        0
    );
    assert_eq!(Source::read(&selected), Err(ReadError::Expansion));
    context
        .set("aecore".into(), "mempool_sync_interval".into(), json!(-1))
        .unwrap();
    assert!(Policy::resolve(&Configuration::empty().resolve(&context).unwrap()).is_err());
    // Legacy representability remains eager and platform-specific, without the
    // narrower captured ceiling. This does not assert native clock acceptance.
    context
        .set(
            "aecore".into(),
            "mempool_sync_interval".into(),
            json!(u64::MAX),
        )
        .unwrap();
    let expected = tokio::time::Instant::now()
        .checked_add(Duration::from_millis(u64::MAX))
        .is_some();
    let legacy = Policy::resolve(&Configuration::empty().resolve(&context).unwrap());
    assert_eq!(legacy.is_ok(), expected);
    if let Ok(legacy) = legacy {
        assert_eq!(legacy.legacy(), Some(u64::MAX));
    }
}
#[test]
fn signed_user_interval_defers_timer_failure_without_changing_eager_resolution() {
    let input = InputFile::new();
    let context = input.context("{mempool_sync_interval,123}");
    let mut prior = None;
    for (text, failure) in [
        ("-1", ReadError::Value),
        ("-2", ReadError::Value),
        ("-18446744073709551617", ReadError::Value),
        ("18446744073709551616", ReadError::TimerRange),
    ] {
        let raw: Value = serde_json::from_str(text).unwrap();
        let configuration =
            Configuration::from_value(json!({"mempool":{"sync_interval":raw}})).unwrap();
        let resolved = configuration.resolve(&context).unwrap();
        assert_eq!(
            Network::resolve(&resolved).unwrap_err(),
            Error::Range("mempool.sync_interval")
        );
        let live = Network::resolve_live(&resolved).unwrap();
        let mut target = ae_sync::runtime::connection::Config::default();
        live.apply(&mut target);
        let reader = target.network.pool_interval.unwrap();
        assert_eq!(reader.read(), Err(failure), "{text}");
        let current = Policy::resolve(&resolved).unwrap();
        assert_ne!(prior.as_ref(), Some(&current));
        prior = Some(current);
    }
}

#[test]
fn interval_snapshot_identity_preserves_selected_raw_terms_errors_and_origin() {
    let input = InputFile::new();
    let a = policy(
        &input.context(r#"{mempool_sync_interval,{'$value',"$env(n)"}},{n,10},{other,a}"#),
        json!({}),
    );
    let same = policy(
        &input.context(r#"{mempool_sync_interval,{'$value',"$env(n)"}},{n,10},{other,b}"#),
        json!({}),
    );
    let changed = policy(
        &input.context(r#"{mempool_sync_interval,{'$value',"$env(n)"}},{n,20},{other,b}"#),
        json!({}),
    );
    assert_eq!(a, same);
    assert_ne!(a, changed);
    assert_eq!(Source::read(&a).unwrap().millis(), 10);
    assert_eq!(Source::read(&changed).unwrap().millis(), 20);
    assert_ne!(
        policy(&input.context("{mempool_sync_interval,bad_a}"), json!({})),
        policy(&input.context("{mempool_sync_interval,bad_b}"), json!({}))
    );
    assert_ne!(
        policy(&input.context("{mempool_sync_interval,0}"), json!({})),
        policy(&input.context("{mempool_sync_interval,0.0}"), json!({}))
    );
    assert_ne!(
        policy(&input.context("{mempool_sync_interval,10}"), json!({})),
        policy(&input.context(""), json!({"mempool":{"sync_interval":10}}))
    );
}
