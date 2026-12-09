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
            "ae-gossip-capacity-{}-{}",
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
        assert!(!snapshot.retained_only().contains(&("aecore", "cache_size")));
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
fn captured_cache_size_preserves_numeric_terms_precedence_and_late_expansion_errors() {
    let input = InputFile::new();
    for (value, at_zero, at_one, at_two) in [
        ("-7", true, true, true),
        ("0", true, true, true),
        ("1", false, true, true),
        ("1.5", false, false, true),
        ("-0.0", true, true, true),
        ("-0.5", true, true, true),
        ("9007199254740993", false, false, false),
    ] {
        let context = input.context(&format!("{{cache_size,{value}}}"));
        let capacity = policy(&context, json!({})).threshold().unwrap();
        assert_eq!(
            (
                capacity.reached(0),
                capacity.reached(1),
                capacity.reached(2)
            ),
            (at_zero, at_one, at_two),
            "{value}"
        );
    }
    for value in [
        "infinity",
        "false",
        "[]",
        "[1,2]",
        "[1|tail]",
        "{}",
        "#{a=>1}",
        "<<1,2>>",
        "<<1:1>>",
        "fun erlang:length/1",
    ] {
        let context = input.context(&format!("{{cache_size,{value}}}"));
        let policy = policy(&context, json!({}));
        assert!(!policy.threshold().unwrap().reached(usize::MAX), "{value}");
        assert_eq!(policy.capacity(), Err(CapacityUnavailable));
        assert_eq!(policy.integer(), Err(Error::Field("cache_size")));
    }
    let mut context =
        input.context(r#"{cache_size,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}"#);
    let captured = policy(&context, json!({}));
    let configuration = Configuration::from_value(json!({})).unwrap();
    // The complete core constructs without consuming the captured callback.
    let core = Core::resolve(
        &configuration.resolve(&context).unwrap(),
        Path::new("/startup"),
    )
    .unwrap();
    assert_eq!(
        core.cache_source().threshold(),
        Err(CapacityReadError::Expansion)
    );
    assert_eq!(captured.threshold(), Err(CapacityReadError::Expansion));
    assert!(matches!(
        core.cache_size(),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    assert_eq!(
        *policy(&context, json!({"mempool":{"cache_size":2}}))
            .capacity()
            .unwrap(),
        BigInt::from(2)
    );
    context
        .set("aecore".into(), "cache_size".into(), json!(3))
        .unwrap();
    assert_eq!(
        *policy(&context, json!({})).capacity().unwrap(),
        BigInt::from(3)
    );
    assert_eq!(
        *policy(&context, json!({"mempool":{"cache_size":4}}))
            .capacity()
            .unwrap(),
        BigInt::from(4)
    );
    context
        .set("aecore".into(), "cache_size".into(), json!(1.5))
        .unwrap();
    assert!(Policy::resolve(&configuration.resolve(&context).unwrap()).is_err());
    assert_eq!(captured.threshold(), Err(CapacityReadError::Expansion));
    assert_eq!(
        *policy(&input.context(""), json!({})).capacity().unwrap(),
        BigInt::from(200)
    );
}

#[test]
fn captured_cache_identity_retains_raw_types_and_referenced_snapshot_values() {
    let input = InputFile::new();
    let integer = policy(&input.context("{cache_size,1}"), json!({}));
    let float = policy(&input.context("{cache_size,1.0}"), json!({}));
    assert_ne!(integer, float);
    assert_eq!(
        integer.threshold().unwrap().reached(1),
        float.threshold().unwrap().reached(1)
    );
    let a = policy(
        &input.context(r#"{cache_size,{'$value',"$env(n)"}},{n,1.5},{unrelated,a}"#),
        json!({}),
    );
    let b = policy(
        &input.context(r#"{cache_size,{'$value',"$env(n)"}},{n,1.5},{unrelated,b}"#),
        json!({}),
    );
    let c = policy(
        &input.context(r#"{cache_size,{'$value',"$env(n)"}},{n,2.5},{unrelated,b}"#),
        json!({}),
    );
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert!(a.threshold().unwrap().reached(2));
    assert!(!c.threshold().unwrap().reached(2));
    let x = policy(
        &input.context(r#"{cache_size,{'$value',"$env(n)"}},{n,a}"#),
        json!({}),
    );
    let y = policy(
        &input.context(r#"{cache_size,{'$value',"$env(n)"}},{n,b}"#),
        json!({}),
    );
    assert_ne!(x, y);
    assert_eq!(x.threshold().unwrap(), y.threshold().unwrap());
    let cycle = r#"{cache_size,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}"#;
    let x = policy(&input.context(cycle), json!({}));
    let y = policy(&input.context(cycle), json!({}));
    assert_eq!(x, y);
    assert_eq!(x.threshold(), Err(CapacityReadError::Expansion));
}
