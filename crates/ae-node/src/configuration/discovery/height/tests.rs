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
            "ae-gossip-height-{}-{}",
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
                .contains(&("aecore", "gossip_allowed_height_from_top"))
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
fn captured_gossip_height_preserves_numeric_terms_errors_and_precedence_without_eager_reads() {
    let input = InputFile::new();
    for (term, height, top, expected) in [
        ("0", 10, 10, true),
        ("-1", 10, 10, false),
        ("-1", 11, 10, true),
        ("0.5", 9, 10, false),
        ("-0.5", 10, 10, false),
        ("0.0", 9_007_199_254_740_992, 9_007_199_254_740_993, true),
        ("0.0", 9_007_199_254_740_995, 9_007_199_254_740_995, false),
    ] {
        let context = input.context(&format!("{{gossip_allowed_height_from_top,{term}}}"));
        let selected = policy(&context, json!({}));
        assert_eq!(selected.read().unwrap().allows(height, top), Ok(expected));
        Discovery::resolve(&Configuration::empty().resolve(&context).unwrap()).unwrap();
    }
    let huge = (num_bigint::BigInt::from(1u8) << 256usize).to_string();
    let wide = policy(
        &input.context(&format!("{{gossip_allowed_height_from_top,{huge}}}")),
        json!({}),
    );
    assert!(wide.read().unwrap().allows(0, u64::MAX).unwrap());
    assert_eq!(
        wide.finite(),
        Err(Error::Range("gossip_allowed_height_from_top"))
    );
    for term in [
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
        let context = input.context(&format!("{{gossip_allowed_height_from_top,{term}}}"));
        let selected = policy(&context, json!({}));
        assert_eq!(selected.read(), Err(ReadError::Arithmetic), "{term}");
        Discovery::resolve(&Configuration::empty().resolve(&context).unwrap()).unwrap();
        assert_eq!(
            policy(
                &context,
                json!({"sync":{"gossip_allowed_height_from_top":2}})
            )
            .read(),
            Ok(Numeric::from(2))
        );
    }
    let mut context = input.context(r#"{gossip_allowed_height_from_top,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}"#);
    let captured = policy(&context, json!({}));
    assert!(matches!(captured.read(), Err(ReadError::Expansion(_))));
    context
        .set(
            "aecore".into(),
            "gossip_allowed_height_from_top".into(),
            json!(0),
        )
        .unwrap();
    assert_eq!(policy(&context, json!({})).read(), Ok(Numeric::from(0)));
    assert!(matches!(captured.read(), Err(ReadError::Expansion(_))));
    assert_eq!(
        policy(&input.context(""), json!({})).read(),
        Ok(Numeric::from(5))
    );
}

#[test]
fn captured_gossip_height_keeps_snapshot_and_raw_numeric_identity_across_recapture() {
    let input = InputFile::new();
    let a = policy(
        &input.context(
            r#"{gossip_allowed_height_from_top,{'$value',"$env(n)"}},{n,-1},{unrelated,a}"#,
        ),
        json!({}),
    );
    let same = policy(
        &input.context(
            r#"{gossip_allowed_height_from_top,{'$value',"$env(n)"}},{n,-1},{unrelated,b}"#,
        ),
        json!({}),
    );
    let b = policy(
        &input.context(
            r#"{gossip_allowed_height_from_top,{'$value',"$env(n)"}},{n,2},{unrelated,b}"#,
        ),
        json!({}),
    );
    assert_eq!(a, same);
    assert_ne!(a, b);
    assert!(!a.read().unwrap().allows(10, 10).unwrap());
    assert!(b.read().unwrap().allows(10, 10).unwrap());
    let integer = policy(
        &input.context("{gossip_allowed_height_from_top,1}"),
        json!({}),
    );
    let float = policy(
        &input.context("{gossip_allowed_height_from_top,1.0}"),
        json!({}),
    );
    assert_ne!(integer, float);
    assert_ne!(
        integer,
        policy(
            &input.context(""),
            json!({"sync":{"gossip_allowed_height_from_top":1}})
        )
    );
    assert_ne!(
        policy(
            &input.context("{gossip_allowed_height_from_top,bad_a}"),
            json!({})
        ),
        policy(
            &input.context("{gossip_allowed_height_from_top,bad_b}"),
            json!({})
        )
    );
}
