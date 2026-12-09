use super::*;
use ae_node::configuration::application_input::Snapshot;
use ae_p2p::registry::limit::Value as Native;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
struct Input(PathBuf);
impl Input {
    fn new(text: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-sync-input-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let result = Self(path);
        result.write(text);
        result
    }
    fn write(&self, text: &str) {
        std::fs::write(self.0.join("listener.config"), text).unwrap();
    }
    fn capture(&self) -> Snapshot {
        Snapshot::capture(
            &["listener.config".into()],
            &self.0,
            &self.0,
            &BTreeMap::new(),
        )
        .unwrap()
    }
}
impl Drop for Input {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn resolve(snapshot: &Snapshot, user: Value) -> Result<Network, Error> {
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    Network::resolve(
        &Configuration::from_value(user)
            .unwrap()
            .resolve(&ctx)
            .unwrap(),
    )
}
#[test]
fn operator_listener_snapshot_expands_typed_values_with_user_and_context_precedence() {
    let input = Input::new(
        r#"[{aecore,[{selected,0},{address,"127.0.0.1"},{sync_port,{'$value',"$env(selected)"}},{sync_listen_address,{'$binary',"$env(address)"}},{sync_acceptors,2},{sync_max_inbound_hard,infinity}]}]."#,
    );
    let snapshot = input.capture();
    assert!(
        !snapshot
            .retained_only()
            .iter()
            .any(|(_, key)| key.starts_with("sync_") || *key == "ext_sync_port")
    );
    let first = resolve(&snapshot, json!({})).unwrap();
    assert_eq!(first.listen().to_string(), "127.0.0.1:0");
    assert_eq!(first.advertised_port(), 0);
    assert_eq!(first.listener().acceptors, 2);
    assert_eq!(
        first.listener().maximum_connections.value(),
        &Native::Atom("infinity".into())
    );
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    ctx.set("aecore".into(), "sync_port".into(), json!(3100))
        .unwrap();
    ctx.set("aecore".into(), "sync_max_inbound_hard".into(), json!(7))
        .unwrap();
    let empty = Configuration::from_value(json!({})).unwrap();
    let embedded = Network::resolve(&empty.resolve(&ctx).unwrap()).unwrap();
    assert_eq!(embedded.advertised_port(), 3100);
    assert_eq!(embedded.listener().maximum_connections, 7);
    let user=Configuration::from_value(json!({"sync":{"port":3200,"external_port":3300,"max_inbound_hard":8,"acceptors":3,"listen_address":"127.0.0.2"}})).unwrap();
    let user = Network::resolve(&user.resolve(&ctx).unwrap()).unwrap();
    assert_eq!(user.listen().to_string(), "127.0.0.2:3200");
    assert_eq!(user.advertised_port(), 3300);
    assert_eq!(user.listener().maximum_connections, 8);
    assert_eq!(user.listener().acceptors, 3);
    input.write("[{aecore,[{sync_port,3400}]}].");
    assert_eq!(resolve(&snapshot, json!({})).unwrap().listen().port(), 0);
    assert_eq!(
        resolve(&input.capture(), json!({}))
            .unwrap()
            .advertised_port(),
        3400
    );
}
#[test]
fn operator_listener_native_term_classes_and_missing_values_remain_distinct() {
    let input = Input::new("[].");
    let defaults = resolve(&input.capture(), json!({})).unwrap();
    assert_eq!(defaults.listener().maximum_connections, 1000);
    for raw in [
        "infinity",
        "undefined",
        "-1",
        "0",
        "1.5",
        "9007199254740993",
        "<<255>>",
        "[]",
        "[1|tail]",
        "{x,1}",
        "#{x=>1}",
        "<<1:1>>",
        "fun erlang:length/1",
    ] {
        input.write(&format!("[{{aecore,[{{sync_max_inbound_hard,{raw}}}]}}]."));
        let got = resolve(&input.capture(), json!({}))
            .unwrap()
            .listener()
            .maximum_connections;
        match raw {
            "undefined" | "infinity" => assert_eq!(got.value(), &Native::Atom(raw.into())),
            "1.5" => assert_eq!(got.value(), &Native::Float(1.5f64.to_bits())),
            "[1|tail]" => assert!(matches!(got.value(), Native::Improper(..))),
            "<<1:1>>" => assert!(matches!(got.value(), Native::Bits { length: 1, .. })),
            "fun erlang:length/1" => {
                assert!(matches!(got.value(), Native::ExternalFun { arity: 1, .. }))
            }
            _ => assert_ne!(got, 1000),
        }
    }
    for (key, raw) in [
        ("sync_port", "undefined"),
        ("ext_sync_port", "undefined"),
        ("sync_port", "1.5"),
        ("sync_acceptors", "infinity"),
        ("sync_acceptors", "-1"),
        ("sync_acceptors", "65537"),
        ("sync_listen_address", "\"127.0.0.1\""),
    ] {
        input.write(&format!("[{{aecore,[{{{key},{raw}}}]}}]."));
        assert!(resolve(&input.capture(), json!({})).is_err(), "{key}={raw}");
    }
    input.write(
        "[{aecore,[{sync_port,0},{sync_acceptors,0},{sync_listen_address,<<\"127.0.0.1\">>}]}].",
    );
    assert_eq!(
        resolve(&input.capture(), json!({}))
            .unwrap()
            .listener()
            .acceptors,
        0
    );
}
#[test]
fn operator_listener_expands_the_whole_limit_before_admission_conversion() {
    let input = Input::new(
        r#"[{aecore,[{cycle,{'$value',"$env(cycle)"}},{sync_max_inbound_hard,[ok,{'$value',"$env(cycle)"}]}]}]."#,
    );
    let snapshot = input.capture();
    assert!(resolve(&snapshot, json!({})).is_err());
    assert_eq!(
        resolve(&snapshot, json!({"sync":{"max_inbound_hard":2}}))
            .unwrap()
            .listener()
            .maximum_connections,
        2
    );
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    ctx.set("aecore".into(), "sync_max_inbound_hard".into(), json!(3))
        .unwrap();
    assert_eq!(
        Network::resolve(
            &Configuration::from_value(json!({}))
                .unwrap()
                .resolve(&ctx)
                .unwrap()
        )
        .unwrap()
        .listener()
        .maximum_connections,
        3
    );
    let huge = format!(
        "[{{aecore,[{{sync_max_inbound_hard,[{}]}}]}}].",
        vec!["ok"; 4096].join(",")
    );
    input.write(&huge);
    assert!(matches!(
        resolve(&input.capture(), json!({})),
        Err(Error::Resolution(
            ae_node::configuration::resolution::Error::Limit
        ))
    ));
}
