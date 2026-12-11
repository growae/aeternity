use super::*;
use ae_node::configuration::{application_input::Snapshot, resolution};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

pub(super) struct Input(PathBuf);
impl Input {
    pub(super) fn new(text: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-metrics-input-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let result = Self(path);
        result.write(text);
        result
    }
    pub(super) fn write(&self, text: &str) {
        std::fs::write(self.0.join("metrics.config"), text).unwrap();
    }
    pub(super) fn capture(&self) -> Snapshot {
        Snapshot::capture(
            &["metrics.config".into()],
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
pub(super) fn resolved(snapshot: &Snapshot, user: Value) -> Result<Metrics, Error> {
    let mut ctx = context(&json!({}));
    snapshot.apply(&mut ctx).unwrap();
    Metrics::resolve(
        &Configuration::from_value(user)
            .unwrap()
            .resolve(&ctx)
            .unwrap(),
    )
}

#[test]
fn captured_metrics_values_match_all_eighteen_native_getter_rows() {
    let native: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_metrics_config.json")).unwrap();
    let rows = native["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 18);
    let input = Input::new("[].");
    for row in rows {
        let mut fields = Vec::new();
        for (key, value) in row["application"].as_object().unwrap() {
            let term = if let Some(text) = value.as_str() {
                format!("<<{}>>", serde_json::to_string(text).unwrap())
            } else if value.is_number() {
                value.to_string()
            } else {
                assert_eq!(key, "metrics_rules");
                // The native getter ignores this application key entirely.
                "ignored".into()
            };
            fields.push(format!("{{{key},{term}}}"));
        }
        input.write(&format!("[{{aecore,[{}]}}].", fields.join(",")));
        let snapshot = input.capture();
        let got = resolved(&snapshot, row["user"].clone()).unwrap();
        let expected = &row["result"];
        assert_eq!(
            json!(match &got.host {
                statsd::Host::System => "$SYSTEM_HOSTNAME",
                statsd::Host::Name(host) => host,
            }),
            expected["host"]
        );
        assert_eq!(json!(got.port), expected["port"]);
        assert_eq!(json!(got.reconnect_ms), expected["reconnect_interval"]);
        assert_eq!(
            got.rules,
            expected["rules"]
                .as_array()
                .unwrap()
                .iter()
                .map(rule)
                .collect::<Vec<_>>()
        );
        assert!(snapshot.retained_only().iter().all(|(_, key)| !matches!(
            *key,
            "metrics_host" | "metrics_port" | "metrics_reconnect_interval"
        )));
        if row["application"].get("metrics_rules").is_some() {
            assert!(
                snapshot
                    .retained_only()
                    .contains(&("aecore", "metrics_rules"))
            );
        }
    }
}

#[test]
fn captured_metrics_typed_expansion_precedence_and_generation_are_preserved() {
    let input = Input::new(
        r#"[{setup,[{vars,[{"HOST",{value,"global.invalid"}},{"PORT",{value,1}}]}]},{aecore,[{'$setup_vars',[{"HOST",{value,"127.0.0.1"}},{"PORT",{value,0}}]},{delay,0},{metrics_host,{'$binary',"$HOST"}},{metrics_port,{'$value',"$PORT"}},{metrics_reconnect_interval,{'$value',"$env(delay)"}}]}]."#,
    );
    let snapshot = input.capture();
    let got = resolved(&snapshot, json!({})).unwrap();
    assert_eq!(got.host, statsd::Host::Name("127.0.0.1".into()));
    assert_eq!((got.port, got.reconnect_ms), (0, 0));
    let mut ctx = context(
        &json!({"metrics_host":"127.0.0.2","metrics_port":8126,"metrics_reconnect_interval":3}),
    );
    snapshot.apply(&mut ctx).unwrap();
    let empty = Configuration::from_value(json!({})).unwrap();
    let embedding = Metrics::resolve(&empty.resolve(&ctx).unwrap()).unwrap();
    assert_eq!(embedding.host, statsd::Host::Name("127.0.0.2".into()));
    assert_eq!((embedding.port, embedding.reconnect_ms), (8126, 3));
    let user = Configuration::from_value(
        json!({"metrics":{"host":"127.0.0.3","port":8127,"reconnect_interval":4}}),
    )
    .unwrap();
    let selected = Metrics::resolve(&user.resolve(&ctx).unwrap()).unwrap();
    assert_eq!(selected.host, statsd::Host::Name("127.0.0.3".into()));
    assert_eq!((selected.port, selected.reconnect_ms), (8127, 4));
    input.write("[{aecore,[{metrics_host,<<\"127.0.0.4\">>},{metrics_port,8128},{metrics_reconnect_interval,5}]}].");
    assert_eq!(resolved(&snapshot, json!({})).unwrap().port, 0);
    let fresh = resolved(&input.capture(), json!({})).unwrap();
    assert_eq!(fresh.host, statsd::Host::Name("127.0.0.4".into()));
    assert_eq!((fresh.port, fresh.reconnect_ms), (8128, 5));
    // Expansion happens before conversion of the whole top-level value. The
    // nested cycle is observed even though this is not a valid host shape.
    input.write(r#"[{aecore,[{loop,{'$value',"$env(loop)"}},{metrics_host,{<<"127.0.0.1">>,{'$value',"$env(loop)"}}}]}]."#);
    let cycle = input.capture();
    assert!(matches!(
        resolved(&cycle, json!({})),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    let overridden = resolved(&cycle, json!({"metrics":{"host":"127.0.0.1"}})).unwrap();
    assert_eq!(overridden.host, statsd::Host::Name("127.0.0.1".into()));
    input.write("invalid");
    assert!(
        Snapshot::capture(
            &["metrics.config".into()],
            &input.0,
            &input.0,
            &BTreeMap::new()
        )
        .is_err()
    );
    assert_eq!(resolved(&snapshot, json!({})).unwrap().port, 0);
}

#[test]
fn captured_metrics_native_types_and_existing_consumer_bounds_stay_distinct() {
    let input = Input::new("[].");
    let defaults = resolved(&input.capture(), json!({})).unwrap();
    assert_eq!(defaults.host, statsd::Host::System);
    assert_eq!((defaults.port, defaults.reconnect_ms), (8125, 10000));
    for raw in [
        "undefined",
        "localhost",
        "\"127.0.0.1\"",
        "[]",
        "{host,1}",
        "<<1:1>>",
        "<<255>>",
    ] {
        input.write(&format!("[{{aecore,[{{metrics_host,{raw}}}]}}]."));
        assert!(resolved(&input.capture(), json!({})).is_err(), "host {raw}");
    }
    for key in ["metrics_port", "metrics_reconnect_interval"] {
        for raw in [
            "undefined",
            "infinity",
            "-1",
            "1.5",
            "<<\"1\">>",
            "\"1\"",
            "[]",
        ] {
            input.write(&format!("[{{aecore,[{{{key},{raw}}}]}}]."));
            assert!(
                resolved(&input.capture(), json!({})).is_err(),
                "{key} {raw}"
            );
        }
        input.write(&format!("[{{aecore,[{{{key},0}}]}}]."));
        let got = resolved(&input.capture(), json!({})).unwrap();
        assert_eq!(
            if key == "metrics_port" {
                got.port
            } else {
                got.reconnect_ms
            },
            0
        );
    }
    input.write("[{aecore,[{metrics_port,65536}]}].");
    let too_wide = resolved(&input.capture(), json!({})).unwrap();
    assert_eq!(too_wide.port, 65536);
    let mut routing = None;
    let mut observer = observe::Config::default();
    assert!(matches!(
        too_wide.apply(&mut routing, &mut observer),
        Err(Error::Range("port"))
    ));
    assert!(routing.is_none());
    let long_host = "a".repeat(1025);
    input.write(&format!(
        "[{{aecore,[{{metrics_host,<<\"{long_host}\">>}}]}}]."
    ));
    let too_long = resolved(&input.capture(), json!({})).unwrap();
    assert!(matches!(
        too_long.apply(&mut routing, &mut observer),
        Err(Error::Output(observe::Error::Configuration))
    ));
    assert!(routing.is_none());
}
