use super::Assembly;
use crate::{
    channels::websocket::jobs,
    configuration::{
        Configuration,
        http::startup::Startup,
        resolution::{Context, Directories, Snapshot},
    },
    runtime::{Automatic, Settings},
};
use ae_sync::jobs::Policy;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};

fn check(snapshot: &Snapshot, expected: &Value) {
    let resolved = snapshot.resolved();
    let mut settings = Settings::OnDemandAutomatic(Box::new(Automatic {
        config: Default::default(),
        clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
    }));
    Assembly::configure_regulators(&mut settings, &resolved, None).unwrap();
    let Settings::OnDemandAutomatic(node) = settings else {
        unreachable!()
    };
    let connections = node.config.connections;
    let workers = node.config.workers;
    let pool = workers.tx_pool_push.unwrap();
    assert_eq!(
        pool.feedback.rate_modifiers,
        vec![(b"mempool.size".to_vec().into(), 10.into())]
    );
    assert_eq!(
        pool.feedback.counter_modifiers,
        vec![(b"mempool.size".to_vec().into(), 15.into())]
    );
    let http = Startup::resolve(&resolved).unwrap();
    let policies = [
        ("sync_ping", connections.ping_regulator),
        ("sync_gossip", connections.gossip_regulator),
        ("sync_tasks", connections.tasks_regulator),
        ("tx_pool_push", pool.policy),
        (
            "sc_ws_handlers",
            jobs::Policy::resolve(&resolved).unwrap().parameters(),
        ),
        ("http_read", http.read_policy.parameters()),
        ("http_update", http.update_policy.parameters()),
        ("gc_scan", workers.gc_scan.policy),
    ];
    let queues = expected.as_array().unwrap();
    assert_eq!(queues.len(), policies.len());
    for ((name, actual), row) in policies.into_iter().zip(queues) {
        assert_eq!(row["name"], name);
        let terms = &row["regulators"];
        assert_eq!(terms[0]["kind"], "rate");
        assert_eq!(terms[1]["kind"], "counter");
        assert_eq!(
            actual,
            Policy {
                rate: Some(terms[0]["limit"].as_u64().unwrap().into()),
                counter: Some(terms[1]["limit"].as_u64().unwrap().into()),
                max_size: row["max_size"].as_u64().map(Into::into),
                max_time_ms: row["max_time"].as_u64().map(Into::into),
            },
            "{name}"
        );
    }
}

#[test]
fn captured_regulators_match_all_native_queues_before_and_after_environment_overrides() {
    let data: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_regulators.json"
    ))
    .unwrap();
    let cases = data["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 2);
    let context = Arc::new(
        Context::new(Directories {
            home: "/release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap(),
    );
    let raw = Configuration::from_value(cases[0]["input"].clone()).unwrap();
    let first = raw.capture(context.clone()).unwrap();
    check(&first, &cases[0]["queues"]);

    let mut environment = BTreeMap::new();
    for (name, values) in cases[1]["input"]["regulators"].as_object().unwrap() {
        for (field, n) in values.as_object().unwrap() {
            let key = format!("AE__REGULATORS__{name}__{field}").to_ascii_uppercase();
            environment.insert(key, n.to_string());
        }
    }
    assert_eq!(environment.len(), 30);
    let second = raw
        .with_environment(&environment)
        .unwrap()
        .capture(context)
        .unwrap();
    check(&second, &cases[1]["queues"]);
    check(&first, &cases[0]["queues"]);
}
