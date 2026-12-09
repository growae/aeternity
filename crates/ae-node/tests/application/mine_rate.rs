use super::*;
use ae_node::{
    application::{self, command::Command as OperatorCommand},
    configuration::{application_input::Snapshot, chain},
};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

fn lab() -> Lab {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(false);
    lab.write("node.json", &config);
    lab
}
fn file(lab: &Lab, value: &str) {
    std::fs::write(lab.0.join("mine_rate.config"), format!(
        "[{{aecore,[{{rate_value,{value}}},{{expected_mine_rate,{{'$value',\"$env(rate_value)\"}}}}]}}]."
    )).unwrap();
}
fn environment(lab: &Lab) -> BTreeMap<OsString, OsString> {
    BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())])
}
fn capture(lab: &Lab) -> Snapshot {
    let OperatorCommand::Run(args) = OperatorCommand::parse(
        lab.command()
            .get_args()
            .map(ToOwned::to_owned)
            .chain([OsString::from("-config"), OsString::from("mine_rate")]),
    )
    .unwrap() else {
        panic!("run expected")
    };
    args.capture_operator(
        &lab.0,
        &environment(lab),
        Path::new(env!("CARGO_BIN_EXE_ae-node")),
    )
    .unwrap()
}
fn stage(lab: &Lab, snapshot: &Snapshot) -> Result<application::Plan, application::Error> {
    let OperatorCommand::Run(args) = OperatorCommand::parse(
        lab.command()
            .get_args()
            .map(ToOwned::to_owned)
            .chain([OsString::from("-config"), OsString::from("mine_rate")]),
    )
    .unwrap() else {
        panic!("run expected")
    };
    args.stage_with_operator(
        &lab.0,
        &environment(lab),
        Path::new(env!("CARGO_BIN_EXE_ae-node")),
        snapshot,
    )
}
fn rate(plan: &application::Plan) -> Value {
    chain::Settings::resolve(&plan.configuration().resolved(), None)
        .unwrap()
        .expected_mine_rate()
        .unwrap()
        .json()
        .unwrap()
}
async fn query(address: SocketAddr, path: &str) -> (u16, Value) {
    tokio::time::timeout(
        Duration::from_secs(10),
        super::staging::query(address, path),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn captured_mine_rate_file_reaches_bound_rules_http_and_immutable_snapshot() {
    let lab = lab();
    file(&lab, "47000");
    let snapshot = capture(&lab);
    assert!(
        !snapshot
            .retained_only()
            .contains(&("aecore", "expected_mine_rate"))
    );
    assert!(snapshot.retained_only().contains(&("aecore", "rate_value")));
    let plan = stage(&lab, &snapshot).unwrap();
    assert_eq!(rate(&plan), json!(47_000));
    file(&lab, "61000");
    assert_eq!(rate(&stage(&lab, &snapshot).unwrap()), json!(47_000));
    assert_eq!(rate(&stage(&lab, &capture(&lab)).unwrap()), json!(61_000));
    let prepared = plan.open().unwrap();
    assert_eq!(
        prepared
            .configured()
            .chain()
            .settings()
            .expected_mine_rate()
            .unwrap()
            .json()
            .unwrap(),
        json!(47_000)
    );
    assert_eq!(
        prepared
            .configured()
            .pow_rules(3000, Default::default())
            .expected_mine_rate
            .resolved()
            .unwrap(),
        ae_consensus::target::MineRate::Integer(47_000.into())
    );
    let identity = prepared.configured().chain().identity().clone();
    let mut running = prepared.launch().unwrap();
    let handles = tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .unwrap();
    let address = handles[0].status().address;
    assert!(address.ip().is_loopback());
    let parent = running.handle();
    for path in ["/v2/protocol-parameters", "/v3/protocol-parameters"] {
        let (code, body) = query(address, path).await;
        if path.starts_with("/v2/") {
            assert_eq!(code, 404, "{body}");
        } else {
            assert_eq!(code, 200, "{body}");
            assert_eq!(body["expected_block_mine_rate"], 47_000);
        }
    }
    let (code, body) = query(address, "/v3/status").await;
    assert_eq!(code, 200, "{body}");
    assert_eq!(body["hashrate"], 0);
    super::staging::stop(running).await;
    assert!(parent.status().joined);
    assert!(handles.iter().all(|h| h.status().joined));
    let reopened = stage(&lab, &capture(&lab)).unwrap().open().unwrap();
    assert_eq!(reopened.configured().chain().identity(), &identity);
    assert_eq!(
        reopened
            .configured()
            .pow_rules(3000, Default::default())
            .expected_mine_rate
            .resolved()
            .unwrap(),
        ae_consensus::target::MineRate::Integer(61_000.into())
    );
}

#[tokio::test]
async fn captured_noninteger_mine_rate_reaches_lazy_status_and_user_override_bypasses_failure() {
    for (term, expected) in [("1.5", json!(1.5)), (r#"<<"rate">>"#, json!("rate"))] {
        let lab = lab();
        file(&lab, term);
        let snapshot = capture(&lab);
        let plan = stage(&lab, &snapshot).unwrap();
        assert_eq!(rate(&plan), expected);
        let prepared = plan.open().unwrap();
        assert_eq!(
            prepared
                .configured()
                .pow_rules(3000, Default::default())
                .expected_mine_rate
                .resolved()
                .unwrap(),
            ae_consensus::target::MineRate::NonInteger
        );
        let mut running = prepared.launch().unwrap();
        let handles = tokio::time::timeout(Duration::from_secs(10), running.start_http())
            .await
            .unwrap()
            .unwrap();
        let address = handles[0].status().address;
        assert!(address.ip().is_loopback());
        let parent = running.handle();
        // Native non-Cuckoo status does not perform mine-rate arithmetic.
        let (code, body) = query(address, "/v3/status").await;
        assert_eq!(code, 200, "{body}");
        assert_eq!(body["hashrate"], 0);
        super::staging::stop(running).await;
        assert!(parent.status().joined);
        assert!(handles.iter().all(|h| h.status().joined));
    }
    let lab = lab();
    file(&lab, r#"{'$value',"$env(expected_mine_rate)"}"#);
    let snapshot = capture(&lab);
    let deferred = stage(&lab, &snapshot).unwrap();
    let settings = chain::Settings::resolve(&deferred.configuration().resolved(), None).unwrap();
    assert!(settings.expected_mine_rate().is_err());
    assert_eq!(
        settings.retarget_rate().resolved(),
        Err(ae_consensus::target::TargetError::RateRead)
    );
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    let mut config = lab.config();
    config["mining"]["expected_mine_rate"] = json!(73_000);
    lab.write("node.json", &config);
    assert_eq!(rate(&stage(&lab, &snapshot).unwrap()), json!(73_000));
}

#[tokio::test]
async fn raw_mine_rate_preserves_unused_startup_and_http_error_boundaries() {
    for (term, expected_body) in [
        ("undefined", Value::Null),
        ("{rate,17}", Value::Null),
        (
            r#"{'$value',"$env(expected_mine_rate)"}"#,
            json!({"reason":"Internal server error"}),
        ),
    ] {
        let lab = lab();
        file(&lab, term);
        let snapshot = capture(&lab);
        let plan = stage(&lab, &snapshot).unwrap();
        assert!(!lab.0.join("chain").exists());
        assert!(!lab.0.join("keys").exists());
        check_deferred_rule_binding(&lab, &plan);
        let prepared = plan.open().unwrap();
        let storage = prepared.storage().clone();
        // A fresh equivalent capture can rebind this database even though
        // its deferred execution capability was allocated independently.
        assert!(stage(&lab, &snapshot).unwrap().bind(&storage).is_ok());
        let mut running = prepared.launch().unwrap();
        let handles = tokio::time::timeout(Duration::from_secs(10), running.start_http())
            .await
            .unwrap()
            .unwrap();
        let address = handles[0].status().address;
        assert!(address.ip().is_loopback());
        let parent = running.handle();
        let (code, body) = query(address, "/v3/status").await;
        assert_eq!(code, 200, "rate={term}: {body}");
        assert_eq!(body["hashrate"], 0);
        for path in ["/v2/protocol-parameters", "/v3/protocol-parameters"] {
            let (code, body) = query(address, path).await;
            let expected = if path.starts_with("/v2/") { 404 } else { 500 };
            assert_eq!(code, expected, "rate={term}, path={path}: {body}");
            if path.starts_with("/v3/") {
                // Native response validation runs in the try-of body, outside
                // its catch. A getter failure is caught earlier by dispatch.
                assert_eq!(body, expected_body, "rate={term}, path={path}");
            }
        }
        super::staging::stop(running).await;
        assert!(parent.status().joined && parent.status().failure.is_none());
        assert!(handles.iter().all(|h| h.status().joined));
    }
}

fn check_deferred_rule_binding(lab: &Lab, plan: &application::Plan) {
    use ae_node::{bootstrap::configured, configuration::execution::Specification};
    let trees = ae_state::Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let resolved = plan.configuration().resolved();
    let open = configured::Prepared::load(
        &resolved,
        None,
        &lab.0,
        &trees,
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("rate-binding", Default::default())
    .unwrap();
    let rules = open.pow_rules(3000, Default::default());
    let mut unrelated = rules.clone();
    unrelated.expected_mine_rate = chain::Settings::resolve(&resolved, None)
        .unwrap()
        .retarget_rate();
    assert_ne!(unrelated.expected_mine_rate, rules.expected_mine_rate);
    let Err(failure) =
        configured::pow::Prepared::try_new(open, unrelated, Default::default(), Default::default())
    else {
        panic!("independently captured rule capability was accepted")
    };
    assert!(matches!(failure.error, configured::pow::Error::Binding));
    let prepared = configured::pow::Prepared::new(
        failure.open,
        rules.clone(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        prepared.rules().expected_mine_rate,
        rules.expected_mine_rate
    );
}
