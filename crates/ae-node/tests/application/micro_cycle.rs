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
    std::fs::write(lab.0.join("cycle.config"), format!(
        "[{{aecore,[{{cycle_value,{value}}},{{micro_block_cycle,{{'$value',\"$env(cycle_value)\"}}}}]}}]."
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
            .chain([OsString::from("-config"), OsString::from("cycle")]),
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
            .chain([OsString::from("-config"), OsString::from("cycle")]),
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
fn cycle(plan: &application::Plan) -> u64 {
    chain::Settings::resolve(&plan.configuration().resolved(), None)
        .unwrap()
        .micro_cycle_ms()
}

#[tokio::test]
async fn captured_micro_cycle_file_reaches_active_protocol_parameters_and_retains_snapshot() {
    let lab = lab();
    file(&lab, "4700");
    let snapshot = capture(&lab);
    assert!(
        !snapshot
            .retained_only()
            .contains(&("aecore", "micro_block_cycle"))
    );
    assert!(
        snapshot
            .retained_only()
            .contains(&("aecore", "cycle_value"))
    );
    let plan = stage(&lab, &snapshot).unwrap();
    assert_eq!(cycle(&plan), 4700);
    file(&lab, "6100");
    assert_eq!(cycle(&stage(&lab, &snapshot).unwrap()), 4700);
    assert_eq!(cycle(&stage(&lab, &capture(&lab)).unwrap()), 6100);
    let mut running = plan.open().unwrap().launch().unwrap();
    let handles = tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .unwrap();
    let address = handles[0].status().address;
    assert!(address.ip().is_loopback());
    let parent = running.handle();
    for path in ["/v2/protocol-parameters", "/v3/protocol-parameters"] {
        let (code, body) = tokio::time::timeout(
            Duration::from_secs(10),
            super::staging::query(address, path),
        )
        .await
        .unwrap();
        if path.starts_with("/v2/") {
            assert_eq!(code, 404);
        } else {
            assert_eq!(code, 200);
            assert_eq!(body["micro_block_cycle"], 4700);
        }
    }
    super::staging::stop(running).await;
    assert!(parent.status().joined);
    assert!(handles.iter().all(|h| h.status().joined));
}

#[test]
fn captured_micro_cycle_invalid_input_fails_before_open_and_user_value_bypasses_it() {
    let lab = lab();
    for value in ["-1", "86400001", "17.0", r#"<<"17">>"#] {
        file(&lab, value);
        let snapshot = capture(&lab);
        assert!(stage(&lab, &snapshot).is_err(), "{value}");
        assert!(!lab.0.join("chain").exists());
        assert!(!lab.0.join("keys").exists());
        let mut config = lab.config();
        config["mining"]["micro_block_cycle"] = json!(19);
        lab.write("node.json", &config);
        assert_eq!(cycle(&stage(&lab, &snapshot).unwrap()), 19);
        config["mining"]
            .as_object_mut()
            .unwrap()
            .remove("micro_block_cycle");
        lab.write("node.json", &config);
    }
}
