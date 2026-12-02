use super::wrapped::{aevm, environment, otp_order, vm};
use super::*;
use ae_execution::channels::{
    recovery as core,
    state::{Execution, State},
};

#[test]
fn original_recovery_replays_chronological_history_and_historical_vms() {
    let data: J =
        serde_json::from_str(include_str!("../fixtures/erlang_channel_recovery.json")).unwrap();
    let network = NetworkProfile::mainnet();
    let vm = vm();
    let env = environment();
    let order = otp_order::profile(&data["profile"]);
    let overrides = ae_vm_fate::maps::listing::Overrides::default();
    let fate = ae_execution::contracts::fate::Config {
        control: None,
        context: &vm,
        order: &order,
        overrides: &overrides,
        environment: &env,
        history: Default::default(),
        auth_tx: None,
        metering_floor: None,
        diagnostic_profile: ae_vm_fate::diagnostic::Profile::Test,
    };
    let aevm = aevm();
    let config = Config {
        fate: Some(&fate),
        aevm: Some(&aevm),
        ..Config::primitives(&network)
    };
    let onchain = Trees {
        accounts: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    assert_eq!(data["plain"].as_array().unwrap().len(), 44);
    assert_eq!(data["vms"].as_array().unwrap().len(), 7);
    for row in data["plain"]
        .as_array()
        .unwrap()
        .iter()
        .chain(data["vms"].as_array().unwrap())
    {
        let mut state = State::deserialize(
            &hex::decode(row["before"].as_str().unwrap()).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let context = Context::transaction(
            50,
            Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap(),
        );
        let execution = Execution {
            onchain: &onchain,
            context: &context,
            reserve: &7.into(),
            config: &config,
        };
        let mut reports = vec![];
        for tx in row["txs"].as_array().unwrap() {
            let signed = SignedTransaction::<Transaction>::decode(
                &hex::decode(tx["signed"].as_str().unwrap()).unwrap(),
            )
            .unwrap();
            let plan = core::plan(
                &signed,
                &state.latest_signed().unwrap().0,
                Default::default(),
                |_| {
                    let block = hex::decode(tx["block"].as_str().unwrap()).unwrap();
                    Ok::<_, ()>(Unsigned::from(u64::from(block[31] - 100)))
                },
            )
            .unwrap();
            let (info, stop) = match plan {
                core::Plan::Keep => ("channel_changed", false),
                core::Plan::Force(update) => {
                    state
                        .set_signed(
                            signed.clone(),
                            std::slice::from_ref(update),
                            false,
                            &execution,
                        )
                        .unwrap();
                    ("channel_changed", false)
                }
                core::Plan::Malicious => (
                    if row["closing"] == true {
                        "can_slash"
                    } else {
                        "can_snapshot"
                    },
                    true,
                ),
            };
            reports.push(json!({"report":{"tag":"on_chain_tx","info":{"info":info,"type":signed.transaction().leaf().kind().native_name(),"tx":hex::encode(signed.encode())}}}));
            if stop {
                break;
            }
        }
        assert_eq!(
            json!(reports),
            row["result"]["reports"],
            "{} {:?}",
            row["role"],
            row.get("sequence")
        );
        assert_eq!(
            hex::encode(state.serialize(Default::default()).unwrap()),
            row["result"]["state"],
            "protocol {}, VM {}",
            row["protocol"],
            row["vm"]
        );
    }
}
