use super::*;
use ae_execution::{Context, channels::offchain, transactions::Config};
use ae_protocol::NetworkProfile;
use serde_json::Value;

fn fixtures() -> (Value, Value) {
    let states = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    )))
    .unwrap();
    let cases = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_contract_client.json"
    )))
    .unwrap();
    (states, cases)
}
fn caller() -> AccountPublicKey {
    let mut key = [0; 32];
    key[31] = 1;
    AccountPublicKey(key)
}
fn restore(row: &Value) -> State {
    State::deserialize(
        &hex::decode(row["steps"][0]["state"]["bytes"].as_str().unwrap()).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
}
fn run(request: &Contract, state: &State, protocol: Protocol) -> Result<(), Error> {
    let update = request.update(caller(), state, &7.into())?;
    let network = NetworkProfile::mainnet();
    let config = Config::primitives(&network);
    offchain::apply(
        &update,
        &mut state.trees().clone(),
        state.trees(),
        &Context::transaction(50, protocol),
        &3.into(),
        &7.into(),
        &config,
    )
    .map(|_| ())
    .map_err(|e| failure(state::Error::Execution(Box::new(e))))
}
#[test]
fn original_contract_client_signed_abi_errors_follow_balance_and_contract_checks() {
    let (states, cases) = fixtures();
    let cases = cases["calls"].as_array().unwrap();
    assert_eq!(cases.len(), 112);
    for case in cases {
        let row = states["vms"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["vm"] == case["vm"] && row["protocol"] == case["protocol"])
            .unwrap();
        let state = restore(row);
        let before = state.serialize(Default::default()).unwrap();
        let contract = if case["missing"] == true {
            let mut key = [0; 32];
            key[31] = 99;
            key
        } else {
            hex::decode(row["contract"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap()
        };
        let request = Contract::Call {
            contract,
            abi_version: case["abi"].as_str().unwrap().parse().unwrap(),
            amount: Unsigned::from_decimal(case["amount"].as_str().unwrap()).unwrap(),
            call_data: vec![],
        };
        let error = run(
            &request,
            &state,
            Protocol::try_from(case["protocol"].as_u64().unwrap() as u32).unwrap(),
        )
        .unwrap_err();
        let expected = case["result"].as_str().unwrap();
        match expected {
            "wrong_abi_version" | "insufficient_balance" => {
                assert!(
                    matches!(error,Error::Rejected(Some(ref r)) if !r.tuple && r.tag == expected),
                    "{case}: {error:?}"
                );
            }
            "not_present" => assert!(matches!(error, Error::NativeException), "{case}: {error:?}"),
            _ => panic!("unrecognized native result {case}"),
        }
        assert_eq!(state.serialize(Default::default()).unwrap(), before);
    }
}
#[test]
fn raw_create_versions_never_wrap_into_valid_vm_before_deposit_validation() {
    let (states, _) = fixtures();
    let state = restore(&states["vms"][6]);
    for (vm, abi) in [(-1, 3), (65544, 3), (8, -1), (8, 65539), (9, 3)] {
        let request = Contract::Create {
            vm_version: vm.into(),
            abi_version: abi.into(),
            code: vec![],
            deposit: Unsigned::from(u64::MAX),
            call_data: vec![],
        };
        assert!(matches!(
            run(&request, &state, Protocol::Ceres),
            Err(Error::NativeException)
        ));
    }
    for (vm, abi) in [(4, 1), (6, 1), (5, 3), (7, 3), (8, 3)] {
        let request = Contract::Create {
            vm_version: vm.into(),
            abi_version: abi.into(),
            code: vec![],
            deposit: Unsigned::from(u64::MAX),
            call_data: vec![],
        };
        assert!(
            matches!(run(&request,&state,Protocol::Ceres),Err(Error::Rejected(Some(r))) if r.tag == "insufficient_balance")
        );
    }
}
