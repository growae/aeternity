use super::*;
use ae_execution::contracts::{
    self,
    fate::resources::{Charged, Stage},
};
use ae_vm_fate::machine::resources::Phase;

// Lima 320,980, fifth microblock. The contract resolves every one- and
// two-character alphanumeric label under .chain. The projection includes
// all 108 existing names it probes and groups identical serialized records.
fn projected(row: &J) -> Trees {
    let mut state = map_update::projected_state(
        row,
        &row["call"],
        &row["caller_before"],
        row["store"].as_array().unwrap(),
        false,
    );
    let mut names = Trie::default();
    for group in row["names"].as_array().unwrap() {
        let record = bytes(&group["value"]);
        for label in group["labels"].as_array().unwrap() {
            let hash = ae_state::names::hashing::name_hash(label.as_str().unwrap().as_bytes());
            names
                .put(&Nibbles::from_bytes(&hash.0), Value::Bytes(record.clone()))
                .unwrap();
        }
    }
    state.names = ae_state::names::Names::from_roots(
        names.root_hash(),
        None,
        names.into_store(),
        Default::default(),
    )
    .unwrap();
    state
}

#[test]
fn lima_name_resolutions_retry_after_the_old_node_limit() {
    let row = serde_json::from_str(include_str!("../fixtures/lima_name_resolutions.json")).unwrap();
    let (row, signed) = map_update::decode_input(row, 320_980);
    let call = SignedTransaction::<ae_tx::ContractTransaction>::decode(&signed.encode()).unwrap();
    // The caller has a projected balance of 100 AE and the historical nonce.
    let mut state = projected(&row);
    let before = snapshot(&state);
    with_config(&row, &DATA["profiles"][0], |context, config| {
        let run = |state: &mut Trees, limits| {
            contracts::execute_signed_call_observed(
                &call,
                state,
                config.network,
                context,
                config.fate.unwrap(),
                limits,
                config.maximum_fate_steps,
            )
        };
        let failed = run(
            &mut state,
            ae_vm_fate::Limits {
                max_nodes: 256_000_000,
                ..config.fate_limits
            },
        );
        let Err(contracts::Error::FateResourceLimit(error)) = failed.result else {
            panic!("expected cumulative node exhaustion")
        };
        assert!(!failed.usage.settled);
        assert_eq!(error.attempted_advances, 92_797);
        assert_eq!(error.checkpoint.phase, Phase::MemoryValue(0));
        assert_eq!(
            error.charged_before_checkpoint,
            Some((255_999_849, 506_704_031))
        );
        assert_eq!(snapshot(&state), before);

        let retried = run(&mut state, config.fate_limits);
        let receipt = retried.result.unwrap();
        assert!(retried.usage.settled);
        assert_eq!(retried.usage.attempted_advances, 114_495);
        assert_eq!(
            retried.usage.charged_at(Stage::TreesProjected),
            Some(Charged {
                nodes: 311_705_099,
                bytes: 619_451_878,
            })
        );
        assert_eq!(receipt.transaction_hash, Some(signed.hash()));
        assert_eq!(receipt.gas, 3_307_054.into());
        assert_eq!(receipt.call.gas_used, 3_125_054.into());
        assert_eq!(receipt.call.return_value, [0x6f, 0x81, 0xd3]);
        assert_eq!(
            receipt.call.serialize().unwrap(),
            bytes(&row["call"]["encoded"])
        );
        let after = snapshot(&state);
        assert_eq!(after["names"], before["names"]);
        assert_eq!(after["accounts"][0]["value"], row["caller_after"]);
        assert_eq!(after["calls"][0]["value"], row["call"]["encoded"]);
        assert_eq!(after["contracts"][3]["value"], row["register_after"]);
    });
}
