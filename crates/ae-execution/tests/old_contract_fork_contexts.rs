// Actual old signed calls/bytecode and reconstructed compact pre-states placed
// independently under later fork-boundary contexts. Not later mainnet history,
// complete generation execution, or public global state-root reproduction.
use ae_codec::{
    api::{self, ApiType},
    headers::{Header, HeaderMode},
};
use ae_execution::transactions;
use ae_state::Trees;
use serde_json::{Value as J, json};
use std::sync::LazyLock;

#[path = "support/old_contracts.rs"]
mod old_contracts;
use old_contracts::*;
#[path = "support/historical_receipt.rs"]
mod historical_receipt;
#[path = "support/mixed_old_calls.rs"]
mod mixed_old_calls;

static DATA: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/old_contract_fork_contexts.json")).unwrap()
});
fn execute(row: &J, profile: &J, t: &mut Trees, step: &J) {
    let signed = decode_signed(step);
    let receipt = configured(row, profile, |context, config| {
        transactions::execute_signed(&signed, t, context, config).unwrap()
    });
    historical_receipt::check_receipt(&receipt, step);
    assert_eq!(
        snapshot(t),
        sorted_snapshot(&step["after_state"]),
        "protocol {}",
        row["protocol"]
    );
}

fn context(row: &J) {
    let header = Header::decode(&bytes(&row["context_key"]), HeaderMode::ProofOfWork).unwrap();
    let Header::Key(header) = header else {
        panic!("captured fork key context")
    };
    assert_eq!(header.common.height, row["height"].as_u64().unwrap());
    assert_eq!(
        u64::from(header.common.version),
        row["protocol"].as_u64().unwrap()
    );
    assert_eq!(
        hex::encode(Header::Key(header.clone()).hash().unwrap().0),
        row["key_hash"]
    );
    assert_eq!(header.time + 1, row["time"].as_u64().unwrap());
    assert_eq!(hex::encode(header.beneficiary), row["beneficiary"]);
    assert_ne!(
        hex::encode(header.common.state_hash),
        row["initial"]["state_root"],
        "compact state must not be mislabeled as this public global root"
    );
}
#[test]
fn original_old_contracts_match_complete_native_state_and_receipts_across_later_fork_contexts() {
    assert_eq!(DATA["rows"].as_array().unwrap().len(), 21);
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut calls = 0;
        let mut logs = 0;
        for row in DATA["rows"].as_array().unwrap() {
            context(row);
            let mut state = trees(&row["initial"]);
            assert_eq!(row["steps"].as_array().unwrap().len(), 1);
            let step = &row["steps"][0];
            assert_eq!(step["hash"], row["source_hash"]);
            let contract_key = api::decode_as(
                ApiType::ContractPubkey,
                step["call"]["public"]["contract_id"].as_str().unwrap(),
            )
            .unwrap()
            .try_into()
            .unwrap();
            let before = state.contracts.record(contract_key).unwrap().unwrap();
            let expected_vm = if row["origin"] == "aevm_vm4_counter" {
                4
            } else {
                5
            };
            assert_eq!(before.version.vm, expected_vm);
            execute(row, profile, &mut state, step);
            let after = state.contracts.record(contract_key).unwrap().unwrap();
            assert_eq!(after.version, before.version);
            assert_eq!(after.code, before.code);
            calls += 1;
            logs += step["call"]["public"]["log"].as_array().unwrap().len();
        }
        assert_eq!((calls, logs), (21, 12));
    }
}
#[test]
fn fork_matrix_preserves_same_old_state_and_signed_call_while_native_iris_gas_changes() {
    let rows = DATA["rows"].as_array().unwrap();
    for (origin, expected_forks) in [
        ("aevm_vm4_counter", vec![161150u64, 441444, 941700]),
        ("fate_vm5_add_poll", vec![441444u64, 941700]),
        ("fate_vm5_delegate", vec![441444u64, 941700]),
    ] {
        let same: Vec<_> = rows.iter().filter(|r| r["origin"] == origin).collect();
        assert_eq!(same.len(), expected_forks.len() * 3);
        for row in &same {
            assert_eq!(
                sorted_snapshot(&row["initial"]),
                sorted_snapshot(&same[0]["initial"])
            );
            assert_eq!(row["steps"][0]["signed"], same[0]["steps"][0]["signed"]);
            assert_eq!(
                row["steps"][0]["transaction"],
                same[0]["steps"][0]["transaction"]
            );
        }
        for fork in expected_forks {
            let window: Vec<_> = same.iter().filter(|r| r["fork_height"] == fork).collect();
            assert_eq!(
                window
                    .iter()
                    .map(|r| r["height"].as_u64().unwrap())
                    .collect::<Vec<_>>(),
                vec![fork - 1, fork, fork + 1]
            );
            let gas: Vec<_> = window
                .iter()
                .map(|r| {
                    r["steps"][0]["call"]["public"]["gas_used"]
                        .as_u64()
                        .unwrap()
                })
                .collect();
            let expected = match origin {
                "aevm_vm4_counter" => vec![192, 192, 192],
                "fate_vm5_add_poll" if fork == 441444 => vec![2793, 11744, 11744],
                "fate_vm5_add_poll" => vec![11744, 11744, 11744],
                "fate_vm5_delegate" if fork == 441444 => vec![2812, 4875, 4875],
                "fate_vm5_delegate" => vec![4875, 4875, 4875],
                _ => unreachable!(),
            };
            assert_eq!(gas, expected);
        }
    }
}
