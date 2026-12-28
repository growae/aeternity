use super::*;
use ae_tx::TransactionKind;

// Whole signed microblocks and the nodes needed from their parent states.
// All calls in each selected block address the same contract.
static CASES: LazyLock<Vec<J>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../fixtures/aevm_mainnet_calls.json")).unwrap()
});

fn check_subject(state: &Trees, step: &J, expected: &J) {
    let address = key(&step["subject"]);
    let account = state
        .accounts
        .lookup(AccountPublicKey(address))
        .unwrap()
        .unwrap();
    assert_eq!(account.serialize().unwrap(), bytes(expected));
    let contract = state.contracts.record(address).unwrap().unwrap();
    assert_eq!(contract.version.abi, 1);
    assert_eq!(step["vm"], contract.version.vm);
    assert_eq!(
        ae_crypto::blake2b_256(&contract.serialize().unwrap()).0,
        key(&step["contract_hash"])
    );
}

fn replay(i: usize, protocol: u64, vm: u64, results: &[&str]) {
    let case = &CASES[i];
    let step = &case["step"];
    assert_eq!(case["context"]["protocol"], protocol);
    assert_eq!(step["vm"], vm);
    let calls = step["calls"].as_array().unwrap();
    assert_eq!(calls.len(), results.len());
    assert_eq!(step["index"], calls[0]["index"]);
    for (call, status) in calls.iter().zip(results) {
        assert_eq!(call["return_type"], *status);
        if *status != "ok" {
            // Failed calls pay for execution but cannot publish a write or transfer.
            assert_eq!(step["contracts"], case["roots"]["contracts"]);
            assert_eq!(step["before"], step["after"]);
        }
    }
    assert_eq!(
        witness::replay(case, check_subject),
        TransactionKind::ContractCall
    );
}

#[test]
fn roma_reservations_exhaustion_and_consecutive_purchases() {
    replay(0, 1, 1, &["ok"]);
    replay(1, 1, 1, &["ok"]);
    replay(2, 1, 1, &["error"]);
    let error = &CASES[2]["step"]["calls"][0];
    assert_eq!(error["gas_used"], 1_579_000);
    assert_eq!(
        api::decode_as(
            ApiType::ContractBytearray,
            error["return_value"].as_str().unwrap()
        )
        .unwrap(),
        b"out_of_gas"
    );
    // Four purchases in consecutive microblocks, with a different gas charge for each.
    replay(3, 1, 1, &["ok", "ok"]);
    replay(4, 1, 1, &["ok", "ok"]);
    let used = CASES[3..=4]
        .iter()
        .flat_map(|case| case["step"]["calls"].as_array().unwrap())
        .map(|call| call["gas_used"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(used, [40_807, 40_890, 40_973, 41_057]);
    assert_eq!(CASES[3]["step"]["header"], CASES[4]["parent"]);
    assert_eq!(CASES[3]["step"]["after"], CASES[4]["step"]["before"]);
    assert_eq!(
        CASES[3]["step"]["contracts"],
        CASES[4]["roots"]["contracts"]
    );
}

#[test]
fn minerva_keeps_old_contracts_and_distinguishes_reverted_refunds() {
    replay(5, 2, 1, &["ok"]);
    replay(6, 2, 1, &["revert"]);
    replay(7, 2, 1, &["ok"]);
    replay(8, 2, 1, &["ok", "ok"]);
    replay(9, 2, 3, &["revert"]);
    replay(10, 2, 3, &["ok"]);
    replay(11, 2, 3, &["revert"]);
    assert_eq!(CASES[10]["step"]["after"], CASES[11]["step"]["before"]);
}

#[test]
fn fortuna_payout_bid_and_withdrawal_preserve_internal_spends() {
    assert_eq!(CASES.len(), 19);
    for i in 12..18 {
        replay(i, 3, 4, &["ok"]);
    }
    replay(18, 3, 4, &["ok", "ok"]);
}
