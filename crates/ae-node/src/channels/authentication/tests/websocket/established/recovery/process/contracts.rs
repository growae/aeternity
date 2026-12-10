use super::super::super::contracts as operations;
use super::*;

pub(super) fn row(abi: u64, responder_abi: u64) -> J {
    let native: J = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_ga_contracts.json"
    )))
    .unwrap();
    native["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["initiator_abi"] == abi && r["responder_abi"] == responder_abi)
        .unwrap()
        .clone()
}

pub(super) async fn advance(world: &mut Established, abi: u64, responder_abi: u64, stage: u64) {
    let native = row(abi, responder_abi);
    let steps = native["steps"].as_array().unwrap();
    if stage == 0 {
        operations::state_matches(world, &native["initial"]).await;
        operations::update(world, &steps[0]).await;
    } else {
        operations::state_matches(world, &steps[stage as usize]["state"]).await;
        // These receipts were created in previous processes, before the
        // database was closed. Both restored clients must retain them exactly.
        for step in &steps[..=stage as usize] {
            operations::receipt_matches(world, step).await;
        }
    }
    if stage == 2 {
        let query = json!({"pubkey":steps[0]["call_client"]["contract_id"]});
        let contract =
            request(&mut world.world.a, "channels.get.contract", query.clone()).await["result"]
                .clone();
        request(
            &mut world.world.a,
            "channels.clean_contract_calls",
            json!({}),
        )
        .await;
        assert_eq!(world.state().await, native["pruned"]["client"]);
        assert_eq!(
            request(&mut world.world.b, "channels.get.offchain_state", json!({})).await["result"],
            steps[2]["state"]["client"]
        );
        request(
            &mut world.world.b,
            "channels.clean_contract_calls",
            json!({}),
        )
        .await;
        operations::state_matches(world, &native["pruned"]).await;
        for socket in [&mut world.world.a, &mut world.world.b] {
            assert_eq!(
                request(socket, "channels.get.contract", query.clone()).await["result"],
                contract
            );
        }
    }
    operations::update(world, &steps[stage as usize + 1]).await;
}

#[test]
fn live_dual_aevm_ga_contracts_restore_history_in_two_new_processes() {
    run_sequence(1, 1, false, true, true);
}

#[test]
fn retired_dual_aevm_ga_contracts_restore_history_in_two_new_processes() {
    run_sequence(1, 1, true, true, true);
}

#[test]
fn live_dual_fate_ga_contracts_restore_history_in_two_new_processes() {
    run_sequence(3, 3, false, true, true);
}

#[test]
fn retired_dual_fate_ga_contracts_restore_history_in_two_new_processes() {
    run_sequence(3, 3, true, true, true);
}

#[test]
fn live_mixed_aevm_fate_ga_contracts_restore_history_in_two_new_processes() {
    run_sequence(1, 3, false, true, true);
}

#[test]
fn retired_mixed_aevm_fate_ga_contracts_restore_history_in_two_new_processes() {
    run_sequence(1, 3, true, true, true);
}

#[test]
fn live_mixed_fate_aevm_ga_contracts_restore_history_in_two_new_processes() {
    run_sequence(3, 1, false, true, true);
}

#[test]
fn retired_mixed_fate_aevm_ga_contracts_restore_history_in_two_new_processes() {
    run_sequence(3, 1, true, true, true);
}
