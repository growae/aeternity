use super::*;
use crate::historical_state::roots;
use ae_state::calls::ReturnType;
use ae_types::Hash256;
use std::collections::BTreeMap;

fn check_contract(state: &Trees, row: &J) {
    let address = key(&row["address"]);
    let record = state.contracts.record(address).unwrap();
    let account = state.accounts.lookup(AccountPublicKey(address)).unwrap();
    if row["contract"].is_null() {
        assert!(record.is_none() && account.is_none());
        return;
    }
    let record = record.unwrap();
    assert_eq!((record.version.vm, record.version.abi), (5, 3));
    assert_eq!(
        ae_crypto::blake2b_256(&record.serialize().unwrap()).0,
        key(&row["contract"])
    );
    assert_eq!(
        account.unwrap().serialize().unwrap(),
        bytes(&row["account"])
    );
    let store = state
        .contracts
        .read_store(address)
        .unwrap()
        .contents()
        .unwrap();
    let expected = row["store"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| (bytes(&entry[0]), bytes(&entry[1])))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(store, expected);
}

fn snapshot_contracts(state: &Trees, _: &J, rows: &J) {
    for row in rows.as_array().unwrap() {
        check_contract(state, row);
    }
}

// In one body two deployments precede a call. In another, seven failed
// calls are followed by a deployment. Inspect the state between transactions.
fn check_trace(
    state: &Trees,
    ctx: &Context,
    cfg: &transactions::Config<'_>,
    signed: &[SignedTransaction<Transaction>],
    step: &J,
) {
    let mut current = state.clone();
    let mut calls = step["calls"].as_array().unwrap().iter().peekable();
    let trace = step["trace"].as_array().unwrap();
    assert_eq!(trace.len(), signed.len());
    for (index, tx) in signed.iter().enumerate() {
        let expected = &trace[index];
        let gas = step["gas"][index].as_u64().unwrap();
        let one = std::slice::from_ref(tx);
        let before = roots(&current);
        let err = batch::apply_micro(one, &mut current, ctx, cfg, (gas - 1).into(), 0.into())
            .unwrap_err();
        assert!(matches!(err.failure, batch::Failure::GasLimitExceeded));
        assert_eq!(roots(&current), before);
        let next = calls.next_if(|call| call["index"].as_u64() == Some(index as u64));
        let origin = next.map(|call| {
            let sender = current
                .accounts
                .lookup(AccountPublicKey(key(&call["origin"])))
                .unwrap()
                .unwrap();
            assert_eq!(sender.serialize().unwrap(), bytes(&call["sender_before"]));
            let address = key(&call["key"]);
            assert_eq!(
                current.contracts.is_contract(address).unwrap(),
                !call["create"].as_bool().unwrap()
            );
            sender
        });
        let result = batch::apply_micro(one, &mut current, ctx, cfg, gas.into(), 0.into()).unwrap();
        assert_eq!(result.fees, expected["fee"].as_u64().unwrap().into());
        assert_eq!(result.transactions.remaining_gas, Some(0.into()));
        let (s, n, o) = roots(&current);
        let fields = [
            s.accounts,
            s.calls,
            s.channels,
            s.contracts,
            s.names,
            s.oracles,
            n,
            o,
        ];
        for (j, root) in fields.into_iter().enumerate() {
            let v = &expected["roots"][j];
            assert_eq!(root, (!v.is_null()).then(|| Hash256(key(v))));
        }
        let receipt = result.transactions.accepted[0].1.call.as_ref();
        assert_eq!(next.is_some(), receipt.is_some());
        if let (Some(call), Some(expected)) = (receipt, next) {
            let address = key(&expected["key"]);
            let stored = current
                .calls
                .lookup(&address, key(&expected["id"]))
                .unwrap()
                .unwrap();
            assert_eq!(stored.serialize().unwrap(), bytes(&expected["serialized"]));
            assert_eq!(&stored, call);
            check_contract(&current, &expected["post"]);
            let sender = current
                .accounts
                .lookup(AccountPublicKey(key(&expected["origin"])))
                .unwrap()
                .unwrap();
            assert_eq!(
                sender.serialize().unwrap(),
                bytes(&expected["sender_after"])
            );
            if call.return_type == ReturnType::Error {
                // Failed payable calls charge the gas and fee, returning the amount.
                let fee = tx.transaction().view().fee();
                let cost = fee.add(
                    &call
                        .gas_price
                        .mul_u64(expected["gas_used"].as_u64().unwrap()),
                );
                assert_eq!(
                    origin.unwrap().balance().checked_sub(&cost).unwrap(),
                    *sender.balance()
                );
            }
        }
    }
    assert!(calls.next().is_none());
}

#[test]
fn lima_deployments_preserve_stores_receipts_and_failed_call_charges() {
    let cases: J =
        serde_json::from_str(include_str!("../../fixtures/lima_contract_lifecycle.json")).unwrap();
    let mut contracts = BTreeMap::new();
    let mut counts = (0, 0, 0, 0);
    for case in cases.as_array().unwrap() {
        let step = &case["step"];
        for row in step["before"].as_array().unwrap() {
            if let Some(last) = contracts.get(&key(&row["address"])) {
                assert_eq!(last, row);
            } else {
                assert!(row["contract"].is_null());
            }
        }
        witness::replay_checked(case, snapshot_contracts, check_trace);
        for row in step["after"].as_array().unwrap() {
            contracts.insert(key(&row["address"]), row.clone());
        }
        for call in step["calls"].as_array().unwrap() {
            match (call["create"].as_bool(), call["return_type"].as_str()) {
                (Some(true), Some("ok")) => counts.0 += 1,
                (Some(false), Some("ok")) => counts.1 += 1,
                (Some(false), Some("error")) => counts.2 += 1,
                _ => panic!("unexpected call result"),
            }
        }
        counts.3 += step["signed"].as_array().unwrap().len();
    }
    assert_eq!(contracts.len(), 14);
    assert_eq!(counts, (14, 17, 10, 92));
}
