use super::*;
use crate::historical_state::roots;
use ae_state::calls::Call;
use ae_tx::TransactionKind;
use ae_types::Hash256;
use std::collections::BTreeSet;

static CASES: LazyLock<Vec<J>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../fixtures/lima_contract_queries.json")).unwrap()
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
    assert_eq!((contract.version.vm, contract.version.abi), (5, 3));
    assert_eq!(
        ae_crypto::blake2b_256(&contract.serialize().unwrap()).0,
        key(&step["contract_hash"])
    );
}

// Compare every receipt byte in the batch helper. Check log order and the
// emitter independently, since callbacks can emit from a different contract.
fn check_logs(record: &Call, call: &J, subject: [u8; 32]) {
    assert_eq!(record.contract, subject);
    let expected = call["log"].as_array().unwrap();
    assert_eq!(record.log.len(), expected.len());
    for (actual, row) in record.log.iter().zip(expected) {
        assert_eq!(actual.address, bytes(&row["address"]));
        assert_eq!(actual.data, bytes(&row["data"]));
        assert_eq!(
            actual.topics,
            row["topics"]
                .as_array()
                .unwrap()
                .iter()
                .map(bytes)
                .collect::<Vec<_>>()
        );
    }
}

// Replay a second way, one signed transaction at a time. Queries can be
// created and answered in one microblock, leaving no pending value at its tip.
pub(super) fn check_trace(
    state: &Trees,
    ctx: &Context,
    cfg: &transactions::Config<'_>,
    signed: &[SignedTransaction<Transaction>],
    step: &J,
) {
    let gas = &step["gas"];
    let trace = step["trace"].as_array().unwrap();
    if let Some(index) = trace
        .iter()
        .position(|row| !row["changes"].as_array().unwrap().is_empty())
    {
        oracles::missing_oracle_nodes(state, signed, index, ctx, cfg);
    }
    let mut calls = step["calls"].as_array().unwrap().iter();
    assert_eq!(trace.len(), signed.len());
    let mut current = state.clone();
    for (i, (tx, expected)) in signed.iter().zip(trace).enumerate() {
        let allowance = gas[i].as_u64().unwrap();
        let before = roots(&current);
        let one = std::slice::from_ref(tx);
        let error = batch::apply_micro(
            one,
            &mut current,
            ctx,
            cfg,
            (allowance - 1).into(),
            0.into(),
        )
        .unwrap_err();
        assert!(matches!(error.failure, batch::Failure::GasLimitExceeded));
        assert_eq!(roots(&current), before);
        let changes = expected["changes"].as_array().unwrap();
        for v in changes {
            let row = current.oracles.query(key(&v[0]), key(&v[1])).unwrap();
            assert_eq!(
                row.as_ref().map(|q| q.serialize().unwrap()),
                (!v[2].is_null()).then(|| bytes(&v[2]))
            );
            assert!(row.is_none_or(|q| q.is_open()));
        }
        let result =
            batch::apply_micro(one, &mut current, ctx, cfg, allowance.into(), 0.into()).unwrap();
        assert_eq!(result.fees, expected["fees"].as_u64().unwrap().into());
        assert_eq!(result.transactions.remaining_gas, Some(0.into()));
        if let Some(call) = &result.transactions.accepted[0].1.call {
            let item = calls.next().unwrap();
            assert_eq!(item["index"], i);
            check_logs(
                call,
                item,
                key(item.get("subject").unwrap_or(&step["subject"])),
            );
        }
        let (after, names, oracles) = roots(&current);
        assert_eq!(after.hash().0, key(&expected["root"]));
        let expiry = |v: &J| (!v.is_null()).then(|| Hash256(key(v)));
        assert_eq!(names, expiry(&expected["expiry"][0]));
        assert_eq!(oracles, expiry(&expected["expiry"][1]));
        for v in changes {
            let row = current
                .oracles
                .query(key(&v[0]), key(&v[1]))
                .unwrap()
                .unwrap();
            assert_eq!(row.serialize().unwrap(), bytes(&v[3]));
            assert_eq!(row.is_open(), v[2].is_null());
        }
    }
    assert!(calls.next().is_none());
}

fn replay(i: usize, outcomes: &[&str]) -> (usize, usize, usize, usize) {
    let case = &CASES[i];
    let step = &case["step"];
    assert_eq!(case["context"]["protocol"], 4);
    assert_eq!(step["vm"], 5);
    assert_eq!(
        witness::replay_checked(case, check_subject, check_trace),
        TransactionKind::ContractCall
    );
    let calls = step["calls"].as_array().unwrap();
    assert_eq!(calls.len(), outcomes.len());
    let mut foreign = 0;
    for (call, expected) in calls.iter().zip(outcomes) {
        assert_eq!(call["return_type"], *expected);
        foreign += call["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["address"] != step["subject"])
            .count();
    }
    let mut created = BTreeSet::new();
    let mut answered = 0;
    let mut immediate = 0;
    for t in step["trace"].as_array().unwrap() {
        for v in t["changes"].as_array().unwrap() {
            let id = (key(&v[0]), key(&v[1]));
            if v[2].is_null() {
                assert!(created.insert(id));
            } else {
                answered += 1;
                immediate += usize::from(created.contains(&id));
            }
        }
    }
    (created.len(), answered, immediate, foreign)
}

#[test]
fn lima_reverts_and_responses_before_the_next_contract_call() {
    for i in [0, 5, 7] {
        assert_eq!(replay(i, &["ok"]), (0, 0, 0, 0));
    }
    for i in [1, 2, 6] {
        assert_eq!(replay(i, &["revert"]), (0, 0, 0, 0));
        let case = &CASES[i];
        assert_eq!(case["step"]["before"], case["step"]["after"]);
        assert_eq!(case["step"]["contracts"], case["roots"]["contracts"]);
    }
    assert_eq!(replay(3, &["ok"]), (3, 0, 0, 0));
    assert_eq!(replay(4, &["ok"]), (3, 2, 0, 0));
}
#[test]
fn lima_multiple_calls_and_replies_share_a_microblock() {
    assert_eq!(replay(8, &["ok", "ok"]), (3, 0, 0, 0));
    assert_eq!(replay(9, &["ok", "ok", "ok"]), (6, 2, 2, 0));
    assert_eq!(replay(10, &["ok"]), (0, 0, 0, 0));
}
#[test]
fn lima_remote_logs_keep_the_inner_emitter_and_topic_order() {
    assert_eq!(CASES.len(), 18);
    assert_eq!(replay(11, &["ok"]), (5, 2, 2, 1));
    for i in 12..16 {
        assert_eq!(replay(i, &["ok"]), (0, 0, 0, 0));
    }
    assert_eq!(replay(16, &["ok"]), (5, 0, 0, 1));
    assert_eq!(replay(17, &["ok"]), (0, 0, 0, 1));
    let log = CASES[17]["step"]["calls"][0]["log"].as_array().unwrap();
    assert_eq!(log.len(), 2);
    assert_eq!(log[0]["address"], CASES[17]["step"]["subject"]);
    assert_eq!(
        log[1]["address"],
        CASES[16]["step"]["calls"][0]["log"][0]["address"]
    );
}
