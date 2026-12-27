// At Roma 19,592 three accounts exchange 14 payments in rotation.
// Changing the order can preserve the closing state while changing the
// transaction tree and the intermediate account images.
use super::reuse::{prestate, root};
use super::*;
use ae_execution::transactions::{self, batch};
use ae_protocol::Protocol;
use ae_state::Trees;

#[test]
fn roma_ring_distinguishes_transaction_order_from_the_closing_state() {
    let data: Value = serde_json::from_slice(include_bytes!("../fixtures/roma_ring.json")).unwrap();
    let leader = key(&data["leader"]);
    let previous = header(&data["previous"]);
    let block = micro(&data);
    let head = Header::Micro(block.header.clone());
    let time = block.header.time;
    let net = NetworkProfile::mainnet();
    assert_eq!(head.common().height, 19_592);
    assert_eq!(
        hex::encode(head.hash().unwrap().0),
        "68b0a01a55805b58284b2273170033c5a794225e0f1fee54bdde2bbe38ff3f06"
    );
    assert_eq!(
        Block::Micro(block.clone()).encode().unwrap(),
        bytes(&data["block"])
    );
    let ctx = Context {
        previous: &previous,
        previous_key: &leader,
        recent_keys: &[],
    };
    headers::validate_standalone(&Header::Key(leader.clone()), &net, leader.time).unwrap();
    headers::validate_header(&head, &net, time, &ctx, &Checkpoints::new()).unwrap();
    admission::validate_pow_micro(&block, &net, Some(&previous), &rules(time)).unwrap();
    let opening = prestate(&data, &previous);
    let context = ae_execution::Context::transaction(19_592, Protocol::Roma);
    let config = transactions::Config::primitives(&net);
    let limit = rules(time).configured_gas_limit;
    let previous_fees = BigInt::from(47_870);
    let apply = |candidate: &MicroBlock, state: &mut Trees| {
        batch::apply_micro(
            &candidate.transactions,
            state,
            &context,
            &config,
            limit.clone(),
            previous_fees.clone(),
        )
    };
    assert_eq!(block.transactions.len(), 14);

    // Move the next payment by the same sender ahead of its predecessor.
    // A strict failure at slot ten also rolls back the first nine payments.
    let mut invalid = block.clone();
    invalid.transactions.swap(9, 12);
    let mut state = opening.clone();
    let error = apply(&invalid, &mut state).unwrap_err();
    assert_eq!(error.index, 9);
    let batch::Failure::Transaction(cause) = error.failure else {
        panic!("expected a transaction rejection")
    };
    assert!(matches!(
        *cause,
        transactions::Error::Primitive(ae_execution::Error::NonceTooHigh)
    ));
    assert_eq!(state.roots(), opening.roots());

    // Retry from exactly the state left after the failure.
    let full = apply(&block, &mut state).unwrap();
    assert_eq!(full.fees, BigInt::from(467_870));
    assert_eq!(full.transactions.accepted.len(), 14);
    assert!(full.transactions.rejected.is_empty());
    assert_eq!(state.roots().hash().0, head.common().state_hash);

    let mut ordered = opening.clone();
    let mut gas = limit.clone();
    let mut fees = previous_fees.clone();
    let mut events = Vec::new();
    let accounts = data["accounts"].as_array().unwrap();
    assert_eq!(accounts.len(), block.transactions.len());
    for (tx, expected) in block.transactions.iter().zip(accounts) {
        let step = batch::apply_micro(
            std::slice::from_ref(tx),
            &mut ordered,
            &context,
            &config,
            gas,
            fees,
        )
        .unwrap();
        gas = step.transactions.remaining_gas.unwrap();
        fees = step.fees;
        events.extend(step.transactions.events);
        assert_eq!(ordered.roots().accounts, root(expected));
    }
    assert_eq!(ordered.roots(), state.roots());
    assert_eq!(Some(gas), full.transactions.remaining_gas);
    assert_eq!(fees, full.fees);
    assert_eq!(events, full.transactions.events);

    // These adjacent payments have distinct senders with enough funds in
    // either order. The original header still commits to just one order.
    let mut other = block.clone();
    other.transactions.swap(9, 10);
    let mut reordered = opening;
    let alternative = apply(&other, &mut reordered).unwrap();
    assert_eq!(reordered.roots(), state.roots());
    assert_eq!(alternative.fees, full.fees);
    assert_ne!(alternative.transactions.events, events);
    let encoded: Vec<_> = other.transactions.iter().map(|tx| tx.encode()).collect();
    let alternate_root = ae_trie::transaction_root(encoded.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(
        hex::encode(alternate_root.0),
        "47ae76142e678133e08d0e7d054a1050b3a6dfbd17cc4bcbf2f9d4f77aa4fc03"
    );
    assert_eq!(
        admission::validate_body(&other, &limit, Default::default()),
        Err(BodyError::TransactionsHash)
    );
}
