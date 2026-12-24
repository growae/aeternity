use super::{J, Unsigned, bytes};
use ae_state::calls::{Calls, ReturnType, call_id};
use ae_tx::{
    SignedTransaction, Transaction, TransactionLeaf,
    channels::{Operation, Update},
};

// Historical forced calls are published under the outer signed transaction
// hash. Their caller nonce and height are the off-chain round, not the
// on-chain transaction nonce or generation height.
pub(super) fn receipt<S: ae_trie::NodeReader>(
    calls: &Calls<S>,
    signed: &SignedTransaction<Transaction>,
    event: &J,
) -> (Vec<u8>, Vec<u8>, Unsigned) {
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!()
    };
    let Operation::ForceProgress {
        round,
        update:
            Update::CallContract {
                caller,
                contract,
                gas,
                gas_price,
                ..
            },
        ..
    } = tx.operation()
    else {
        panic!()
    };
    let namespace = signed.hash().0;
    let id = call_id(caller.0, round, namespace).0;
    let key = [namespace.as_slice(), id.as_slice()].concat();
    let expected = &event["call"];
    assert_eq!(key, bytes(&expected["key"]));
    let call = calls.lookup(&namespace, id).unwrap().unwrap();
    assert_eq!(call.caller.value, caller.0);
    assert_eq!(&call.nonce, round);
    assert_eq!(&call.height, round);
    assert_eq!(call.contract, namespace);
    assert_eq!(&call.gas_price, gas_price);
    assert!(
        calls
            .lookup(contract, call_id(caller.0, round, *contract).0)
            .unwrap()
            .is_none()
    );
    let raw = bytes(&expected["value"]);
    assert_eq!(call.serialize().unwrap(), raw);
    if let Some(reason) = expected.get("full_gas_error") {
        assert_eq!(call.return_type, ReturnType::Error);
        assert_eq!(
            call.return_value.as_slice(),
            reason.as_str().unwrap().as_bytes()
        );
        assert_eq!(&call.gas_used, gas);
        assert!(call.log.is_empty());
    }
    let charge = call.gas_price.mul_u64(call.gas_used.to_u64().unwrap());
    (key, raw, charge)
}
