// Roma AEVM1 contracts at 17146 and 17147. Calls accumulate within
// a generation. Contract data remains after the next key prunes calls.
use super::*;
use ae_state::{
    calls::{ReturnType, call_id},
    contracts::{Nonce, contract_id},
};
use ae_tx::{ContractOperation, SignedTransaction, Transaction, TransactionLeaf};

pub(super) fn action(events: &J, row: usize) -> Option<&J> {
    events
        .as_array()?
        .iter()
        .find(|e| e["row"] == row)?
        .get("contract")
}

// Both constructors store the same counter and type descriptor. Each
// successful call increments just the counter and returns the new value.
pub(super) fn receipt<S: ae_trie::NodeReader>(
    before: &Trees<S, S>,
    after: &Trees<S, S>,
    signed: &SignedTransaction<Transaction>,
    event: &J,
    height: u64,
) -> (Vec<u8>, Vec<u8>, Unsigned) {
    let TransactionLeaf::Contract(tx) = signed.transaction().leaf() else {
        panic!()
    };
    let actor = tx.signer();
    let key = hash(&event["key"]).0;
    assert_eq!(signed.hash(), hash(&event["transaction"]));
    assert_eq!(actor.0, hash(&event["actor"]).0);
    assert_eq!(tx.nonce(), &number(&event["nonce"]));
    assert_eq!(tx.amount(), &1u64.into());
    let (loaded, code) = after
        .contracts
        .lookup_with_code(key, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(loaded.contract.owner, actor);
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (1, 1)
    );
    assert_eq!(loaded.contract.deposit, 4u64.into());
    let (counter, deposit) = match tx.operation() {
        ContractOperation::Create {
            version,
            deposit,
            code: submitted,
            ..
        } => {
            assert_eq!((version.vm, version.abi), (1, 1));
            assert_eq!(&code, submitted);
            assert_eq!(deposit, &loaded.contract.deposit);
            assert_eq!(contract_id(actor, Nonce::Number(tx.nonce())).0, key);
            assert!(
                before
                    .contracts
                    .lookup(key, Default::default())
                    .unwrap()
                    .is_none()
            );
            assert!(
                before
                    .accounts
                    .lookup(AccountPublicKey(key))
                    .unwrap()
                    .is_none()
            );
            (0u64, deposit.clone())
        }
        ContractOperation::Call {
            contract,
            abi_version,
            ..
        } => {
            assert_eq!(contract.value, key);
            assert_eq!(abi_version, &1u64.into());
            let prior = before
                .contracts
                .lookup(key, Default::default())
                .unwrap()
                .unwrap();
            assert_eq!(
                prior.contract.serialize().unwrap(),
                loaded.contract.serialize().unwrap()
            );
            (1u64, 0u64.into())
        }
    };
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(store.len(), 2);
    let word = |v: u64| {
        let mut w = [0u8; 32];
        w[24..].copy_from_slice(&v.to_be_bytes());
        w
    };
    assert_eq!(store[&[0u8][..]], [word(32), word(counter)].concat());
    assert_eq!(
        store[&[1u8][..]],
        [word(32), word(3), word(96), word(160), [255u8; 32], word(0)].concat()
    );

    let id = call_id(actor.0, tx.nonce(), key).0;
    assert_eq!(id, hash(&event["id"]).0);
    assert!(before.calls.lookup(&key, id).unwrap().is_none());
    let call = after.calls.lookup(&key, id).unwrap().unwrap();
    let raw = call.serialize().unwrap();
    assert_eq!(raw, bytes(&event["receipt"]));
    assert_eq!(call.id, id);
    assert_eq!(call.contract, key);
    assert_eq!(call.caller.value, actor.0);
    assert_eq!(&call.nonce, tx.nonce());
    assert_eq!(call.height, height.into());
    assert_eq!(call.gas_used, number(&event["gas"]));
    assert_eq!(&call.gas_price, tx.gas_price());
    assert!(call.log.is_empty() && call.gas_used <= *tx.gas());
    assert_eq!(call.return_type, ReturnType::Ok);
    if counter == 0 {
        assert!(call.return_value.is_empty());
    } else {
        assert_eq!(call.return_value.as_slice(), word(1).as_slice());
    }
    let charge = call.gas_price.mul_u64(call.gas_used.to_u64().unwrap());
    let old = before.accounts.lookup(actor).unwrap().unwrap();
    let new = after.accounts.lookup(actor).unwrap().unwrap();
    let debited = tx.fee().add(&charge).add(tx.amount()).add(&deposit);
    assert_eq!(old.balance(), &new.balance().add(&debited));
    assert_eq!(&old.nonce().add(&1u64.into()), tx.nonce());
    assert_eq!(new.nonce(), tx.nonce());
    let contract = after
        .accounts
        .lookup(AccountPublicKey(key))
        .unwrap()
        .unwrap();
    assert_eq!(contract.balance(), &(counter + 1).into());
    assert_eq!(contract.nonce(), &0u64.into());
    ([key.as_slice(), id.as_slice()].concat(), raw, charge)
}

// Canonical states on either side of the last key must expose exactly
// the appropriate call records. Detached micros are checked separately.
pub(super) fn journal(view: &repo::View<Snapshot<'_>>, rows: &[J], canonical: usize, events: &J) {
    let tip = &rows[canonical - 1];
    let trees = view.trees(hash(&tip["hash"]), Default::default()).unwrap();
    for e in events
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e.get("contract").is_some())
    {
        let i = usize::try_from(e["row"].as_u64().unwrap()).unwrap();
        let event = &e["contract"];
        let key = hash(&event["key"]).0;
        let id = hash(&event["id"]).0;
        let visible = i < canonical && rows[i]["height"] == tip["height"];
        let found = trees.calls.lookup(&key, id).unwrap();
        assert_eq!(
            found.map(|call| call.serialize().unwrap()),
            visible.then(|| bytes(&event["receipt"]))
        );
        if event["create"] == true {
            assert_eq!(
                trees
                    .contracts
                    .lookup(key, Default::default())
                    .unwrap()
                    .is_some(),
                i < canonical
            );
        }
    }
}
