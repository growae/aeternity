// Roma 18,921-0. Validate the complete original block, then replay all 164
// transactions on the touched accounts and the new commitments in isolation.
use super::reward_cases::{amount, check_root, owner};
use super::*;
use ae_execution::transactions::{self, batch};
use ae_protocol::Protocol;
use ae_state::{Trees, accounts::Account};
use ae_trie::MemoryStore;
use ae_tx::{Spend, TransactionKind, TransactionLeaf};
use ae_types::{AccountPublicKey, IdTag};

const HEIGHT: u64 = 18_921;

fn admitted(data: &Value, net: &NetworkProfile) -> MicroBlock {
    let leader = key(&data["leader"]);
    let previous = Header::Key(leader.clone());
    let block = micro(data);
    let current = Header::Micro(block.header.clone());
    let now = block.header.time;
    assert_eq!(leader.common.height, HEIGHT);
    assert_eq!(block.header.common.height, HEIGHT);
    assert_eq!(
        hex::encode(current.hash().unwrap().0),
        "c75be4b90eb184badaaa66c9e7893d93eb4be226444e882825116e50e8d63ce0"
    );
    assert_eq!(
        block.header.common.previous_hash,
        previous.hash().unwrap().0
    );
    assert_eq!(
        block.header.common.previous_key_hash,
        previous.hash().unwrap().0
    );
    assert_eq!(
        Block::Micro(block.clone()).encode().unwrap(),
        bytes(&data["block"])
    );
    headers::validate_standalone(&previous, net, leader.time).unwrap();
    let context = Context {
        previous: &previous,
        previous_key: &leader,
        recent_keys: &[],
    };
    headers::validate_header(&current, net, now, &context, &Checkpoints::new()).unwrap();
    admission::validate_pow_micro(&block, net, Some(&previous), &rules(now)).unwrap();
    assert_eq!(block.transactions.len(), 164);
    block
}

fn opening(data: &Value) -> Trees {
    let mut state: Trees =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    let mut unique = BTreeSet::new();
    for row in data["accounts"].as_array().unwrap() {
        let pk = owner(row);
        assert!(unique.insert(pk));
        let account = Account::deserialize(pk, &bytes(&row["before"])).unwrap();
        state.accounts.enter(&account).unwrap();
    }
    assert_eq!(unique.len(), 165);
    check_root(&state, &data["start"]);
    state
}

fn spend(block: &MicroBlock, i: usize) -> &Spend {
    let TransactionLeaf::Spend(tx) = block.transactions[i].transaction().leaf() else {
        panic!("expected a spend at {i}")
    };
    assert_eq!(tx.recipient().tag, IdTag::Account);
    tx
}

fn ordered_images(
    data: &Value,
    block: &MicroBlock,
    mut state: Trees,
    config: &transactions::Config<'_>,
    full: &batch::MicroReceipt,
) -> Trees {
    let mut remaining = rules(block.header.time).configured_gas_limit;
    let mut fees = BigInt::ZERO;
    let context = ae_execution::Context::transaction(HEIGHT, Protocol::Roma);
    let mut events = Vec::new();
    let mut touched = BTreeSet::new();
    let mut spends = 0;
    let steps = data["after"].as_array().unwrap();
    assert_eq!(steps.len(), block.transactions.len());
    for (i, signed) in block.transactions.iter().enumerate() {
        let tx = signed.transaction().view();
        let result = batch::apply_micro(
            std::slice::from_ref(signed),
            &mut state,
            &context,
            config,
            remaining,
            fees,
        )
        .unwrap();
        fees = result.fees;
        remaining = result.transactions.remaining_gas.unwrap();
        events.extend(result.transactions.events);
        let mut keys = vec![tx.origin().unwrap()];
        match tx.kind() {
            TransactionKind::Spend => {
                keys.push(AccountPublicKey(spend(block, i).recipient().value));
                spends += 1;
            }
            TransactionKind::NamePreclaim => {}
            kind => panic!("unexpected transaction {kind:?}"),
        }
        // Each original prefix supplies sender then recipient, if present.
        let images = steps[i].as_array().unwrap();
        assert_eq!(images.len(), keys.len());
        for (key, image) in keys.into_iter().zip(images) {
            touched.insert(key);
            let actual = state.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(actual.serialize().unwrap(), bytes(image), "slot {i}");
        }
    }
    assert_eq!(spends, 22);
    assert_eq!(touched.len(), 165);
    assert_eq!(fees, full.fees);
    assert_eq!(Some(remaining), full.transactions.remaining_gas);
    assert_eq!(events, full.transactions.events);
    state
}

#[test]
fn roma_incoming_credit_funds_a_later_spend_in_the_same_microblock() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_incoming.json")).unwrap();
    let network = NetworkProfile::mainnet();
    let block = admitted(&data, &network);
    let initial = opening(&data);
    let credit = spend(&block, 6);
    let debit = spend(&block, 93);
    assert_eq!(credit.recipient().value, debit.sender().0);
    assert_eq!(credit.amount(), &amount("199912398670000000000"));
    assert_eq!(credit.fee(), &20_000.into());
    assert_eq!(credit.nonce(), &5_887.into());
    assert_eq!(debit.amount(), &amount("3016548497579999981920"));
    assert_eq!(debit.fee(), &18_080.into());
    assert_eq!(debit.nonce(), &3.into());
    let account = initial.accounts.lookup(debit.sender()).unwrap().unwrap();
    let required = debit.amount().add(debit.fee());
    assert_eq!(
        required.checked_sub(account.balance()).unwrap(),
        36_160.into()
    );
    let context = ae_execution::Context::transaction(HEIGHT, Protocol::Roma);
    let config = transactions::Config::primitives(&network);
    let limit = rules(block.header.time).configured_gas_limit;

    // Swap only the execution order. Revalidating this as a block would fail
    // the transaction-root check before reaching the balance dependency.
    let mut swapped = block.transactions.clone();
    swapped.swap(6, 93);
    let mut state = initial.clone();
    let error = batch::apply_micro(
        &swapped,
        &mut state,
        &context,
        &config,
        limit.clone(),
        BigInt::ZERO,
    )
    .unwrap_err();
    assert_eq!(error.index, 6);
    let batch::Failure::Transaction(cause) = error.failure else {
        panic!("expected a transaction rejection")
    };
    assert!(matches!(
        *cause,
        transactions::Error::Primitive(ae_execution::Error::InsufficientFunds)
    ));
    assert_eq!(state.roots(), initial.roots());
    assert_eq!(
        state.names.cache_root_hash(),
        initial.names.cache_root_hash()
    );

    let full = batch::apply_micro(
        &block.transactions,
        &mut state,
        &context,
        &config,
        limit,
        BigInt::ZERO,
    )
    .unwrap();
    assert_eq!(full.fees, BigInt::from(3_278_080));
    assert_eq!(full.transactions.accepted.len(), 164);
    assert!(full.transactions.rejected.is_empty());
    let ordered = ordered_images(&data, &block, initial, &config, &full);
    assert_eq!(state.roots(), ordered.roots());
    assert_eq!(
        state.names.cache_root_hash(),
        ordered.names.cache_root_hash()
    );
    check_root(&state, &data["end"]);
    assert_eq!(
        hex::encode(state.names.root_hash().unwrap().0),
        data["names"]
    );
    assert_eq!(
        hex::encode(state.names.cache_root_hash().unwrap().0),
        data["cache"]
    );
    let after = state.accounts.lookup(debit.sender()).unwrap().unwrap();
    assert_eq!(after.nonce(), debit.nonce());
    assert_eq!(after.balance(), &amount("199912398669999963840"));
}
