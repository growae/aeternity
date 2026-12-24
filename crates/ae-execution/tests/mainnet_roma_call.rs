use ae_codec::{
    api::{self, ApiType},
    headers::{Header, HeaderMode},
};
use ae_execution::{
    Context,
    aevm_chain::EventContext,
    contracts::aevm,
    transactions::{self, batch},
};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{Trees, accounts::Account, calls::Call, contracts::Contract};
use ae_tx::{SignedTransaction, Transaction, TransactionLeaf};
use ae_types::{AccountPublicKey, Unsigned};
use serde_json::Value;
use std::sync::Arc;

fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn id(value: &str) -> [u8; 32] {
    hex::decode(value).unwrap().try_into().unwrap()
}
fn state(row: &Value) -> Trees {
    let mut state = Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    for (address, entry) in row["accounts"].as_object().unwrap() {
        if entry.is_null() {
            continue;
        }
        let account =
            Account::deserialize(AccountPublicKey(id(address)), &bytes(&entry["record"])).unwrap();
        state.accounts.enter(&account).unwrap();
    }
    let contracts = row["contracts"].as_object().unwrap();
    assert_eq!(contracts.len(), 2);
    for (address, entry) in contracts {
        let contract = Contract::deserialize(id(address), &bytes(&entry["record"])).unwrap();
        let store = entry["store"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (hex::decode(k).unwrap(), bytes(v)))
            .collect();
        state.contracts.insert(&contract, &store).unwrap();
    }
    state
}

fn expected_call(expected: &Value) -> Call {
    let number = |key: &str| Unsigned::from(expected[key].as_u64().unwrap());
    let identifier =
        |key: &str, kind| api::decode_id(expected[key].as_str().unwrap(), &[kind]).unwrap();
    let mut call = Call::new(
        identifier("caller_id", ApiType::AccountPubkey),
        number("caller_nonce"),
        identifier("contract_id", ApiType::ContractPubkey).value,
        None,
        number("height"),
        number("gas_price"),
    );
    assert_eq!(expected["return_type"], "ok");
    assert!(expected["log"].as_array().unwrap().is_empty());
    call.gas_used = number("gas_used");
    call.return_value = api::decode_as(
        ApiType::ContractBytearray,
        expected["return_value"].as_str().unwrap(),
    )
    .unwrap();
    call
}

#[test]
fn roma_nested_call_matches_published_receipt_in_signed_micro() {
    let row: Value = serde_json::from_str(include_str!("fixtures/mainnet_roma_call.json")).unwrap();
    let leader = Header::decode(&bytes(&row["leader"]), HeaderMode::ProofOfWork).unwrap();
    let header = Header::decode(&bytes(&row["header"]), HeaderMode::ProofOfWork).unwrap();
    assert_eq!(
        api::encode(ApiType::MicroBlockHash, &header.hash().unwrap().0),
        row["block_hash"]
    );
    let key_hash = leader.hash().unwrap().0;
    let (Header::Key(key), Header::Micro(micro)) = (leader, header) else {
        panic!("expected key and micro")
    };
    assert_eq!(key.common.height, 28_436);
    assert_eq!(micro.common.height, key.common.height);
    assert_eq!(micro.common.previous_key_hash, key_hash);
    assert_eq!(hex::encode(micro.common.previous_hash), row["parent"]);
    let network = NetworkProfile::mainnet();
    let protocol = network.scheduled_protocol_at(micro.common.height);
    assert_eq!(protocol, Protocol::Roma);
    assert_eq!(micro.common.version, protocol as u32);
    assert_eq!(key.common.version, micro.common.version);
    let context = Context::transaction(micro.common.height, protocol);
    let limit = network.fixed_block_gas_limit().unwrap();
    let vm = aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash,
            history: Arc::default(),
            beneficiary: AccountPublicKey(key.beneficiary),
            difficulty: row["difficulty"].as_str().unwrap().parse().unwrap(),
            timestamp_ms: micro.time.into(),
            block_gas_limit: limit.into(),
            auth_tx_hash: None,
        },
        network_id: Arc::from(network.network_id()),
        event_context: EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Crc32c,
    };
    let mut config = transactions::Config::primitives(&network);
    config.aevm = Some(&vm);

    let raw = row["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(bytes)
        .collect::<Vec<_>>();
    assert_eq!(raw.len(), 3);
    assert_eq!(
        ae_trie::transaction_root(raw.iter().map(Vec::as_slice))
            .unwrap()
            .0,
        micro.transactions_hash
    );
    let signed: Vec<_> = raw
        .iter()
        .enumerate()
        .map(|(i, b)| {
            let s = SignedTransaction::<Transaction>::decode(b).unwrap();
            assert_eq!(&s.encode(), b);
            assert_eq!(
                api::encode(ApiType::TxHash, &s.hash().0),
                row["tx_hashes"][i]
            );
            s
        })
        .collect();
    let TransactionLeaf::Contract(tx) = signed[2].transaction().leaf() else {
        panic!("expected contract call")
    };
    assert_eq!(tx.operation().abi_version(), Unsigned::from(1));
    let mut trees = state(&row);
    // The fixture covers only the accounts and contracts accessed by this batch.
    assert_eq!(
        hex::encode(trees.roots().hash().0),
        "971169f84888949aa6d878862194a2afcf0e581adbc22f4fabcbd2e2099c3eae"
    );
    let before = trees.clone();
    let applied = batch::apply_micro(
        &signed,
        &mut trees,
        &context,
        &config,
        limit.into(),
        0.into(),
    )
    .unwrap();
    assert_eq!(applied.transactions.accepted.len(), 3);
    let after = trees.roots();
    assert_eq!(
        hex::encode(after.accounts.unwrap().0),
        "dced504b9d23228a56938120c455f3629f09c5d13e70cb4c53c206619c8fbb3c"
    );
    assert_eq!(
        hex::encode(after.contracts.unwrap().0),
        "8f15c399f1fe67370a0a3513eb47bf1650b5a3e0bcf0314696a19895e85b20cc"
    );
    assert_eq!(
        hex::encode(after.calls.unwrap().0),
        "7c389247d7a44b16db23b10e85b8499a05fc7d092275caafcd68a2992e80d4c8"
    );
    assert_eq!(
        hex::encode(after.hash().0),
        "9f39d23eb09eaa07dd3a260052c4b580d4461a0581d464cb8442981ec1389352"
    );
    assert!(applied.transactions.rejected.is_empty());
    for (index, entry) in &applied.transactions.accepted[..2] {
        let TransactionLeaf::Spend(spend) = signed[*index].transaction().leaf() else {
            panic!("expected spend")
        };
        assert!(entry.call.is_none());
        let sender = spend.sender();
        let after = trees.accounts.lookup(sender).unwrap().unwrap();
        assert_eq!(after.nonce(), spend.nonce());
        assert_eq!(
            after.balance().add(spend.amount()).add(spend.fee()),
            *before.accounts.lookup(sender).unwrap().unwrap().balance()
        );
        let dest = AccountPublicKey(spend.recipient().value);
        let old = before
            .accounts
            .lookup(dest)
            .unwrap()
            .map_or_else(|| 0.into(), |a| a.balance().clone());
        assert_eq!(
            trees.accounts.lookup(dest).unwrap().unwrap().balance(),
            &old.add(spend.amount())
        );
    }

    let (index, receipt) = &applied.transactions.accepted[2];
    assert_eq!(*index, 2);
    assert_eq!(receipt.transaction_hash, Some(signed[2].hash()));
    let call = expected_call(&row["receipt"]);
    assert_eq!(receipt.call.as_ref(), Some(&call));
    assert_eq!(
        trees.calls.lookup(&call.contract, call.id).unwrap(),
        Some(call)
    );
    assert_eq!(receipt.gas, Unsigned::from(529_299));
    assert_eq!(applied.fees, num_bigint::BigInt::from(741_000));
    assert_eq!(
        applied.transactions.remaining_gas,
        Some((limit - 563_739).into())
    );
}
