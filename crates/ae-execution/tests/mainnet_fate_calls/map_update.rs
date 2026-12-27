use super::*;
use ae_execution::{contracts::Error as ContractError, transactions::batch};

// Mainnet Lima, the fourth microblock of generation 232015. The fixture
// projects only the two accounts, MapTest and every storage key it touches.
// Roots compared below belong to this projection, not to the full block.
fn input() -> (J, SignedTransaction<Transaction>) {
    let mut row: J =
        serde_json::from_str(include_str!("../fixtures/lima_map_update.json")).unwrap();
    let raw = api::decode_as(ApiType::Transaction, row["signed"].as_str().unwrap()).unwrap();
    let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
    assert_eq!(signed.encode(), raw);
    assert_eq!(
        signed.hash().0.as_slice(),
        api::decode_as(ApiType::TxHash, row["hash"].as_str().unwrap()).unwrap()
    );
    let header = Header::decode(&bytes(&row["header"]), HeaderMode::ProofOfWork).unwrap();
    assert_eq!(
        header.hash().unwrap().0.as_slice(),
        api::decode_as(ApiType::MicroBlockHash, row["block_hash"].as_str().unwrap()).unwrap()
    );
    let Header::Micro(header) = header else {
        panic!()
    };
    assert_eq!(header.common.height, 232_015);
    assert_eq!(header.common.version, 4);
    assert_eq!(
        ae_trie::transaction_root([raw.as_slice()]).unwrap().0,
        header.transactions_hash
    );
    row["height"] = json!(header.common.height);
    row["protocol"] = json!(header.common.version);
    row["time"] = json!(header.time);
    row["key_hash"] = json!(hex::encode(header.common.previous_key_hash));
    (row, signed)
}

fn projected(row: &J, signed: &SignedTransaction<Transaction>, after: bool) -> Trees {
    let TransactionLeaf::Contract(tx) = signed.transaction().leaf() else {
        panic!()
    };
    assert_eq!(tx.operation().abi_version(), 3.into());
    let sender = if after {
        &row["caller_after"]
    } else {
        &row["caller_before"]
    };
    let store = if after {
        &row["after_metadata"]
    } else {
        &row["before_store"]
    };
    let mut rows = store.as_array().unwrap().clone();
    if after {
        // Each reference map row is byte-for-byte a pair in the signed
        // calldata. Reuse these bytes instead of embedding a second copy.
        let pairs = &tx.operation().call_data()[11..];
        assert_eq!(pairs.len(), 259 * (37 + 29));
        let map = row["map_prefix"].as_str().unwrap();
        for pair in pairs.chunks_exact(37 + 29) {
            let (key, value) = pair.split_at(37);
            rows.push(json!([
                format!("{map}{}", hex::encode(key)),
                hex::encode(value)
            ]));
        }
    }
    projected_state(row, &row["call"], sender, &rows, after)
}

pub(super) fn projected_state(
    row: &J,
    call: &J,
    sender: &J,
    store: &[J],
    include_call: bool,
) -> Trees {
    let public = &call["public"];
    let caller = api::decode_as(
        ApiType::AccountPubkey,
        public["caller_id"].as_str().unwrap(),
    )
    .unwrap();
    let contract: [u8; 32] = api::decode_as(
        ApiType::ContractPubkey,
        public["contract_id"].as_str().unwrap(),
    )
    .unwrap()
    .try_into()
    .unwrap();
    let accounts = trie(&json!([
        {"key":hex::encode(caller),"value":sender},
        {"key":hex::encode(contract),"value":row["contract_account"]}
    ]));
    let prefix = hex::encode(ae_state::contracts::store_id(contract));
    let mut records = vec![
        json!({"key":hex::encode(contract),"value":row["contract"]}),
        json!({"key":prefix,"value":"00"}),
    ];
    for pair in store {
        records
            .push(json!({"key":format!("{prefix}{}",pair[0].as_str().unwrap()),"value":pair[1]}));
    }
    let mut calls = Trie::default();
    if include_call {
        let id = call["id"].as_str().unwrap();
        calls =
            trie(&json!([{"key":format!("{}{id}",hex::encode(contract)),"value":call["encoded"]}]));
    }
    let contracts = trie(&J::Array(records));
    let contracts = Contracts::from_root(contracts.root_hash(), contracts.into_store()).unwrap();
    let version = contracts.record(contract).unwrap().unwrap().version;
    assert_eq!((version.vm, version.abi), (5, 3));
    Trees {
        accounts: Accounts::from_root(accounts.root_hash(), accounts.into_store()).unwrap(),
        contracts,
        calls: Calls::from_root(calls.root_hash(), calls.into_store()).unwrap(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    }
}

#[test]
fn lima_map_update_matches_public_call_and_original_projected_state() {
    let (row, signed) = input();
    let expected = snapshot(&projected(&row, &signed, true));
    let options = batch::Options::strict_block(6_000_000.into());
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut state = projected(&row, &signed, false);
        let result = with_config(&row, profile, |context, config| {
            batch::apply(
                std::slice::from_ref(&signed),
                &mut state,
                context,
                &config,
                &options,
            )
            .unwrap()
        });
        assert!(result.rejected.is_empty());
        let [(0, receipt)] = result.accepted.as_slice() else {
            panic!()
        };
        assert_eq!(receipt.transaction_hash, Some(signed.hash()));
        check_receipt(receipt, &row);
        let call = receipt.call.as_ref().unwrap();
        assert_eq!(call.gas_used, 150_302.into());
        assert_eq!(call.return_value, [0xff]);
        assert_eq!(result.remaining_gas, Some((6_000_000 - 674_382).into()));
        let caller = AccountPublicKey(call.caller.value);
        let before = Account::deserialize(caller, &bytes(&row["caller_before"])).unwrap();
        let after = state.accounts.lookup(caller).unwrap().unwrap();
        assert_eq!(before.nonce(), &4_407.into());
        assert_eq!(after.nonce(), &4_408.into());
        assert_eq!(
            before.balance().checked_sub(after.balance()).unwrap(),
            944_382_000_000_000u64.into()
        );
        assert_eq!(snapshot(&state), expected);
    }
}

#[test]
fn lima_map_update_old_work_limit_is_operational_and_atomic() {
    let (row, signed) = input();
    let mut state = projected(&row, &signed, false);
    let before = snapshot(&state);
    let error = with_config(&row, &DATA["profiles"][0], |context, mut config| {
        config.fate_limits = ae_vm_fate::Limits::default();
        batch::apply(
            &[signed],
            &mut state,
            context,
            &config,
            &batch::Options::strict_block(6_000_000.into()),
        )
        .unwrap_err()
    });
    assert_eq!(error.index, 0);
    assert!(error.failure.is_operational());
    let batch::Failure::Transaction(error) = error.failure else {
        panic!()
    };
    let transactions::Error::Contract(error) = *error else {
        panic!()
    };
    assert!(matches!(*error, ContractError::FateResourceLimit(_)));
    assert_eq!(snapshot(&state), before);
}
