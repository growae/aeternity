use super::*;
use ae_execution::transactions::batch;

// Two mainnet calls to the same Lima contract, the second at index 2 after
// two spends. Retain complete microblock transaction lists for the root
// checks. Execution projects just the calls and their touched state.
fn input(row: &mut J, height: u64, index: usize) -> SignedTransaction<Transaction> {
    let header = Header::decode(&bytes(&row["header"]), HeaderMode::ProofOfWork).unwrap();
    assert_eq!(
        header.hash().unwrap().0.as_slice(),
        api::decode_as(ApiType::MicroBlockHash, row["block_hash"].as_str().unwrap()).unwrap()
    );
    let Header::Micro(header) = header else {
        panic!()
    };
    assert_eq!(header.common.height, height);
    assert_eq!(header.common.version, 4);
    let all: Vec<_> = row["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(bytes)
        .collect();
    assert_eq!(all.len(), index + 1);
    assert_eq!(
        ae_trie::transaction_root(all.iter().map(Vec::as_slice))
            .unwrap()
            .0,
        header.transactions_hash
    );
    let signed = SignedTransaction::<Transaction>::decode(&all[index]).unwrap();
    assert_eq!(signed.encode(), all[index]);
    assert_eq!(
        signed.hash().0.as_slice(),
        api::decode_as(ApiType::TxHash, row["hash"].as_str().unwrap()).unwrap()
    );
    row["height"] = json!(height);
    row["protocol"] = json!(header.common.version);
    row["time"] = json!(header.time);
    row["key_hash"] = json!(hex::encode(header.common.previous_key_hash));
    row["difficulty"] = json!("0");
    signed
}

fn projected(contract: &J, row: &J, sender: &J, store: &J, after: bool) -> Trees {
    map_update::projected_state(
        contract,
        &row["call"],
        sender,
        store.as_array().unwrap(),
        after,
    )
}

#[test]
fn lima_consecutive_map_calls_keep_rows_across_logical_id_reuse() {
    let history: J =
        serde_json::from_str(include_str!("../fixtures/lima_consecutive.json")).unwrap();
    // The immutable contract and its account match the earlier 232015 case.
    let contract: J =
        serde_json::from_str(include_str!("../fixtures/lima_map_update.json")).unwrap();
    let mut rows = history["records"].as_array().unwrap().clone();
    let signed = [
        input(&mut rows[0], 237_001, 0),
        input(&mut rows[1], 237_003, 2),
    ];
    let options = batch::Options::strict_block(6_000_000.into());
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut state = projected(
            &contract,
            &rows[0],
            &history["caller_before"],
            &history["store"],
            false,
        );
        let opening = snapshot(&state);
        // Nonce 5778 cannot go first. Keep the same state for the valid retry.
        let error = with_config(&rows[1], profile, |context, config| {
            batch::apply(&signed[1..], &mut state, context, &config, &options).unwrap_err()
        });
        let batch::Failure::Transaction(e) = error.failure else {
            panic!()
        };
        assert_eq!(
            transactions::reasons::transaction(&e).unwrap().tag,
            "tx_nonce_too_high_for_account"
        );
        assert_eq!(snapshot(&state), opening);
        for (i, (row, tx)) in rows.iter().zip(&signed).enumerate() {
            // The call tree is generation-local. Carry the account and FATE
            // storage forward unchanged, as observed at the second parent.
            if i > 0 {
                state.calls = Calls::default();
            }
            let result = with_config(row, profile, |context, config| {
                batch::apply(
                    std::slice::from_ref(tx),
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
            assert_eq!(receipt.transaction_hash, Some(tx.hash()));
            check_receipt(receipt, row);
            let call = receipt.call.as_ref().unwrap();
            assert_eq!(call.gas_used, 1_608.into());
            assert_eq!(call.nonce, (5777 + i as u64).into());
            assert_eq!(result.remaining_gas, Some((6_000_000 - 186_368).into()));
            let caller = AccountPublicKey(call.caller.value);
            let prior = if i == 0 {
                &history["caller_before"]
            } else {
                &rows[i - 1]["caller_after"]
            };
            let before = Account::deserialize(caller, &bytes(prior)).unwrap();
            let after = state.accounts.lookup(caller).unwrap().unwrap();
            assert_eq!(
                before.balance().checked_sub(after.balance()).unwrap(),
                number(&row["paid"])
            );
            let expected = projected(&contract, row, &row["caller_after"], &row["store"], true);
            assert_eq!(snapshot(&state), snapshot(&expected));
        }
    }
}
