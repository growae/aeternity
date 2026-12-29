use super::*;
use ae_execution::{contracts::Error as ContractError, transactions::batch};

// Mainnet Lima, the fourth microblock of generation 232015. The fixture
// projects only the two accounts, MapTest and every storage key it touches.
// Roots compared below belong to this projection, not to the full block.
fn input() -> (J, SignedTransaction<Transaction>) {
    let row: J = serde_json::from_str(include_str!("../fixtures/lima_map_update.json")).unwrap();
    decode_input(row, 232_015)
}

pub(super) fn decode_input(row: J, height: u64) -> (J, SignedTransaction<Transaction>) {
    let raw = api::decode_as(ApiType::Transaction, row["signed"].as_str().unwrap()).unwrap();
    decode_block_call(row, height, &[raw], 0)
}

fn decode_block_call(
    mut row: J,
    height: u64,
    transactions: &[Vec<u8>],
    index: usize,
) -> (J, SignedTransaction<Transaction>) {
    let raw = &transactions[index];
    let signed = SignedTransaction::<Transaction>::decode(raw).unwrap();
    assert_eq!(&signed.encode(), raw);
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
    assert_eq!(header.common.height, height);
    assert_eq!(header.common.version, 4);
    assert_eq!(
        ae_trie::transaction_root(transactions.iter().map(Vec::as_slice))
            .unwrap()
            .0,
        header.transactions_hash
    );
    row["height"] = json!(header.common.height);
    row["protocol"] = json!(header.common.version);
    row["time"] = json!(header.time);
    row["key_hash"] = json!(hex::encode(header.common.previous_key_hash));
    (row, signed)
}

fn projected(
    row: &J,
    signed: &SignedTransaction<Transaction>,
    after: bool,
    entries: usize,
) -> Trees {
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
        assert_eq!(pairs.len(), entries * (37 + 29));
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
    let expected = snapshot(&projected(&row, &signed, true, 259));
    let options = batch::Options::strict_block(6_000_000.into());
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut state = projected(&row, &signed, false, 259);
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
    let mut state = projected(&row, &signed, false, 259);
    check_limit(&row, &signed, &mut state, ae_vm_fate::Limits::default());
}

fn check_limit(
    row: &J,
    signed: &SignedTransaction<Transaction>,
    state: &mut Trees,
    limits: ae_vm_fate::Limits,
) {
    let before = snapshot(state);
    let error = with_config(row, &DATA["profiles"][0], |context, mut config| {
        config.fate_limits = limits;
        batch::apply(
            std::slice::from_ref(signed),
            state,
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
    assert_eq!(snapshot(state), before);
}

// The mainnet header and signed call are historical. The Erlang projection
// used 100 AE, map size 30,000 and no prior entries for the 464 touched keys.
// Compare only those rows, account effects and the call receipt.
#[test]
fn lima_large_map_update_retries_after_exhausting_the_old_invocation_limit() {
    let (row, signed) = decode_input(
        serde_json::from_str(include_str!("../fixtures/lima_large_map_update.json")).unwrap(),
        245_484,
    );
    let mut state = projected(&row, &signed, false, 464);
    check_limit(
        &row,
        &signed,
        &mut state,
        ae_vm_fate::Limits {
            max_nodes: 8_000_000,
            max_bytes: 192 * 1024 * 1024,
            ..Default::default()
        },
    );
    let result = with_config(&row, &DATA["profiles"][0], |context, config| {
        batch::apply(
            std::slice::from_ref(&signed),
            &mut state,
            context,
            &config,
            &batch::Options::strict_block(6_000_000.into()),
        )
        .unwrap()
    });
    assert!(result.rejected.is_empty());
    let [(0, receipt)] = result.accepted.as_slice() else {
        panic!()
    };
    assert_eq!(receipt.transaction_hash, Some(signed.hash()));
    check_receipt(receipt, &row);
    assert_eq!(receipt.call.as_ref().unwrap().gas_used, 279_105.into());
    assert_eq!(result.remaining_gas, Some((6_000_000 - 1_073_785).into()));
    assert_eq!(
        snapshot(&state),
        snapshot(&projected(&row, &signed, true, 464))
    );
}

// The fourth microblock has five transactions. Execute just its second
// transaction against the original runtime's two-account projection. The
// 2,000 missing keys leave the contract registers unchanged.
#[test]
fn lima_map_lookup_retries_with_the_same_state_and_matches_the_original_call() {
    let row: J = serde_json::from_str(include_str!("../fixtures/lima_map_lookup.json")).unwrap();
    let transactions: Vec<_> = row["signed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| api::decode_as(ApiType::Transaction, v.as_str().unwrap()).unwrap())
        .collect();
    assert_eq!(transactions.len(), 5);
    let (row, signed) = decode_block_call(row, 255_538, &transactions, 1);
    let store = row["before_store"].as_array().unwrap();
    let mut state = projected_state(&row, &row["call"], &row["caller_before"], store, false);
    let expected = projected_state(&row, &row["call"], &row["caller_after"], store, true);
    let previous = ae_vm_fate::Limits {
        max_nodes: 24_000_000,
        max_bytes: 512 * 1024 * 1024,
        ..Default::default()
    };
    check_limit(&row, &signed, &mut state, previous);
    let result = with_config(&row, &DATA["profiles"][0], |context, config| {
        batch::apply(
            std::slice::from_ref(&signed),
            &mut state,
            context,
            &config,
            &batch::Options::strict_block(6_000_000.into()),
        )
        .unwrap()
    });
    assert!(result.rejected.is_empty());
    let [(0, receipt)] = result.accepted.as_slice() else {
        panic!()
    };
    assert_eq!(receipt.transaction_hash, Some(signed.hash()));
    assert_eq!(receipt.gas, number(&row["used_gas"]));
    assert_eq!(result.remaining_gas, Some((6_000_000 - 1_180_234).into()));
    let call = receipt.call.as_ref().unwrap();
    assert_eq!(call.gas_used, 531_274.into());
    assert_eq!(call.return_value.len(), 27_344);
    assert_eq!(call.serialize().unwrap(), bytes(&row["call"]["encoded"]));
    assert_eq!(snapshot(&state), snapshot(&expected));
}

// Both get_map calls in microblock 18 of mainnet generation 262,290.
// Each independent OTP projection uses the original caller nonce, a
// 100 AE balance and only the nonempty map rows observed by that call.
#[test]
fn lima_map_lookups_with_values_match_both_projected_receipts() {
    let block: J = serde_json::from_str(include_str!("../fixtures/lima_map_values.json")).unwrap();
    assert_eq!(block["signed"].as_array().unwrap().len(), 5);
    assert_eq!(block["cases"].as_array().unwrap().len(), 2);
    check_lookups(block, 262_290, 1, 1536 * 1024 * 1024);
}

// Microblock 79 at Lima height 264,364. All 2,000 long keys miss.
// The returned list still contains each key, paired with an empty string.
#[test]
fn lima_long_key_lookups_recover_after_the_two_gib_invocation_limit() {
    let block: J = serde_json::from_str(include_str!("../fixtures/lima_map_264364.json")).unwrap();
    assert_eq!(block["signed"].as_array().unwrap().len(), 3);
    assert_eq!(block["cases"].as_array().unwrap().len(), 1);
    let call = &block["cases"][0]["call"];
    assert_eq!(call["output_bytes"], 59_454);
    assert_eq!(call["public"]["gas_used"], 531_274);
    check_lookups(block, 264_364, 0, 2 * 1024 * 1024 * 1024);
}

// The eleventh microblock at 274,789 includes 2,000 long string
// lookups. Check the signed block and the projected OTP call receipt.
#[cfg(target_pointer_width = "64")]
#[test]
fn lima_long_string_lookups_retry_after_the_three_gib_invocation_limit() {
    let block: J = serde_json::from_str(include_str!("../fixtures/lima_map_274789.json")).unwrap();
    assert_eq!(block["signed"].as_array().unwrap().len(), 2);
    assert_eq!(block["cases"].as_array().unwrap().len(), 1);
    let case = &block["cases"][0];
    assert_eq!(case["call"]["output_bytes"], 147_644);
    assert_eq!(case["call"]["public"]["gas_used"], 531_274);
    assert_eq!(case["used_gas"], 3_586_274);
    check_lookups(block, 274_789, 0, 3usize << 30);
}

fn check_lookups(block: J, height: u64, first: usize, previous_bytes: usize) {
    let transactions: Vec<_> = block["signed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| api::decode_as(ApiType::Transaction, v.as_str().unwrap()).unwrap())
        .collect();
    let cases = block["cases"].as_array().unwrap();
    for (i, case) in cases.iter().enumerate() {
        let mut row = case.clone();
        for field in [
            "header",
            "block_hash",
            "beneficiary",
            "difficulty",
            "contract",
            "contract_account",
        ] {
            row[field] = block[field].clone();
        }
        let (row, signed) = decode_block_call(row, height, &transactions, first + i);
        let call = &row["call"];
        let store: Vec<_> = case["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                let index = item[1].as_u64().unwrap() as usize;
                json!([item[0], block["values"][index]])
            })
            .collect();
        let mut state = projected_state(&row, call, &row["caller_before"], &store, false);
        if i == 0 {
            check_limit(
                &row,
                &signed,
                &mut state,
                ae_vm_fate::Limits {
                    max_nodes: 256_000_000,
                    max_bytes: previous_bytes,
                    ..Default::default()
                },
            );
        }
        let result = with_config(&row, &DATA["profiles"][0], |context, config| {
            batch::apply(
                std::slice::from_ref(&signed),
                &mut state,
                context,
                &config,
                &batch::Options::strict_block(6_000_000.into()),
            )
            .unwrap()
        });
        assert!(result.rejected.is_empty());
        let [(0, receipt)] = result.accepted.as_slice() else {
            panic!()
        };
        assert_eq!(receipt.transaction_hash, Some(signed.hash()));
        assert_eq!(receipt.gas, number(&row["used_gas"]));
        let actual = receipt.call.as_ref().unwrap();
        assert_eq!(actual.gas_used, number(&call["public"]["gas_used"]));
        assert_eq!(json!(actual.return_value.len()), call["output_bytes"]);
        // The digest binds the entire original serialized receipt, including
        // the order and bytes of every returned key and value.
        let raw = actual.serialize().unwrap();
        assert_eq!(ae_crypto::blake2b_256(&raw).0, key(&call["digest"]));
        let mut expected = call.clone();
        expected["encoded"] = json!(hex::encode(raw));
        let after = projected_state(&row, &expected, &row["caller_after"], &store, true);
        assert_eq!(snapshot(&state), snapshot(&after));
    }
}

// All three signed calls of a Lima microblock, in order. The opening
// accounts and map are a projection. The map metadata records 32,768
// entries and only touched keys are represented. The expected state roots
// come from running this projection through the original node.
fn map_batch() -> (J, Vec<SignedTransaction<Transaction>>, Trees) {
    let mut row: J = serde_json::from_str(include_str!("../fixtures/lima_map_batch.json")).unwrap();
    let raw: Vec<_> = row["signed"]
        .take()
        .as_array()
        .unwrap()
        .iter()
        .map(|x| api::decode_as(ApiType::Transaction, x.as_str().unwrap()).unwrap())
        .collect();
    assert_eq!(raw.len(), 3);
    let mut signed = Vec::new();
    for index in 0..raw.len() {
        row["hash"] = row["steps"][index]["hash"].clone();
        let (next, tx) = decode_block_call(row, 277_072, &raw, index);
        row = next;
        signed.push(tx);
    }
    let pre = projected_state(
        &row,
        &row["call"],
        &row["caller_before"],
        row["before_store"].as_array().unwrap(),
        false,
    );
    assert_eq!(pre.roots().hash().0, key(&row["opening_root"]));
    (row, signed, pre)
}

#[test]
fn lima_map_write_read_write_is_atomic_at_the_exact_gas_boundary() {
    let (row, signed, pre) = map_batch();
    let limit = 1_810_729;
    let exact = batch::Options::strict_block(limit.into());
    let short = batch::Options::strict_block((limit - 1).into());
    for profile in DATA["profiles"].as_array().unwrap() {
        with_config(&row, profile, |context, config| {
            let mut state = pre.clone();
            let failure = batch::apply(&signed, &mut state, context, &config, &short).unwrap_err();
            assert_eq!(failure.index, 2);
            assert!(matches!(failure.failure, batch::Failure::GasLimitExceeded));
            assert_eq!(snapshot(&state), snapshot(&pre));

            let result = batch::apply(&signed, &mut state, context, &config, &exact).unwrap();
            assert_eq!(result.remaining_gas, Some(0.into()));
            assert!(result.rejected.is_empty());
            assert_eq!(result.accepted.len(), 3);
            let mut prefix = pre.clone();
            for (i, (index, receipt)) in result.accepted.iter().enumerate() {
                let step = &row["steps"][i];
                assert_eq!(*index, i);
                assert_eq!(receipt.transaction_hash, Some(signed[i].hash()));
                assert_eq!(receipt.gas, number(&step["used_gas"]));
                let call = receipt.call.as_ref().unwrap().serialize().unwrap();
                assert_eq!(ae_crypto::blake2b_256(&call).0, key(&step["call_digest"]));
                batch::apply(&signed[i..=i], &mut prefix, context, &config, &exact).unwrap();
                assert_eq!(prefix.roots().hash().0, key(&step["root"]));
            }
            assert_eq!(snapshot(&prefix), snapshot(&state));
            let events: Vec<_> = result.events.iter().map(historical_event::event).collect();
            assert_eq!(json!(events), row["events"]);

            // In candidate mode the repeated first nonce must cost no gas,
            // emit no extra events and leave the two later calls admissible.
            let mut candidate = pre.clone();
            let mut options = exact.clone();
            options.mode = batch::Mode::SkipInvalid;
            let mut repeated = signed.clone();
            repeated.insert(0, signed[0].clone());
            let selected =
                batch::apply(&repeated, &mut candidate, context, &config, &options).unwrap();
            let [(1, batch::Rejection::Failure(batch::Failure::Transaction(err)))] =
                selected.rejected.as_slice()
            else {
                panic!()
            };
            assert_eq!(
                transactions::reasons::transaction(err).unwrap().tag,
                "tx_nonce_already_used_for_account"
            );
            assert_eq!(selected.accepted.len(), 3);
            for ((index, receipt), (source, tx)) in selected
                .accepted
                .iter()
                .zip([0, 2, 3].into_iter().zip(&signed))
            {
                assert_eq!(*index, source);
                assert_eq!(receipt.transaction_hash, Some(tx.hash()));
            }
            assert_eq!(selected.remaining_gas, result.remaining_gas);
            assert_eq!(selected.events, result.events);
            assert_eq!(snapshot(&candidate), snapshot(&state));
        });
    }
}

// The historical lookup above misses every key written by its predecessor.
// Branch after the first real transaction and run three local, unsigned VM
// inputs against that same projection. Include repeated and missing keys.
#[test]
fn lima_map_readback_observes_the_write_and_a_later_overwrite() {
    use ae_tx::CanonicalTransaction;
    use ae_vm_fate::{abi, encoding, value::Value as Term};
    fn argument(tx: &Transaction) -> Term {
        let TransactionLeaf::Contract(call) = tx.leaf() else {
            panic!()
        };
        let (_, mut args) =
            abi::decode_vm_calldata(call.operation().call_data(), Default::default()).unwrap();
        assert_eq!(args.len(), 1);
        args.pop().unwrap()
    }
    let (row, signed, pre) = map_batch();
    let steps: [J; 3] =
        serde_json::from_str(include_str!("../fixtures/lima_map_readback.json")).unwrap();
    for profile in DATA["profiles"].as_array().unwrap() {
        with_config(&row, profile, |context, config| {
            let mut state = pre.clone();
            transactions::execute_signed(&signed[0], &mut state, context, &config).unwrap();
            assert_eq!(state.roots().hash().0, key(&row["steps"][0]["root"]));
            let Term::Map(mut written) = argument(signed[0].transaction()) else {
                panic!()
            };
            assert_eq!(written.len(), 14);
            for (i, step) in steps.iter().enumerate() {
                let tx = Transaction::decode(&bytes(&step["tx"])).unwrap();
                let before = entries(state.contracts.tree());
                let result = transactions::process(&tx, &mut state, context, &config).unwrap();
                assert_eq!(result.gas, number(&step["used_gas"]));
                assert_eq!(state.roots().hash().0, key(&step["root"]));
                let call = result.call.unwrap();
                assert_eq!(
                    ae_crypto::blake2b_256(&call.serialize().unwrap()).0,
                    key(&step["call_digest"])
                );
                let value = encoding::decode(&call.return_value, Default::default()).unwrap();
                let after = entries(state.contracts.tree());
                if i == 1 {
                    let Term::Map(update) = argument(&tx) else {
                        panic!()
                    };
                    assert_eq!(update.len(), 1);
                    let (k, v) = update.into_iter().next().unwrap();
                    let old = written.insert(k, v.clone()).unwrap();
                    assert_ne!(old, v);
                    assert_eq!(value, Term::Boolean(true));
                    assert_ne!(before, after);
                } else {
                    assert_eq!(before, after);
                    let Term::List(keys) = argument(&tx) else {
                        panic!()
                    };
                    assert_eq!(keys.len(), 17);
                    assert!(written.keys().all(|k| keys.contains(k)));
                    assert_eq!(keys.first(), keys.last());
                    assert!(!written.contains_key(&keys[1]));
                    let expected = keys
                        .into_iter()
                        .rev()
                        .map(|k| {
                            let v = written
                                .get(&k)
                                .cloned()
                                .unwrap_or_else(|| Term::String(Vec::new()));
                            Term::Tuple(vec![k, v])
                        })
                        .collect();
                    assert_eq!(value, Term::List(expected));
                }
            }
        });
    }
}
