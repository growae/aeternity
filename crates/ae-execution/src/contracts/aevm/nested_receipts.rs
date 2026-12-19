// aec_vm_chain:binary_to_error/1 and aect_dispatch:error_to_binary/1, fa2a6d7.
use super::*;
use ae_codec::api::{self, ApiType};
use ae_protocol::Protocol;
use ae_state::{accounts::Accounts, contracts::Contracts};
use ae_trie::{Nibbles, Trie, Value as TrieValue};
use ae_tx::CanonicalTransaction;
use serde_json::Value as Json;

fn returned_label(input: &str, nested: bool) -> Vec<u8> {
    // The outer-call continuation promotes only out_of_gas. Direct VM
    // failures also have separate stack and arithmetic variants.
    error_bytes(match input {
        "out_of_gas" => Failure::OutOfGas,
        "out_of_stack" if !nested => Failure::OutOfStack,
        "arithmetic_error" if !nested => Failure::Arithmetic,
        label => Failure::Call(label.to_owned()),
    })
}

#[test]
fn nested_exception_vocabulary_round_trips_known_reasons() {
    let doc: Json = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_aevm_dispatch_receipts.json"
    ))
    .unwrap();
    assert_eq!(doc["schema"], 1);
    assert_eq!(doc["vm_versions"], serde_json::json!([1, 3, 4, 6]));
    assert_eq!(
        doc["protocols"],
        serde_json::json!([1, 2, 3, 4, 5, 6, 7, 8])
    );
    let key = |field: &str| -> [u8; 32] {
        hex::decode(doc[field].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap()
    };
    let number = |field: &str| doc[field].as_u64().unwrap();
    let mut call = Call::new(
        Id::new(IdTag::Account, key("caller")),
        number("nonce").into(),
        key("contract"),
        None,
        number("height").into(),
        number("gas_price").into(),
    );
    call.gas_used = number("gas_used").into();
    assert_eq!(call.id, key("call_id"));
    let mut tx = ContractTransaction::new(
        call.caller,
        ContractOperation::Call {
            contract: Id::new(IdTag::Contract, call.contract),
            abi_version: 1.into(),
            call_data: Vec::new(),
        },
    )
    .unwrap();
    tx.set_nonce(call.nonce.clone());
    tx.set_gas_price(call.gas_price.clone());
    tx.set_gas(call.gas_used.clone());
    // Settle supplied dispatch results directly, without executing bytecode.
    let mut trees = Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    trees
        .accounts
        .enter(&ae_state::accounts::Account::new(
            AccountPublicKey(call.caller.value),
            100_000_000u64.into(),
        ))
        .unwrap();
    let cases = doc["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 13);
    let mut seen = std::collections::BTreeSet::new();
    for case in cases {
        let input = case["input"].as_str().unwrap();
        let kind = case["type"].as_str().unwrap();
        assert!(seen.insert((kind, input)));
        match kind {
            "error" => {
                let reason = call_error(input.as_bytes());
                assert_eq!(case["decoded"], reason);
                assert_eq!(
                    returned_label(&reason, true),
                    case["normalized"].as_str().unwrap().as_bytes()
                );
                call.return_type = ReturnType::Error;
                call.return_value = returned_label(input, false);
            }
            "revert" => {
                call.return_type = ReturnType::Revert;
                call.return_value = input.as_bytes().to_vec();
            }
            _ => panic!("unexpected return type {kind}"),
        }
        assert_eq!(
            call.return_value,
            case["dispatched"].as_str().unwrap().as_bytes()
        );
        for (i, p) in doc["protocols"].as_array().unwrap().iter().enumerate() {
            let protocol = Protocol::try_from(p.as_u64().unwrap() as u32).unwrap();
            for (mode, dry_run) in [("normal", false), ("dry", true)] {
                let mut context = Context::transaction(number("height"), protocol);
                context.dry_run = dry_run;
                let (receipt, committed) = settle_detached(
                    Invocation::Contract(&tx),
                    trees.clone(),
                    &context,
                    Completion {
                        call: call.clone(),
                        trees: trees.clone(),
                        events: vec![],
                    },
                    vec![],
                )
                .unwrap();
                let stored = committed
                    .calls
                    .lookup(call.target(), call.id)
                    .unwrap()
                    .unwrap();
                assert_eq!(stored, receipt.call);
                let expected = &doc["receipts"][case[mode][i].as_u64().unwrap() as usize];
                assert_eq!(expected["type"], kind);
                assert_eq!(stored.return_type, call.return_type);
                assert_eq!(
                    stored.return_value,
                    expected["value"].as_str().unwrap().as_bytes()
                );
                assert_eq!(
                    hex::encode(stored.serialize().unwrap()),
                    expected["encoded"]
                );
                assert_eq!(
                    api::encode(ApiType::ContractBytearray, &stored.return_value),
                    expected["client_return_value"]
                );
            }
        }
    }
    assert!(seen.contains(&("error", "out_of_stack")));
    assert!(seen.contains(&("revert", "out_of_stack")));
}

fn resolve<'a>(doc: &'a Json, value: &'a Json) -> &'a Json {
    match value.get("$ref") {
        Some(index) => &doc["values"][index.as_u64().unwrap() as usize],
        None => value,
    }
}
fn field<'a>(doc: &'a Json, map: &'a Json, key: &str) -> &'a Json {
    let entries = resolve(doc, &resolve(doc, map)[1]).as_array().unwrap();
    let pair = entries
        .iter()
        .map(|v| resolve(doc, v))
        .find(|v| v[0][1] == key)
        .unwrap();
    resolve(doc, &pair[1])
}
fn bytes(doc: &Json, value: &Json) -> Vec<u8> {
    hex::decode(resolve(doc, value)[1].as_str().unwrap()).unwrap()
}
fn restore(doc: &Json, before: &Json, field_name: &str) -> Trie<MemoryStore> {
    let mut tree = Trie::new(MemoryStore::default());
    for row in resolve(doc, &field(doc, before, field_name)[1])
        .as_array()
        .unwrap()
    {
        let pair = resolve(doc, &resolve(doc, row)[1]);
        tree.put(
            &Nibbles::from_bytes(&bytes(doc, &pair[0])),
            TrieValue::Bytes(bytes(doc, &pair[1])),
        )
        .unwrap();
    }
    tree
}

#[test]
fn recursive_error_receipt_preserves_stack_reason_until_protocol_sanitation() {
    let doc: Json = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_aevm_recursive_chain_vectors.json"
    ))
    .unwrap();
    let cfg = Config {
        control: None,
        environment: Environment {
            genesis_height: 0,
            key_hash: [0; 32],
            history: Arc::default(),
            beneficiary: AccountPublicKey(Word::from(5).0),
            difficulty: 7.into(),
            timestamp_ms: 12345.into(),
            block_gas_limit: 6_000_000.into(),
            auth_tx_hash: None,
        },
        network_id: Arc::from(b"ae_mainnet".as_slice()),
        event_context: aevm_chain::EventContext::None,
        float_profile: FloatProfile::Otp26Word64,
        store_order: OrderProfile::Otp26Word64Crc32c,
    };
    let rows = resolve(&doc, &doc["root"]["transactions"])
        .as_array()
        .unwrap();
    let mut observed = std::collections::BTreeSet::new();
    for row in rows
        .iter()
        .map(|r| resolve(&doc, r))
        .filter(|r| r["case_name"] == "child_error")
    {
        let protocol = Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
        let mut context = Context::transaction(50, protocol);
        context.dry_run = row["dry_run"].as_bool().unwrap();
        assert!(observed.insert((protocol as u32, context.dry_run)));
        let accounts = restore(&doc, &row["before"], "accounts");
        let contracts = restore(&doc, &row["before"], "contracts");
        let trees = Trees {
            accounts: Accounts::from_root(accounts.root_hash(), accounts.into_store()).unwrap(),
            contracts: Contracts::from_root(contracts.root_hash(), contracts.into_store()).unwrap(),
            calls: Default::default(),
            channels: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        assert_eq!(
            hex::encode(trees.roots().hash().0),
            field(&doc, &row["before"], "root")[1].as_str().unwrap()
        );
        let tx = ContractTransaction::decode(&bytes(&doc, &row["transaction"])).unwrap();
        let mut baseline = trees.clone();
        let original = process_call(&tx, &mut baseline, &context, &cfg, Limits::default()).unwrap();
        let after = &row["result"]["value"][1][1];
        assert_eq!(
            hex::encode(baseline.roots().hash().0),
            field(&doc, after, "root")[1].as_str().unwrap()
        );
        assert_eq!(original.call.return_type, ReturnType::Error);

        let parent = prepare_call(&tx, &trees, &context).unwrap();
        let mut b = cfg.budget(Limits::default());
        let invocation = Invocation::Contract(&tx);
        let Step::Suspended {
            call,
            initial,
            suspension,
        } = start(
            invocation,
            &parent.contract,
            parent.call,
            parent.trees,
            &context,
            &cfg,
            &mut b,
            None,
            None,
        )
        .unwrap()
        else {
            panic!("expected a nested call")
        };
        let chain = suspension.chain();
        let child_tx = host::prepare_callback(suspension.request(), chain, &mut b)
            .unwrap()
            .unwrap();
        let mut child_trees = chain.trees.clone();
        let mut child =
            process_budgeted(&child_tx, &mut child_trees, &chain.context, &cfg, &mut b).unwrap();
        assert_eq!(child.call.return_type, ReturnType::Error);
        assert_eq!(child_trees.roots(), chain.trees.roots());
        let gas_spent = big(&child.call.gas_used);
        // Supply the returned diagnostic only. Keep the original failing child's
        // gas, execution state, events and the actual suspended continuation.
        child.call.return_value = b"out_of_stack".to_vec();
        let (response, next) = host::finish_callback(chain, child_trees, child, &mut b).unwrap();
        assert_eq!(
            response,
            Response::Exception {
                reason: "out_of_stack".into(),
                gas_spent
            }
        );
        let resumed = outer_call::resume(
            *suspension,
            response,
            next,
            &Host::new(&cfg),
            cfg.store_order,
            &mut b,
        );
        let Step::Complete(completed) = advance(invocation, call, initial, resumed).unwrap() else {
            panic!("expected the parent to finish")
        };
        assert_eq!(completed.call.return_value, b"out_of_stack");
        let (receipt, committed) = settle_detached(
            invocation,
            parent.rollback,
            &context,
            completed,
            parent.events,
        )
        .unwrap();
        let mut expected = original.call;
        if protocol <= Protocol::Fortuna || context.dry_run {
            expected.return_value = b"out_of_stack".to_vec();
        } else {
            assert!(expected.return_value.is_empty());
        }
        assert_eq!(receipt.call, expected);
        assert_eq!(receipt.gas, original.gas);
        assert_eq!(receipt.events, original.events);
        assert_eq!(
            committed
                .calls
                .lookup(expected.target(), expected.id)
                .unwrap(),
            Some(expected.clone())
        );
        baseline.calls.prune();
        baseline.calls.insert(&expected).unwrap();
        assert_eq!(committed.roots(), baseline.roots());
    }
    assert_eq!(observed.len(), 16);
}
