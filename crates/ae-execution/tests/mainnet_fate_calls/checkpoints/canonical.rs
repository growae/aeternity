use super::*;
use ae_state::StateRoots;
use ae_trie::{MemoryStore, NodeWriter};
use ae_types::Hash256;
use ae_vm_fate::{abi, encoding, store, value::Value as Fate};

fn roots(state: &Trees) -> (StateRoots, Option<Hash256>, Option<Hash256>) {
    (
        state.roots(),
        state.names.cache_root_hash(),
        state.oracles.cache_root_hash(),
    )
}

// The nodes cover reads made by these transactions. Unrelated subtrees
// retain their committed hashes without requiring a full database.
fn opening(witness: &J, context: &J) -> Trees {
    let header = Header::decode(&bytes(&witness["opening_key"]), HeaderMode::ProofOfWork).unwrap();
    assert_eq!(header.hash().unwrap().0, key(&context["key_hash"]));
    let Header::Key(k) = header else {
        panic!("expected opening key")
    };
    assert_eq!(k.common.height, context["height"].as_u64().unwrap());
    assert_eq!(k.common.version, 4);
    assert_eq!(k.beneficiary, key(&context["beneficiary"]));
    let root = |name: &str| {
        let v = &witness["roots"][name];
        (!v.is_null()).then(|| Hash256(key(v)))
    };
    let r = StateRoots {
        accounts: root("accounts"),
        calls: root("calls"),
        channels: root("channels"),
        contracts: root("contracts"),
        names: root("names"),
        oracles: root("oracles"),
    };
    assert_eq!(r.hash().0, k.common.state_hash);
    let mut db = MemoryStore::default();
    for encoded in witness["nodes"].as_array().unwrap() {
        let node = bytes(encoded);
        db.put_node(ae_crypto::blake2b_256(&node), node).unwrap();
    }
    Trees::from_roots_lazy(&r, root("name_expiry"), root("oracle_expiry"), db)
}

fn check_map(state: &Trees, tx: &SignedTransaction<Transaction>, address: [u8; 32], after: bool) {
    let TransactionLeaf::Contract(call) = tx.transaction().leaf() else {
        panic!("expected contract transaction")
    };
    let ae_tx::ContractOperation::Call {
        contract,
        call_data,
        ..
    } = call.operation()
    else {
        panic!("expected MapTest call")
    };
    assert_eq!(contract.value, address);
    let args = abi::decode_calldata(b"set_map", call_data, Default::default()).unwrap();
    let [abi::AbiTerm::Data(Fate::Map(writes))] = args.as_slice() else {
        panic!("expected one map")
    };
    assert_eq!(writes.len(), 2);
    let view = state.contracts.read_store(address).unwrap();
    let meta = encoding::decode(&view.get(&[0, 0]).unwrap(), Default::default()).unwrap();
    // The logical map ID changes, but both writes reuse physical map 0.
    let (id, size) = if after { (2, 41_068) } else { (1, 41_066) };
    let integer = |n: i32| Fate::Integer(n.into());
    assert_eq!(
        meta,
        Fate::Map(
            [(
                integer(id),
                Fate::Tuple(vec![integer(0), integer(1), integer(size)])
            )]
            .into()
        )
    );
    for (k, v) in writes {
        let path = store::map_data_key(&0.into(), k, Default::default()).unwrap();
        let actual = view.get(&path).unwrap();
        if after {
            assert_eq!(actual, encoding::encode(v, Default::default()).unwrap());
        } else {
            assert!(actual.is_empty());
        }
    }
}

// Missing storage is an operational failure, even for a candidate builder
// that can skip invalid transactions. Retry with the intact witness below.
fn missing_contract_nodes(
    state: &Trees,
    signed: &[SignedTransaction<Transaction>],
    ctx: &Context,
    cfg: &transactions::Config<'_>,
) {
    let before = roots(state);
    let mut incomplete = state.clone();
    incomplete.contracts = Trees::<MemoryStore, MemoryStore>::from_roots_lazy(
        &before.0,
        before.1,
        before.2,
        MemoryStore::default(),
    )
    .contracts;
    for mode in [batch::Mode::SkipInvalid, batch::Mode::Strict] {
        let options = batch::Options {
            mode,
            ..Default::default()
        };
        let err = batch::apply(signed, &mut incomplete, ctx, cfg, &options).unwrap_err();
        assert_eq!(err.index, 0);
        assert!(err.failure.is_operational());
        assert_eq!(roots(&incomplete), before);
    }
}

#[test]
fn lima_signed_generations_reproduce_every_microblock_state_hash() {
    let cases: J =
        serde_json::from_str(include_str!("../../fixtures/lima_account_checkpoints.json")).unwrap();
    let nodes: J =
        serde_json::from_str(include_str!("../../fixtures/lima_trie_nodes.json")).unwrap();
    let cases = cases.as_array().unwrap();
    let nodes = nodes.as_array().unwrap();
    assert_eq!(cases.len(), 2);
    assert_eq!(cases.len(), nodes.len());
    let profiles = DATA["profiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 2);
    for profile in profiles {
        let (mut blocks, mut transactions, mut calls) = (0, 0, 0);
        for (generation, witness) in cases.iter().zip(nodes) {
            let mut row = generation["context"].clone();
            let mut state = opening(witness, &row);
            check_values(&state, generation["opening"].as_array().unwrap());
            let opening_key = key(&row["key_hash"]);
            let mut parent = opening_key;
            let mut fees = 0;
            for step in generation["blocks"].as_array().unwrap() {
                let header =
                    Header::decode(&bytes(&step["header"]), HeaderMode::ProofOfWork).unwrap();
                let hash = header.hash().unwrap().0;
                let Header::Micro(micro) = header else {
                    panic!("expected microblock")
                };
                assert_eq!(micro.common.height, row["height"].as_u64().unwrap());
                assert_eq!(micro.common.version, 4);
                assert_eq!(micro.common.previous_key_hash, opening_key);
                assert_eq!(micro.common.previous_hash, parent);
                let signed = decode_body(step, &micro);
                row["time"] = json!(micro.time);
                fees = with_config(&row, profile, |ctx, cfg| {
                    if step.get("call").is_some() {
                        assert_eq!(signed.len(), 1);
                        check_map(&state, &signed[0], key(&witness["contract"]), false);
                        missing_contract_nodes(&state, &signed, ctx, &cfg);
                    }
                    execute_step(&mut state, ctx, &cfg, &signed, step, fees, roots)
                });
                assert_eq!(state.roots().hash().0, micro.common.state_hash);
                if let Some(accounts) = step.get("accounts") {
                    check_values(&state, accounts.as_array().unwrap());
                }
                if step.get("call").is_some() {
                    check_map(&state, &signed[0], key(&witness["contract"]), true);
                    calls += 1;
                }
                parent = hash;
                blocks += 1;
                transactions += signed.len();
            }
            let successor =
                Header::decode(&bytes(&witness["next_key"]), HeaderMode::ProofOfWork).unwrap();
            assert_eq!(
                successor.hash().unwrap().0.as_slice(),
                api::decode_as(
                    ApiType::KeyBlockHash,
                    witness["next_hash"].as_str().unwrap()
                )
                .unwrap()
            );
            let Header::Key(next) = successor else {
                panic!("expected successor key")
            };
            assert_eq!(next.common.previous_hash, parent);
            assert_eq!(next.common.previous_key_hash, opening_key);
            assert_eq!(next.common.height, row["height"].as_u64().unwrap() + 1);
        }
        assert_eq!((blocks, transactions, calls), (105, 166, 1));
    }
}
