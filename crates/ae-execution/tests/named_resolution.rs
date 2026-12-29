use ae_execution::{Context, Error, oracles, transactions};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{StateRoots, Trees};
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_tx::{CanonicalTransaction, Transaction};
use ae_types::Hash256;
use serde_json::{Value as Json, json};

fn bytes(v: &Json) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}

fn load(store: &mut MemoryStore, rows: &Json) -> Option<Hash256> {
    let mut trie = Trie::new(std::mem::take(store));
    for pair in rows.as_array().unwrap() {
        trie.put(
            &Nibbles::from_bytes(&bytes(&pair[0])),
            Value::Bytes(bytes(&pair[1])),
        )
        .unwrap();
    }
    let root = trie.root_hash();
    *store = trie.into_store();
    root
}

fn snapshot(trees: &Trees) -> Json {
    let roots = trees.roots();
    json!({
        "state": hex::encode(roots.hash().0),
        "names": hex::encode(roots.names.unwrap().0),
        "expiry": hex::encode(trees.names.cache_root_hash().unwrap().0),
    })
}

#[test]
fn resolved_names_and_expiry_entries_match_erlang_after_each_transaction() {
    let fixture: Json =
        serde_json::from_str(include_str!("fixtures/erlang_named_resolution.json")).unwrap();
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let mut counts = [0; 2];
    for case in fixture["cases"].as_array().unwrap() {
        let input = &case["input"];
        let mut store = MemoryStore::default();
        let roots = StateRoots {
            accounts: load(&mut store, &fixture["accounts"]),
            oracles: load(&mut store, &fixture["oracles"]),
            names: load(&mut store, &input["names"]),
            ..Default::default()
        };
        let initial = Trees::from_roots_lazy(
            &roots,
            load(&mut store, &input["cache"]),
            load(&mut store, &fixture["oracle_cache"]),
            store,
        );
        assert_eq!(snapshot(&initial), input["roots"]);
        for (op, wire) in fixture["transactions"].as_object().unwrap() {
            let tx = Transaction::decode(&bytes(wire)).unwrap();
            for version in 1..=8u32 {
                let context = Context::transaction(50, Protocol::try_from(version).unwrap());
                let mut trees = initial.clone();
                let expected = if version < 5 && matches!(op.as_str(), "query" | "underpay") {
                    &json!("invalid_at_protocol")
                } else {
                    &case["expected"][op]
                };
                let result = transactions::process(&tx, &mut trees, &context, &config);
                if let Some(reason) = expected.as_str() {
                    let error = match reason {
                        "query_fee_too_low" => {
                            Error::OracleTransaction(oracles::Failure::QueryFeeTooLow)
                        }
                        "insufficient_funds" => Error::InsufficientFunds,
                        "invalid_at_protocol" => Error::InvalidAtProtocol,
                        _ => panic!("{reason}"),
                    };
                    assert!(
                        matches!(result,Err(transactions::Error::Primitive(e)) if e==error),
                        "{op} at protocol {version}"
                    );
                    assert_eq!(snapshot(&trees), input["roots"]);
                    assert_eq!(
                        trees.oracles.cache_root_hash(),
                        initial.oracles.cache_root_hash()
                    );
                    counts[1] += 1;
                } else {
                    result.unwrap();
                    assert_eq!(&snapshot(&trees), expected, "{op} at protocol {version}");
                    counts[0] += 1;
                }
            }
        }
    }
    assert_eq!(counts, [108, 60]);
}
