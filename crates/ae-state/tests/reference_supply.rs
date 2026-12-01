// Original aec_trees:sum_total_coin fixtures at aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use ae_state::{Trees, accounts::Accounts, contracts::Contracts, names::Names, oracles::Oracles};
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_types::{Hash256, Unsigned};
use serde_json::Value as Json;

fn fixtures() -> Json {
    serde_json::from_str(include_str!("fixtures/erlang_token_supply_trees.json")).unwrap()
}

#[test]
fn supply_rejects_oversized_traversal_keys_without_a_partial_sum() {
    let mut fixture = fixtures()["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == "account")
        .unwrap()
        .clone();
    fixture["entries"]["accounts"][0]["key"] = Json::String(hex::encode([1u8; 65]));
    assert_eq!(
        trees(&fixture).sum_total_coin(|| Ok::<_, ()>(())),
        Err(ae_state::supply::Error::Tree(ae_trie::Error::ResourceLimit))
    );
}

#[test]
fn supply_object_decoding_respects_the_callers_rlp_work_limit() {
    let mut fixture = fixtures()["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == "account")
        .unwrap()
        .clone();
    let raw = ae_codec::rlp::encode(&ae_codec::rlp::Rlp::List(vec![
        ae_codec::rlp::Rlp::Bytes(&[
            0
        ]);
        100
    ]));
    fixture["entries"]["accounts"][0]["value"] = Json::String(hex::encode(raw));
    let trees = trees(&fixture);
    assert_eq!(
        trees.sum_total_coin_with_limits(
            ae_codec::rlp::DecodeLimits {
                max_items: 8,
                ..Default::default()
            },
            || Ok::<_, ()>(())
        ),
        Err(ae_state::supply::Error::Tree(ae_trie::Error::Decode(
            ae_codec::rlp::DecodeError::ResourceLimit
        )))
    );
}
fn raw(rows: &Json) -> Trie<MemoryStore> {
    let mut tree = Trie::new(MemoryStore::default());
    for row in rows.as_array().unwrap() {
        tree.put(
            &Nibbles::from_bytes(&hex::decode(row["key"].as_str().unwrap()).unwrap()),
            Value::Bytes(hex::decode(row["value"].as_str().unwrap()).unwrap()),
        )
        .unwrap();
    }
    tree
}
fn trees(row: &Json) -> Trees {
    let entries = &row["entries"];
    let accounts = raw(&entries["accounts"]);
    let contracts = raw(&entries["contracts"]);
    let names = raw(&entries["names"]);
    let oracles = raw(&entries["oracles"]);
    Trees {
        accounts: Accounts::from_root(accounts.root_hash(), accounts.into_store()).unwrap(),
        contracts: Contracts::from_root(contracts.root_hash(), contracts.into_store()).unwrap(),
        channels: raw(&entries["channels"]).into(),
        names: Names::from_roots(
            names.root_hash(),
            None,
            names.into_store(),
            MemoryStore::default(),
        )
        .unwrap(),
        oracles: Oracles::from_roots(
            oracles.root_hash(),
            None,
            oracles.into_store(),
            MemoryStore::default(),
        )
        .unwrap(),
        calls: Default::default(),
    }
}

#[test]
fn original_total_coin_categories_match_complete_native_trie_fixtures() {
    let fixtures = fixtures();
    let rows = fixtures["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 30);
    for row in rows {
        let trees = trees(row);
        let roots = trees.roots();
        assert_eq!(
            roots.hash(),
            Hash256(
                hex::decode(row["root"].as_str().unwrap())
                    .unwrap()
                    .try_into()
                    .unwrap()
            ),
            "{}",
            row["name"]
        );
        let supply = trees.sum_total_coin(|| Ok::<_, ()>(())).unwrap();
        assert_eq!(
            row["expected"].as_object().unwrap().len(),
            supply.fields().len()
        );
        for (field, value) in supply.fields() {
            assert_eq!(
                *value,
                Unsigned::from_decimal(&row["expected"][field].to_string()).unwrap(),
                "{}: {field}",
                row["name"]
            );
        }
        assert_eq!(trees.roots(), roots);
    }
}

#[test]
fn supply_cancellation_interrupts_every_traversal_stage_without_state_changes() {
    let fixtures = fixtures();
    for row in
        fixtures["rows"].as_array().unwrap().iter().filter(|r| {
            r["name"] == "mixed" || r["name"] == "query_pages_61" || r["name"] == "empty"
        })
    {
        let trees = trees(row);
        let before = trees.roots();
        let mut checks = 0;
        trees
            .sum_total_coin(|| {
                checks += 1;
                Ok::<_, usize>(())
            })
            .unwrap();
        for stop in 0..checks {
            let mut visited = 0;
            let result = trees.sum_total_coin(|| {
                let current = visited;
                visited += 1;
                if current == stop { Err(stop) } else { Ok(()) }
            });
            assert_eq!(result, Err(ae_state::supply::Error::Interrupted(stop)));
            assert_eq!(visited, stop + 1);
            assert_eq!(trees.roots(), before);
        }
    }
}

#[test]
fn malformed_orphan_query_range_remains_cancelable_without_returning_a_partial_sum() {
    let fixtures = fixtures();
    // The original capture traced three recursive calls with a repeated
    // cursor and increasing accumulator, then killed that isolated worker.
    // This malformed range must not return a finite partial total.
    let row = &fixtures["orphan"];
    let trees = trees(row);
    let roots = trees.roots();
    assert_eq!(hex::encode(roots.hash().0), row["root"].as_str().unwrap());
    let calls = row["calls"].as_array().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1]["last"], calls[2]["last"]);
    assert_eq!(calls[1]["acc"], 71);
    assert_eq!(calls[2]["acc"], 142);
    let mut remaining = 100;
    assert_eq!(
        trees.sum_total_coin(|| {
            if remaining == 0 {
                return Err("work limit");
            }
            remaining -= 1;
            Ok(())
        }),
        Err(ae_state::supply::Error::Interrupted("work limit"))
    );
    assert_eq!(trees.roots(), roots);
}
