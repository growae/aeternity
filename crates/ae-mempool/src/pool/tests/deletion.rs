use super::*;
use serde_json::{Value, json};

#[test]
fn native_delete_uses_stored_location_removes_all_tables_and_preserves_other_entries() {
    let f: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_pool_delete.json"
    ))
    .unwrap();
    let mut checked = 0;
    for r in f["rows"].as_array().unwrap() {
        let i = &r["input"];
        if i["failure"] != "none"
            || i["fault"] == true
            || !["target", "other", "unknown"].contains(&i["parameter"].as_str().unwrap())
        {
            continue;
        }
        let mut txs = BTreeMap::new();
        for field in ["target", "other"] {
            let tx = Arc::new(
                Signed::decode(&hex::decode(i[field].as_str().unwrap()).unwrap()).unwrap(),
            );
            txs.insert(hex::encode(tx.hash().0), tx);
        }
        let mut pool = Pool::new(Default::default(), Default::default(), 0);
        for entry in r["before"]["gc"].as_array().unwrap() {
            let tx = txs[entry[0].as_str().unwrap()].clone();
            pool.force_push(tx.clone(), Default::default()).unwrap();
            pool.gc.get_mut(&tx.hash()).unwrap().0 = entry[1].as_i64().unwrap().into();
        }
        pool.expiry_bytes = pool.gc.values().map(|(ttl, _)| integer_bytes(ttl)).sum();
        for hash in r["before"]["visited"].as_array().unwrap() {
            let key = Key::of(&txs[hash.as_str().unwrap()]).unwrap();
            let e = pool.active[&key].clone();
            pool.bytes += e.bytes;
            pool.visited.insert(key, e);
        }
        let active = r["before"]["active"].as_array().unwrap();
        pool.active.retain(|k, e| {
            let keep = active.contains(&json!(hex::encode(k.hash.0)));
            if !keep {
                pool.bytes -= e.bytes;
            }
            keep
        });
        pool.nonces.clear();
        for key in pool.active.keys().chain(pool.visited.keys()) {
            pool.nonces
                .entry(key.origin)
                .or_default()
                .entry(key.nonce.clone())
                .or_default()
                .insert(key.clone());
        }
        let mut state = r["before"].clone();
        for expected in [&r["first"], &r["second"]]
            .into_iter()
            .zip([&r["after"], &r["after_second"]])
        {
            let field = i["parameter"].as_str().unwrap();
            let outcome = if field == "unknown"
                || state[field]["record"] != true
                || (state[field]["location"].is_null() && state[field]["member"] != true)
            {
                Err(Error::NotFound)
            } else {
                let location = if state[field]["location"].is_null() {
                    Location::Pool
                } else {
                    Location::Block(Hash256([19; 32]))
                };
                let tx = &txs[state[field]["hash"].as_str().unwrap()];
                pool.delete_transaction(tx, location)
            };
            let body = match outcome {
                Ok(()) => {
                    state[field]["member"] = json!(false);
                    json!({"status":"deleted"})
                }
                Err(Error::AlreadyAccepted) => json!({"reason":"included"}),
                Err(Error::NotFound) => json!({"reason":"not_found"}),
                other => panic!("{other:?}"),
            };
            assert_eq!(body, expected.0["body"], "{i}");
            state["active"] = json!(
                pool.active
                    .keys()
                    .map(|k| hex::encode(k.hash.0))
                    .collect::<Vec<_>>()
            );
            state["visited"] = json!(
                pool.visited
                    .keys()
                    .map(|k| hex::encode(k.hash.0))
                    .collect::<Vec<_>>()
            );
            state["gc"] = json!(
                pool.gc
                    .iter()
                    .map(|(h, (ttl, _))| json!([
                        hex::encode(h.0),
                        ttl.to_string().parse::<serde_json::Number>().unwrap()
                    ]))
                    .collect::<Vec<_>>()
            );
            state["nonces"] = json!(
                pool.nonces
                    .values()
                    .flat_map(|ns| ns.values())
                    .map(BTreeSet::len)
                    .sum::<usize>()
            );
            assert_eq!(&state, expected.1, "{i}");
        }
        checked += 1;
    }
    assert_eq!(checked, 32);
}
