use super::*;
use accounts::Limits;

#[test]
fn native_complete_pending_merges_fee_order_and_preserves_duplicate_tables_without_writes() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_pool_pending.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 83);
    for row in fixture["rows"].as_array().unwrap() {
        let mut pool = Pool::new(Default::default(), Default::default(), 0);
        for (field, visited) in [("visited", true), ("active", false)] {
            for wire in row["input"][field].as_array().unwrap() {
                let tx = Arc::new(
                    Signed::decode(&hex::decode(wire.as_str().unwrap()).unwrap()).unwrap(),
                );
                let key = Key::of(&tx).unwrap();
                pool.force_push(tx, Default::default()).unwrap();
                if visited {
                    let entry = pool.active.remove(&key).unwrap();
                    pool.visited.insert(key, entry);
                }
            }
        }
        let before = (
            pool.sizes(),
            pool.retained_record_bytes(),
            pool.gc.clone(),
            pool.nonces.clone(),
        );
        let required = pool
            .active
            .values()
            .chain(pool.visited.values())
            .map(|e| e.bytes + std::mem::size_of::<Arc<Signed>>())
            .sum();
        let limits = Limits {
            items: pool.len(),
            bytes: required,
        };
        let txs = pool.pending(limits).unwrap();
        let hashes: Vec<_> = txs.iter().map(|t| hex::encode(t.hash().0)).collect();
        assert_eq!(
            serde_json::json!(hashes),
            row["hashes"],
            "{}",
            row["input"]["label"]
        );
        assert_eq!(txs.capacity(), txs.len());
        if !txs.is_empty() {
            for limit in [
                Limits {
                    items: limits.items - 1,
                    ..limits
                },
                Limits {
                    bytes: limits.bytes - 1,
                    ..limits
                },
            ] {
                let references: Vec<_> = pool
                    .active
                    .values()
                    .chain(pool.visited.values())
                    .map(|e| Arc::strong_count(&e.tx))
                    .collect();
                assert!(matches!(pool.pending(limit), Err(Error::ResourceLimit)));
                assert_eq!(
                    pool.active
                        .values()
                        .chain(pool.visited.values())
                        .map(|e| Arc::strong_count(&e.tx))
                        .collect::<Vec<_>>(),
                    references
                );
            }
        }
        assert_eq!(
            (
                pool.sizes(),
                pool.retained_record_bytes(),
                pool.gc.clone(),
                pool.nonces.clone()
            ),
            before
        );
    }
}
