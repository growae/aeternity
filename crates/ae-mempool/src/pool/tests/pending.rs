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

#[test]
fn pending_snapshot_reserves_exact_weight_before_cloning_either_view() {
    use ae_tx::{Spend, Transaction, TransactionLeaf};
    use ae_types::{Id, IdTag};
    let mut pool = Pool::new(Default::default(), Default::default(), 0);
    let owner = AccountPublicKey([1; 32]);
    let add = |sender| {
        let spend = Spend::new(sender, Id::new(IdTag::Account, [9; 32])).unwrap();
        Arc::new(Signed::new(
            Transaction::new(TransactionLeaf::Spend(spend)),
            vec![],
        ))
    };
    let first = add(owner);
    let other = add(AccountPublicKey([2; 32]));
    for tx in [&first, &other] {
        pool.force_push(tx.clone(), Default::default()).unwrap();
    }
    let first_count = Arc::strong_count(&first);
    let other_count = Arc::strong_count(&other);
    let weight = |tx: &Signed| {
        ae_tx::storage::encode(tx, Default::default())
            .unwrap()
            .len()
            + std::mem::size_of::<Arc<Signed>>()
    };
    for view in [Some(owner), None] {
        let bytes = weight(&first) + if view.is_none() { weight(&other) } else { 0 };
        let check = |size| {
            assert_eq!(size, bytes);
            assert_eq!(Arc::strong_count(&first), first_count);
            assert_eq!(Arc::strong_count(&other), other_count);
        };
        let limits = Limits { items: 2, bytes };
        let short = Limits {
            bytes: bytes - 1,
            ..limits
        };
        assert!(matches!(
            pool.pending_snapshot(view, short, |_| panic!("oversized snapshot")),
            Err(Error::ResourceLimit)
        ));
        assert!(matches!(
            pool.pending_snapshot(view, limits, |size| {
                check(size);
                Err(Error::ResourceLimit)
            }),
            Err(Error::ResourceLimit)
        ));
        let rows = pool
            .pending_snapshot(view, limits, |size| {
                check(size);
                Ok(())
            })
            .unwrap();
        assert_eq!(rows.len(), if view.is_some() { 1 } else { 2 });
        assert_eq!(Arc::strong_count(&first), first_count + 1);
        assert_eq!(
            Arc::strong_count(&other),
            other_count + usize::from(view.is_none())
        );
    }
}
