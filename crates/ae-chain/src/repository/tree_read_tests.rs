use super::*;

// The original rollback graph ends in a height-three micro with one transaction.
fn chain() -> (Memory, Hash256, Hash256) {
    let db = rollback_tests::chain_before_rollback();
    let view = View::load(db.clone()).unwrap();
    let hash = view.status().tip.unwrap();
    let Block::Micro(m) = view.require_block(hash).unwrap() else {
        panic!()
    };
    assert_eq!(m.header.common.height, 3);
    assert_eq!(m.transactions.len(), 1);
    (db, hash, m.transactions[0].hash())
}

#[test]
fn tree_lookups_read_each_block_and_transaction_once() {
    let (mut db, hash, tx) = chain();
    let key_hash = View::load(db.clone())
        .unwrap()
        .canonical_key(3)
        .unwrap()
        .unwrap();
    for h in [key_hash, hash] {
        let mut expected = vec![key(BLOCKS, h.0)];
        if h == hash {
            expected.push(key(TRANSACTIONS, tx.0));
        }
        expected.extend([GC_STATE.to_vec(), key(RECORDS, h.0)]);
        let legacy = View::load(db.clone())
            .unwrap()
            .require_block(h)
            .unwrap()
            .encode()
            .unwrap();
        for use_legacy in [false, true] {
            if use_legacy {
                Arc::make_mut(&mut db.kv).insert(key(BLOCKS, h.0), legacy.clone());
            }
            let reads = ReadTrace::default();
            db.reads = Some(reads.clone());
            let view = View::load(db.clone()).unwrap();
            for child in [None, Some(false), Some(true), None] {
                reads.lock().unwrap().clear();
                let trees = match child {
                    None => view.trees(h, Default::default()),
                    Some(is_key) => view.insertion_trees(h, is_key, Default::default()),
                }
                .unwrap();
                assert_eq!(trees.roots(), StateRoots::default());
                assert_eq!(*reads.lock().unwrap(), expected);
            }
        }
    }
}

#[test]
fn tree_lookup_distinguishes_missing_records_from_mismatched_roots() {
    let (mut db, h, _) = chain();
    let pinned = View::load(db.clone()).unwrap();
    let mut record = pinned.require_record(h).unwrap();
    record.roots.state.accounts = Some(Hash256([7; 32]));
    Arc::make_mut(&mut db.kv).insert(key(RECORDS, h.0), record.encode());
    let bad = View::load(db.clone()).unwrap();
    Arc::make_mut(&mut db.kv).remove(&key(RECORDS, h.0));
    let absent = View::load(db).unwrap();
    let limits = OverlayLimits::default();
    assert!(absent.trees_if_present(h, limits).unwrap().is_none());
    assert_eq!(absent.trees(h, limits).err(), Some(Error::Missing(h)));
    assert_eq!(
        bad.trees(h, limits).err(),
        Some(Error::Corrupt("state binding"))
    );
    for child in [false, true] {
        assert_eq!(
            absent.insertion_trees(h, child, limits).err(),
            Some(Error::Missing(h))
        );
        assert_eq!(
            bad.insertion_trees(h, child, limits).err(),
            Some(Error::Corrupt("state binding"))
        );
    }
    assert_eq!(
        pinned.trees(h, limits).unwrap().roots(),
        StateRoots::default()
    );
}

#[test]
fn tree_lookup_checks_the_body_then_retention_then_the_record() {
    let (mut db, h, tx) = chain();
    let gc = retention::State {
        epoch: 1,
        height: 4,
        floors: [4; 8],
        phase: retention::Phase::Complete,
        ..Default::default()
    };
    Arc::make_mut(&mut db.kv).insert(GC_STATE.to_vec(), gc.encode());
    let limits = OverlayLimits::default();
    let boundary = View::load(db.clone()).unwrap();
    assert_eq!(
        boundary.insertion_trees(h, true, limits).unwrap().roots(),
        StateRoots::default()
    );
    Arc::make_mut(&mut db.kv).remove(&key(RECORDS, h.0));
    let missing = View::load(db.clone()).unwrap();
    let pruned = Error::Pruned {
        height: 3,
        floor: 4,
    };
    assert_eq!(
        missing.trees_if_present(h, limits).err(),
        Some(pruned.clone())
    );
    assert_eq!(
        missing.insertion_trees(h, false, limits).err(),
        Some(pruned)
    );
    assert_eq!(
        missing.insertion_trees(h, true, limits).err(),
        Some(Error::Missing(h))
    );

    Arc::make_mut(&mut db.kv).remove(&key(TRANSACTIONS, tx.0));
    let broken = View::load(db).unwrap();
    assert!(broken.require_header(h).is_ok());
    assert_eq!(
        broken.trees(h, limits).err(),
        Some(Error::Corrupt("missing transaction"))
    );
    for child in [false, true] {
        assert_eq!(
            broken.insertion_trees(h, child, limits).err(),
            Some(Error::Corrupt("missing transaction"))
        );
    }
}
