use super::*;
use crate::repository::rollback::{self, Failure, Target};
use ae_protocol::{Activation, Protocol};
use std::sync::LazyLock;
#[path = "client_end_tests.rs"]
mod client_end_tests;
static ROLLBACK: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../tests/fixtures/erlang_rollback.json")).unwrap()
});
fn decode_block(value: &J) -> Block {
    Block::decode(
        &hex::decode(value.as_str().unwrap()).unwrap(),
        DecodeConfig::default(),
    )
    .unwrap()
}
fn setup(row: &J) -> Memory {
    let blocks: Vec<_> = row["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r, decode_block(&r["block"])))
        .collect();
    let genesis = blocks[0].1.hash().unwrap();
    let network = NetworkProfile::custom(
        b"ae_rollback".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Ceres,
        }],
    )
    .unwrap();
    let id = Identity::new(&network, genesis, Hash256::ZERO);
    let mut db = Memory::default();
    let mut writes = Writes::new();
    writes.insert(IDENTITY.to_vec(), Some(id.encode()));
    for (row, b) in blocks {
        let hash = b.hash().unwrap();
        let record = Record {
            roots: Roots {
                state: StateRoots::default(),
                names: None,
                oracles: None,
            },
            difficulty: 1.into(),
            fees: 0.into(),
            fraud: false,
            fork: genesis,
        };
        store_block(&mut writes, &b, &record, &ReadConfig::default()).unwrap();
        if row["selected"] == true {
            writes.insert(key(CANONICAL, hash.0), Some(vec![]));
            if let Block::Key(k) = &b {
                writes.insert(
                    key(KEYS, k.common.height.to_be_bytes()),
                    Some(hash.0.to_vec()),
                );
            }
        }
        if let Block::Key(k) = &b {
            writes.insert(key(ENDS, hash.0), Some(vec![]));
            writes.insert(key(ENDS, k.common.previous_key_hash), None);
        }
    }
    for pair in row["before"]["locations"].as_array().unwrap() {
        writes.insert(key(LOCATIONS, h(&pair[0]).0), Some(h(&pair[1]).0.to_vec()));
    }
    let top = h(&row["before"]["top"]);
    writes.insert(
        STATUS.to_vec(),
        Some(
            Status {
                revision: 1,
                tip: Some(top),
            }
            .encode(),
        ),
    );
    let change = Change {
        revision: 1,
        inserted: Some(top),
        removed: vec![],
        discarded: vec![],
        old_tip: None,
        new_tip: top,
        ancestor: None,
        detached: vec![],
        attached: vec![top],
        requeue: vec![],
        confirm: vec![],
    };
    writes.insert(key(EVENTS, 1u64.to_be_bytes()), Some(change.encode()));
    db.apply(writes);
    db
}
pub(super) fn chain_before_rollback() -> Memory {
    setup(&ROLLBACK["rows"][0])
}
fn set(v: &J) -> BTreeSet<Hash256> {
    v.as_array().unwrap().iter().map(h).collect()
}
#[test]
fn height_budget_includes_detached_retained_micros() {
    // Height 2 keeps two detached micros and scans two more (one
    // noncanonical). Height 3 keeps one and scans no later transactions.
    for (height, required) in [(2, 4), (3, 1)] {
        let row = &ROLLBACK["rows"][height];
        assert_eq!(row["mode"], "height");
        assert_eq!(row["height"], height);
        let view = View::load(setup(row)).unwrap();
        let target = Target::Height(height as u64);
        let prepare = |transactions| {
            rollback::prepare(
                &view,
                target,
                rollback::Limits {
                    transactions,
                    ..Default::default()
                },
            )
        };
        let before = view.status();
        assert_eq!(
            prepare(required - 1).unwrap_err(),
            Failure::Repository(Error::ResourceLimit)
        );
        assert_eq!(view.status(), before);
        view.verify_tip().unwrap();
        let exact = prepare(required).unwrap();
        let unrestricted = rollback::prepare(&view, target, Default::default()).unwrap();
        assert_eq!(exact.change.new_tip, h(&row["after"]["top"]));
        assert_eq!(exact.change, unrestricted.change);
        assert_eq!(exact.writes, unrestricted.writes);
    }
}
#[test]
fn original_rollback_boundaries_match_and_surviving_shared_transactions_remain_readable() {
    let mut accepted = 0;
    let mut native_dangling = 0;
    let mut shared_repairs = 0;
    for row in ROLLBACK["rows"].as_array().unwrap() {
        let mut db = setup(row);
        let view = View::load(db.clone()).unwrap();
        view.verify_tip().unwrap();
        let hash = h(&row["target"]);
        let target = match row["mode"].as_str().unwrap() {
            "height" => Target::Height(row["height"].as_u64().unwrap()),
            "key" => Target::Key(hash),
            "micro" => Target::Micro(hash),
            _ => panic!(),
        };
        let result = rollback::prepare(&view, target, Default::default());
        if !view.is_canonical(hash).unwrap() {
            assert_eq!(result.unwrap_err(), Failure::NotCanonical);
            if row["result"]["kind"] == "ok" {
                assert!(!set(&row["after"]["headers"]).contains(&hash));
                native_dangling += 1;
            }
            continue;
        }
        if row["result"]["kind"] != "ok" {
            assert_eq!(result.unwrap_err(), Failure::WrongType);
            continue;
        }
        let plan = result.unwrap_or_else(|e| panic!("{e:?}: {} {}", row["mode"], row["height"]));
        let before = set(&row["before"]["headers"]);
        let after = set(&row["after"]["headers"]);
        assert_eq!(
            plan.change.removed.iter().copied().collect::<BTreeSet<_>>(),
            before.difference(&after).copied().collect()
        );
        assert_eq!(plan.change.new_tip, h(&row["after"]["top"]));
        assert!(plan.change.inserted.is_none());
        let mut expected_transactions = set(&row["after"]["transactions"]);
        for r in row["blocks"].as_array().unwrap() {
            let b = decode_block(&r["block"]);
            if after.contains(&b.hash().unwrap())
                && let Block::Micro(m) = b
            {
                for tx in m.transactions {
                    if expected_transactions.insert(tx.hash()) {
                        shared_repairs += 1;
                    }
                }
            }
        }
        let detached: BTreeSet<_> = plan.change.detached.iter().copied().collect();
        db.apply(plan.writes.clone());
        let current = View::load(db.clone()).unwrap();
        current.verify_tip().unwrap();
        let original_ends = view.chain_ends(100).unwrap();
        assert_eq!(
            view.client_chain_ends(original_ends.len()).unwrap(),
            original_ends
        );
        assert_eq!(
            current.client_chain_ends(original_ends.len()).unwrap(),
            original_ends
        );
        assert_eq!(
            current
                .source
                .prefix(&[BLOCKS], 100)
                .unwrap()
                .into_iter()
                .map(|(k, _)| fixed_hash(&k[1..]).unwrap())
                .collect::<BTreeSet<_>>(),
            after
        );
        assert_eq!(
            current
                .source
                .prefix(&[TRANSACTIONS], 100)
                .unwrap()
                .into_iter()
                .map(|(k, _)| fixed_hash(&k[1..]).unwrap())
                .collect::<BTreeSet<_>>(),
            expected_transactions
        );
        for hash in before {
            assert!(view.require_block(hash).is_ok());
            assert_eq!(
                current.block(hash).unwrap().is_some(),
                after.contains(&hash)
            );
            if !after.contains(&hash) {
                assert!(current.record(hash).unwrap().is_none());
                assert!(!current.is_canonical(hash).unwrap());
            }
        }
        let native: BTreeMap<_, _> = row["after"]["locations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| (h(&p[0]), h(&p[1])))
            .collect();
        for pair in row["before"]["locations"].as_array().unwrap() {
            let block = h(&pair[1]);
            let expected = (after.contains(&block) && !detached.contains(&block)).then_some(block);
            let tx = h(&pair[0]);
            assert_eq!(current.location(tx).unwrap(), expected);
            // Native shared-value deletion may drop an otherwise canonical
            // record. Preserve the existing canonical repair in that case.
            assert_eq!(
                current.client_location(tx).unwrap(),
                expected.or_else(|| native.get(&tx).copied())
            );
        }
        assert_eq!(current.event(2).unwrap(), Some(plan.change));
        accepted += 1;
    }
    assert_eq!(accepted, 52);
    assert_eq!(native_dangling, 4);
    assert!(shared_repairs > 0);
    eprintln!(
        "Rollback comparisons: {accepted} valid, {native_dangling} dangling targets rejected, {shared_repairs} shared references preserved"
    );
}
#[test]
fn detached_cleanup_reuses_indexed_blocks_and_reads_retained_micros() {
    let row = &ROLLBACK["rows"][2];
    let removed = decode_block(&row["blocks"][8]["block"]);
    let retained = decode_block(&row["blocks"][6]["block"]);
    let tip = removed.hash().unwrap();
    let key3 = decode_block(&row["blocks"][7]["block"]).hash().unwrap();
    let last = retained.hash().unwrap();
    let (Block::Micro(m31), Block::Micro(m22)) = (&removed, &retained) else {
        panic!()
    };
    let tx = m31.transactions[0].hash();
    let kept = m22.transactions[0].hash();
    for legacy in [false, true] {
        let mut db = setup(row);
        if legacy {
            for block in [&removed, &retained] {
                Arc::make_mut(&mut db.kv).insert(
                    key(BLOCKS, block.hash().unwrap().0),
                    block.encode().unwrap(),
                );
            }
        }
        let trace = ReadTrace::default();
        db.reads = Some(trace.clone());
        let view = View::load(db.clone()).unwrap();
        let plan = rollback::prepare(&view, Target::Height(2), Default::default()).unwrap();
        {
            // Stop at the location lookup for m22. The later survivor and
            // chain-end scans have their own independent read requirements.
            let reads = trace.lock().unwrap();
            let end = reads
                .iter()
                .position(|k| *k == key(LOCATIONS, kept.0))
                .unwrap();
            let count = |k: Vec<u8>| reads[..end].iter().filter(|x| **x == k).count();
            // m31 is the tip and appears in the ancestry and height scans.
            assert_eq!(count(key(BLOCKS, tip.0)), 3);
            assert_eq!(count(key(TRANSACTIONS, tx.0)), 3);
            assert_eq!(count(key(BLOCKS, key3.0)), 2);
            // m22 is in the ancestry and needs a read during cleanup.
            assert_eq!(count(key(BLOCKS, last.0)), 2);
            assert_eq!(count(key(TRANSACTIONS, kept.0)), 2);
        }
        assert_eq!(plan.change.detached[..3], [tip, key3, last]);
        db.apply(plan.writes);
        let after = View::load(db).unwrap();
        assert!(after.block(tip).unwrap().is_none());
        assert_eq!(after.canonical_key(3).unwrap(), None);
        assert_eq!(after.require_block(last).unwrap(), retained);
        assert_eq!(after.location(kept).unwrap(), None);
        assert_eq!(after.client_location(kept).unwrap(), Some(last));
        assert_eq!(view.require_block(tip).unwrap(), removed);
        assert_eq!(view.location(kept).unwrap(), Some(last));
    }
}

#[test]
fn detached_cleanup_preserves_error_order_and_unindexed_fallback() {
    let row = &ROLLBACK["rows"][2];
    let mut db = setup(row);
    let original = View::load(db.clone()).unwrap();
    let target = Target::Height(2);
    let expected = rollback::prepare(&original, target, Default::default()).unwrap();
    let tip = original.status().tip.unwrap();
    let Block::Micro(m) = original.require_block(tip).unwrap() else {
        panic!()
    };
    let fail = |db: &Memory, transactions| {
        let view = View::load(db.clone()).unwrap();
        rollback::prepare(
            &view,
            target,
            rollback::Limits {
                transactions,
                ..Default::default()
            },
        )
        .unwrap_err()
    };
    let kv = Arc::make_mut(&mut db.kv);
    kv.insert(key(LOCATIONS, m.transactions[0].hash().0), vec![1]);
    assert_eq!(fail(&db, 3), Failure::Repository(Error::ResourceLimit));
    let location_error = Failure::Repository(Error::Corrupt("hash length"));
    assert_eq!(fail(&db, 4), location_error);

    // The height scan authenticates the indexed block before the location
    // read. Losing the index entirely still requires detaching the tip.
    let index = |height: u64| {
        let mut k = key(HEIGHTS, height.to_be_bytes());
        k.extend(tip.0);
        k
    };
    let kv = Arc::make_mut(&mut db.kv);
    assert_eq!(kv.remove(&index(3)), Some(vec![]));
    kv.insert(index(4), vec![]);
    assert_eq!(
        fail(&db, 4),
        Failure::Repository(Error::Corrupt("rollback indexed height"))
    );
    Arc::make_mut(&mut db.kv).remove(&index(4));
    assert_eq!(fail(&db, 4), location_error);
    Arc::make_mut(&mut db.kv).remove(&key(TRANSACTIONS, m.transactions[0].hash().0));
    assert_eq!(
        fail(&db, 4),
        Failure::Repository(Error::Corrupt("missing transaction"))
    );
    let plan = rollback::prepare(&original, target, Default::default()).unwrap();
    assert_eq!(plan.change, expected.change);
    assert_eq!(plan.writes, expected.writes);
}

#[test]
fn detached_cleanup_counts_duplicate_references_and_preserves_unindexed_survivors() {
    let row = &ROLLBACK["rows"][2];
    let mut db = setup(row);
    let original = View::load(db.clone()).unwrap();
    let tip = original.status().tip.unwrap();
    let mut sibling = original.require_block(tip).unwrap();
    let Block::Micro(m) = &mut sibling else {
        panic!()
    };
    let tx = m.transactions[0].hash();
    // A distinct stored sibling shares the canonical tip's transaction.
    m.header.time += 1;
    let id = sibling.hash().unwrap();
    assert_ne!(id, tip);
    let mut writes = Writes::new();
    store_block(
        &mut writes,
        &sibling,
        &original.require_record(tip).unwrap(),
        &ReadConfig::default(),
    )
    .unwrap();
    db.apply(writes);
    for indexed in [true, false] {
        let mut db = db.clone();
        if !indexed {
            let mut k = key(HEIGHTS, 3u64.to_be_bytes());
            k.extend(id.0);
            assert_eq!(Arc::make_mut(&mut db.kv).remove(&k), Some(vec![]));
        }
        let view = View::load(db.clone()).unwrap();
        let prepare = |transactions| {
            rollback::prepare(
                &view,
                Target::Height(2),
                rollback::Limits {
                    transactions,
                    ..Default::default()
                },
            )
        };
        let exact = if indexed { 5 } else { 4 };
        assert_eq!(
            prepare(exact - 1).unwrap_err(),
            Failure::Repository(Error::ResourceLimit)
        );
        let plan = prepare(exact).unwrap();
        assert!(plan.change.removed.contains(&tip));
        assert_eq!(plan.change.removed.contains(&id), indexed);
        assert_eq!(plan.change.discarded.contains(&tx), indexed);
        db.apply(plan.writes);
        let after = View::load(db).unwrap();
        assert_eq!(after.client_location(tx).unwrap(), None);
        assert_eq!(after.transaction(tx).unwrap().is_some(), !indexed);
        assert_eq!(
            after.block(id).unwrap().as_ref(),
            (!indexed).then_some(&sibling)
        );
    }
}

#[test]
fn rollback_reuses_scanned_survivors_and_still_loads_their_transactions() {
    // This height-one micro is below the height-two rollback. Only the
    // reference scan needs its block and its unique transaction.
    let row = &ROLLBACK["rows"][2];
    let survivor = decode_block(&row["blocks"][2]["block"]);
    let hash = survivor.hash().unwrap();
    let Block::Micro(m) = &survivor else { panic!() };
    assert_eq!(m.header.common.height, 1);
    let block = key(BLOCKS, hash.0);
    let tx = key(TRANSACTIONS, m.transactions[0].hash().0);
    let mut db = setup(row);
    let pinned = View::load(db.clone()).unwrap();
    let target = Target::Height(2);
    let expected = rollback::prepare(&pinned, target, Default::default()).unwrap();
    let count = set(&row["before"]["headers"]).len();
    for legacy in [false, true] {
        if legacy {
            Arc::make_mut(&mut db.kv).insert(block.clone(), survivor.encode().unwrap());
        }
        let trace = ReadTrace::default();
        db.reads = Some(trace.clone());
        let view = View::load(db.clone()).unwrap();
        let prepare = |reference_scan| {
            rollback::prepare(
                &view,
                target,
                rollback::Limits {
                    reference_scan,
                    ..Default::default()
                },
            )
        };
        assert_eq!(
            prepare(count - 1).unwrap_err(),
            Failure::Repository(Error::ResourceLimit)
        );
        trace.lock().unwrap().clear();
        let plan = prepare(count).unwrap();
        let reads = trace.lock().unwrap();
        assert!(!reads.contains(&block));
        assert_eq!(reads.iter().filter(|k| **k == tx).count(), 1);
        assert_eq!(plan.change, expected.change);
        assert_eq!(plan.writes, expected.writes);
    }
}

#[test]
fn rollback_checks_scanned_block_bytes_and_preserves_failure_order() {
    let row = &ROLLBACK["rows"][2];
    let survivor = decode_block(&row["blocks"][2]["block"]);
    let hash = survivor.hash().unwrap();
    let Block::Micro(m) = &survivor else { panic!() };
    // The first row is a survivor. Its error takes precedence over
    // exhaustion when the scan tries to advance to the second row.
    assert_eq!(set(&row["before"]["headers"]).first(), Some(&hash));
    let block = key(BLOCKS, hash.0);
    let tx = key(TRANSACTIONS, m.transactions[0].hash().0);
    let mut db = setup(row);
    let pinned = View::load(db.clone()).unwrap();
    let failure = |db: &Memory, reference_scan| {
        let view = View::load_with_config(
            db.clone(),
            ReadConfig {
                max_block_bytes: 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let error = view.require_block(hash).unwrap_err();
        assert_eq!(
            rollback::prepare(
                &view,
                Target::Height(2),
                rollback::Limits {
                    reference_scan,
                    ..Default::default()
                }
            )
            .unwrap_err(),
            Failure::Repository(error.clone())
        );
        error
    };
    Arc::make_mut(&mut db.kv).remove(&tx);
    assert_eq!(failure(&db, 1), Error::Corrupt("missing transaction"));
    Arc::make_mut(&mut db.kv).insert(block.clone(), survivor.encode().unwrap());
    assert_eq!(failure(&db, 1), Error::Corrupt("missing transaction"));
    let other = decode_block(&row["blocks"][3]["block"]);
    Arc::make_mut(&mut db.kv).insert(block.clone(), other.encode().unwrap());
    assert_eq!(failure(&db, 1), Error::Corrupt("block identity"));
    Arc::make_mut(&mut db.kv).insert(block, vec![0; 1025]);
    assert_eq!(failure(&db, usize::MAX), Error::ResourceLimit);
    assert_eq!(pinned.require_block(hash).unwrap(), survivor);
    rollback::prepare(&pinned, Target::Height(2), Default::default()).unwrap();
}

#[test]
fn rollback_limits_old_events_and_malformed_events_leave_inputs_unchanged() {
    let row = &ROLLBACK["rows"][2];
    let db = setup(row);
    let view = View::load(db.clone()).unwrap();
    let original = db.kv.clone();
    for limits in [
        rollback::Limits {
            blocks: 0,
            ..Default::default()
        },
        rollback::Limits {
            ancestry: 0,
            ..Default::default()
        },
        rollback::Limits {
            transactions: 0,
            ..Default::default()
        },
        rollback::Limits {
            reference_scan: 0,
            ..Default::default()
        },
        rollback::Limits {
            commit_bytes: 0,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            rollback::prepare(&view, Target::Height(2), limits),
            Err(Failure::Repository(Error::ResourceLimit))
        ));
        assert_eq!(view.source.kv, original);
    }
    assert!(matches!(
        rollback::prepare(&view, Target::Height(9999), Default::default()),
        Err(Failure::UnknownHeight(9999))
    ));
    let event = view.event(1).unwrap().unwrap();
    let old = event.encode_version(1);
    assert_eq!(Change::decode(&old).unwrap(), event);
    let plan = rollback::prepare(&view, Target::Height(2), Default::default()).unwrap();
    let encoded = plan.change.encode();
    assert_eq!(Change::decode(&encoded).unwrap(), plan.change);
    let value = decode(&encoded).unwrap();
    let mut parts = items(&value).unwrap().to_vec();
    parts[2] = binary(Hash256::ZERO.0);
    assert!(Change::decode(&list(parts).encode()).is_err());
    assert!(Change::decode(&[encoded, vec![0]].concat()).is_err());
}
#[test]
fn original_mainnet_startup_checkpoint_uses_a_strict_top_height_boundary() {
    for row in ROLLBACK["startup"].as_array().unwrap() {
        let mut db = setup(&ROLLBACK["rows"][0]);
        let mut header = match decode_block(&ROLLBACK["rows"][0]["blocks"][7]["block"]) {
            Block::Key(k) => k,
            _ => panic!(),
        };
        header.common.height = row["height"].as_u64().unwrap();
        let top = Block::Key(header);
        let hash = top.hash().unwrap();
        let mut writes = Writes::new();
        writes.insert(key(BLOCKS, hash.0), Some(top.encode().unwrap()));
        writes.insert(
            STATUS.to_vec(),
            Some(
                Status {
                    revision: 1,
                    tip: Some(hash),
                }
                .encode(),
            ),
        );
        let id = Identity::new(&NetworkProfile::mainnet(), Hash256::ZERO, Hash256::ZERO);
        writes.insert(IDENTITY.to_vec(), Some(id.encode()));
        writes.insert(
            key(KEYS, rollback::COMMUNITY_FORK_HEIGHT.to_be_bytes()),
            Some(if row["matching"] == true {
                rollback::community_fork_hash().0.to_vec()
            } else {
                Hash256::ZERO.0.to_vec()
            }),
        );
        db.apply(writes);
        let view = View::load(db.clone()).unwrap();
        let required = rollback::community_fork_target(&view).unwrap();
        assert_eq!(
            required.is_some(),
            row["restart_requested"].as_bool().unwrap()
        );
        if required.is_some() {
            assert_eq!(row["after"], row["checkpoint"]);
        } else {
            assert_eq!(row["after"], row["before"]);
        }
    }
}
