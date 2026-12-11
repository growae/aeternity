use super::super::GcProofLimits;
use super::*;
use ae_trie::{Nibbles, Trie, Value};
use repo::retention::{Phase, State};

struct Graph {
    old: Hash256,
    sibling: Hash256,
    child: Hash256,
    nodes: BTreeMap<Hash256, Vec<u8>>,
}
fn graph() -> Graph {
    let mut nodes = BTreeMap::new();
    let mut roots = vec![];
    for pair in [[0, 1], [2, 3]] {
        let mut trie = Trie::default();
        for nibble in pair {
            trie.put(
                &Nibbles::new(vec![nibble]).unwrap(),
                Value::Bytes(vec![77; 64]),
            )
            .unwrap();
        }
        roots.push(trie.root_hash().unwrap());
        nodes.extend(trie.store().nodes().clone());
    }
    let children =
        |root| ae_trie::scan::inspect_node(root, &nodes[&root], Default::default()).unwrap();
    let a = children(roots[0]);
    let b = children(roots[1]);
    assert_eq!(a.len(), 2);
    assert_eq!(a, b);
    assert_eq!(a[0], a[1]);
    Graph {
        old: roots[0],
        sibling: roots[1],
        child: a[0],
        nodes,
    }
}
fn fixture() -> (Temp, Database, Hash256, Graph) {
    let directory = Temp::new();
    let db = database(&directory);
    let target = blocks()[1].hash().unwrap();
    let graph = graph();
    let record_key = repo::key(repo::RECORDS, target.0);
    let mut damaged = repo::Record::decode(&db.db.get(&record_key).unwrap().unwrap()).unwrap();
    damaged.roots.names = Some(graph.old);
    let mut batch = WriteBatch::default();
    batch.put(record_key, damaged.encode());
    for (hash, bytes) in &graph.nodes {
        batch.put(repo::key(repo::NODES, hash.0), bytes);
    }
    // Explicit fixture construction, not a consensus-produced expiry tree.
    // Subsequent preparation, proof, atomic repair and GC IO use real code.
    db.db.write_opt(batch, &write_options()).unwrap();
    seed(&db, target, &[graph.old, graph.sibling], &[graph.child]);
    (directory, db, target, graph)
}
fn seed(db: &Database, target: Hash256, pending: &[Hash256], completed: &[Hash256]) {
    let plan = prepared(db, target);
    let writer = db.writer.lock().unwrap();
    let view = db.view_locked(&writer).unwrap();
    let prior = view.retention().unwrap();
    assert_eq!(prior, State::default());
    let state = State {
        epoch: 1,
        height: 1,
        floors: [1; 8],
        phase: Phase::Roots,
        cursor: repo::key(repo::RECORDS, [0; 32]),
        records: 7,
        nodes: 11,
        removed: 2,
        bytes: 13,
        pending: pending.len() as u64,
        scans: None,
    };
    State::decode(&state.encode()).unwrap();
    let mut batch = WriteBatch::default();
    // Already completed repair content isolates the proof from ordinary
    // protect_writes augmentation. It must not be downgraded to mark0.
    for key in plan
        .writes()
        .keys()
        .filter(|key| key.first() == Some(&repo::NODES))
    {
        batch.put(repo::key(repo::GC_MARKS, &key[1..]), [1]);
    }
    for root in plan
        .record_after()
        .roots
        .array()
        .into_iter()
        .flatten()
        .chain(completed.iter().copied())
    {
        batch.put(repo::key(repo::GC_MARKS, root.0), [1]);
    }
    for root in pending {
        batch.put(repo::key(repo::GC_MARKS, root.0), [0]);
        batch.put(repo::key(repo::GC_PENDING, root.0), []);
    }
    batch.put(repo::GC_STATE, state.encode());
    db.db.write_opt(batch, &write_options()).unwrap();
    db.gc_events.advance(&prior, &state, view.status());
}
fn unchanged_on_refusal(db: &mut Database, target: Hash256, limits: GcProofLimits) -> Error {
    let plan = prepared(db, target);
    let before = all(db);
    let generation = db.view().unwrap().resilience().generation;
    let chain = format!("{:?}", db.events().info());
    let gc = format!("{:?}", db.gc_events().info());
    let error = db
        .commit_repair_with_proof_limits(plan, limits)
        .unwrap_err();
    assert_eq!(all(db), before);
    assert_eq!(db.view().unwrap().resilience().generation, generation);
    assert_eq!(format!("{:?}", db.events().info()), chain);
    assert_eq!(format!("{:?}", db.gc_events().info()), gc);
    assert!(!db.policy_recovery_required());
    error
}
fn apply_image(
    mut before: BTreeMap<Vec<u8>, Vec<u8>>,
    writes: &repo::Writes,
) -> BTreeMap<Vec<u8>, Vec<u8>> {
    for (key, value) in writes {
        match value {
            Some(value) => {
                before.insert(key.clone(), value.clone());
            }
            None => {
                before.remove(key);
            }
        }
    }
    before
}
fn drain_pending(db: &Database) {
    for _ in 0..128 {
        if db.gc_state().unwrap().pending == 0 {
            return;
        }
        db.gc_step(crate::gc::Limits {
            rows: 1,
            ..Default::default()
        })
        .unwrap();
    }
    panic!("bounded physical frontier did not drain");
}

#[test]
fn bounded_frontier_preserves_shared_marks_queue_counters_and_reopen_identity() {
    let (directory, mut db, target, graph) = fixture();
    let plan = prepared(&db, target);
    let expected = apply_image(all(&db), plan.writes());
    let stale = prepared(&db, target);
    let state = db.gc_state().unwrap();
    let info = format!("{:?}", db.gc_events().info());
    let status = db.view().unwrap().status();
    let generation = db.view().unwrap().resilience().generation;
    let receipt = db.commit_repair(plan).unwrap();
    assert_eq!(receipt.generation, generation + 1);
    assert_eq!(receipt.status, status);
    assert_eq!(
        all(&db),
        expected,
        "proof writes no queue, mark or GC accounting data"
    );
    assert_eq!(db.gc_state().unwrap(), state);
    assert_eq!(format!("{:?}", db.gc_events().info()), info);
    assert!(matches!(db.commit_repair(stale), Err(Error::Conflict)));
    let stale_source = prepared(&db, target);
    drop(db);
    let mut db = Database::open(&directory.0, identity()).unwrap();
    assert_eq!(all(&db), expected);
    assert!(matches!(
        db.commit_repair(stale_source),
        Err(Error::Identity)
    ));
    let repeated = prepared(&db, target);
    db.commit_repair(repeated).unwrap();
    assert_eq!(all(&db), expected);
    let old_plan = prepared(&db, target);
    db.gc_step(crate::gc::Limits {
        rows: 1,
        ..Default::default()
    })
    .unwrap();
    assert!(matches!(db.commit_repair(old_plan), Err(Error::Conflict)));
    drain_pending(&db);
    for hash in [graph.old, graph.sibling, graph.child] {
        assert_eq!(
            db.db.get(repo::key(repo::NODES, hash.0)).unwrap().as_ref(),
            Some(&graph.nodes[&hash])
        );
        assert_eq!(
            db.db.get(repo::key(repo::GC_MARKS, hash.0)).unwrap(),
            Some(vec![1])
        );
    }
    assert_eq!(db.gc_state().unwrap().floors, state.floors);
    db.validate_gc().unwrap();
}

#[test]
fn proof_charges_repeated_dag_reads_and_every_finite_bound_before_writing() {
    let (_directory, mut db, target, graph) = fixture();
    // Two branch roots each read the same leaf twice: six visits, three unique
    // hashes. Queue/marker reads and each repeated node copy share one budget.
    let input = 2 * (33 + 34 + 34)
        + 33
        + graph.nodes[&graph.old].len()
        + 33
        + graph.nodes[&graph.sibling].len()
        + 4 * (33 + graph.nodes[&graph.child].len());
    for limits in [
        GcProofLimits {
            roots: 1,
            ..Default::default()
        },
        GcProofLimits {
            frontier: 2,
            ..Default::default()
        },
        GcProofLimits {
            visits: 5,
            ..Default::default()
        },
        GcProofLimits {
            input_bytes: input - 1,
            ..Default::default()
        },
        GcProofLimits {
            node_bytes: 1,
            ..Default::default()
        },
        GcProofLimits {
            page_nodes: 0,
            ..Default::default()
        },
        GcProofLimits {
            page_bytes: 1,
            ..Default::default()
        },
    ] {
        assert_eq!(
            unchanged_on_refusal(&mut db, target, limits),
            Error::ResourceLimit
        );
    }
    let plan = prepared(&db, target);
    db.commit_repair_with_proof_limits(
        plan,
        GcProofLimits {
            roots: 2,
            frontier: 3,
            visits: 6,
            input_bytes: input,
            ..Default::default()
        },
    )
    .unwrap();
}

#[test]
fn unreadable_frontier_and_malformed_queue_remain_refused_without_generation_change() {
    let (_directory, mut db, target, graph) = fixture();
    for missing in [true, false] {
        let key = repo::key(repo::NODES, graph.child.0);
        if missing {
            db.db.delete(&key).unwrap();
        } else {
            db.db.put(&key, b"hash-invalid frontier").unwrap();
        }
        assert_eq!(
            unchanged_on_refusal(&mut db, target, Default::default()),
            Error::GcActive
        );
        db.db.put(key, &graph.nodes[&graph.child]).unwrap();
    }
    for (key, value) in [
        (repo::key(repo::GC_PENDING, graph.sibling.0), Some(vec![1])),
        (repo::key(repo::GC_MARKS, graph.sibling.0), None),
        (repo::key(repo::GC_MARKS, graph.sibling.0), Some(vec![1])),
        (repo::key(repo::GC_MARKS, graph.sibling.0), Some(vec![2])),
        (repo::key(repo::GC_PENDING, graph.old.0), None),
        (vec![repo::GC_PENDING, 0], Some(vec![])),
    ] {
        let original = db.db.get(&key).unwrap();
        match &value {
            Some(raw) => db.db.put(&key, raw).unwrap(),
            None => db.db.delete(&key).unwrap(),
        }
        assert!(matches!(
            unchanged_on_refusal(&mut db, target, Default::default()),
            Error::Corrupt(_)
        ));
        match original {
            Some(raw) => db.db.put(&key, raw).unwrap(),
            None => db.db.delete(&key).unwrap(),
        }
    }
    // A valid extra row cannot be hidden by trusting State.pending or truncating
    // an iterator. It has a real node and a valid mark but the wrong cardinality.
    db.db
        .put(repo::key(repo::GC_MARKS, graph.child.0), [0])
        .unwrap();
    db.db
        .put(repo::key(repo::GC_PENDING, graph.child.0), [])
        .unwrap();
    assert_eq!(
        unchanged_on_refusal(&mut db, target, Default::default()),
        Error::Corrupt("GC repair frontier count")
    );
}

#[test]
fn completed_obsolete_root_needs_only_its_actual_pending_descendants() {
    let (_directory, mut db, target, graph) = fixture();
    // A completed old root is no longer queued. Preserve its completed mark,
    // leave the shared child and sibling queued, and remove only that old node.
    {
        let _writer = db.writer.lock().unwrap();
        let mut batch = WriteBatch::default();
        batch.put(repo::key(repo::GC_MARKS, graph.old.0), [1]);
        batch.delete(repo::key(repo::GC_PENDING, graph.old.0));
        batch.put(repo::key(repo::GC_MARKS, graph.child.0), [0]);
        batch.put(repo::key(repo::GC_PENDING, graph.child.0), []);
        batch.delete(repo::key(repo::NODES, graph.old.0));
        db.db.write_opt(batch, &write_options()).unwrap();
    }
    let plan = prepared(&db, target);
    let expected = apply_image(all(&db), plan.writes());
    db.commit_repair(plan).unwrap();
    assert_eq!(all(&db), expected);
    assert!(
        db.db
            .get(repo::key(repo::NODES, graph.old.0))
            .unwrap()
            .is_none()
    );
    drain_pending(&db);
    assert_eq!(
        db.db.get(repo::key(repo::GC_MARKS, graph.old.0)).unwrap(),
        Some(vec![1])
    );
    assert_eq!(
        db.db
            .get(repo::key(repo::NODES, graph.child.0))
            .unwrap()
            .as_ref(),
        Some(&graph.nodes[&graph.child])
    );
    db.validate_gc().unwrap();
}

#[test]
fn staged_restoration_proves_postimage_and_uncertain_writes_reopen_atomically() {
    for failure in [0, 1, 2] {
        let (directory, mut db, target, graph) = fixture();
        let parent = Hash256(blocks()[1].header().common().previous_hash);
        let parent_nodes = nodes(&db, parent);
        let tip = db.view().unwrap().status().tip.unwrap();
        let tip_roots = db
            .view()
            .unwrap()
            .require_record(tip)
            .unwrap()
            .roots
            .array();
        let plan = prepared(&db, target);
        let (key, restored) = plan
            .writes()
            .iter()
            .find(|(key, value)| {
                key.first() == Some(&repo::NODES)
                    && value.is_some()
                    && !parent_nodes.contains_key(&Hash256::try_from(&key[1..]).unwrap())
                    && !tip_roots.contains(&Some(Hash256::try_from(&key[1..]).unwrap()))
            })
            .map(|(key, value)| (key.clone(), value.clone().unwrap()))
            .unwrap();
        let lost = Hash256::try_from(&key[1..]).unwrap();
        // Replace the unrelated sibling's pending work by a target-exclusive
        // node that only the repair postimage can supply; count remains two.
        let mut batch = WriteBatch::default();
        batch.put(repo::key(repo::GC_MARKS, graph.sibling.0), [1]);
        batch.delete(repo::key(repo::GC_PENDING, graph.sibling.0));
        batch.put(repo::key(repo::GC_MARKS, lost.0), [0]);
        batch.put(repo::key(repo::GC_PENDING, lost.0), []);
        batch.delete(&key);
        db.db.write_opt(batch, &write_options()).unwrap();
        let plan = prepared(&db, target);
        let before = all(&db);
        let expected;
        {
            let writer = db.writer.lock().unwrap();
            let view = db.view_locked(&writer).unwrap();
            let (_, gc_writes) = db
                .repair_gc_with_proof(
                    &view.retention().unwrap(),
                    target,
                    &repo::Record::decode(plan.record_before()).unwrap().roots,
                    &plan.record_after().roots,
                    plan.writes(),
                    crate::gc::repair_proof::Context {
                        source: &view.source().snapshot,
                        byte_limit: plan.commit_bytes_limit(),
                        limits: Default::default(),
                    },
                )
                .unwrap();
            expected = apply_image(apply_image(before.clone(), plan.writes()), &gc_writes);
        }
        let state = db.gc_state().unwrap();
        let generation = db.view().unwrap().resilience().generation;
        let gc = db.gc_events();
        db.event_write_failure.store(failure, Ordering::Relaxed);
        let result = db.commit_repair(plan);
        if failure == 0 {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(Error::Backend(_))));
            assert!(db.policy_recovery_required());
            assert_eq!(
                gc.info().state,
                state,
                "no acknowledgment publishes GC state"
            );
            assert_eq!(
                gc.info().failure,
                Some(crate::gc::events::Failure::UncertainWrite)
            );
        }
        assert_eq!(db.view().unwrap().resilience().generation, generation + 1);
        assert_eq!(
            all(&db),
            if failure == 1 {
                before.clone()
            } else {
                expected.clone()
            }
        );
        drop(db);
        // The damaged target is historical, so selected-tip normal validation
        // remains valid even for the before-write image.
        let mut db = Database::open(&directory.0, identity()).unwrap();
        assert_eq!(all(&db), if failure == 1 { before } else { expected });
        let plan = prepared(&db, target);
        db.commit_repair(plan).unwrap();
        assert_eq!(db.db.get(&key).unwrap(), Some(restored));
        drain_pending(&db);
        db.validate_gc().unwrap();
    }
}
