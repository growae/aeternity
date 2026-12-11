use super::*;
use repo::retention::{Phase, Scans, Selection, State, Tree};

fn scope_key(epoch: u64, target: Hash256, tree: usize) -> Vec<u8> {
    let mut key = repo::key(repo::GC_SCOPES, epoch.to_be_bytes());
    key.extend(target.0);
    key.push(tree as u8);
    key
}

fn scope(root: Option<Hash256>, done: bool) -> Vec<u8> {
    let mut raw = vec![1, if done { 2 } else { 0 }];
    if let Some(root) = root {
        raw.extend(root.0);
    }
    raw
}

// Install an exact completed scope capture without traversing intentionally
// damaged roots. This fixture is explicit; repair and subsequent IO are real.
fn completed(db: &Database, target: Hash256, roots: &repo::Roots, selection: Selection) -> State {
    let writer = db.writer.lock().unwrap();
    let view = db.view_locked(&writer).unwrap();
    let prior = view.retention().unwrap();
    assert_eq!(prior, State::default());
    let height = view.require_header(target).unwrap().common().height;
    let mut state = State {
        epoch: 1,
        height,
        phase: Phase::Complete,
        scans: Some(Scans::new(selection)),
        ..Default::default()
    };
    let scans = state.scans.as_mut().unwrap();
    let mut batch = WriteBatch::default();
    for (tree, root) in roots.array().into_iter().enumerate() {
        if selection.contains(tree) {
            state.floors[tree] = height;
            let key = scope_key(1, target, tree);
            let value = scope(root, true);
            scans.rows += 1;
            scans.bytes += (key.len() + value.len()) as u64;
            batch.put(key, value);
        }
    }
    scans.completed_wave = 1;
    State::decode(&state.encode()).unwrap();
    batch.put(repo::GC_STATE, state.encode());
    db.db.write_opt(batch, &write_options()).unwrap();
    db.gc_events.advance(&prior, &state, view.status());
    state
}

#[test]
fn canonical_repair_commits_nodes_record_and_completed_scope_as_one_new_wave() {
    let directory = Temp::new();
    let mut db = database(&directory);
    let block = &blocks()[1];
    let target = block.hash().unwrap();
    let parent = Hash256(block.header().common().previous_hash);
    let parent_nodes: BTreeSet<_> = nodes(&db, parent).into_keys().collect();
    let target_nodes = nodes(&db, target);
    let (lost, content) = target_nodes
        .iter()
        .find(|(h, _)| !parent_nodes.contains(*h))
        .unwrap();
    let record_key = repo::key(repo::RECORDS, target.0);
    let correct = db.db.get(&record_key).unwrap().unwrap();
    let mut damaged = repo::Record::decode(&correct).unwrap();
    damaged.roots.state.accounts = Some(Hash256([71; 32]));
    db.db.put(&record_key, damaged.encode()).unwrap();
    db.db.delete(repo::key(repo::NODES, lost.0)).unwrap();
    let prior = completed(
        &db,
        target,
        &damaged.roots,
        Selection::new(&[Tree::Accounts]).unwrap(),
    );
    let status = db.view().unwrap().status();
    let chain = db.events();
    let chain_cursor = chain.cursor();
    let gc = db.gc_events();
    let gc_cursor = gc.cursor();
    let before = all(&db);
    let plan = prepared(&db, target);
    let expected_writes = plan.writes().clone();
    let stale = prepared(&db, target);
    let repair_bytes = plan
        .writes()
        .iter()
        .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len))
        .sum::<usize>();
    let receipt = db.commit_repair(plan).unwrap();
    assert!(receipt.bytes > repair_bytes);
    assert_eq!(receipt.status, status);
    assert_eq!(db.db.get(&record_key).unwrap().unwrap(), correct);
    assert_eq!(
        db.db.get(repo::key(repo::NODES, lost.0)).unwrap().as_ref(),
        Some(content)
    );
    assert_eq!(nodes(&db, target), target_nodes);
    let state = db.gc_state().unwrap();
    let scans = state.scans.as_ref().unwrap();
    assert_eq!(
        (scans.rows, scans.pending, scans.wave, scans.completed_wave),
        (1, 1, 2, 1)
    );
    assert_eq!(state.floors, prior.floors);
    assert_eq!(state.phase, Phase::Complete);
    assert_eq!((scans.visits, scans.visited_bytes), (0, 0));
    assert_eq!(gc.info().state, state);
    assert_eq!(db.view().unwrap().status(), status);
    assert!(gc.after(&gc_cursor, 4).unwrap().records.is_empty());
    assert!(chain.after(&chain_cursor, 4).unwrap().records.is_empty());
    let mut pending_key = scope_key(1, target, 0);
    pending_key[0] = repo::GC_SCOPES_PENDING;
    assert_eq!(db.db.get(&pending_key).unwrap(), Some(vec![]));
    assert_eq!(
        db.db.get(scope_key(1, target, 0)).unwrap().unwrap(),
        scope(receipt.roots.state.accounts, false)
    );
    let mut expected = before;
    for (key, value) in expected_writes {
        expected.insert(key, value.unwrap());
    }
    expected.insert(
        scope_key(1, target, 0),
        scope(receipt.roots.state.accounts, false),
    );
    expected.insert(pending_key, vec![]);
    expected.insert(repo::GC_STATE.to_vec(), state.encode());
    assert_eq!(
        all(&db),
        expected,
        "only exact repair and target scope keys change"
    );
    assert!(matches!(db.commit_repair(stale), Err(Error::Conflict)));
    // No second wave is opened while this correct replacement remains pending.
    let next = prepared(&db, target);
    db.commit_repair(next).unwrap();
    assert_eq!(db.gc_state().unwrap(), state);
    db.validate_gc().unwrap();
}

#[test]
fn repair_scope_augmentation_is_budgeted_before_any_write_or_generation_change() {
    let directory = Temp::new();
    let mut db = database(&directory);
    let target = blocks()[1].hash().unwrap();
    let key = repo::key(repo::RECORDS, target.0);
    let mut damaged = repo::Record::decode(&db.db.get(&key).unwrap().unwrap()).unwrap();
    damaged.roots.state.accounts = Some(Hash256([72; 32]));
    db.db.put(&key, damaged.encode()).unwrap();
    completed(
        &db,
        target,
        &damaged.roots,
        Selection::new(&[Tree::Accounts]).unwrap(),
    );
    let generous = prepared(&db, target);
    let bytes = generous
        .writes()
        .iter()
        .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len))
        .sum();
    let network = NetworkProfile::mainnet();
    let plan = repair::prepare(
        &db.view().unwrap(),
        target,
        &transactions::Config::primitives(&network),
        &rules(),
        repair::Limits {
            commit_bytes: bytes,
            ..Default::default()
        },
    )
    .unwrap();
    let before = all(&db);
    let generation = db.view().unwrap().resilience().generation;
    assert!(matches!(db.commit_repair(plan), Err(Error::ResourceLimit)));
    assert_eq!(all(&db), before);
    assert_eq!(db.view().unwrap().resilience().generation, generation);
    assert!(!db.policy_recovery_required());
}

#[test]
fn repair_scope_ack_loss_reopens_the_atomic_before_or_after_image_without_false_completion() {
    for failure in [1, 2] {
        let directory = Temp::new();
        let mut db = database(&directory);
        let target = blocks()[1].hash().unwrap();
        let record_key = repo::key(repo::RECORDS, target.0);
        let correct = db.db.get(&record_key).unwrap().unwrap();
        let mut damaged = repo::Record::decode(&correct).unwrap();
        damaged.roots.names = Some(Hash256([73; 32]));
        db.db.put(&record_key, damaged.encode()).unwrap();
        let prior = completed(
            &db,
            target,
            &damaged.roots,
            Selection::new(&[Tree::Names]).unwrap(),
        );
        let plan = prepared(&db, target);
        let after_roots = plan.record_after().roots.clone();
        let before_image = all(&db);
        let mut after_image = before_image.clone();
        {
            let _writer = db.writer.lock().unwrap();
            let (_, extra) = db
                .repair_gc(
                    &prior,
                    target,
                    &damaged.roots,
                    &after_roots,
                    plan.writes(),
                    plan.commit_bytes_limit(),
                )
                .unwrap();
            for (key, value) in plan.writes().iter().chain(extra.iter()) {
                match value {
                    Some(raw) => {
                        after_image.insert(key.clone(), raw.clone());
                    }
                    None => {
                        after_image.remove(key);
                    }
                }
            }
        }
        let stale = prepared(&db, target);
        let generation = db.view().unwrap().resilience().generation;
        let status = db.view().unwrap().status();
        let chain = db.events();
        let gc = db.gc_events();
        let count = (chain.info().records, gc.info().records);
        db.event_write_failure.store(failure, Ordering::Relaxed);
        assert!(matches!(db.commit_repair(plan), Err(Error::Backend(_))));
        assert_eq!(db.view().unwrap().resilience().generation, generation + 1);
        assert!(matches!(
            db.commit_repair(stale),
            Err(Error::RecoveryRequired)
        ));
        assert_eq!((chain.info().records, gc.info().records), count);
        assert_eq!(
            gc.info().failure,
            Some(crate::gc::events::Failure::UncertainWrite)
        );
        assert_eq!(
            gc.info().state,
            prior,
            "unacknowledged state is not published"
        );
        let durable = db.gc_state().unwrap();
        assert_eq!(
            db.db.get(&record_key).unwrap().unwrap(),
            if failure == 1 {
                damaged.encode()
            } else {
                correct.clone()
            }
        );
        assert_eq!(
            db.db.get(scope_key(1, target, 6)).unwrap().unwrap(),
            if failure == 1 {
                scope(damaged.roots.names, true)
            } else {
                scope(after_roots.names, false)
            }
        );
        assert_eq!(
            durable.scans.as_ref().unwrap().pending,
            if failure == 1 { 0 } else { 1 }
        );
        assert_eq!(durable.scans.as_ref().unwrap().completed_wave, 1);
        assert_eq!(
            all(&db),
            if failure == 1 {
                before_image
            } else {
                after_image
            },
            "atomic nodes, Record and collection metadata"
        );
        drop(db);
        let mut db = Database::open(&directory.0, identity()).unwrap();
        assert_eq!(db.gc_state().unwrap(), durable);
        assert_eq!(db.view().unwrap().status(), status);
        let plan = prepared(&db, target);
        db.commit_repair(plan).unwrap();
        assert_eq!(db.gc_state().unwrap().scans.as_ref().unwrap().pending, 1);
        let before_finish = db.gc_events();
        let cursor = before_finish.cursor();
        let end = db.gc_step(crate::gc::Limits::default()).unwrap();
        assert_eq!(end.scans.as_ref().unwrap().pending, 0);
        assert_eq!(end.scans.as_ref().unwrap().completed_wave, 2);
        assert_eq!(before_finish.after(&cursor, 4).unwrap().records.len(), 1);
        assert_eq!(db.events().info().records, 0);
        db.validate_gc().unwrap();
    }
}
