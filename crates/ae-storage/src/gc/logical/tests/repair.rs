use super::*;

// Synthetic accepted roots isolate the collection algorithm. The separate
// repair integration tests exercise canonical block execution and WAL writes.
fn rebind(db: &Database, target: Hash256, before: &repo::Roots, after: &repo::Roots) -> State {
    let writer = db.writer.lock().unwrap();
    let view = db.view_locked(&writer).unwrap();
    let prior = view.retention().unwrap();
    let (next, writes) = db
        .repair_gc(
            &prior,
            target,
            before,
            after,
            &repo::Writes::new(),
            Limits::default().bytes,
        )
        .unwrap();
    db.write_logical(
        &prior,
        &next,
        view.status(),
        writes,
        Limits::default(),
        || Ok(()),
    )
    .unwrap();
    next
}

fn disposition(db: &Database, state: &State, target: Hash256, tree: usize) -> Scope {
    Scope::decode(
        &db.db
            .get(scope_key(state.epoch, target, tree))
            .unwrap()
            .unwrap(),
    )
    .unwrap()
}

fn physical_drain(db: &Database) {
    for _ in 0..128 {
        let state = db.gc_state().unwrap();
        if state.pending == 0 {
            return;
        }
        db.gc_page(Limits::default(), PageKind::Scan(state.epoch), || Ok(()))
            .unwrap();
    }
    panic!("bounded protective marking did not drain");
}

#[test]
fn completed_repair_wave_traverses_one_hundred_visits_and_requires_terminal_renewal() {
    let temp = Temp::new();
    let (db, _) = setup(&temp.0);
    let target = Hash256([41; 32]);
    let before = roots(None);
    start(&db, &[(target, before.clone())], accounts());
    let completed = drain(&db);
    let trie = tree(92);
    store(&db, &trie);
    let after = roots(trie.root_hash());
    let reader = db.gc_events();
    let event_cursor = reader.cursor();
    let changed = rebind(&db, target, &before, &after);
    let old = completed.scans.as_ref().unwrap();
    let scans = changed.scans.as_ref().unwrap();
    assert_eq!(changed.phase, Phase::Complete);
    assert_eq!(changed.floors, completed.floors);
    assert_eq!(
        (scans.rows, scans.pending, scans.wave, scans.completed_wave),
        (1, 1, 2, 1)
    );
    assert_eq!(
        (scans.visits, scans.visited_bytes),
        (old.visits, old.visited_bytes)
    );
    assert_eq!(scans.bytes, old.bytes + 32);
    assert!(reader.after(&event_cursor, 8).unwrap().records.is_empty());
    let first = db.gc_scan_work().unwrap().unwrap();
    let page = db
        .gc_logical_page(&first, Limits::default(), 100, false, || Ok(()))
        .unwrap();
    assert_eq!(page.visited, 100);
    assert!(!page.finished);
    let terminal = db.gc_scan_work().unwrap().unwrap();
    assert!(terminal.renewal());
    let checkpoint = all(&db);
    assert!(
        db.gc_logical_page(&terminal, Limits::default(), 100, false, || Ok(()))
            .is_err()
    );
    assert_eq!(all(&db), checkpoint);
    assert!(reader.after(&event_cursor, 8).unwrap().records.is_empty());
    drop(reader);
    drop(db);
    let db = Database::open(&temp.0, identity()).unwrap();
    assert_eq!(db.gc_scan_work().unwrap().unwrap(), terminal);
    let reader = db.gc_events();
    let event_cursor = reader.cursor();
    let page = db
        .gc_logical_page(&terminal, Limits::default(), 100, true, || Ok(()))
        .unwrap();
    assert!(page.finished);
    assert_eq!(page.visited, 0);
    assert_eq!(page.state.scans.as_ref().unwrap().visits, old.visits + 100);
    assert_eq!(page.state.scans.as_ref().unwrap().completed_wave, 2);
    assert_eq!(reader.after(&event_cursor, 8).unwrap().records.len(), 1);
    assert_eq!(
        reader.after(&event_cursor, 8).unwrap().records[0].kind,
        events::Kind::ScansComplete
    );
    let complete = all(&db);
    assert_eq!(rebind(&db, target, &before, &after), page.state);
    assert_eq!(
        all(&db),
        complete,
        "already-correct scopes do not start a third wave"
    );
    db.validate_gc().unwrap();
}

#[test]
fn eight_scope_repair_preserves_absent_unselected_and_already_correct_descriptors() {
    for selection in [accounts(), Selection::default()] {
        let temp = Temp::new();
        let (db, _) = setup(&temp.0);
        let target = Hash256([42; 32]);
        let sibling = Hash256([43; 32]);
        let before = roots(None);
        start(
            &db,
            &[(target, before.clone()), (sibling, before.clone())],
            selection,
        );
        let completed = drain(&db);
        let trie = tree(1);
        store(&db, &trie);
        let hash = trie.root_hash();
        let after = repo::Roots {
            state: ae_state::StateRoots {
                accounts: hash,
                calls: hash,
                channels: hash,
                contracts: hash,
                names: hash,
                oracles: hash,
            },
            names: hash,
            oracles: hash,
        };
        let baseline = all(&db);
        assert_eq!(rebind(&db, Hash256([44; 32]), &before, &after), completed);
        assert_eq!(all(&db), baseline, "absent scopes stay absent");
        let changed = rebind(&db, target, &before, &after);
        let selected = (0..8).filter(|i| selection.contains(*i)).count() as u64;
        let scans = changed.scans.as_ref().unwrap();
        assert_eq!(scans.pending, selected);
        assert_eq!(scans.rows, selected * 2);
        assert_eq!(
            scans.bytes,
            completed.scans.as_ref().unwrap().bytes + 32 * selected
        );
        for i in 0..8 {
            if selection.contains(i) {
                assert_eq!(disposition(&db, &changed, target, i).root, hash);
                assert_eq!(
                    disposition(&db, &changed, sibling, i).disposition,
                    Disposition::Done
                );
                assert_eq!(disposition(&db, &changed, sibling, i).root, None);
            } else {
                assert!(
                    db.db
                        .get(scope_key(changed.epoch, target, i))
                        .unwrap()
                        .is_none()
                );
            }
        }
        logical_drain(&db, 1);
        let correct = all(&db);
        let state = db.gc_state().unwrap();
        assert_eq!(rebind(&db, target, &before, &after), state);
        assert_eq!(all(&db), correct);
        let empty = rebind(&db, target, &after, &before);
        assert_eq!(
            empty.scans.as_ref().unwrap().bytes,
            completed.scans.as_ref().unwrap().bytes
        );
        assert_eq!(logical_drain(&db, 1), vec![0; selected as usize]);
        db.validate_gc().unwrap();
    }
}

#[test]
fn pending_and_renewal_repair_invalidate_only_the_changed_scope_checkpoint() {
    for terminal in [false, true] {
        let temp = Temp::new();
        let (db, _) = setup(&temp.0);
        let trie = tree(92);
        store(&db, &trie);
        let before = roots(trie.root_hash());
        let target = Hash256([45; 32]);
        let other = Hash256([46; 32]);
        start(
            &db,
            &[(target, before.clone()), (other, roots(None))],
            accounts(),
        );
        physical_drain(&db);
        let work = db.gc_scan_work().unwrap().unwrap();
        assert_eq!(work.key, scope_key(work.epoch, target, 0));
        let page = db
            .gc_logical_page(
                &work,
                Limits {
                    rows: if terminal { 100 } else { 17 },
                    ..Default::default()
                },
                100,
                false,
                || Ok(()),
            )
            .unwrap();
        assert!(!page.finished);
        let observed = db.gc_scan_work().unwrap().unwrap();
        assert_eq!(observed.renewal(), terminal);
        let checkpoint = db.db.get(repo::GC_SCAN_CURSOR).unwrap().unwrap();
        let unrelated = rebind(&db, other, &roots(None), &before);
        assert_eq!(
            db.db.get(repo::GC_SCAN_CURSOR).unwrap().unwrap(),
            checkpoint
        );
        assert_eq!(unrelated.scans.as_ref().unwrap().pending, 2);
        let changed = rebind(&db, target, &before, &roots(None));
        assert!(db.db.get(repo::GC_SCAN_CURSOR).unwrap().is_none());
        assert_eq!(changed.scans.as_ref().unwrap().pending, 2);
        assert_eq!(changed.scans.as_ref().unwrap().visits, page.visited as u64);
        assert_eq!(changed.scans.as_ref().unwrap().completed_wave, 0);
        let before_stale = all(&db);
        let stale = db
            .gc_logical_page(&observed, Limits::default(), 100, true, || Ok(()))
            .unwrap();
        assert!(stale.finished && stale.visited == 0);
        assert_eq!(all(&db), before_stale);
        assert_eq!(
            disposition(&db, &changed, target, 0).disposition,
            Disposition::Pending
        );
        logical_drain(&db, 17);
        assert_eq!(
            db.gc_state().unwrap().scans.unwrap().visits,
            page.visited as u64 + 100
        );
        db.validate_gc().unwrap();
    }
}

#[test]
fn repaired_content_pending_preempts_a_sweep_cursor_that_already_passed_it() {
    let temp = Temp::new();
    let (db, _) = setup(&temp.0);
    assert!(db.begin_gc(accounts()).unwrap());
    // Drive the actual collector to Sweep and stop before its first deletion.
    for _ in 0..2048 {
        if db.gc_state().unwrap().phase == Phase::Sweep {
            break;
        }
        db.gc_step(Limits {
            rows: 1,
            ..Default::default()
        })
        .unwrap();
    }
    assert_eq!(db.gc_state().unwrap().phase, Phase::Sweep);
    let trie = tree(93);
    let contents: repo::Writes = trie
        .store()
        .nodes()
        .iter()
        .map(|(hash, raw)| (repo::key(repo::NODES, hash.0), Some(raw.clone())))
        .collect();
    let changed = {
        let writer = db.writer.lock().unwrap();
        let view = db.view_locked(&writer).unwrap();
        let prior = view.retention().unwrap();
        let mut passed = prior.clone();
        passed.cursor = repo::key(repo::NODES, [255; 32]);
        db.write_logical(
            &prior,
            &passed,
            view.status(),
            BTreeMap::new(),
            Limits::default(),
            || Ok(()),
        )
        .unwrap();
        let (next, extra) = db
            .repair_gc(
                &passed,
                Hash256([47; 32]),
                &roots(None),
                &roots(trie.root_hash()),
                &contents,
                Limits::default().bytes,
            )
            .unwrap();
        assert!(next.pending > 0);
        assert_eq!(next.cursor, passed.cursor);
        assert_eq!(next.nodes, passed.nodes);
        let mut writes = contents.clone();
        writes.extend(extra);
        db.write_logical(
            &passed,
            &next,
            view.status(),
            writes,
            Limits::default(),
            || Ok(()),
        )
        .unwrap();
        next
    };
    let first = db
        .gc_step(Limits {
            rows: 1,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(first.phase, Phase::Sweep);
    assert_eq!(first.cursor, changed.cursor);
    assert_eq!(first.nodes, changed.nodes + 1);
    assert_eq!(first.removed, changed.removed);
    // Re-staging completed content must not turn its mark back into pending.
    let complete_hash = db
        .db
        .iterator(IteratorMode::From(&[repo::GC_MARKS], Direction::Forward))
        .map(Result::unwrap)
        .find(|(key, raw)| {
            key.first() == Some(&repo::GC_MARKS)
                && raw.as_ref() == [1]
                && contents.contains_key(&repo::key(repo::NODES, &key[1..]))
        })
        .map(|(key, _)| Hash256::try_from(&key[1..]).unwrap())
        .unwrap();
    let content = [(
        repo::key(repo::NODES, complete_hash.0),
        contents[&repo::key(repo::NODES, complete_hash.0)].clone(),
    )]
    .into();
    let (same, _) = db
        .repair_gc(
            &first,
            Hash256([47; 32]),
            &roots(None),
            &roots(None),
            &content,
            Limits::default().bytes,
        )
        .unwrap();
    assert_eq!(same.pending, first.pending);
    let end = drain(&db);
    assert_eq!(end.phase, Phase::Complete);
    for (key, raw) in &contents {
        assert_eq!(db.db.get(key).unwrap().as_ref(), raw.as_ref());
    }
    let view = db.view().unwrap();
    let page = Cursor::new([trie.root_hash().unwrap()], CursorLimits::default())
        .unwrap()
        .page(
            view.source(),
            PageLimits {
                nodes: 128,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(page.nodes.len(), 101);
    db.validate_gc().unwrap();
}

#[test]
fn repair_preserves_discovery_retirement_and_cancelled_cleanup_dispositions() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    let target = Hash256([48; 32]);
    start(&db, &[(target, roots(None))], accounts());
    drain(&db);
    assert!(db.begin_gc(accounts()).unwrap());
    let before = db.gc_state().unwrap();
    assert!(before.scans.as_ref().unwrap().retiring.is_some());
    let state = {
        let writer = db.writer.lock().unwrap();
        let view = db.view_locked(&writer).unwrap();
        let mut next = before.clone();
        next.scans.as_mut().unwrap().discovery = Some(vec![]);
        db.write_logical(
            &before,
            &next,
            view.status(),
            BTreeMap::new(),
            Limits::default(),
            || Ok(()),
        )
        .unwrap();
        next
    };
    let old_rows = db
        .view()
        .unwrap()
        .source()
        .prefix(&prefix(repo::GC_SCOPES, before.epoch - 1), 32)
        .unwrap();
    let unchanged = rebind(&db, target, &roots(None), &roots(Some(Hash256([88; 32]))));
    assert_eq!(
        unchanged, state,
        "retiring scope is not current work and discovery is not abandoned"
    );
    assert_eq!(
        db.view()
            .unwrap()
            .source()
            .prefix(&prefix(repo::GC_SCOPES, before.epoch - 1), 32)
            .unwrap(),
        old_rows
    );
    assert!(
        matches!(db.gc_step(Limits::default()), Ok(_)),
        "retirement cleanup can progress first"
    );
    assert!(matches!(
        db.gc_step(Limits::default()),
        Err(Error::GcActive)
    ));
    // A separately acknowledged disabled restart leaves discovery abandoned;
    // rebinding may not turn draining its admitted scopes into completion.
    {
        let writer = db.writer.lock().unwrap();
        let view = db.view_locked(&writer).unwrap();
        let prior = view.retention().unwrap();
        let mut next = prior.clone();
        next.scans.as_mut().unwrap().discovery = None;
        next.scans.as_mut().unwrap().discovery_abandoned = true;
        db.write_logical(
            &prior,
            &next,
            view.status(),
            BTreeMap::new(),
            Limits::default(),
            || Ok(()),
        )
        .unwrap();
    }
    physical_drain(&db);
    let abandoned = rebind(&db, blocks[4].0, &blocks[4].1, &roots(None));
    assert!(abandoned.scans.as_ref().unwrap().discovery_abandoned);
    let reader = db.gc_events();
    let cursor = reader.cursor();
    logical_drain(&db, 1);
    let drained = db.gc_state().unwrap();
    assert_eq!(drained.scans.as_ref().unwrap().completed_wave, 0);
    assert!(reader.after(&cursor, 4).unwrap().records.is_empty());
    db.cancel_gc().unwrap();
    let cancelled = all(&db);
    let prior = db.gc_state().unwrap();
    assert_eq!(
        rebind(
            &db,
            blocks[4].0,
            &roots(None),
            &roots(Some(Hash256([89; 32])))
        ),
        prior
    );
    assert_eq!(all(&db), cancelled);
    drain(&db);
    db.validate_gc().unwrap();
}

#[test]
fn repair_scope_precondition_and_augmentation_budget_errors_leave_storage_unchanged() {
    let temp = Temp::new();
    let (db, _) = setup(&temp.0);
    let target = Hash256([49; 32]);
    start(&db, &[(target, roots(None))], accounts());
    drain(&db);
    let state = db.gc_state().unwrap();
    let baseline = all(&db);
    let run = |before, after, cap| {
        db.repair_gc(&state, target, &before, &after, &repo::Writes::new(), cap)
    };
    assert!(matches!(
        run(
            roots(Some(Hash256([91; 32]))),
            roots(Some(Hash256([92; 32]))),
            10000
        ),
        Err(Error::Corrupt("GC repair unrelated root"))
    ));
    assert!(matches!(
        run(roots(None), roots(Some(Hash256([92; 32]))), 1),
        Err(Error::ResourceLimit)
    ));
    assert_eq!(all(&db), baseline);
    db.db
        .put(pending_key(&scope_key(state.epoch, target, 0)), [])
        .unwrap();
    let malformed = all(&db);
    assert!(matches!(
        run(roots(None), roots(Some(Hash256([92; 32]))), 10000),
        Err(Error::Corrupt("GC repair pending binding"))
    ));
    assert_eq!(all(&db), malformed);
}

#[test]
fn changed_marked_root_with_unresolved_physical_work_is_refused_without_cancelling_collection() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    let target = Hash256([50; 32]);
    let before = blocks[4].1.clone();
    start(&db, &[(target, before.clone())], accounts());
    let state = db.gc_state().unwrap();
    assert!(state.active() && state.pending > 0);
    let old_root = before.state.accounts.unwrap();
    let old_key = repo::key(repo::NODES, old_root.0);
    let old_bytes = db.db.get(&old_key).unwrap().unwrap();
    db.db.delete(&old_key).unwrap();
    let baseline = all(&db);
    assert!(matches!(
        db.repair_gc(
            &state,
            target,
            &before,
            &roots(None),
            &repo::Writes::new(),
            Limits::default().bytes,
        ),
        Err(Error::GcActive)
    ));
    assert_eq!(all(&db), baseline);
    assert_eq!(db.gc_state().unwrap(), state);
    db.db.put(old_key, old_bytes).unwrap();
    // Keeping the old roots in the validated replacement closure needs no
    // ownership transfer; ordinary node restoration remains supported.
    let (same, writes) = db
        .repair_gc(
            &state,
            target,
            &before,
            &before,
            &repo::Writes::new(),
            Limits::default().bytes,
        )
        .unwrap();
    assert_eq!(same, state);
    assert!(writes.is_empty());
    physical_drain(&db);
    let changed = rebind(&db, target, &before, &roots(None));
    assert_eq!(changed.phase, Phase::Roots);
    assert_eq!(changed.scans.as_ref().unwrap().pending, 1);
    assert_eq!(changed.floors, state.floors);
}
