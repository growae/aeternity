use super::*;
use crate::gc::tests::{Temp, all, expected, identity, node_set, setup};
use ae_chain::repository::retention::Tree;
use ae_trie::{Nibbles, Trie, Value};
use std::{
    sync::Condvar,
    time::{Duration, Instant},
};
mod repair;

fn accounts() -> Selection {
    Selection::new(&[Tree::Accounts]).unwrap()
}
fn roots(root: Option<Hash256>) -> repo::Roots {
    repo::Roots {
        state: ae_state::StateRoots {
            accounts: root,
            ..Default::default()
        },
        names: None,
        oracles: None,
    }
}
fn tree(count: u16) -> Trie {
    let mut trie = Trie::default();
    for i in 0..count {
        let mut value = vec![0; 64];
        value[..2].copy_from_slice(&i.to_be_bytes());
        trie.put(&Nibbles::from_bytes(&i.to_be_bytes()), Value::Bytes(value))
            .unwrap();
    }
    trie
}
fn store(db: &Database, trie: &Trie) {
    let _writer = db.writer.lock().unwrap();
    for (hash, bytes) in trie.store().nodes() {
        db.db.put(repo::key(repo::NODES, hash.0), bytes).unwrap();
    }
}
// Accepted synthetic local roots, not consensus-valid block outputs. Traversal,
// page IO, encoding, marks and acknowledgements use the actual storage code.
fn start(db: &Database, blocks: &[(Hash256, repo::Roots)], selection: Selection) -> State {
    if db.gc_state().unwrap().epoch == 0 {
        assert!(db.begin_gc(selection).unwrap());
    }
    let writer = db.writer.lock().unwrap();
    let view = db.view_locked(&writer).unwrap();
    let prior = view.retention().unwrap();
    let mut next = prior.clone();
    next.scans = Some(Scans::new(selection));
    let mut writes = BTreeMap::new();
    for (block, roots) in blocks {
        seed(&db.db, &mut next, &mut writes, *block, roots).unwrap();
    }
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
fn drain(db: &Database) -> State {
    for _ in 0..2048 {
        let state = db
            .gc_step(Limits {
                rows: 7,
                ..Default::default()
            })
            .unwrap();
        if !state.has_work() {
            return state;
        }
    }
    panic!("bounded GC fixture did not drain");
}
fn logical_drain(db: &Database, rows: usize) -> Vec<usize> {
    let mut counts = vec![];
    let mut remaining = 100;
    for _ in 0..512 {
        let Some(work) = db.gc_scan_work().unwrap() else {
            return counts;
        };
        let page = db
            .gc_logical_page(
                &work,
                Limits {
                    rows,
                    ..Default::default()
                },
                remaining,
                work.renewal(),
                || Ok(()),
            )
            .unwrap();
        counts.push(page.visited);
        remaining -= page.visited;
        if remaining == 0 || page.finished {
            remaining = 100;
        }
    }
    panic!("bounded logical fixture did not drain");
}
fn count_prefix(db: &Database, tag: u8, epoch: u64) -> usize {
    db.view()
        .unwrap()
        .source()
        .prefix(&prefix(tag, epoch), 1024)
        .unwrap()
        .len()
}

#[test]
fn repeated_children_and_distinct_scopes_are_real_visits_not_unique_marks() {
    let temp = Temp::new();
    let (db, _) = setup(&temp.0);
    let mut trie = Trie::default();
    for nibble in [0, 1] {
        trie.put(
            &Nibbles::new(vec![nibble]).unwrap(),
            Value::Bytes(vec![7; 64]),
        )
        .unwrap();
    }
    store(&db, &trie);
    let root = trie.root_hash().unwrap();
    let view = db.view().unwrap();
    let page = Cursor::new([root], CursorLimits::default())
        .unwrap()
        .page(view.source(), PageLimits::default())
        .unwrap();
    let hashes: Vec<_> = page.nodes.iter().map(|n| n.hash).collect();
    assert_eq!(hashes.len(), 3);
    assert_eq!(hashes[1], hashes[2]);
    assert_ne!(hashes[0], hashes[1]);
    drop(view);
    let mut shared = roots(Some(root));
    shared.state.calls = Some(root);
    let selection = Selection::new(&[Tree::Accounts, Tree::Calls]).unwrap();
    start(
        &db,
        &[
            (Hash256([1; 32]), shared.clone()),
            (Hash256([2; 32]), shared),
        ],
        selection,
    );
    assert_eq!(logical_drain(&db, 1), vec![1; 12]);
    let state = db.gc_state().unwrap();
    let scans = state.scans.as_ref().unwrap();
    assert_eq!((scans.rows, scans.pending, scans.visits), (4, 0, 12));
    assert_eq!(state.nodes, 2, "only protective marks deduplicate");
    assert_eq!(count_prefix(&db, repo::GC_SCOPES, state.epoch), 4);
    assert!(db.db.get(repo::GC_SCAN_CURSOR).unwrap().is_none());
}

#[test]
fn actual_cursor_boundaries_preserve_terminal_renewal_and_empty_work() {
    // Finite constructed Rust tries. Native differential acceptance also needs
    // the separately prepared original-code capture.
    for (entries, visits) in [(0, 0), (91, 99), (92, 100), (93, 101)] {
        let temp = Temp::new();
        let (db, _) = setup(&temp.0);
        let trie = tree(entries);
        store(&db, &trie);
        start(
            &db,
            &[(Hash256([3; 32]), roots(trie.root_hash()))],
            accounts(),
        );
        let reader = db.gc_events();
        let cursor = reader.cursor();
        let first = db.gc_scan_work().unwrap().unwrap();
        assert_eq!(first.needs_permit(), visits != 0);
        let page = db
            .gc_logical_page(&first, Limits::default(), 100, false, || Ok(()))
            .unwrap();
        assert_eq!(page.visited, visits.min(100));
        if visits == 100 {
            assert!(!page.finished);
            assert_eq!(page.state.scans.as_ref().unwrap().pending, 1);
            assert!(reader.after(&cursor, 16).unwrap().records.is_empty());
            let pending = db.gc_scan_work().unwrap().unwrap();
            assert!(pending.renewal());
            let before = all(&db);
            assert!(
                db.gc_logical_page(&pending, Limits::default(), 100, false, || Ok(()))
                    .is_err()
            );
            assert_eq!(all(&db), before);
            let renewed = db
                .gc_logical_page(&pending, Limits::default(), 100, true, || Ok(()))
                .unwrap();
            assert!(renewed.finished);
            assert_eq!(renewed.visited, 0);
        } else if visits == 101 {
            assert!(!page.finished);
            let last = db.gc_scan_work().unwrap().unwrap();
            assert!(!last.renewal());
            let page = db
                .gc_logical_page(&last, Limits::default(), 100, false, || Ok(()))
                .unwrap();
            assert!(page.finished);
            assert_eq!(page.visited, 1);
        } else {
            assert!(page.finished);
        }
        assert_eq!(db.gc_state().unwrap().scans.unwrap().visits, visits as u64);
        let events = reader.after(&cursor, 16).unwrap().records;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, events::Kind::ScansComplete);
        assert!(db.gc_scan_work().unwrap().is_none());
    }
}

#[test]
fn logical_checkpoint_reopens_and_uncertain_ack_reloads_actual_progress() {
    for failure in [1, 2] {
        let temp = Temp::new();
        let (db, _) = setup(&temp.0);
        let trie = tree(93);
        store(&db, &trie);
        start(
            &db,
            &[(Hash256([4; 32]), roots(trie.root_hash()))],
            accounts(),
        );
        let work = db.gc_scan_work().unwrap().unwrap();
        db.gc_write_failure.store(failure, Ordering::Relaxed);
        assert!(
            db.gc_logical_page(
                &work,
                Limits {
                    rows: 17,
                    ..Default::default()
                },
                100,
                false,
                || Ok(())
            )
            .is_err()
        );
        assert_eq!(
            db.gc_state().unwrap().scans.as_ref().unwrap().visits,
            if failure == 1 { 0 } else { 17 }
        );
        assert_eq!(
            db.gc_events().info().failure,
            Some(events::Failure::UncertainWrite)
        );
        drop(db);
        let db = Database::open(&temp.0, identity()).unwrap();
        let pending = db.gc_scan_work().unwrap().unwrap();
        assert_eq!(pending == work, failure == 1);
        logical_drain(&db, 13);
        let scans = db.gc_state().unwrap().scans.unwrap();
        assert_eq!(scans.visits, 101);
        assert_eq!(scans.pending, 0);
        assert_eq!(scans.completed_wave, 1);
    }
}

#[test]
fn logical_marks_keep_existing_pruning_and_v1_manual_epoch_unchanged() {
    for v2 in [false, true] {
        let temp = Temp::new();
        let (db, blocks) = setup(&temp.0);
        let pinned = db.view().unwrap();
        let before = node_set(&db);
        if v2 {
            start(
                &db,
                &[(blocks[4].0, blocks[4].1.clone())],
                Selection::default(),
            );
        } else {
            assert!(db.begin_gc(Selection::default()).unwrap());
        }
        let state = db.gc_state().unwrap();
        let required = expected(&db, &blocks, &state);
        let complete = drain(&db);
        assert_eq!(complete.phase, Phase::Complete);
        assert_eq!(node_set(&db), required);
        assert_eq!(complete.nodes as usize, required.len());
        assert_eq!(complete.removed as usize, before.len() - required.len());
        assert_eq!(complete.scans.is_some(), v2);
        for hash in before {
            assert!(pinned.source().node(&hash).unwrap().is_some());
        }
        assert!(db.db.get(repo::GC_SCAN_CURSOR).unwrap().is_none());
        db.validate_gc().unwrap();
    }
}

#[test]
fn retirement_is_paged_and_never_deletes_current_or_allows_a_third_epoch() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    start(
        &db,
        &[(blocks[4].0, blocks[4].1.clone())],
        Selection::default(),
    );
    drain(&db);
    let old = db.gc_state().unwrap();
    let old_count = old.scans.as_ref().unwrap().rows;
    assert!(db.begin_gc(Selection::default()).unwrap());
    let next = db.gc_state().unwrap();
    assert_eq!(next.epoch, old.epoch + 1);
    assert_eq!(
        count_prefix(&db, repo::GC_SCOPES, old.epoch) as u64,
        old_count
    );
    let current = db
        .view()
        .unwrap()
        .source()
        .prefix(&prefix(repo::GC_SCOPES, next.epoch), 64)
        .unwrap();
    assert!(matches!(
        db.begin_gc(Selection::default()),
        Err(Error::GcActive)
    ));
    let before = all(&db);
    assert!(matches!(
        db.gc_cleanup_page(Limits { rows: 1, bytes: 1 }, || Ok(())),
        Err(Error::ResourceLimit)
    ));
    assert_eq!(all(&db), before);
    for i in 0..old_count {
        let page = db
            .gc_cleanup_page(
                Limits {
                    rows: 1,
                    ..Default::default()
                },
                || Ok(()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            count_prefix(&db, repo::GC_SCOPES, old.epoch) as u64,
            old_count - i - 1
        );
        assert_eq!(
            db.view()
                .unwrap()
                .source()
                .prefix(&prefix(repo::GC_SCOPES, next.epoch), 64)
                .unwrap(),
            current
        );
        assert_eq!(page.epoch, next.epoch);
        assert_eq!(page.scans.unwrap().retiring.is_none(), i + 1 == old_count);
    }
    drain(&db);
    db.validate_gc().unwrap();
}

#[test]
fn cancellation_with_retiree_reopens_and_cleans_without_success_events() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    start(
        &db,
        &[(blocks[4].0, blocks[4].1.clone())],
        Selection::default(),
    );
    drain(&db);
    assert!(db.begin_gc(Selection::default()).unwrap());
    let before = db.gc_state().unwrap();
    let reader = db.gc_events();
    let cursor = reader.cursor();
    let cancelled = db.cancel_gc().unwrap();
    assert_eq!(cancelled.phase, Phase::Cancelled);
    assert!(cancelled.has_work());
    assert_eq!(cancelled.floors, before.floors);
    assert_eq!(
        cancelled.scans.as_ref().unwrap().rows,
        before.scans.as_ref().unwrap().rows
    );
    assert_eq!(db.cancel_gc().unwrap(), cancelled);
    assert_eq!(reader.after(&cursor, 16).unwrap().records.len(), 1);
    assert_eq!(
        reader.after(&cursor, 16).unwrap().records[0].kind,
        events::Kind::Cancelled
    );
    drop(reader);
    drop(db);
    let db = Database::open(&temp.0, identity()).unwrap();
    let current = db.gc_state().unwrap().epoch;
    db.gc_write_failure.store(2, Ordering::Relaxed);
    assert!(
        db.gc_cleanup_page(
            Limits {
                rows: 1,
                ..Default::default()
            },
            || Ok(())
        )
        .is_err()
    );
    assert_eq!(count_prefix(&db, repo::GC_SCOPES, current - 1), 7);
    drop(db);
    let db = Database::open(&temp.0, identity()).unwrap();
    let reader = db.gc_events();
    let cursor = reader.cursor();
    let end = drain(&db);
    assert_eq!(end.phase, Phase::Cancelled);
    assert_eq!(end.floors, before.floors);
    assert_eq!(end.scans.as_ref().unwrap().rows, 0);
    assert!(end.scans.as_ref().unwrap().retiring.is_none());
    assert!(reader.after(&cursor, 16).unwrap().records.is_empty());
    db.validate_gc().unwrap();
    assert!(db.begin_gc(Selection::default()).unwrap());
}

#[test]
fn page_refusal_or_stale_observation_cannot_consume_a_cursor() {
    let temp = Temp::new();
    let (db, _) = setup(&temp.0);
    let trie = tree(93);
    store(&db, &trie);
    start(
        &db,
        &[(Hash256([5; 32]), roots(trie.root_hash()))],
        accounts(),
    );
    let work = db.gc_scan_work().unwrap().unwrap();
    let before = all(&db);
    assert!(matches!(
        db.gc_logical_page(&work, Limits { rows: 1, bytes: 1 }, 100, false, || Ok(())),
        Err(Error::Trie(ae_trie::Error::ResourceLimit))
    ));
    assert_eq!(all(&db), before);
    assert!(
        db.gc_logical_page(&work, Limits::default(), 100, false, || Err(
            Error::ResourceLimit
        ))
        .is_err()
    );
    assert_eq!(all(&db), before);
    let first = db
        .gc_logical_page(
            &work,
            Limits {
                rows: 1,
                ..Default::default()
            },
            100,
            false,
            || Ok(()),
        )
        .unwrap();
    assert_eq!(first.visited, 1);
    let committed = all(&db);
    let stale = db
        .gc_logical_page(&work, Limits::default(), 100, false, || {
            panic!("stale work wrote")
        })
        .unwrap();
    assert!(stale.finished);
    assert_eq!(stale.visited, 0);
    assert_eq!(all(&db), committed);
}

#[test]
fn sibling_predicate_distinguishes_actual_unchanged_tip_from_same_height_reorg() {
    with_ledger(actual_committed_siblings_keep_captured_roots_through_rollback);
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    let state = start(&db, &[(blocks[4].0, blocks[4].1.clone())], accounts());
    let hash = blocks[6].0;
    let selected = blocks[4].0;
    let block = ae_chain::publication::BlockInfo {
        hash,
        kind: ae_chain::publication::Kind::Key,
        previous: blocks[3].0,
        height: state.height,
    };
    let change = repo::Change {
        revision: 9,
        inserted: Some(hash),
        removed: vec![],
        discarded: vec![],
        old_tip: Some(selected),
        new_tip: selected,
        ancestor: Some(selected),
        detached: vec![],
        attached: vec![],
        requeue: vec![],
        confirm: vec![],
    };
    assert!(sibling(&state, block, &change, true));
    assert!(!sibling(&state, block, &change, false));
    for mode in 0..5 {
        let mut candidate = block;
        let mut event = change.clone();
        let mut epoch = state.clone();
        match mode {
            0 => event.new_tip = hash,
            1 => event.inserted = None,
            2 => candidate.kind = ae_chain::publication::Kind::Micro,
            3 => candidate.height -= 1,
            4 => epoch.phase = Phase::Cancelled,
            _ => unreachable!(),
        }
        assert!(!sibling(&epoch, candidate, &event, true));
    }
    // Inserted sibling identity owns rows; duplicate notifications cannot add it twice.
    let writer = db.writer.lock().unwrap();
    let view = db.view_locked(&writer).unwrap();
    let prior = view.retention().unwrap();
    let mut next = prior.clone();
    let mut writes = BTreeMap::new();
    seed(&db.db, &mut next, &mut writes, hash, &blocks[6].1).unwrap();
    seed(&db.db, &mut next, &mut writes, hash, &blocks[6].1).unwrap();
    assert_eq!(next.scans.as_ref().unwrap().rows, 2);
    assert!(writes.contains_key(&scope_key(next.epoch, hash, 0)));
    db.write_logical(
        &prior,
        &next,
        view.status(),
        writes,
        Limits::default(),
        || Ok(()),
    )
    .unwrap();
}

// A finite local OnDemand chain drives actual ledger Updates and the production
// gc_barrier. It does not claim historical PoW/fork fixture equivalence.
type Candidate<'a> = dyn Fn(Hash256, u64) -> ae_chain::block::Block + 'a;
type Prepare<'a> = dyn Fn(&ae_chain::block::Block) -> Option<Update> + 'a;
fn with_ledger(run: impl FnOnce(Arc<Database>, &Candidate<'_>, &Prepare<'_>)) {
    use ae_chain::{
        block::Block,
        key,
        repository::{ledger, pow},
    };
    use ae_codec::headers::Header;
    use ae_execution::transactions;
    use ae_protocol::{ConsensusAlgorithm, NetworkProfile};
    use ae_state::{
        Trees,
        accounts::Account,
        genesis::{self, Network},
    };
    use ae_types::AccountPublicKey;

    let temp = Temp::new();
    let network = NetworkProfile::custom(
        b"gc_actual_sibling".to_vec(),
        NetworkProfile::uat().activations().to_vec(),
    )
    .unwrap();
    let mut trees: Trees = Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    trees
        .accounts
        .enter(&Account::new(AccountPublicKey([7; 32]), 1_000_000.into()))
        .unwrap();
    let Header::Key(mut genesis) = genesis::header(Network::Uat).unwrap() else {
        panic!()
    };
    genesis.common.state_hash = trees.roots().hash().0;
    genesis.target = ae_consensus::on_demand::TAG;
    let genesis_hash = Header::Key(genesis.clone()).hash().unwrap();
    let identity = Identity::for_algorithm(
        &network,
        genesis_hash,
        Hash256::ZERO,
        ConsensusAlgorithm::OnDemand,
    );
    let db = Arc::new(Database::open(&temp.0, identity.clone()).unwrap());
    db.commit(
        ledger::bootstrap(
            &db.view().unwrap(),
            &network,
            &genesis,
            &trees,
            Default::default(),
        )
        .unwrap(),
    )
    .unwrap();
    let rules = key::Rules::new(
        ae_chain::admission::PowRules {
            edge_bits: Default::default(),
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        genesis_hash,
    );
    let execution = transactions::Config::primitives(&network);
    let candidate = |parent, time| {
        let view = db.view().unwrap();
        let prepared = pow::key::prepare(
            &view,
            &identity,
            &execution,
            &rules,
            pow::key::Input {
                parent,
                production: key::candidate::Input {
                    miner: AccountPublicKey([8; 32]),
                    beneficiary: AccountPublicKey([9; 32]),
                    calculation_time: time,
                    release_info: 0,
                },
            },
            Default::default(),
        )
        .unwrap();
        let mut header = prepared.finish(time).unwrap();
        ae_consensus::on_demand::seal(&mut header);
        Block::Key(header)
    };
    let prepare = |block: &Block| {
        ledger::prepare(
            &db.view().unwrap(),
            block,
            &execution,
            &rules,
            Default::default(),
        )
        .ok()
    };
    run(db.clone(), &candidate, &prepare);
}

fn actual_committed_siblings_keep_captured_roots_through_rollback(
    db: Arc<Database>,
    candidate: &Candidate<'_>,
    prepare: &Prepare<'_>,
) {
    let genesis_hash = db.view().unwrap().status().tip.unwrap();
    let insert = |block: &ae_chain::block::Block| db.commit(prepare(block).unwrap()).unwrap();
    let first = candidate(genesis_hash, 10_000);
    let first_hash = first.hash().unwrap();
    insert(&first);
    let selected = candidate(first_hash, 20_000);
    let selected_hash = selected.hash().unwrap();
    insert(&selected);
    let selected_roots = db
        .view()
        .unwrap()
        .require_record(selected_hash)
        .unwrap()
        .roots;
    let state = start(&db, &[(selected_hash, selected_roots)], accounts());
    let (owner, trace) = worker(&db, true, 0);
    let (seen, timeout) = trace
        .1
        .wait_timeout_while(trace.0.lock().unwrap(), Duration::from_secs(10), |t| {
            t.asks.is_empty()
        })
        .unwrap();
    assert!(!timeout.timed_out());
    assert_eq!(seen.asks.len(), 1);
    drop(seen);

    let sibling = candidate(first_hash, 20_001);
    let sibling_hash = sibling.hash().unwrap();
    let commit = insert(&sibling);
    assert_eq!(commit.change().inserted, Some(sibling_hash));
    assert_eq!(commit.change().old_tip, Some(commit.change().new_tip));
    assert_eq!(commit.change().new_tip, selected_hash);
    assert_eq!(db.gc_state().unwrap().scans.unwrap().rows, 2);
    let captured = db
        .db
        .get(scope_key(state.epoch, sibling_hash, 0))
        .unwrap()
        .unwrap();
    assert!(prepare(&sibling).is_none());
    assert_eq!(db.gc_state().unwrap().scans.unwrap().rows, 2);

    assert!(owner.set_enabled(false));
    let disabled = candidate(first_hash, 20_002);
    let disabled_hash = disabled.hash().unwrap();
    let commit = insert(&disabled);
    assert_eq!(commit.change().old_tip, Some(commit.change().new_tip));
    assert!(
        db.db
            .get(scope_key(state.epoch, disabled_hash, 0))
            .unwrap()
            .is_none()
    );
    assert_eq!(db.gc_state().unwrap().scans.unwrap().rows, 2);
    assert!(!owner.set_enabled(true));
    assert_eq!(
        db.gc_state().unwrap().scans.unwrap().rows,
        2,
        "reenable does not backfill"
    );
    let later = candidate(first_hash, 20_003);
    let later_hash = later.hash().unwrap();
    insert(&later);
    assert_eq!(db.gc_state().unwrap().scans.unwrap().rows, 3);

    // An acknowledged key rollback removes sibling block records but not their
    // accepted captured roots. A selected continuation adds no same-height scope.
    db.rollback(
        repo::rollback::Target::Key(selected_hash),
        Default::default(),
    )
    .unwrap();
    assert!(db.view().unwrap().block(sibling_hash).unwrap().is_none());
    assert_eq!(
        db.db
            .get(scope_key(state.epoch, sibling_hash, 0))
            .unwrap()
            .unwrap(),
        captured
    );
    let replacement = candidate(selected_hash, 30_000);
    let replacement_hash = replacement.hash().unwrap();
    let commit = insert(&replacement);
    assert_ne!(commit.change().old_tip, Some(commit.change().new_tip));
    assert_eq!(commit.change().new_tip, replacement_hash);
    assert!(
        db.db
            .get(scope_key(state.epoch, replacement_hash, 0))
            .unwrap()
            .is_none()
    );
    assert_eq!(db.gc_state().unwrap().scans.unwrap().rows, 3);
    trace.0.lock().unwrap().allow = 1024;
    trace.1.notify_all();
    let done = wait(&owner, |i| !i.state.has_work());
    assert!(!owner.shutdown().unwrap().running);
    assert_eq!(done.state.scans.as_ref().unwrap().rows, 3);
    assert_eq!(done.state.scans.as_ref().unwrap().pending, 0);
    assert_eq!(done.state.scans.as_ref().unwrap().completed_wave, 1);
    for hash in [selected_hash, sibling_hash, later_hash] {
        let raw = db.db.get(scope_key(state.epoch, hash, 0)).unwrap().unwrap();
        assert_eq!(Scope::decode(&raw).unwrap().disposition, Disposition::Done);
    }
    db.validate_gc().unwrap();
    db.view().unwrap().verify_tip().unwrap();
    let seen = trace.0.lock().unwrap();
    assert_eq!(seen.asks.len(), seen.releases.len());
}

#[derive(Clone, Debug)]
struct Point {
    visits: u64,
    pending: u64,
}
#[derive(Default)]
struct Trace {
    allow: usize,
    asks: Vec<Point>,
    releases: Vec<Point>,
    cancelled: bool,
}
struct Gate {
    db: Arc<Database>,
    trace: Arc<(Mutex<Trace>, Condvar)>,
}
impl std::fmt::Debug for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogicalScanGate").finish_non_exhaustive()
    }
}
fn point(db: &Database) -> Point {
    assert!(
        db.writer.try_lock().is_ok(),
        "raw gate retained database writer"
    );
    let state = db.gc_state().unwrap();
    let scans = state.scans.unwrap();
    Point {
        visits: scans.visits,
        pending: scans.pending,
    }
}
struct Permit {
    db: Arc<Database>,
    trace: Arc<(Mutex<Trace>, Condvar)>,
}
impl Drop for Permit {
    fn drop(&mut self) {
        let point = point(&self.db);
        self.trace.0.lock().unwrap().releases.push(point);
        self.trace.1.notify_all();
    }
}
impl worker::ScanAdmission for Gate {
    fn acquire(&self) -> Result<Option<Box<dyn worker::ScanPermit>>, Error> {
        let point = point(&self.db);
        let mut trace = self.trace.0.lock().unwrap();
        assert!(trace.asks.len() < 1024, "finite fixture admission bound");
        trace.asks.push(point);
        let ordinal = trace.asks.len();
        self.trace.1.notify_all();
        let (trace, timeout) = self
            .trace
            .1
            .wait_timeout_while(trace, Duration::from_secs(10), |t| {
                ordinal > t.allow && !t.cancelled
            })
            .unwrap();
        assert!(
            !timeout.timed_out(),
            "controlled gate was not released/cancelled"
        );
        if trace.cancelled {
            Ok(None)
        } else {
            Ok(Some(Box::new(Permit {
                db: self.db.clone(),
                trace: self.trace.clone(),
            })))
        }
    }
    fn cancel(&self) {
        self.trace.0.lock().unwrap().cancelled = true;
        self.trace.1.notify_all();
    }
}
fn worker(
    db: &Arc<Database>,
    enabled: bool,
    allow: usize,
) -> (worker::Worker, Arc<(Mutex<Trace>, Condvar)>) {
    let trace = Arc::new((
        Mutex::new(Trace {
            allow,
            ..Default::default()
        }),
        Condvar::new(),
    ));
    let owner = worker::Worker::spawn_with_scan_admission(
        db.clone(),
        Config {
            enabled,
            history: 50,
            ..Default::default()
        },
        Limits {
            rows: 17,
            ..Default::default()
        },
        Arc::new(Gate {
            db: db.clone(),
            trace: trace.clone(),
        }),
    )
    .unwrap();
    (owner, trace)
}
fn wait(owner: &worker::Worker, predicate: impl Fn(&worker::Info) -> bool) -> worker::Info {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut info = owner.info();
    while !predicate(&info) {
        assert!(
            Instant::now() < deadline,
            "GC owner did not settle: {info:?}"
        );
        info = owner.wait_for_change(info.version, Duration::from_millis(10));
    }
    info
}
#[test]
fn terminal_renewal_stop_and_reopen_keep_pending_until_fresh_lease_ack() {
    let temp = Temp::new();
    let (db, _) = setup(&temp.0);
    let db = Arc::new(db);
    let trie = tree(92);
    store(&db, &trie);
    start(
        &db,
        &[(Hash256([6; 32]), roots(trie.root_hash()))],
        accounts(),
    );
    let reader = db.gc_events();
    let cursor = reader.cursor();
    let (owner, trace) = worker(&db, false, 1);
    let (seen, timeout) = trace
        .1
        .wait_timeout_while(trace.0.lock().unwrap(), Duration::from_secs(10), |t| {
            t.asks.len() < 2
        })
        .unwrap();
    assert!(!timeout.timed_out());
    assert_eq!(seen.asks.len(), 2);
    assert_eq!(seen.asks[1].visits, 100);
    assert_eq!(seen.asks[1].pending, 1);
    assert_eq!(seen.releases.len(), 1);
    assert_eq!(seen.releases[0].visits, 100);
    assert_eq!(seen.releases[0].pending, 1);
    drop(seen);
    assert!(db.writer.try_lock().is_ok());
    let pending = db.gc_state().unwrap();
    assert!(db.gc_scan_work().unwrap().unwrap().renewal());
    assert!(reader.after(&cursor, 16).unwrap().records.is_empty());
    assert!(!owner.shutdown().unwrap().running);
    assert_eq!(db.gc_state().unwrap(), pending);
    assert!(trace.0.lock().unwrap().cancelled);
    drop(trace);
    drop(reader);
    assert_eq!(Arc::strong_count(&db), 1);
    drop(db);
    let db = Arc::new(Database::open(&temp.0, identity()).unwrap());
    let reader = db.gc_events();
    let cursor = reader.cursor();
    let (owner, trace) = worker(&db, false, 1024);
    let complete = wait(&owner, |i| !i.state.has_work());
    assert!(!owner.shutdown().unwrap().running);
    assert_eq!(complete.state.scans.as_ref().unwrap().visits, 100);
    let trace = trace.0.lock().unwrap();
    assert_eq!(trace.asks[0].visits, 100);
    assert_eq!(trace.asks[0].pending, 1);
    assert_eq!(trace.releases[0].visits, 100);
    assert_eq!(trace.releases[0].pending, 0);
    assert_eq!(trace.asks.len(), trace.releases.len());
    assert_eq!(
        reader
            .after(&cursor, 16)
            .unwrap()
            .records
            .iter()
            .filter(|r| r.kind == events::Kind::ScansComplete)
            .count(),
        1
    );
}

#[test]
fn enabled_startup_discovers_siblings_but_runtime_reenable_does_not() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    let db = Arc::new(db);
    start(&db, &[(blocks[4].0, blocks[4].1.clone())], accounts());
    drain(&db);
    let completed = db.gc_state().unwrap();
    // The existing admitted-header fixture does not install HEIGHTS; add its
    // exact two height4 key index rows, as real ledger admission does.
    for index in [4, 6] {
        let mut suffix = 4u64.to_be_bytes().to_vec();
        suffix.extend(blocks[index].0.0);
        db.db.put(repo::key(repo::HEIGHTS, suffix), []).unwrap();
    }
    let (owner, _) = worker(&db, false, 1024);
    wait(&owner, |i| i.version > 0);
    assert_eq!(db.gc_state().unwrap(), completed);
    assert!(!owner.set_enabled(true));
    wait(&owner, |i| i.enabled && i.version > 1);
    {
        let _writer = db.writer.lock().unwrap();
        assert!(!db.gc_admission_enabled(None));
    }
    assert_eq!(db.gc_state().unwrap(), completed);
    assert!(!owner.shutdown().unwrap().running);
    let reader = db.gc_events();
    let cursor = reader.cursor();
    let (owner, _) = worker(&db, true, 1024);
    let info = wait(&owner, |i| {
        i.state
            .scans
            .as_ref()
            .is_some_and(|s| s.rows == 2 && s.pending == 0 && s.discovery.is_none())
    });
    assert!(!owner.shutdown().unwrap().running);
    assert_eq!(info.state.epoch, completed.epoch);
    assert_eq!(info.state.phase, Phase::Complete);
    assert_eq!(info.state.floors, completed.floors);
    assert_eq!(info.state.scans.as_ref().unwrap().completed_wave, 2);
    assert_eq!(count_prefix(&db, repo::GC_SCOPES, completed.epoch), 2);
    assert_eq!(count_prefix(&db, repo::GC_MARKS, 0), 0);
    db.validate_gc().unwrap();
    let records = reader.after(&cursor, 16).unwrap().records;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].kind, events::Kind::ScansComplete);
    // Same-height records remain until the acknowledged next epoch, even after
    // physical completion and later logical waves.
    assert!(
        db.db
            .get(scope_key(completed.epoch, blocks[4].0, 0))
            .unwrap()
            .is_some()
    );
    assert!(
        db.db
            .get(scope_key(completed.epoch, blocks[6].0, 0))
            .unwrap()
            .is_some()
    );
}

#[test]
fn current_owner_latch_closes_before_replacement_and_stale_setter_cannot_follow() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    let db = Arc::new(db);
    start(&db, &[(blocks[4].0, blocks[4].1.clone())], accounts());
    drain(&db);
    let (old, _) = worker(&db, true, 1024);
    wait(&old, |i| i.version > 0 && !i.state.has_work());
    {
        let _writer = db.writer.lock().unwrap();
        assert!(db.gc_admission_enabled(None));
    }
    assert!(old.set_enabled(false));
    {
        let _writer = db.writer.lock().unwrap();
        assert!(!db.gc_admission_enabled(None));
    }
    assert!(!old.set_enabled(true));
    old.request_shutdown();
    wait(&old, |i| !i.running);
    {
        let _writer = db.writer.lock().unwrap();
        assert!(!db.gc_admission_enabled(None));
    }
    let (new, _) = worker(&db, true, 1024);
    wait(&new, |i| i.version > 0 && !i.state.has_work());
    assert!(old.set_enabled(false));
    assert!(new.info().enabled);
    {
        let _writer = db.writer.lock().unwrap();
        assert!(db.gc_admission_enabled(None));
    }
    assert!(!old.shutdown().unwrap().running);
    assert!(!new.shutdown().unwrap().running);
    {
        let _writer = db.writer.lock().unwrap();
        assert!(!db.gc_admission_enabled(None));
    }
    assert_eq!(Arc::strong_count(&db), 1);
}

#[test]
fn corrupt_epoch_cursor_binding_and_descriptor_roles_are_rejected_on_reopen() {
    for mode in 0..5 {
        let temp = Temp::new();
        let (db, blocks) = setup(&temp.0);
        let state = start(&db, &[(blocks[4].0, blocks[4].1.clone())], accounts());
        let key = scope_key(state.epoch, blocks[4].0, 0);
        match mode {
            0 => {
                db.db
                    .put(
                        scope_key(state.epoch + 9, blocks[4].0, 0),
                        Scope {
                            root: None,
                            disposition: Disposition::Done,
                        }
                        .encode(),
                    )
                    .unwrap();
            }
            1 => {
                db.db.put(repo::GC_SCAN_CURSOR, [1, 2, 3]).unwrap();
            }
            2 => {
                db.db.delete(pending_key(&key)).unwrap();
            }
            3 => {
                db.db
                    .put(
                        &key,
                        Scope {
                            root: blocks[4].1.state.accounts,
                            disposition: Disposition::Renewal,
                        }
                        .encode(),
                    )
                    .unwrap();
            }
            4 => {
                let cursor = Cursor::new(
                    [blocks[4].1.state.accounts.unwrap()],
                    CursorLimits::default(),
                )
                .unwrap();
                db.db
                    .put(
                        repo::GC_SCAN_CURSOR,
                        checkpoint(&key, Hash256([99; 32]), &cursor),
                    )
                    .unwrap();
            }
            _ => unreachable!(),
        }
        drop(db);
        assert!(Database::open(&temp.0, identity()).is_err());
    }
}

#[test]
fn automatic_v2_switch_seeds_only_selected_key_and_selected_cache_pair() {
    let temp = Temp::new();
    let (db, _) = setup(&temp.0);
    let db = Arc::new(db);
    let trace = Arc::new((
        Mutex::new(Trace {
            allow: 1024,
            ..Default::default()
        }),
        Condvar::new(),
    ));
    let owner = worker::Worker::spawn_with_scan_admission(
        db.clone(),
        Config {
            enabled: true,
            history: 50,
            during_sync: true,
            trees: Selection::new(&[Tree::Names]).unwrap(),
            ..Default::default()
        },
        Limits {
            rows: 2,
            ..Default::default()
        },
        Arc::new(Gate {
            db: db.clone(),
            trace: trace.clone(),
        }),
    )
    .unwrap();
    wait(&owner, |i| i.version > 0);
    assert!(db.gc_state().unwrap().scans.is_none());
    let status = crate::gc::tests::service::advance(&db, 54, false);
    let info = wait(&owner, |i| i.state.height == 54 && !i.state.has_work());
    assert!(!owner.shutdown().unwrap().running);
    let scans = info.state.scans.as_ref().unwrap();
    assert_eq!((scans.rows, scans.pending), (2, 0));
    let selected = status.tip.unwrap();
    for i in [4, 6] {
        let key = scope_key(info.state.epoch, selected, i);
        assert_eq!(
            Scope::decode(&db.db.get(key).unwrap().unwrap())
                .unwrap()
                .disposition,
            Disposition::Done
        );
    }
    assert_eq!(count_prefix(&db, repo::GC_SCOPES, info.state.epoch), 2);
    let trace = trace.0.lock().unwrap();
    assert_eq!(trace.asks.iter().filter(|p| p.pending != 0).count(), 2);
    assert_eq!(trace.asks.len(), trace.releases.len());
    db.validate_gc().unwrap();
}

#[test]
fn empty_scope_never_asks_and_late_wave_does_not_reopen_physical_sweep() {
    let temp = Temp::new();
    let (db, _) = setup(&temp.0);
    let db = Arc::new(db);
    start(&db, &[(Hash256([9; 32]), roots(None))], accounts());
    let (owner, trace) = worker(&db, false, 1024);
    let complete = wait(&owner, |i| !i.state.has_work());
    assert!(!owner.shutdown().unwrap().running);
    assert_eq!(complete.state.scans.as_ref().unwrap().visits, 0);
    assert!(trace.0.lock().unwrap().asks.iter().all(|p| p.pending == 0));
    let reader = db.gc_events();
    let cursor = reader.cursor();
    {
        let writer = db.writer.lock().unwrap();
        let view = db.view_locked(&writer).unwrap();
        let prior = view.retention().unwrap();
        let mut next = prior.clone();
        let mut writes = BTreeMap::new();
        seed(
            &db.db,
            &mut next,
            &mut writes,
            Hash256([10; 32]),
            &roots(None),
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
    }
    assert!(matches!(db.begin_gc(accounts()), Err(Error::GcActive)));
    assert_eq!(logical_drain(&db, 1), vec![0]);
    let next = db.gc_state().unwrap();
    assert_eq!(next.phase, Phase::Complete);
    assert_eq!(next.floors, complete.state.floors);
    assert_eq!(next.scans.as_ref().unwrap().completed_wave, 2);
    assert!(
        db.view()
            .unwrap()
            .source()
            .prefix(&[repo::GC_MARKS], 10)
            .unwrap()
            .is_empty()
    );
    assert!(
        db.view()
            .unwrap()
            .source()
            .prefix(&[repo::GC_PENDING], 10)
            .unwrap()
            .is_empty()
    );
    let events = reader.after(&cursor, 16).unwrap().records;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, events::Kind::ScansComplete);
    assert_eq!(count_prefix(&db, repo::GC_SCOPES, next.epoch), 2);
}

#[test]
fn discovery_small_byte_pages_checkpoint_prefix_and_reopen_without_livelock() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    start(&db, &[(blocks[4].0, blocks[4].1.clone())], accounts());
    drain(&db);
    let mut max_row = 0usize;
    for index in [4, 6] {
        let hash = blocks[index].0;
        let mut suffix = 4u64.to_be_bytes().to_vec();
        suffix.extend(hash.0);
        db.db.put(repo::key(repo::HEIGHTS, suffix), []).unwrap();
        let block = db.db.get(repo::key(repo::BLOCKS, hash.0)).unwrap().unwrap();
        let record = db
            .db
            .get(repo::key(repo::RECORDS, hash.0))
            .unwrap()
            .unwrap();
        max_row = max_row.max(41 + MAX_DESCRIPTOR + block.len() + record.len());
    }
    // Install the acknowledged discovery disposition; the ordinary owner-latch
    // path is tested separately. Two rows fit individually, never together.
    {
        let writer = db.writer.lock().unwrap();
        let view = db.view_locked(&writer).unwrap();
        let prior = view.retention().unwrap();
        let mut next = prior.clone();
        next.scans.as_mut().unwrap().discovery = Some(vec![]);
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
    let snapshot = Discovery {
        epoch: db.gc_state().unwrap().epoch,
        view: db.view().unwrap(),
    };
    let before = all(&db);
    assert!(matches!(
        db.gc_discovery_page(&snapshot, Limits { rows: 10, bytes: 1 }, || Ok(())),
        Err(Error::ResourceLimit)
    ));
    assert_eq!(all(&db), before);
    let limits = Limits {
        rows: 10,
        bytes: 1024 + max_row,
    };
    let first = db
        .gc_discovery_page(&snapshot, limits, || Ok(()))
        .unwrap()
        .unwrap();
    let checkpoint = first.scans.as_ref().unwrap().discovery.clone().unwrap();
    assert_eq!(checkpoint.len(), 41);
    let index = db
        .view()
        .unwrap()
        .source()
        .prefix(&repo::key(repo::HEIGHTS, 4u64.to_be_bytes()), 10)
        .unwrap();
    assert_eq!(checkpoint, index[0].0);
    drop(snapshot);
    drop(db);
    let db = Database::open(&temp.0, identity()).unwrap();
    assert_eq!(db.gc_state().unwrap(), first);
    let snapshot = Discovery {
        epoch: first.epoch,
        view: db.view().unwrap(),
    };
    let second = db
        .gc_discovery_page(&snapshot, limits, || Ok(()))
        .unwrap()
        .unwrap();
    assert!(second.scans.as_ref().unwrap().discovery.is_none());
    assert_eq!(second.scans.as_ref().unwrap().rows, 2);
    assert!(
        db.gc_discovery_page(&snapshot, limits, || Ok(()))
            .unwrap()
            .is_none()
    );
    drop(snapshot);
    let end = drain(&db);
    assert_eq!(end.phase, Phase::Complete);
    db.validate_gc().unwrap();
}

#[test]
fn startup_snapshot_excludes_later_insertions_and_disabled_restart_reports_abandonment() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    start(&db, &[(blocks[4].0, blocks[4].1.clone())], accounts());
    drain(&db);
    let index = |hash: Hash256| {
        let mut key = 4u64.to_be_bytes().to_vec();
        key.extend(hash.0);
        repo::key(repo::HEIGHTS, key)
    };
    db.db.put(index(blocks[4].0), []).unwrap();
    let snapshot = {
        let writer = db.writer.lock().unwrap();
        let view = db.view_locked(&writer).unwrap();
        let prior = view.retention().unwrap();
        let mut next = prior.clone();
        next.scans.as_mut().unwrap().discovery = Some(vec![]);
        db.write_logical(
            &prior,
            &next,
            view.status(),
            BTreeMap::new(),
            Limits::default(),
            || Ok(()),
        )
        .unwrap();
        Discovery {
            epoch: next.epoch,
            view,
        }
    };
    // A later already-admitted fixture row is not in the captured startup set.
    db.db.put(index(blocks[6].0), []).unwrap();
    let unchanged = all(&db);
    assert!(matches!(
        db.gc_step(Limits::default()),
        Err(Error::GcActive)
    ));
    assert_eq!(
        all(&db),
        unchanged,
        "manual view cannot extend startup selection"
    );
    let page = db
        .gc_discovery_page(&snapshot, Limits::default(), || Ok(()))
        .unwrap()
        .unwrap();
    assert_eq!(page.scans.as_ref().unwrap().rows, 1);
    assert!(page.scans.as_ref().unwrap().discovery.is_none());
    drop(snapshot);
    {
        let writer = db.writer.lock().unwrap();
        let view = db.view_locked(&writer).unwrap();
        let prior = view.retention().unwrap();
        let mut next = prior.clone();
        next.scans.as_mut().unwrap().discovery = Some(vec![]);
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
    drop(db);
    let db = Arc::new(Database::open(&temp.0, identity()).unwrap());
    let unchanged = all(&db);
    assert!(matches!(
        db.gc_step(Limits::default()),
        Err(Error::GcActive)
    ));
    assert_eq!(
        all(&db),
        unchanged,
        "reopen does not invent a manual discovery snapshot"
    );
    let reader = db.gc_events();
    let cursor = reader.cursor();
    let (disabled, _) = worker(&db, false, 1024);
    let state = wait(&disabled, |i| {
        i.state
            .scans
            .as_ref()
            .is_some_and(|s| s.discovery_abandoned)
    });
    assert!(!disabled.shutdown().unwrap().running);
    assert_eq!(state.state.scans.as_ref().unwrap().rows, 1);
    assert_eq!(state.state.scans.as_ref().unwrap().completed_wave, 1);
    assert!(reader.after(&cursor, 16).unwrap().records.is_empty());
    let (enabled, _) = worker(&db, true, 1024);
    let state = wait(&enabled, |i| {
        i.state
            .scans
            .as_ref()
            .is_some_and(|s| s.rows == 2 && s.pending == 0 && s.discovery.is_none())
    });
    assert!(!enabled.shutdown().unwrap().running);
    assert!(!state.state.scans.as_ref().unwrap().discovery_abandoned);
    assert_eq!(reader.after(&cursor, 16).unwrap().records.len(), 1);
}

fn append_key(db: &Database, candidate: &Candidate<'_>, prepare: &Prepare<'_>, height: u64) {
    let parent = db.view().unwrap().status().tip.unwrap();
    let block = candidate(parent, height * 10_000);
    let commit = db
        .commit(prepare(&block).expect("valid local key"))
        .unwrap();
    assert_eq!(commit.change().new_tip, block.hash().unwrap());
}
fn settle(db: &Database, owner: &worker::Worker) {
    // Account for an observation already in progress when the control changed.
    for _ in 0..2 {
        let version = owner.info().version;
        db.wake_gc();
        wait(owner, |i| i.version > version);
    }
}
#[test]
fn only_fresh_key_commits_offer_collection_after_control_changes_and_restart() {
    with_ledger(|db, candidate, prepare| {
        let append = |height| append_key(&db, candidate, prepare, height);
        append(1);
        append(2);
        let spawn = || {
            worker::Worker::spawn(
                db.clone(),
                Config {
                    enabled: true,
                    history: 50,
                    ..Default::default()
                },
                Limits::default(),
            )
            .unwrap()
        };
        let owner = spawn();
        for height in 3..=52 {
            append(height);
        }
        settle(&db, &owner);
        assert_eq!(db.gc_state().unwrap().epoch, 0);
        owner.on_sync_done(false);
        settle(&db, &owner);
        assert!(owner.info().synced);
        assert_eq!(db.gc_state().unwrap().epoch, 0, "sync replayed height 52");
        assert!(owner.set_enabled(false));
        append(53);
        assert!(!owner.set_enabled(true));
        settle(&db, &owner);
        assert_eq!(db.gc_state().unwrap().epoch, 0, "enable replayed height 53");
        append(54);
        assert_eq!(db.gc_state().unwrap().height, 54);
        wait(&owner, |i| i.state.height == 54 && !i.state.has_work());
        owner.shutdown().unwrap();
        for height in 55..=104 {
            append(height);
        }
        let replacement = spawn();
        replacement.on_sync_done(false);
        settle(&db, &replacement);
        assert_eq!(
            db.gc_state().unwrap().height,
            54,
            "startup replayed height 104"
        );
        append(105);
        assert_eq!(db.gc_state().unwrap().height, 105);
        wait(&replacement, |i| {
            i.state.height == 105 && !i.state.has_work()
        });
        replacement.shutdown().unwrap();
        db.view().unwrap().verify_tip().unwrap();
    });
}
#[test]
fn completing_a_scan_does_not_reoffer_the_tip_reached_while_busy() {
    with_ledger(|db, candidate, prepare| {
        let append = |height| append_key(&db, candidate, prepare, height);
        append(1);
        append(2);
        let (owner, trace) = worker(&db, true, 0);
        owner.on_sync_done(false);
        for height in 3..=52 {
            append(height);
        }
        let (seen, timeout) = trace
            .1
            .wait_timeout_while(trace.0.lock().unwrap(), Duration::from_secs(10), |t| {
                t.asks.is_empty()
            })
            .unwrap();
        assert!(!timeout.timed_out());
        drop(seen);
        for height in 53..=102 {
            append(height);
        }
        assert_eq!(db.gc_state().unwrap().height, 52);
        trace.0.lock().unwrap().allow = 1024;
        trace.1.notify_all();
        wait(&owner, |i| i.state.height >= 52 && !i.state.has_work());
        settle(&db, &owner);
        assert_eq!(
            db.gc_state().unwrap().height,
            52,
            "completion replayed height 102"
        );
        append(103);
        assert_eq!(db.gc_state().unwrap().height, 103);
        wait(&owner, |i| i.state.height == 103 && !i.state.has_work());
        owner.shutdown().unwrap();
        db.view().unwrap().verify_tip().unwrap();
    });
}
#[test]
fn switch_write_failures_do_not_reject_committed_keys_or_retry_on_wake() {
    for (failure, explicit) in [(1, false), (1, true), (2, false)] {
        with_ledger(|db, candidate, prepare| {
            let append = |height| append_key(&db, candidate, prepare, height);
            let owner = worker::Worker::spawn(
                db.clone(),
                Config {
                    enabled: true,
                    during_sync: true,
                    history: 50,
                    ..Default::default()
                },
                Limits::default(),
            )
            .unwrap();
            for height in 1..50 {
                append(height);
            }
            settle(&db, &owner);
            db.gc_write_failure.store(failure, Ordering::Relaxed);
            append(50);
            settle(&db, &owner);
            let expected = if failure == 1 { 0 } else { 50 };
            assert_eq!(db.gc_state().unwrap().height, expected);
            assert!(
                owner
                    .info()
                    .last_error
                    .as_deref()
                    .is_some_and(|s| s.contains("injected GC"))
            );
            if failure == 1 {
                let target = if explicit {
                    assert!(owner.maybe_collect_selected_generation().unwrap());
                    50
                } else {
                    append(51);
                    51
                };
                wait(&owner, |i| i.state.height == target && !i.state.has_work());
                assert!(owner.info().last_error.is_none());
            } else {
                wait(&owner, |i| i.state.height == 50 && !i.state.has_work());
            }
            owner.shutdown().unwrap();
            db.view().unwrap().verify_tip().unwrap();
        });
    }
}

#[test]
fn an_immediate_key_cannot_replace_an_epoch_awaiting_startup_discovery() {
    let temp = Temp::new();
    let (db, blocks) = setup(&temp.0);
    let db = Arc::new(db);
    start(&db, &[(blocks[4].0, blocks[4].1.clone())], accounts());
    drain(&db);
    for i in [4, 6] {
        let mut suffix = 4u64.to_be_bytes().to_vec();
        suffix.extend(blocks[i].0.0);
        db.db.put(repo::key(repo::HEIGHTS, suffix), []).unwrap();
    }
    let prior = db.gc_state().unwrap();
    assert!(!prior.has_work());
    let config = Config {
        enabled: true,
        during_sync: true,
        history: 50,
        trees: accounts(),
        ..Default::default()
    };
    // Suspend between registration and thread launch. The missing sibling
    // at height 4 has no pending descriptor until discovery takes a snapshot.
    let registered = worker::Worker::register(&db, config, Limits::default(), None).unwrap();
    crate::gc::tests::service::advance(&db, 54, false);
    assert_eq!(db.gc_state().unwrap(), prior);
    drop(registered);
    let owner = worker::Worker::spawn(db.clone(), config, Limits::default()).unwrap();
    let info = wait(&owner, |i| {
        !i.state.has_work() && i.state.scans.as_ref().is_some_and(|s| s.rows == 2)
    });
    assert_eq!(info.state.height, 4);
    assert!(
        db.db
            .get(scope_key(prior.epoch, blocks[6].0, 0))
            .unwrap()
            .is_some()
    );
    crate::gc::tests::service::advance(&db, 55, false);
    wait(&owner, |i| i.state.height == 55 && !i.state.has_work());
    owner.shutdown().unwrap();
    db.validate_gc().unwrap();
}
