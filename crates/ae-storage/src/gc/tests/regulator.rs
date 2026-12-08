use super::*;
use crate::gc::worker::{ScanAdmission, ScanPermit, Worker};
use std::{
    sync::Condvar,
    time::{Duration, Instant},
};

#[derive(Clone, Debug)]
struct Point {
    nodes: u64,
    records: u64,
    pending: u64,
}
#[derive(Default)]
struct Trace {
    allow: bool,
    cancelled: bool,
    asked: Vec<Point>,
    released: Vec<Point>,
}
struct Gate {
    db: Arc<Database>,
    trace: Arc<(Mutex<Trace>, Condvar)>,
}
impl std::fmt::Debug for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestRawScanGate").finish_non_exhaustive()
    }
}
fn point(db: &Database) -> Point {
    assert!(
        db.writer.try_lock().is_ok(),
        "raw admission or lease release retained writer lock"
    );
    let s = db.gc_state().unwrap();
    Point {
        nodes: s.nodes,
        records: s.records,
        pending: s.pending,
    }
}
struct Permit {
    db: Arc<Database>,
    trace: Arc<(Mutex<Trace>, Condvar)>,
}
impl Drop for Permit {
    fn drop(&mut self) {
        let p = point(&self.db);
        self.trace.0.lock().unwrap().released.push(p);
        self.trace.1.notify_all();
    }
}
impl ScanAdmission for Gate {
    fn acquire(&self) -> Result<Option<Box<dyn ScanPermit>>, Error> {
        let p = point(&self.db);
        let mut trace = self.trace.0.lock().unwrap();
        trace.asked.push(p);
        self.trace.1.notify_all();
        trace = self
            .trace
            .1
            .wait_while(trace, |t| !t.allow && !t.cancelled)
            .unwrap();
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
fn wait(worker: &Worker, done: impl Fn(&worker::Info) -> bool) -> worker::Info {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut info = worker.info();
    while !done(&info) {
        assert!(Instant::now() < deadline, "GC did not settle: {info:?}");
        info = worker.wait_for_change(info.version, Duration::from_millis(10));
    }
    info
}
// A bounded synthetic pending-work set, not a historical/consensus claim.
// Every item is an actual independently encoded hashed leaf. Subsequent work
// uses the real gc_page reads, validation, marking, writes, roots and sweep.
fn seed_pending(db: &Database, count: usize) {
    assert!(count <= 100);
    assert!(db.begin_gc(Selection::default()).unwrap());
    let guard = db.writer.lock().unwrap();
    let view = db.view_locked(&guard).unwrap();
    let prior = view.retention().unwrap();
    let chain = view.status();
    drop(view);
    let mut state = prior.clone();
    let mut batch = WriteBatch::default();
    batch.delete_range([repo::GC_PENDING], [repo::GC_PENDING + 1]);
    batch.delete_range([repo::GC_MARKS], [repo::GC_MARKS + 1]);
    for i in 0..count {
        let mut trie = Trie::default();
        trie.put(&Nibbles::from_bytes(&[1]), Value::Bytes(vec![i as u8; 64]))
            .unwrap();
        let hash = trie.root_hash().unwrap();
        assert_eq!(trie.store().nodes().len(), 1);
        for (h, bytes) in trie.store().nodes() {
            batch.put(repo::key(repo::NODES, h.0), bytes);
        }
        batch.put(repo::key(repo::GC_PENDING, hash.0), []);
        batch.put(repo::key(repo::GC_MARKS, hash.0), [0]);
    }
    state.pending = count as u64;
    batch.put(repo::GC_STATE, state.encode());
    db.write_gc(batch).unwrap();
    db.gc_events.advance(&prior, &state, chain);
}

#[test]
fn raw_scan_slices_count_hashed_visits_and_release_after_page_acknowledgement() {
    for count in [0, 3, 100] {
        let temp = Temp::new();
        let db = Arc::new(setup(&temp.0).0);
        seed_pending(&db, count);
        let trace = Arc::new((
            Mutex::new(Trace {
                allow: true,
                ..Default::default()
            }),
            Condvar::new(),
        ));
        let gate = Arc::new(Gate {
            db: db.clone(),
            trace: trace.clone(),
        });
        let worker = Worker::spawn_with_scan_admission(
            db.clone(),
            Config {
                enabled: false,
                ..Default::default()
            },
            Limits {
                rows: 17,
                ..Default::default()
            },
            gate,
        )
        .unwrap();
        let complete = wait(&worker, |i| i.state.phase == Phase::Complete);
        assert!(!worker.shutdown().unwrap().running);
        let trace = trace.0.lock().unwrap();
        assert_eq!(trace.asked.len(), trace.released.len());
        assert!(!trace.asked.is_empty());
        let mut visited = 0;
        for (ask, release) in trace.asked.iter().zip(&trace.released) {
            assert!(release.nodes >= ask.nodes);
            let delta = release.nodes - ask.nodes;
            assert!(delta <= 100, "slice exceeded native hashed-node boundary");
            visited += delta;
            assert_eq!(
                ask.records, release.records,
                "root discovery ran under a scan lease"
            );
        }
        assert_eq!(visited, complete.state.nodes);
        match count {
            0 => {
                assert!(trace.asked[0].records > 0);
                assert!(trace.asked[0].pending > 0);
            }
            3 => {
                assert_eq!(trace.released[0].nodes - trace.asked[0].nodes, 3);
            }
            100 => {
                assert_eq!(trace.released[0].nodes - trace.asked[0].nodes, 100);
                assert_eq!(trace.asked[1].nodes, 100);
                assert_eq!(trace.asked[1].pending, 0);
                assert_eq!(
                    trace.released[1].nodes, 100,
                    "exact terminal boundary renews then releases"
                );
            }
            _ => unreachable!(),
        }
        drop(trace);
        db.view().unwrap().verify_tip().unwrap();
    }
}

#[test]
fn raw_scan_wait_keeps_database_free_and_shutdown_cancels_only_waiter() {
    let temp = Temp::new();
    let db = Arc::new(setup(&temp.0).0);
    seed_pending(&db, 3);
    let initial = db.gc_state().unwrap();
    let trace = Arc::new((Mutex::new(Trace::default()), Condvar::new()));
    let gate = Arc::new(Gate {
        db: db.clone(),
        trace: trace.clone(),
    });
    let worker = Worker::spawn_with_scan_admission(
        db.clone(),
        Config {
            enabled: false,
            ..Default::default()
        },
        Limits::default(),
        gate,
    )
    .unwrap();
    let (seen, timeout) = trace
        .1
        .wait_timeout_while(trace.0.lock().unwrap(), Duration::from_secs(10), |s| {
            s.asked.is_empty()
        })
        .unwrap();
    assert!(!timeout.timed_out());
    assert_eq!(seen.asked.len(), 1);
    drop(seen);
    assert!(db.writer.try_lock().is_ok());
    assert_eq!(db.gc_state().unwrap(), initial);
    assert!(!worker.shutdown().unwrap().running);
    assert_eq!(db.gc_state().unwrap(), initial);
    assert!(trace.0.lock().unwrap().released.is_empty());
    assert!(trace.0.lock().unwrap().cancelled);
    // Unregulated explicit maintenance keeps its existing API and can resume
    // the durable state after the cancelled worker has actually joined.
    assert_eq!(finish(&db, 17).phase, Phase::Complete);
}
