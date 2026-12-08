use super::*;
use serde_json::Value as Json;

fn info(enabled: bool, synced: bool) -> Info {
    Info {
        version: 0,
        running: true,
        enabled,
        synced,
        faulted: false,
        failures: 0,
        pages: 0,
        observed_revision: 0,
        state: State::default(),
        last_error: None,
    }
}
#[test]
fn original_worker_controls_retry_and_startup_baseline_match() {
    let data: Json = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_gc_worker.json"
    ))
    .unwrap();
    let traces = data["traces"].as_array().unwrap();
    for trace in traces {
        let mut state = info(
            trace["enabled"].as_bool().unwrap(),
            trace["synced"].as_bool().unwrap(),
        );
        for (action, expected) in trace["actions"]
            .as_array()
            .unwrap()
            .iter()
            .zip(trace["states"].as_array().unwrap())
        {
            let before = state.enabled;
            match action.as_str().unwrap() {
                "enable" => assert_eq!(state.set_enabled(true), before),
                "disable" => assert_eq!(state.set_enabled(false), before),
                "sync_busy" => state.sync_done(true),
                "sync_idle" => state.sync_done(false),
                _ => panic!(),
            }
            assert_eq!(before, expected["previous"].as_bool().unwrap());
            assert_eq!(state.enabled, expected["enabled"].as_bool().unwrap());
            assert_eq!(state.synced, expected["synced"].as_bool().unwrap());
        }
    }
    for row in data["failures"].as_array().unwrap() {
        let mut state = info(row["enabled"].as_bool().unwrap(), true);
        state.failures = row["attempt"].as_u64().unwrap() as u8 - 1;
        if row["reason"] != "normal" {
            state.failed("injected".into());
        }
        assert_eq!(state.enabled, row["first_enabled"].as_bool().unwrap());
        if row["attempts"] == serde_json::json!([2]) {
            assert!(!state.faulted);
            state.failed("injected retry".into());
            assert!(state.faulted);
        }
        assert_eq!(state.enabled, row["second_enabled"].as_bool().unwrap());
    }
    for row in data["baselines"].as_array().unwrap() {
        let state = State {
            epoch: u64::from(!row["last"].is_null()),
            height: row["last"].as_u64().unwrap_or(0),
            ..Default::default()
        };
        let baseline = schedule_baseline(&state, row["top"].as_u64().unwrap_or(0));
        assert_eq!(state.height.max(baseline), row["result"].as_u64().unwrap());
    }
    assert_eq!(traces.len(), 256);
    assert_eq!(data["failures"].as_array().unwrap().len(), 8);
    assert_eq!(data["baselines"].as_array().unwrap().len(), 12);
    println!("GC worker comparisons: 256 control traces, 8 scanner exits, 12 startup baselines");
}

#[test]
fn manual_checkpoint_advance_releases_stale_permit_before_terminal_renewal() {
    use crate::gc::{
        logical,
        tests::{Temp, setup},
    };
    use ae_chain::repository::retention::{Scans, Tree};
    use ae_trie::{Nibbles, Trie, Value};
    #[derive(Debug)]
    struct Gate {
        db: std::sync::Weak<Database>,
        asks: Arc<AtomicU64>,
        releases: Arc<AtomicU64>,
    }
    struct Held {
        db: std::sync::Weak<Database>,
        releases: Arc<AtomicU64>,
    }
    impl Drop for Held {
        fn drop(&mut self) {
            assert!(self.db.upgrade().unwrap().writer.try_lock().is_ok());
            self.releases.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl ScanAdmission for Gate {
        fn acquire(&self) -> Result<Option<Box<dyn ScanPermit>>, Error> {
            assert!(self.db.upgrade().unwrap().writer.try_lock().is_ok());
            self.asks.fetch_add(1, Ordering::SeqCst);
            Ok(Some(Box::new(Held {
                db: self.db.clone(),
                releases: self.releases.clone(),
            })))
        }
        fn cancel(&self) {}
    }
    let temp = Temp::new();
    let db = Arc::new(setup(&temp.0).0);
    let mut trie = Trie::default();
    for i in 0..92u16 {
        trie.put(
            &Nibbles::from_bytes(&i.to_be_bytes()),
            Value::Bytes(i.to_be_bytes().repeat(32)),
        )
        .unwrap();
    }
    let selection = Selection::new(&[Tree::Accounts]).unwrap();
    assert!(db.begin_gc(selection).unwrap());
    {
        let writer = db.writer.lock().unwrap();
        let view = db.view_locked(&writer).unwrap();
        let prior = view.retention().unwrap();
        let mut state = prior.clone();
        state.scans = Some(Scans::new(selection));
        let mut writes = BTreeMap::new();
        for (hash, raw) in trie.store().nodes() {
            writes.insert(repo::key(repo::NODES, hash.0), Some(raw.clone()));
        }
        logical::seed(
            &db.db,
            &mut state,
            &mut writes,
            Hash256([18; 32]),
            &repo::Roots {
                state: ae_state::StateRoots {
                    accounts: trie.root_hash(),
                    ..Default::default()
                },
                names: None,
                oracles: None,
            },
        )
        .unwrap();
        writes.insert(repo::GC_STATE.to_vec(), Some(state.encode()));
        db.write_gc(batch(writes)).unwrap();
        db.gc_events.advance(&prior, &state, view.status());
    }
    let asks = Arc::new(AtomicU64::new(0));
    let releases = Arc::new(AtomicU64::new(0));
    let mut scan = Scan {
        admission: Arc::new(Gate {
            db: Arc::downgrade(&db),
            asks: asks.clone(),
            releases: releases.clone(),
        }),
        permit: None,
        epoch: None,
        scope: None,
        expected: None,
        visited: 0,
    };
    let first = db.gc_scan_work().unwrap().unwrap();
    assert!(
        scan.logical_page(
            &db,
            &first,
            Limits {
                rows: 1,
                ..Default::default()
            }
        )
        .unwrap()
    );
    assert_eq!(asks.load(Ordering::SeqCst), 1);
    assert_eq!(releases.load(Ordering::SeqCst), 0);
    // This is intentionally unregulated manual maintenance, not a native ask.
    let manual = db.gc_scan_work().unwrap().unwrap();
    let page = db
        .gc_logical_page(&manual, Limits::default(), 99, false, || Ok(()))
        .unwrap();
    assert_eq!(page.visited, 99);
    assert!(!page.finished);
    let renewal = db.gc_scan_work().unwrap().unwrap();
    assert!(renewal.renewal());
    assert!(scan.logical_page(&db, &renewal, Limits::default()).unwrap());
    assert_eq!(asks.load(Ordering::SeqCst), 2);
    assert_eq!(releases.load(Ordering::SeqCst), 2);
    assert!(scan.permit.is_none());
    assert_eq!(scan.visited, 0);
    let state = db.gc_state().unwrap();
    assert_eq!(state.scans.as_ref().unwrap().visits, 100);
    assert_eq!(state.scans.as_ref().unwrap().pending, 0);
}

mod native;
