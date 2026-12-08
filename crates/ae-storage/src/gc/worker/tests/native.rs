use super::*;
use crate::gc::{
    logical,
    tests::{Temp, identity, setup},
};
use ae_chain::repository::retention::{Scans, Tree};
use ae_trie::{
    Nibbles, Trie, Value,
    scan::{Cursor, Limits as CursorLimits, PageLimits},
};
use std::sync::Weak;

const FIXTURE: &[u8] =
    include_bytes!("../../../../tests/fixtures/erlang_gc_per_tree_boundaries.json");

fn fixture() -> Json {
    assert_eq!(FIXTURE.len(), 141_740);
    assert_eq!(
        hex::encode(ae_crypto::sha256(FIXTURE).0),
        "4bf5d53b361fbda36d775efefb48c250411d321cfdade94b8e8373196e1d6550"
    );
    let data: Json = serde_json::from_slice(FIXTURE).unwrap();
    assert_eq!(data["rows"].as_array().unwrap().len(), 6);
    data
}
fn hash(value: &Json) -> Hash256 {
    Hash256::try_from(hex::decode(value.as_str().unwrap()).unwrap().as_slice()).unwrap()
}
fn nodes(row: &Json) -> BTreeMap<Hash256, Vec<u8>> {
    let rows = row["nodes"].as_array().unwrap();
    assert!(rows.len() <= 101);
    let result: BTreeMap<_, _> = rows
        .iter()
        .map(|node| {
            let raw = hex::decode(node["rlp"].as_str().unwrap()).unwrap();
            let expected = hash(&node["hash"]);
            assert_eq!(ae_crypto::blake2b_256(&raw), expected);
            (expected, raw)
        })
        .collect();
    assert_eq!(result.len(), rows.len());
    result
}
fn visits(row: &Json) -> Vec<Hash256> {
    let visits: Vec<_> = row["visits"].as_array().unwrap().iter().map(hash).collect();
    assert!(visits.len() <= 101);
    assert_eq!(visits.len() as u64, row["visit_count"].as_u64().unwrap());
    let bytes: Vec<_> = visits.iter().flat_map(|hash| hash.0).collect();
    assert_eq!(
        hex::encode(ae_crypto::sha256(&bytes).0),
        row["ordered_hashes_sha256"].as_str().unwrap()
    );
    visits
}
fn put_nodes(db: &Database, nodes: &BTreeMap<Hash256, Vec<u8>>) {
    let _writer = db.writer.lock().unwrap();
    for (hash, raw) in nodes {
        db.db.put(repo::key(repo::NODES, hash.0), raw).unwrap();
    }
}
fn rebuilt(index: usize) -> Trie {
    let mut trie = Trie::default();
    if index < 3 {
        for i in 0..91 + index as u16 {
            trie.put(
                &Nibbles::from_bytes(&i.to_be_bytes()),
                Value::Bytes(i.to_be_bytes().repeat(32)),
            )
            .unwrap();
        }
    } else if index < 5 {
        for nibble in [0, 1] {
            trie.put(
                &Nibbles::new(vec![nibble]).unwrap(),
                Value::Bytes(vec![7; 64]),
            )
            .unwrap();
        }
    }
    trie
}

#[test]
fn original_gc_nodes_visit_order_and_checkpoint_reopen_match_native() {
    let fixture = fixture();
    for (index, row) in fixture["rows"].as_array().unwrap().iter().enumerate() {
        let expected_nodes = nodes(row);
        let expected_visits = visits(row);
        let trie = rebuilt(index);
        let root = row["root"].as_str().unwrap();
        assert_eq!(
            trie.root_hash().map(|h| hex::encode(h.0)),
            (!root.is_empty()).then(|| root.to_owned())
        );
        // MemoryStore may retain intermediate nodes from earlier inserts;
        // compare the exact reachable projection, as the native capture does.
        let rebuilt_page = Cursor::new(trie.root_hash(), CursorLimits::default())
            .unwrap()
            .page(
                trie.store(),
                PageLimits {
                    nodes: 101,
                    bytes: 64 * 1024,
                },
            )
            .unwrap();
        assert!(rebuilt_page.next.is_complete());
        let rebuilt_nodes: BTreeMap<_, _> = rebuilt_page
            .nodes
            .into_iter()
            .map(|node| (node.hash, node.bytes))
            .collect();
        assert_eq!(rebuilt_nodes, expected_nodes, "exact original RLP nodes");
        let roots: Vec<_> = row["roots"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|root| !root.as_str().unwrap().is_empty())
            .map(hash)
            .collect();
        let temp = Temp::new();
        let mut db = setup(&temp.0).0;
        put_nodes(&db, &expected_nodes);
        for page_size in [1, 17, 100] {
            let mut cursor = Cursor::new(roots.clone(), CursorLimits::default()).unwrap();
            let mut actual = vec![];
            let mut page_count = 0;
            while !cursor.is_complete() {
                assert!(page_count < 102, "finite native fixture pages");
                let page = cursor
                    .page(
                        db.view().unwrap().source(),
                        PageLimits {
                            nodes: page_size,
                            bytes: 64 * 1024,
                        },
                    )
                    .unwrap();
                assert!(!page.nodes.is_empty());
                for node in page.nodes {
                    assert_eq!(node.bytes, expected_nodes[&node.hash]);
                    actual.push(node.hash);
                }
                let encoded = page.next.encode();
                cursor = Cursor::decode(&encoded, CursorLimits::default()).unwrap();
                assert_eq!(cursor, page.next);
                page_count += 1;
                if page_size == 17 && page_count == 1 {
                    // Persisted native node bytes survive a real database reopen;
                    // the bounded cursor resumes without rereading prior visits.
                    drop(db);
                    db = Database::open(&temp.0, identity()).unwrap();
                }
            }
            assert_eq!(actual, expected_visits);
            assert_eq!(cursor.progress().nodes, expected_visits.len() as u64);
            assert_eq!(
                cursor.progress().bytes,
                expected_visits
                    .iter()
                    .map(|hash| expected_nodes[hash].len() as u64)
                    .sum::<u64>()
            );
        }
    }
    // Repeated roots and empty are raw traversal rows, not native GC workers.
    let rows = fixture["rows"].as_array().unwrap();
    assert!(rows[4]["gc"]["observation"].is_null());
    assert!(rows[5]["gc"]["observation"].is_null());
    assert_eq!(visits(&rows[4]), visits(&rows[3]).repeat(2));
    let shared = visits(&rows[3]);
    assert_eq!(shared.len(), 3);
    assert_eq!(shared[1], shared[2]);
    assert_eq!(nodes(&rows[3]).len(), 2);
}

#[derive(Debug)]
struct Gate {
    db: Weak<Database>,
    events: Arc<Mutex<Vec<(&'static str, u64)>>>,
}
struct Permit {
    db: Weak<Database>,
    events: Arc<Mutex<Vec<(&'static str, u64)>>>,
}
impl Drop for Permit {
    fn drop(&mut self) {
        let db = self.db.upgrade().unwrap();
        assert!(db.writer.try_lock().is_ok());
        let state = db.gc_state().unwrap();
        self.events
            .lock()
            .unwrap()
            .push(("release", state.scans.unwrap().visits));
    }
}
impl ScanAdmission for Gate {
    fn acquire(&self) -> Result<Option<Box<dyn ScanPermit>>, Error> {
        let db = self.db.upgrade().unwrap();
        assert!(db.writer.try_lock().is_ok());
        let state = db.gc_state().unwrap();
        let scans = state.scans.unwrap();
        // The final hundredth visit has been acknowledged, but completion must
        // still wait for its required second admission.
        assert_eq!(scans.pending, 1);
        assert_eq!(scans.completed_wave, 0);
        self.events.lock().unwrap().push(("ask", scans.visits));
        Ok(Some(Box::new(Permit {
            db: self.db.clone(),
            events: self.events.clone(),
        })))
    }
    fn cancel(&self) {}
}
fn seed_native(db: &Database, row: &Json) {
    let selection = Selection::new(&[Tree::Accounts]).unwrap();
    assert!(db.begin_gc(selection).unwrap());
    let writer = db.writer.lock().unwrap();
    let view = db.view_locked(&writer).unwrap();
    let prior = view.retention().unwrap();
    let mut state = prior.clone();
    state.scans = Some(Scans::new(selection));
    let mut writes = BTreeMap::new();
    for (hash, raw) in nodes(row) {
        writes.insert(repo::key(repo::NODES, hash.0), Some(raw));
    }
    let root = row["root"].as_str().unwrap();
    logical::seed(
        &db.db,
        &mut state,
        &mut writes,
        Hash256([29; 32]),
        &repo::Roots {
            state: ae_state::StateRoots {
                accounts: (!root.is_empty()).then(|| hash(&row["root"])),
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

#[test]
fn original_gc_scan_permit_boundaries_match_native_capture() {
    let fixture = fixture();
    for row in fixture["rows"].as_array().unwrap() {
        if row["id"] == "duplicated_roots" {
            continue;
        }
        let temp = Temp::new();
        let db = Arc::new(setup(&temp.0).0);
        // These captured roots are installed as synthetic accepted scope roots;
        // this is the actual Scan/storage lane, not consensus block validation.
        seed_native(&db, row);
        let reader = db.gc_events();
        let before = reader.cursor();
        let events = Arc::new(Mutex::new(vec![]));
        let mut scan = Scan {
            admission: Arc::new(Gate {
                db: Arc::downgrade(&db),
                events: events.clone(),
            }),
            permit: None,
            epoch: None,
            scope: None,
            expected: None,
            visited: 0,
        };
        for step in 0..32 {
            let Some(work) = db.gc_scan_work().unwrap() else {
                break;
            };
            assert!(step < 31, "finite captured scan");
            assert!(
                scan.logical_page(
                    &db,
                    &work,
                    Limits {
                        rows: 7,
                        ..Default::default()
                    }
                )
                .unwrap()
            );
            let state = db.gc_state().unwrap();
            if state.scans.as_ref().unwrap().pending != 0 {
                assert!(reader.after(&before, 4).unwrap().records.is_empty());
            }
        }
        assert!(db.gc_scan_work().unwrap().is_none());
        assert!(scan.permit.is_none());
        assert_eq!(scan.visited, 0);
        let state = db.gc_state().unwrap();
        let scans = state.scans.as_ref().unwrap();
        let count = row["visit_count"].as_u64().unwrap();
        assert_eq!(scans.visits, count);
        assert_eq!(scans.pending, 0);
        assert_eq!(scans.completed_wave, scans.wave);
        assert_eq!(state.nodes, row["unique_nodes"].as_u64().unwrap());
        let completed = reader.after(&before, 4).unwrap().records;
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].kind, events::Kind::ScansComplete);
        let observation = &row["gc"]["observation"];
        let mut expected = vec![];
        if observation.is_null() {
            assert_eq!(row["id"], "empty_tree");
            // Empty DB-wrapper skip is source-backed only in the native capture;
            // here the Rust empty scope's zero-admission behavior is exercised.
            assert_eq!(count, 0);
        } else {
            for event in observation["events"].as_array().unwrap() {
                match event["event"].as_str().unwrap() {
                    "ask" => expected.push(("ask", event["at_visit"].as_u64().unwrap())),
                    "done" => expected.push(("release", event["at_visit"].as_u64().unwrap())),
                    _ => {}
                }
            }
            assert_eq!(observation["monitored_before_exit"], 1);
            assert_eq!(observation["monitored_after_normal_down"], 0);
            // Native releases the last counter on worker DOWN. Rust releases its
            // owned permit after the final acknowledged page; compare ownership
            // boundaries, without equating process timing or actual Jobs queues.
            expected.push(("release", count));
            assert_eq!(
                expected.iter().filter(|(kind, _)| *kind == "ask").count() as u64,
                observation["ask_count"].as_u64().unwrap()
            );
        }
        assert_eq!(*events.lock().unwrap(), expected);
    }
}
