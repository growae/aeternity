use super::*;
use ae_chain::repository as repo;
use ae_codec::headers::{CommonHeader, Header, KeyHeader};
use ae_protocol::{Activation, NetworkProfile, Protocol};
use ae_storage::{Database, snapshots};
use repo::Read;
#[path = "repository_replay.rs"]
mod replay;
struct Temp(std::path::PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn database(
    path: Option<&std::path::Path>,
) -> (Arc<Database>, Arc<NetworkProfile>, repo::Identity, Hash256) {
    let row = selected_row();
    let trees = ae_state::Trees::deserialize_from_binary(
        &bytes(&row["seed"]["initial"]),
        ae_trie::MemoryStore::default(),
        ae_trie::MemoryStore::default(),
        Default::default(),
    )
    .unwrap();
    let roots = repo::Roots::of(&trees);
    let network = Arc::new(
        NetworkProfile::custom(
            b"ae_dry_run_pipeline".to_vec(),
            vec![Activation {
                height: 0,
                protocol: Protocol::Ceres,
            }],
        )
        .unwrap(),
    );
    let header = KeyHeader {
        common: CommonHeader {
            version: 6,
            height: 0,
            previous_hash: [0; 32],
            previous_key_hash: [0; 32],
            state_hash: roots.state.hash().0,
        },
        miner: [2; 32],
        beneficiary: [3; 32],
        target: 0x1f012345,
        seal: [0; 42],
        nonce: 0,
        time: 0,
        info: Some([0; 4]),
        hole: false,
        end_of_epoch: false,
    };
    let hash = Header::Key(header.clone()).hash().unwrap();
    let identity = repo::Identity::new(&network, hash, Hash256::ZERO);
    let db = Arc::new(match path {
        Some(path) => Database::open(path, identity.clone()).unwrap(),
        None => Database::open_in_memory(identity.clone(), Default::default(), Default::default())
            .unwrap(),
    });
    db.commit(
        repo::ledger::bootstrap(
            &db.view().unwrap(),
            &network,
            &header,
            &trees,
            Default::default(),
        )
        .unwrap(),
    )
    .unwrap();
    (db, network, identity, hash)
}

#[tokio::test]
async fn durable_contract_pipeline_keeps_one_snapshot_until_response_release_and_never_writes() {
    let path =
        Temp(std::env::temp_dir().join(format!("ae-dry-run-pipeline-{}", std::process::id())));
    let (db, network, identity, hash) = database(Some(&path.0));
    let row = selected_row();
    let before = db.view().unwrap().source().prefix(&[], 10000).unwrap();
    let snapshots = snapshots::Owner::start(
        db.clone(),
        snapshots::Config {
            maximum_snapshots: 1,
            maximum_node_bytes: 1 << 20,
            ..Default::default()
        },
    )
    .unwrap();
    let weak = Arc::downgrade(&db);
    let c = config();
    let (client, owner) = pool(&c);
    let captured_identity = identity.clone();
    let ticket = c
        .reserve(&client, Timeout::After(Duration::from_secs(10)))
        .unwrap()
        .submit(request(row), move |_| {
            let captured = snapshots.view().map_err(|_| repo::Error::ResourceLimit)?;
            let snapshot = repo::execution::snapshot(
                captured.value.clone(),
                &captured_identity,
                &network,
                Default::default(),
            )?;
            let source = pipeline::repository::Repository::new(snapshot, network.clone(), 1024)?;
            Ok(configured(&FIXTURE["profile"], |base| {
                capture_with(
                    source,
                    row,
                    &FIXTURE["profile"],
                    &ae_execution::transactions::Config {
                        network: &network,
                        ..*base
                    },
                )
            }))
        })
        .unwrap();
    drop(db);
    let mut held = ticket.wait_retained().await.unwrap();
    let response = held.value.response.as_ref().unwrap();
    assert_eq!(response.status, 200);
    // This local custom genesis is height zero. Reuse the original contract
    // result/gas/nonce/return/event fixture, adjusting only that known height.
    // It is not an independently captured full durable-chain dry-run root.
    let mut expected = row["result"]["response"]["body"].clone();
    for result in expected["results"].as_array_mut().unwrap() {
        result["call_obj"]["height"] = 0.into();
    }
    assert_eq!(
        serde_json::from_slice::<J>(&response.body).unwrap(),
        expected
    );
    assert!(held.value.selected.is_none());
    assert_eq!(held.value.repository.as_ref().unwrap().hash(), hash);
    let snapshot = held.value.captured.as_ref().unwrap().source.snapshot();
    assert_eq!(
        snapshot.repository().source().prefix(&[], 10000).unwrap(),
        before
    );
    assert_eq!(client.available().0, 0);
    assert!(weak.upgrade().is_some());
    // Child-selected repositories independently retain their reader even if the
    // preparation source is discarded before a response is sent.
    held.value.captured = None;
    assert!(weak.upgrade().is_some());
    drop(held);
    assert!(weak.upgrade().is_none());
    assert_eq!(client.available().0, 1);
    owner.shutdown().await;
    let reopened = Database::open(&path.0, identity).unwrap();
    assert_eq!(
        reopened
            .view()
            .unwrap()
            .source()
            .prefix(&[], 10000)
            .unwrap(),
        before
    );
}

type Reads = Arc<Mutex<Vec<(Vec<u8>, usize)>>>;
#[derive(Clone)]
struct Probe {
    records: Arc<std::collections::BTreeMap<Vec<u8>, Vec<u8>>>,
    reads: Reads,
    fault: bool,
    gate: Option<Arc<Gate>>,
    gate_key: Option<Vec<u8>>,
}
impl ae_trie::NodeReader for Probe {
    fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        panic!("parent must serve bounded records, not construct selected trees")
    }
}
impl Read for Probe {
    fn source_id(&self) -> u64 {
        1
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        assert!(key == repo::IDENTITY || key == repo::STATUS);
        Ok(self.records.get(key).cloned())
    }
    fn get_bounded(&self, key: &[u8], maximum: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        self.reads.lock().unwrap().push((key.to_vec(), maximum));
        if key.first() == Some(&repo::RECORDS) {
            if let Some(gate) = &self.gate
                && self.gate_key.as_ref().is_none_or(|k| k == key)
            {
                gate.block();
            }
            if self.fault {
                return Err(repo::Error::Backend("selected state read failed".into()));
            }
        }
        match self.records.get(key) {
            Some(bytes) if bytes.len() > maximum => Err(repo::Error::ResourceLimit),
            bytes => Ok(bytes.cloned()),
        }
    }
    fn prefix(&self, _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("no scans")
    }
    fn range(&self, _: &[u8], _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("no scans")
    }
    fn visit_range(
        &self,
        _: &[u8],
        _: &[u8],
        _: usize,
        _: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        panic!("no scans")
    }
}
fn source(
    probe: Probe,
    network: Arc<NetworkProfile>,
    identity: &repo::Identity,
) -> pipeline::repository::Repository<Probe> {
    pipeline::repository::Repository::new(
        repo::execution::snapshot(
            repo::View::load(probe).unwrap(),
            identity,
            &network,
            Default::default(),
        )
        .unwrap(),
        network,
        1024,
    )
    .unwrap()
}
fn empty_request(hash: Hash256) -> pipeline::Request {
    let mut request = request(selected_row());
    request.body = serde_json::to_vec(&serde_json::json!({
        "txs": [], "accounts": [],
        "top": ae_codec::api::encode(ae_codec::api::ApiType::KeyBlockHash, &hash.0)
    }))
    .unwrap();
    request
}
fn captured(
    source: pipeline::repository::Repository<Probe>,
    network: &NetworkProfile,
) -> pipeline::Captured<pipeline::repository::Repository<Probe>> {
    configured(&FIXTURE["profile"], |base| {
        capture_with(
            source,
            selected_row(),
            &FIXTURE["profile"],
            &ae_execution::transactions::Config { network, ..*base },
        )
    })
}
fn records(db: &Database) -> std::collections::BTreeMap<Vec<u8>, Vec<u8>> {
    db.view()
        .unwrap()
        .source()
        .prefix(&[], 10000)
        .unwrap()
        .into_iter()
        .collect()
}
fn probe(records: std::collections::BTreeMap<Vec<u8>, Vec<u8>>) -> Probe {
    Probe {
        records: Arc::new(records),
        reads: Default::default(),
        fault: false,
        gate: None,
        gate_key: None,
    }
}

#[tokio::test]
async fn selected_repository_allocation_is_guarded_before_funding_and_disabled_heap_recovers() {
    let (db, network, identity, hash) = database(None);
    let mut values = records(&db);
    let key = repo::key(repo::RECORDS, hash.0);
    let mut record = repo::Record::decode(&values[&key]).unwrap();
    // A valid, large repository record requires allocation while selecting
    // state, before funding or executing any transaction in the child.
    record.difficulty = Unsigned::from_field_bytes(&vec![1; 1 << 20]).unwrap();
    values.insert(key.clone(), record.encode());
    let c = config();
    let (client, owner) = pool(&c);
    for cap in [Some(256 << 10), None, Some(16 << 20)] {
        let reader = probe(values.clone());
        let reads = reader.reads.clone();
        let captured = captured(source(reader, network.clone(), &identity), &network)
            .with_native_heap(move || Ok(cap));
        let held = c
            .reserve(&client, Timeout::After(Duration::from_secs(10)))
            .unwrap()
            .submit(empty_request(hash), move |_| Ok(captured))
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert!(held.value.selected.is_none());
        assert_eq!(held.value.repository.as_ref().unwrap().hash(), hash);
        let response = held.value.response.as_ref().unwrap();
        let body: J = serde_json::from_slice(&response.body).unwrap();
        if cap == Some(256 << 10) {
            assert_eq!(response.status, 400);
            assert_eq!(
                body,
                serde_json::json!({"reason":"Bad request: dry-run failed: killed"})
            );
        } else {
            assert_eq!(response.status, 200);
            assert_eq!(body, serde_json::json!({"results":[]}));
        }
        let reads = reads.lock().unwrap();
        assert!(
            reads.iter().any(|(k, _)| k == &key),
            "selection must reach the large record"
        );
        // The helper's top header read precedes the core phase. Every read
        // from child bootstrap identity onward must obey its transport bound.
        let child = reads.iter().position(|(k, _)| k == repo::IDENTITY).unwrap();
        assert!(
            reads[child..]
                .iter()
                .all(|(_, limit)| *limit < c.process.frame_bytes)
        );
        assert_eq!(client.available().0, 0);
        drop(held);
        assert_eq!(client.available().0, 1);
    }
    owner.shutdown().await;
}

#[tokio::test]
async fn child_selection_preserves_missing_pruned_and_operational_error_boundaries() {
    let (db, network, identity, hash) = database(None);
    let c = config();
    let (client, owner) = pool(&c);
    for mode in [
        "missing_header",
        "missing_state",
        "pruned",
        "corrupt",
        "backend",
        "capacity",
    ] {
        let mut values = records(&db);
        let key = repo::key(repo::RECORDS, hash.0);
        match mode {
            "missing_state" => {
                values.remove(&key);
            }
            "pruned" => {
                values.insert(
                    repo::GC_STATE.to_vec(),
                    repo::retention::State {
                        height: 100,
                        epoch: 1,
                        phase: repo::retention::Phase::Complete,
                        floors: [100; 8],
                        ..Default::default()
                    }
                    .encode(),
                );
            }
            "corrupt" => {
                values.insert(key, vec![0]);
            }
            "capacity" => {
                values.insert(key, vec![1; c.process.frame_bytes]);
            }
            _ => {}
        }
        let mut reader = probe(values);
        reader.fault = mode == "backend";
        let captured = captured(source(reader, network.clone(), &identity), &network);
        let top = if mode == "missing_header" {
            Hash256([91; 32])
        } else {
            hash
        };
        let held = c
            .reserve(&client, Timeout::After(Duration::from_secs(10)))
            .unwrap()
            .submit(empty_request(top), move |_| Ok(captured))
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert!(held.value.selected.is_none());
        assert!(held.value.repository.is_some());
        match mode {
            "missing_header" | "missing_state" | "pruned" => {
                let response = held.value.response.as_ref().unwrap();
                assert_eq!(response.status, 400);
                let reason = if mode == "missing_header" {
                    "Invalid hash provided"
                } else {
                    "Block state of given hash was garbage collected"
                };
                assert_eq!(
                    serde_json::from_slice::<J>(&response.body).unwrap(),
                    serde_json::json!({"reason":format!("Bad request: {reason}")})
                );
            }
            "corrupt" => assert!(
                matches!(&held.value.response, Err(pipeline::Error::Worker(f)) if f.stage == worker::Stage::State && f.kind == worker::Kind::Operational)
            ),
            "backend" => assert!(matches!(
                &held.value.response,
                Err(pipeline::Error::Process(process::Error::Broker(
                    worker::ReadError::Repository(repo::Error::Backend(_))
                )))
            )),
            "capacity" => assert!(matches!(
                &held.value.response,
                Err(pipeline::Error::Process(process::Error::Broker(
                    worker::ReadError::Repository(repo::Error::ResourceLimit)
                )))
            )),
            _ => unreachable!(),
        }
        assert_eq!(client.available().0, 0);
        drop(held);
        assert_eq!(client.available().0, 1);
    }
    owner.shutdown().await;
}

#[tokio::test]
async fn child_selection_timeout_retains_the_reader_until_the_bounded_read_returns() {
    let (db, network, identity, hash) = database(None);
    let state = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Release(state.clone());
    let (entered, rx) = mpsc::sync_channel(1);
    let mut reader = probe(records(&db));
    reader.gate = Some(Arc::new(Gate { state, entered }));
    let weak = Arc::downgrade(&reader.records);
    let captured = captured(source(reader, network.clone(), &identity), &network)
        .with_native_timeout(Timeout::After(Duration::from_secs(1)));
    let c = config();
    let (client, owner) = pool(&c);
    let ticket = c
        .reserve(&client, Timeout::After(Duration::from_secs(5)))
        .unwrap()
        .submit(empty_request(hash), move |_| Ok(captured))
        .unwrap();
    rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(matches!(
        ticket.wait_retained().await,
        Err(admission::Error::NativeTimeout)
    ));
    assert_eq!(client.available().0, 0);
    assert!(weak.upgrade().is_some());
    drop(release);
    for _ in 0..200 {
        if client.available().0 == 1 && weak.upgrade().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(client.available().0, 1);
    assert!(weak.upgrade().is_none());
    retry(&c, &client).await;
    owner.shutdown().await;
}
