use super::*;
fn micros(values: &mut std::collections::BTreeMap<Vec<u8>, Vec<u8>>, key: Hash256) -> [Hash256; 2] {
    let record = values[&repo::key(repo::RECORDS, key.0)].clone();
    let roots = repo::Record::decode(&record).unwrap().roots;
    let mut previous = key;
    let mut hashes = Vec::new();
    for time in [123456, 123457] {
        // Selection fixture: each micro predecessor exposes the same captured
        // state. Replaying the first output as the next input would fail nonce
        // checks. These are not consensus-validated generation headers.
        let block = Block::Micro(MicroBlock {
            header: MicroHeader {
                common: CommonHeader {
                    version: 6,
                    height: 0,
                    previous_hash: previous.0,
                    previous_key_hash: key.0,
                    state_hash: roots.state.hash().0,
                },
                transactions_hash: [0; 32],
                time,
                proof_of_fraud: None,
                signature: [0; 64],
            },
            transactions: vec![],
            proof: None,
        });
        let hash = block.hash().unwrap();
        values.insert(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
        if hashes.is_empty() {
            values.insert(repo::key(repo::RECORDS, hash.0), record.clone());
        }
        hashes.push(hash);
        previous = hash;
    }
    hashes.try_into().unwrap()
}
fn plans(hashes: [Hash256; 2]) -> Vec<Plan> {
    let (row, _) = super::super::super::replay::spend();
    hashes
        .into_iter()
        .map(|h| Plan {
            point: Point::InMicro(h),
            transactions: vec![Arc::new(
                Signed::decode(&bytes(&row["transactions"][0]["signed"])).unwrap(),
            )],
        })
        .collect()
}
#[tokio::test]
async fn batch_repository_children_use_distinct_predecessors_without_writes_or_live_recapture() {
    let (db, network, identity, key) = database(None);
    let c = config();
    let (client, owner) = pool(&c);
    for fail_second in [false, true] {
        let mut values = records(&db);
        let hashes = micros(&mut values, key);
        if fail_second {
            values.remove(&repo::key(repo::RECORDS, hashes[0].0));
        }
        let before = values.clone();
        let reader = probe(values);
        let weak = Arc::downgrade(&reader.records);
        let reads = reader.reads.clone();
        let cap = captured(source(reader, network.clone(), &identity), &network);
        let plans = plans(hashes);
        let mut held = c
            .reserve(&client, Timeout::After(Duration::from_secs(10)))
            .unwrap()
            .submit_replay_batch(move |_| Ok((cap, plans)))
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        if fail_second {
            assert!(
                matches!(&held.value.response,Err(pipeline::Error::Worker(e))if e.stage==worker::Stage::State)
            );
        } else {
            let (row, _) = super::super::super::replay::spend();
            let expected = J::Array(
                row["replay"]["body"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .cloned()
                    .cycle()
                    .take(2)
                    .collect(),
            );
            assert_eq!(
                serde_json::from_slice::<J>(&held.value.response.as_ref().unwrap().body).unwrap(),
                expected
            );
            let usage = held.value.usage.unwrap();
            assert!(usage.read_requests >= reads.lock().unwrap().len());
        }
        assert!(held.value.selected.is_empty());
        assert_eq!(
            held.value
                .repositories
                .iter()
                .map(|s| s.hash())
                .collect::<Vec<_>>(),
            hashes
        );
        let read = reads.lock().unwrap();
        assert!(
            read.iter()
                .any(|(k, _)| k == &repo::key(repo::RECORDS, key.0))
        );
        assert!(
            read.iter()
                .any(|(k, _)| k == &repo::key(repo::RECORDS, hashes[0].0))
        );
        assert!(
            !read
                .iter()
                .any(|(k, _)| k == &repo::key(repo::RECORDS, hashes[1].0))
        );
        drop(read);
        assert_eq!(*weak.upgrade().unwrap(), before);
        held.value.captured = None;
        assert!(weak.upgrade().is_some());
        assert_eq!(client.available().0, 0);
        drop(held);
        assert!(weak.upgrade().is_none());
        assert_eq!(client.available().0, 1);
    }
    owner.shutdown().await;
}

#[tokio::test]
async fn second_child_blocked_read_keeps_reader_and_credits_after_native_timeout() {
    let (db, network, identity, key) = database(None);
    let mut values = records(&db);
    let hashes = micros(&mut values, key);
    let state = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Release(state.clone());
    let (entered, rx) = mpsc::sync_channel(1);
    let mut reader = probe(values);
    reader.gate = Some(Arc::new(Gate { state, entered }));
    reader.gate_key = Some(repo::key(repo::RECORDS, hashes[0].0));
    let weak = Arc::downgrade(&reader.records);
    let cap = captured(source(reader, network.clone(), &identity), &network)
        .with_native_timeout(Timeout::After(Duration::from_secs(1)));
    let c = config();
    let (client, owner) = pool(&c);
    let plans = plans(hashes);
    let ticket = c
        .reserve(&client, Timeout::After(Duration::from_secs(10)))
        .unwrap()
        .submit_replay_batch(move |_| Ok((cap, plans)))
        .unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(matches!(
        ticket.wait_retained().await,
        Err(admission::Error::NativeTimeout)
    ));
    assert_eq!(client.available().0, 0);
    assert!(weak.upgrade().is_some());
    drop(release);
    owner.shutdown().await;
    assert_eq!(client.available().0, 1);
    assert!(weak.upgrade().is_none());
}
