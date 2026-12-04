use super::*;
use ae_chain::block::{Block, MicroBlock};
use ae_codec::headers::MicroHeader;
use ae_mempool::pool::Signed;
use pipeline::replay::{Plan, Point};

#[path = "repository_replay_batch.rs"]
mod batch;

fn micro(values: &mut std::collections::BTreeMap<Vec<u8>, Vec<u8>>, key: Hash256) -> Hash256 {
    // Controlled repository selection fixture, not a consensus-validated block.
    // Only the previous block has state: selecting this block's post-state must
    // fail, while replaying inside it must use the existing previous state.
    let block = Block::Micro(MicroBlock {
        header: MicroHeader {
            common: CommonHeader {
                version: 6,
                height: 0,
                previous_hash: key.0,
                previous_key_hash: key.0,
                state_hash: [91; 32],
            },
            transactions_hash: [0; 32],
            time: 123456,
            proof_of_fraud: None,
            signature: [0; 64],
        },
        transactions: vec![],
        proof: None,
    });
    let hash = block.hash().unwrap();
    values.insert(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
    hash
}

#[tokio::test]
async fn replay_child_selects_previous_micro_state_and_retains_the_immutable_reader() {
    let (db, network, identity, key) = database(None);
    let mut values = records(&db);
    let micro = micro(&mut values, key);
    let before = values.clone();
    let (row, _) = super::super::replay::spend();
    let c = config();
    let (client, owner) = pool(&c);
    for point in [Point::InMicro(micro), Point::Hash(micro)] {
        let reader = probe(values.clone());
        let weak = Arc::downgrade(&reader.records);
        let reads = reader.reads.clone();
        let captured = captured(source(reader, network.clone(), &identity), &network);
        let mut held = c
            .reserve(&client, Timeout::After(Duration::from_secs(10)))
            .unwrap()
            .submit_replay(move |_| {
                Ok((
                    captured,
                    Plan {
                        point,
                        transactions: vec![Arc::new(
                            Signed::decode(&bytes(&row["transactions"][0]["signed"])).unwrap(),
                        )],
                    },
                ))
            })
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert!(held.value.selected.is_none());
        assert_eq!(held.value.repository.as_ref().unwrap().hash(), micro);
        if matches!(point, Point::InMicro(_)) {
            let response = held.value.response.as_ref().unwrap();
            assert_eq!(response.status, 200);
            assert_eq!(
                serde_json::from_slice::<J>(&response.body).unwrap(),
                row["replay"]["body"]
            );
            let reads = reads.lock().unwrap();
            assert!(
                reads
                    .iter()
                    .any(|(k, _)| k == &repo::key(repo::RECORDS, key.0))
            );
            assert!(
                !reads
                    .iter()
                    .any(|(k, _)| k == &repo::key(repo::RECORDS, micro.0))
            );
            assert!(
                reads
                    .iter()
                    .all(|(_, maximum)| *maximum < c.process.frame_bytes)
            );
        } else {
            assert!(
                matches!(&held.value.response, Err(pipeline::Error::Worker(e))
                if e.stage == worker::Stage::State && e.kind == worker::Kind::StateGarbageCollected)
            );
        }
        assert_eq!(weak.upgrade().unwrap().as_ref(), &before);
        assert_eq!(client.available().0, 0);
        held.value.captured = None;
        assert!(weak.upgrade().is_some());
        drop(held);
        assert!(weak.upgrade().is_none());
        assert_eq!(client.available().0, 1);
    }
    owner.shutdown().await;
}

#[tokio::test]
async fn replay_selection_preserves_in_micro_missing_and_pruned_failure_boundaries() {
    let (db, network, identity, key) = database(None);
    let c = config();
    let (client, owner) = pool(&c);
    for mode in [
        "not_micro",
        "missing_header",
        "missing_leader",
        "missing_state",
        "pruned",
        "corrupt",
        "backend",
        "capacity",
    ] {
        let mut values = records(&db);
        let micro = micro(&mut values, key);
        let record = repo::key(repo::RECORDS, key.0);
        match mode {
            "missing_leader" => {
                values.remove(&repo::key(repo::BLOCKS, key.0));
            }
            "missing_state" => {
                values.remove(&record);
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
                values.insert(record, vec![0]);
            }
            "capacity" => {
                values.insert(record, vec![1; c.process.frame_bytes]);
            }
            _ => {}
        }
        let mut reader = probe(values);
        reader.fault = mode == "backend";
        let captured = captured(source(reader, network.clone(), &identity), &network);
        let hash = match mode {
            "not_micro" => key,
            "missing_header" => Hash256([92; 32]),
            _ => micro,
        };
        let held = c
            .reserve(&client, Timeout::After(Duration::from_secs(10)))
            .unwrap()
            .submit_replay(move |_| {
                Ok((
                    captured,
                    Plan {
                        point: Point::InMicro(hash),
                        transactions: vec![],
                    },
                ))
            })
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        match mode {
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
            _ => assert!(
                matches!(&held.value.response, Err(pipeline::Error::Worker(e)) if e.stage == worker::Stage::State && e.kind == worker::Kind::Operational),
                "{mode}: {:?}",
                held.value.response
            ),
        }
        assert_eq!(client.available().0, 0);
        drop(held);
        assert_eq!(client.available().0, 1);
    }
    owner.shutdown().await;
}

#[tokio::test]
async fn replay_timeout_and_disconnect_retain_reader_until_the_bounded_read_returns() {
    let (db, network, identity, key) = database(None);
    let c = config();
    let (client, owner) = pool(&c);
    for timeout in [false, true] {
        let state = Arc::new((Mutex::new(false), Condvar::new()));
        let release = Release(state.clone());
        let (entered, rx) = mpsc::sync_channel(1);
        let mut values = records(&db);
        let micro = micro(&mut values, key);
        let mut reader = probe(values);
        reader.gate = Some(Arc::new(Gate { state, entered }));
        let weak = Arc::downgrade(&reader.records);
        let captured = captured(source(reader, network.clone(), &identity), &network)
            .with_native_timeout(if timeout {
                Timeout::After(Duration::from_secs(1))
            } else {
                Timeout::Unbounded
            });
        let ticket = c
            .reserve(&client, Timeout::After(Duration::from_secs(5)))
            .unwrap()
            .submit_replay(move |_| {
                Ok((
                    captured,
                    Plan {
                        point: Point::InMicro(micro),
                        transactions: vec![],
                    },
                ))
            })
            .unwrap();
        rx.recv_timeout(Duration::from_secs(2)).unwrap();
        if timeout {
            assert!(matches!(
                ticket.wait_retained().await,
                Err(admission::Error::NativeTimeout)
            ));
        } else {
            // Dropping the caller's ticket models a disconnected consumer.
            drop(ticket);
        }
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
    }
    retry(&c, &client).await;
    owner.shutdown().await;
}
