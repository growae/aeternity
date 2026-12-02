use super::*;
use crate::{block::MicroBlock, channel::history as query};
use ae_codec::headers::MicroHeader;
use ae_tx::{SignedTransaction, Transaction};

mod pagination;
mod reports;

fn fixture() -> Json {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_history.json"
    ))
    .unwrap()
}
fn hash(value: &Json) -> Hash256 {
    Hash256(
        hex::decode(value.as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
}
fn graph(fixture: &Json, top: usize) -> (Memory, Vec<Hash256>) {
    let txs: Vec<SignedTransaction<Transaction>> = fixture["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let tx =
                SignedTransaction::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap())
                    .unwrap();
            assert_eq!(tx.hash(), hash(&row["hash"]));
            tx
        })
        .collect();
    let mut db = Memory::default();
    for tx in &txs {
        db.put(repo::key(repo::TRANSACTIONS, tx.hash().0), tx.encode());
    }
    let mut hashes = vec![];
    let mut previous = Hash256::ZERO;
    let mut key = Hash256::ZERO;
    let mut height = 0;
    for (index, row) in fixture["graph"].as_array().unwrap().iter().enumerate() {
        let common = CommonHeader {
            version: 1,
            height,
            previous_hash: previous.0,
            previous_key_hash: key.0,
            state_hash: [0; 32],
        };
        let block = if row["kind"] == "key" {
            Block::Key(KeyHeader {
                common,
                miner: [0; 32],
                beneficiary: [0; 32],
                target: 0x2100ffff,
                seal: [0; 42],
                nonce: index as u64 + fixture["header_seed"].as_u64().unwrap_or(0),
                time: index as u64,
                info: None,
                hole: false,
                end_of_epoch: false,
            })
        } else {
            Block::Micro(MicroBlock {
                header: MicroHeader {
                    common,
                    transactions_hash: [0; 32],
                    time: index as u64,
                    proof_of_fraud: None,
                    signature: [0; 64],
                },
                transactions: row["transactions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|id| txs[id.as_u64().unwrap() as usize - 1].clone())
                    .collect(),
                proof: None,
            })
        };
        let bh = block.hash().unwrap();
        db.put(repo::key(repo::BLOCKS, bh.0), block.encode().unwrap());
        if index < top {
            db.put(repo::key(repo::CANONICAL, bh.0), vec![]);
            if let Block::Micro(m) = &block {
                for tx in &m.transactions {
                    db.put(repo::key(repo::LOCATIONS, tx.hash().0), bh.0.to_vec());
                }
            }
        }
        if matches!(block, Block::Key(_)) {
            key = bh;
            height += 1;
        }
        hashes.push(bh);
        previous = bh;
    }
    db.put(
        repo::IDENTITY.to_vec(),
        Identity::new(&NetworkProfile::mainnet(), hashes[0], Hash256::ZERO).encode(),
    );
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: top as u64,
            tip: Some(hashes[top - 1]),
        }
        .encode(),
    );
    (db, hashes)
}
fn stop(row: &Json, hashes: &[Hash256]) -> query::Stop {
    if let Some(value) = row.get("transaction") {
        query::Stop::Transaction(hash(value))
    } else {
        query::Stop::Block(row["block"].as_u64().map(|index| {
            hashes
                .get(index as usize - 1)
                .copied()
                .unwrap_or(Hash256([99; 32]))
        }))
    }
}

#[test]
fn original_channel_history_order_stop_conditions_and_wrapper_filtering_match() {
    let fixture = fixture();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 528);
    for top in 1..=6 {
        let (db, hashes) = graph(&fixture, top);
        let view = View::load(db).unwrap();
        for row in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["top"] == top)
        {
            let got = query::read(
                &view,
                hash(&row["channel"]).0,
                stop(&row["stop"], &hashes),
                Default::default(),
            );
            if row["result"]["status"] == "bad_stop_condition" {
                assert!(
                    matches!(got, Err(query::Error::BadStopCondition)),
                    "{row:?}: {got:?}"
                );
            } else {
                let got = got.unwrap();
                assert_eq!(got.tip, hashes[top - 1]);
                assert_eq!(got.revision, top as u64);
                assert_eq!(
                    got.entries
                        .iter()
                        .map(|e| e.transaction)
                        .collect::<Vec<_>>(),
                    row["result"]["hashes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(hash)
                        .collect::<Vec<_>>(),
                    "{row:?}"
                );
                for e in got.entries {
                    assert_eq!(view.location(e.transaction).unwrap(), Some(e.block));
                }
            }
        }
    }
}

#[test]
fn channel_history_is_snapshot_bound_and_rejects_incomplete_or_over_budget_reads() {
    let fixture = fixture();
    let channel = hash(&fixture["cases"][0]["channel"]).0;
    let (mut db, hashes) = graph(&fixture, 6);
    let view = View::load(db.clone()).unwrap();
    let original =
        query::read(&view, channel, query::Stop::Block(None), Default::default()).unwrap();
    assert!(!original.entries.is_empty());
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: 7,
            tip: Some(hashes[2]),
        }
        .encode(),
    );
    let earlier = query::read(
        &View::load(db.clone()).unwrap(),
        channel,
        query::Stop::Block(None),
        Default::default(),
    )
    .unwrap();
    assert!(earlier.entries.len() < original.entries.len());
    assert_eq!(
        query::read(&view, channel, query::Stop::Block(None), Default::default()).unwrap(),
        original
    );
    for limits in [
        query::Limits {
            blocks: 0,
            ..Default::default()
        },
        query::Limits {
            transactions: 0,
            ..Default::default()
        },
        query::Limits {
            results: 0,
            ..Default::default()
        },
        query::Limits {
            reads: point::Limits {
                reads: 0,
                ..Default::default()
            },
            ..Default::default()
        },
    ] {
        assert!(matches!(
            query::read(&view, channel, query::Stop::Block(None), limits),
            Err(query::Error::ResourceLimit)
        ));
    }
    let last = original.entries.last().unwrap().transaction;
    assert!(
        query::read(
            &view,
            channel,
            query::Stop::Transaction(last),
            query::Limits {
                results: 0,
                ..Default::default()
            }
        )
        .unwrap()
        .entries
        .is_empty()
    );
    db.remove(&repo::key(repo::BLOCKS, hashes[1].0));
    assert!(matches!(
        query::read(
            &View::load(db.clone()).unwrap(),
            channel,
            query::Stop::Block(None),
            Default::default()
        ),
        Err(query::Error::Repository(repo::Error::Missing(_)))
    ));
    db.fault = Some(repo::key(repo::BLOCKS, hashes[2].0));
    assert!(matches!(
        query::read(
            &View::load(db).unwrap(),
            channel,
            query::Stop::Block(None),
            Default::default()
        ),
        Err(query::Error::Repository(repo::Error::Backend(_)))
    ));
}
