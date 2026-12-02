use super::*;
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_history_index.json"
    ))
    .unwrap()
}
fn hash(value: &Value) -> Hash256 {
    Hash256(
        hex::decode(value.as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
}
fn height(value: &Value) -> Unsigned {
    Unsigned::from_decimal(value.as_str().unwrap()).unwrap()
}
fn channel(n: u64) -> [u8; 32] {
    let mut key = [0; 32];
    key[24..].copy_from_slice(&n.to_be_bytes());
    key
}
fn latest(index: &Index, channel: [u8; 32]) -> Value {
    match index.latest(channel) {
        Ok(None) => Value::Null,
        Ok(Some(value)) => {
            json!({"tx":hex::encode(value.entry.transaction.0),"block":hex::encode(value.entry.block.0)})
        }
        Err(Error::EmptyEntry) => json!({"error":"empty"}),
        Err(error) => panic!("{error:?}"),
    }
}

#[test]
fn native_history_index_matches_insert_replace_same_height_order_and_selected_fork_trimming() {
    let f = fixture();
    let traces = f["traces"].as_array().unwrap();
    assert_eq!(traces.len(), 18);
    let mut steps = 0;
    for trace in traces {
        let mut index = Index::default();
        for row in trace.as_array().unwrap() {
            match row["op"].as_str().unwrap() {
                "put" => {
                    let txs: Vec<_> = row["transactions"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(hash)
                        .collect();
                    index
                        .record(
                            channel(row["channel"].as_u64().unwrap()),
                            height(&row["height"]),
                            hash(&row["block"]),
                            &txs,
                        )
                        .unwrap();
                }
                "trim" => {
                    let channels: Vec<_> = row["channels"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| channel(v.as_u64().unwrap()))
                        .collect();
                    index.trim_after(&channels, &height(&row["height"]));
                }
                _ => panic!("operation"),
            }
            assert_eq!(index.len(), row["entries"].as_u64().unwrap() as usize);
            for ch in 1..=3 {
                assert_eq!(
                    latest(&index, channel(ch)),
                    row["latest"][ch as usize - 1],
                    "{row}"
                );
            }
            steps += 1;
        }
    }
    assert_eq!(steps, 216);
}

#[test]
fn original_full_history_audits_select_the_index_maximum_instead_of_last_chain_transaction() {
    let f = fixture();
    let rows = f["audits"].as_array().unwrap();
    assert_eq!(rows.len(), 48);
    let mut earlier = 0;
    for row in rows {
        let ch = hash(&row["channel"]).0;
        let mut index = Index::default();
        for tx in row["found"].as_array().unwrap() {
            let block = row["blocks"]
                .as_array()
                .unwrap()
                .iter()
                .find(|b| b["transactions"].as_array().unwrap().contains(tx))
                .unwrap();
            // Native fallback logs one found transaction at a time, replacing
            // earlier entries from that block. Found is chronological.
            index
                .record(
                    ch,
                    height(&block["height"]),
                    hash(&block["hash"]),
                    &[hash(tx)],
                )
                .unwrap();
        }
        assert_eq!(latest(&index, ch), row["latest"], "{row}");
        if let Some(last) = row["found"].as_array().unwrap().last()
            && row["latest"]["tx"] != *last
        {
            earlier += 1;
        }
    }
    assert!(earlier > 0);
}

#[test]
fn history_index_capacity_failures_are_atomic_and_removal_returns_credit() {
    let mut index = Index::new(Limits {
        entries: 2,
        bytes: 1026,
    });
    let a = channel(1);
    let b = channel(2);
    let block = Hash256([1; 32]);
    let tx = Hash256([2; 32]);
    index.record(a, 1.into(), block, &[tx]).unwrap();
    index.record(b, 1.into(), block, &[tx]).unwrap();
    assert_eq!(index.retained_bytes(), 1026);
    let before = index.latest(a).unwrap();
    assert_eq!(
        index.record(a, 2.into(), block, &[Hash256::ZERO]),
        Err(Error::ResourceLimit)
    );
    assert_eq!(index.latest(a).unwrap(), before);
    assert_eq!(index.retained_bytes(), 1026);
    // Replacement consumes no additional entry, including explicit empty data.
    index.record(a, 1.into(), block, &[]).unwrap();
    assert_eq!(index.latest(a), Err(Error::EmptyEntry));
    index
        .record(a, 1.into(), block, &[tx, Hash256::ZERO])
        .unwrap();
    assert_eq!(
        index.latest(a).unwrap().unwrap().entry.transaction,
        Hash256::ZERO
    );
    index.remove_channel(a);
    assert_eq!(index.len(), 1);
    assert_eq!(index.retained_bytes(), 513);
    index.remove_channel(a);
    let enormous = Unsigned::from_field_bytes(&vec![1; 514]).unwrap();
    assert_eq!(
        index.record(a, enormous, block, &[tx]),
        Err(Error::ResourceLimit)
    );
    assert_eq!(index.retained_bytes(), 513);
    index.trim_after(&[b], &0.into());
    assert!(index.is_empty());
    assert_eq!(index.retained_bytes(), 0);
}
