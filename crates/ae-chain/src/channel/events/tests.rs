use super::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn hash(n: u64) -> Hash256 {
    let mut bytes = [0; 32];
    bytes[24..].copy_from_slice(&n.to_be_bytes());
    Hash256(bytes)
}
fn number(hash: Hash256) -> u64 {
    u64::from_be_bytes(hash.0[24..].try_into().unwrap())
}
fn event(n: u64) -> Event {
    Event {
        channel: hash(1).0,
        transaction: hash(n),
        kind: TransactionKind::ChannelDeposit,
    }
}
#[test]
fn native_window_replays_duplicate_types_rotations_and_in_place_updates() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_watcher.json"
    ))
    .unwrap();
    let rows = fixture["tx_log"].as_array().unwrap();
    assert_eq!(rows.len(), 197);
    let mut log = Log::default();
    for row in rows {
        log.record(
            hash(row["block"].as_u64().unwrap()),
            Event {
                channel: hash(row["channel"].as_u64().unwrap()).0,
                transaction: hash(row["tx"].as_u64().unwrap()),
                kind: match row["kind"].as_str().unwrap() {
                    "channel_deposit_tx" => TransactionKind::ChannelDeposit,
                    "channel_withdraw_tx" => TransactionKind::ChannelWithdraw,
                    "channel_close_mutual_tx" => TransactionKind::ChannelCloseMutual,
                    other => panic!("{other}"),
                },
            },
        )
        .unwrap();
        let window: Vec<_> = log.current.iter().rev().chain(log.previous.iter().rev()).map(|block| {
            let mut channels: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
            for event in &block.events { channels.entry(number(Hash256(event.channel))).or_default().push(number(event.transaction)); }
            json!({"block":number(block.hash), "channels":channels.into_iter().map(|(channel,transactions)| json!({"channel":channel,"transactions":transactions})).collect::<Vec<_>>()})
        }).collect();
        assert_eq!(json!(window), row["window"], "{row}");
        assert_eq!(log.blocks(), window.len());
        assert_eq!(
            log.events(),
            log.current
                .iter()
                .chain(&log.previous)
                .map(|b| b.events.len())
                .sum::<usize>()
        );
    }
}
#[test]
fn capacity_is_atomic_and_rotation_releases_only_the_oldest_generation() {
    let mut log = Log::new(60);
    for n in 1..=60 {
        log.record(hash(n), event(n)).unwrap();
    }
    assert_eq!(log.record(hash(60), event(61)), Err(ResourceLimit));
    assert_eq!(log.events(), 60);
    // Duplicate does not consume credit, even with altered channel metadata.
    let mut duplicate = event(60);
    duplicate.channel = hash(9).0;
    log.record(hash(60), duplicate).unwrap();
    assert_eq!(log.for_block(hash(60)).unwrap(), &[event(60)]);
    log.record(hash(61), event(61)).unwrap();
    assert_eq!((log.blocks(), log.events()), (31, 31));
    assert!(log.for_block(hash(30)).is_none());
    assert!(log.for_block(hash(31)).is_some());
    let mut zero = Log::new(0);
    assert_eq!(zero.record(hash(1), event(1)), Err(ResourceLimit));
    assert_eq!((zero.blocks(), zero.events()), (0, 0));
}
