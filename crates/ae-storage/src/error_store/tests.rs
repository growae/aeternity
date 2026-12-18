use super::{Selector::*, *};
use std::{sync::Barrier, time::Instant};

fn entry(table: &str, key: &[u8], reason: &[u8], timestamp_ms: u64) -> Entry {
    Entry {
        table: table.into(),
        key: key.into(),
        reason: reason.into(),
        timestamp_ms,
    }
}

#[test]
fn exact_take_retains_distinct_objects_in_bag_order() {
    let store = ErrorStore::start().unwrap();
    let first = entry("blocks", &[0, 255], b"busy", u64::MAX - 1);
    let second = entry("blocks", &[0, 255], b"retry", u64::MAX - 1);
    let third = entry("blocks", &[0, 255], b"busy", u64::MAX);
    for row in [&first, &second, &first, &third, &second] {
        store.record(row.clone());
    }
    assert!(store.check(&[]).is_empty());
    assert!(store.check(&[Key("blocks", &[0])]).is_empty());
    let key = Key("blocks", &[0, 255]);
    assert_eq!(store.check(&[key, key]), [first.clone(), second, third]);
    assert!(store.check(&[key]).is_empty());
    store.record(first.clone());
    assert_eq!(store.check(&[key]), [first]);
}

#[test]
fn overlapping_selectors_consume_in_request_order_and_isolate_tables() {
    let store = ErrorStore::start().unwrap();
    let a = entry("accounts", b"id", b"busy", u64::MAX);
    let b = entry("accounts", b"", b"empty key", u64::MAX);
    let c = entry("blocks", b"id", b"busy", u64::MAX);
    let d = entry("peers", b"id", b"busy", u64::MAX);
    for row in [&a, &b, &c, &d] {
        store.record(row.clone());
    }
    let request = [
        Table("missing"),
        Key("accounts", b""),
        Table("blocks"),
        Key("blocks", b"id"),
        Table("accounts"),
        Table("accounts"),
    ];
    assert_eq!(store.check(&request), [b, c, a]);
    assert!(store.check(&request).is_empty());
    assert_eq!(store.check(&[Table("peers")]), [d]);
}

#[test]
fn whole_table_drains_all_keys_without_assuming_traversal_order() {
    let store = ErrorStore::start().unwrap();
    let expected: Vec<_> = (0..16)
        .map(|k| entry("blocks", &[k], &[255 - k], u64::MAX))
        .collect();
    for row in &expected {
        store.record(row.clone());
    }
    let mut rows = store.check(&[Table("blocks")]);
    rows.sort_by_key(|row| row.key[0]);
    assert_eq!(rows, expected);
    assert!(store.check(&[Table("blocks")]).is_empty());
}

#[test]
fn only_sweeps_expire_entries_and_the_cutoff_is_strict() {
    assert_eq!(INTERVAL_MS, 10_000);
    let store = ErrorStore::with_interval(Duration::from_secs(3600)).unwrap();
    let old = entry("accounts", b"a", b"busy", 9_999);
    let at = entry("accounts", b"a", b"busy", 10_000);
    let new = entry("accounts", b"a", b"busy", 10_001);
    let future = entry("accounts", b"a", b"busy", 30_000);
    store.record(old.clone());
    assert_eq!(store.check(&[Table("accounts")]), [old.clone()]);
    for row in [&old, &at, &new, &future] {
        store.record(row.clone());
    }
    store.record(entry("accounts", b"b", b"busy", 0));
    store.record(entry("blocks", b"a", b"busy", 0));
    {
        let mut tables = store.tables.lock().unwrap();
        collect(&mut tables, 1);
        assert_eq!(tables["blocks"][b"a".as_slice()].len(), 1);
        collect(&mut tables, 20_000);
        assert_eq!(tables.len(), 1);
        assert_eq!(tables["accounts"].len(), 1);
    }
    assert_eq!(store.check(&[Table("accounts")]), [at, new, future]);
}

#[test]
fn collector_rearms_and_owner_drop_joins_the_worker() {
    let store = ErrorStore::with_interval(Duration::from_millis(5)).unwrap();
    let tables = Arc::downgrade(&store.tables);
    for _ in 0..2 {
        store.record(entry("accounts", b"a", b"old", 0));
        let deadline = Instant::now() + Duration::from_secs(5);
        while !store.tables.lock().unwrap().is_empty() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
    }
    store.record(entry("accounts", b"a", b"retained", u64::MAX));
    drop(store);
    assert!(tables.upgrade().is_none());
    let fresh = ErrorStore::start().unwrap();
    assert!(fresh.check(&[Table("accounts")]).is_empty());
}

#[test]
fn concurrent_key_takes_deliver_each_error_once() {
    let store = ErrorStore::start().unwrap();
    let row = entry("blocks", b"hash", b"busy", u64::MAX);
    store.record(row.clone());
    let barrier = Barrier::new(2);
    let take = || {
        barrier.wait();
        store.check(&[Key("blocks", b"hash")])
    };
    let mut result = thread::scope(|scope| {
        let first = scope.spawn(take);
        let second = take();
        [first.join().unwrap(), second]
    });
    result.sort_by_key(Vec::len);
    assert_eq!(result, [vec![], vec![row]]);
}
