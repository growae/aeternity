use super::*;
use crate::channel::{closing, events::Event, report::replay};
use ae_types::Unsigned;

fn status(view: &View<Memory>, block: Hash256, channel: [u8; 32]) -> replay::Resolved {
    let top = replay::metadata(view, block).unwrap();
    let mut cursor =
        replay::Cursor::for_watcher_status(view, 5, top, channel, Default::default(), vec![])
            .unwrap();
    for _ in 0..2 {
        if let Some(result) = cursor.next_page(view, Default::default()).unwrap() {
            assert!(cursor.is_complete());
            return result;
        }
    }
    panic!("short channel history");
}

#[test]
fn watcher_support_matches_native_states_absences_and_reverse_revisits() {
    let fixture: Json = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/erlang_channel_reports.json"
    ))
    .unwrap();
    let channel = channel_id();
    let (mut db, tip, latest) = prepared(channel);
    let view = View::load(db.clone()).unwrap();
    let mut record = view.require_record(tip).unwrap();
    let ae_codec::headers::Header::Key(mut key) = view.require_header(tip).unwrap() else {
        panic!("key")
    };
    // All states are siblings on one immutable source. The selected tip stays
    // different so that a lookup accidentally following it cannot pass.
    let mut insert = |db: &mut Memory, root: Option<Hash256>| {
        record.roots.state.channels = root;
        key.common.state_hash = record.roots.state.hash().0;
        key.nonce += 1;
        let block = Block::Key(key.clone());
        let hash = block.hash().unwrap();
        db.put(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
        db.put(repo::key(repo::RECORDS, hash.0), record.encode());
        hash
    };
    let mut seen = std::collections::BTreeSet::new();
    let mut states = vec![];
    let mut roots = vec![];
    for row in fixture["status"].as_array().unwrap() {
        let result = &row["result"];
        let bytes = result["channel"].as_str().unwrap();
        if !seen.insert(bytes) {
            continue;
        }
        assert_eq!(hash(&row["id"]).0, channel);
        let root = db.root(&json!([[hex::encode(channel), bytes]])).unwrap();
        roots.extend_from_slice(&root.0);
        states.push((insert(&mut db, Some(root)), result));
    }
    assert_eq!(states.len(), 27);
    // Native watcher-support roots in order of first appearance.
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(&roots).0),
        "22f5d129f226eee030ccea9e7307f8d6875a29a11a497dea489705b318e7db36"
    );
    let empty = insert(&mut db, None);
    let missing = insert(&mut db, None);
    db.remove(&repo::key(repo::RECORDS, missing.0));
    let view = View::load(db).unwrap();
    let check = |i: usize| {
        let (block, expected) = states[i];
        let observed = status(&view, block, channel).status.unwrap();
        assert_eq!(observed.latest.unwrap().block, latest);
        let decoded = observed.channel;
        assert_eq!(
            hex::encode(decoded.serialize().unwrap()),
            expected["channel"].as_str().unwrap()
        );
        assert_eq!(decoded.object_version as usize, 1 + i / 9);
        assert_eq!(decoded.is_active(), expected["active"].as_bool().unwrap());
        let version = &expected["version"];
        assert_eq!(
            decoded.round,
            Unsigned::from_decimal(version["round"].as_str().unwrap()).unwrap()
        );
        assert_eq!(
            decoded.locked_until,
            Unsigned::from_decimal(version["locked_until"].as_str().unwrap()).unwrap()
        );
    };
    for i in 0..states.len() {
        check(i);
    }
    let absent = |block, id| {
        let result = status(&view, block, id);
        assert!(result.status.is_none() && result.notifications.is_empty());
        assert_eq!(result.status_credit, 0);
    };
    for &(block, _) in &states {
        absent(block, [0; 32]);
    }
    absent(empty, channel);
    absent(missing, channel);
    absent(missing, [0; 32]);
    for i in (0..states.len()).rev() {
        check(i);
    }
}

#[test]
fn watcher_support_missing_trees_do_not_manufacture_callbacks_or_relax_audits() {
    let channel = channel_id();
    let (mut db, tip, _) = prepared(channel);
    db.remove(&repo::key(repo::RECORDS, tip.0));
    let view = View::load(db).unwrap();
    let top = replay::metadata(&view, tip).unwrap();
    assert_eq!(
        Reader::new(&view, Default::default())
            .unwrap()
            .query_at(channel, tip),
        Err(Error::NoStateTrees)
    );
    assert!(matches!(
        replay::query(&view, 5, top, channel, Default::default(), vec![]),
        Err(replay::Error::Channel(Error::NoStateTrees))
    ));
    let resolved = status(&view, tip, channel);
    let observed =
        closing::Status::from_channel(resolved.status.as_ref().map(|s| s.channel.as_ref()));
    assert_eq!(observed, closing::Status::Absent);
    let mut close = closing::Request::new(closing::Mode::Close {
        minimum_depth: 0.into(),
    });
    let height = Unsigned::from(top.height);
    assert_eq!(
        close.check(&height, &observed),
        Ok(closing::Progress::Waiting {
            check_at: height.clone()
        })
    );
    assert!(!close.is_complete());
    let mut unlock = closing::Request::new(closing::Mode::Unlock);
    assert_eq!(
        unlock.check(&height, &observed),
        Err(closing::Error::InvalidUnlockStatus(closing::Status::Absent))
    );
    assert!(!unlock.is_complete());

    let transaction = hash(&fixture()["transactions"][0]["hash"]);
    let signed = view.transaction(transaction).unwrap().unwrap();
    let event = Event {
        channel,
        transaction,
        kind: signed.transaction().leaf().kind(),
    };
    for events in [vec![], vec![event]] {
        let mut cursor =
            replay::Cursor::for_watcher(&view, 5, top, channel, Default::default(), events)
                .unwrap();
        let result = cursor
            .next_page(&view, Default::default())
            .unwrap()
            .unwrap();
        assert!(result.status.is_none() && result.notifications.is_empty());
    }
}

#[test]
fn watcher_support_keeps_metadata_storage_and_decode_errors_explicit() {
    let channel = channel_id();
    let (db, tip, _) = prepared(channel);
    let view = View::load(db.clone()).unwrap();
    let top = replay::metadata(&view, tip).unwrap();
    let record_key = repo::key(repo::RECORDS, tip.0);
    let mut record = view.require_record(tip).unwrap();
    let root = record.roots.state.channels.unwrap();
    let open = |db: Memory| {
        let view = View::load(db).unwrap();
        replay::Cursor::for_watcher(&view, 5, top, channel, Default::default(), vec![])
    };
    let mut broken = db.clone();
    broken.fault = Some(record_key.clone());
    assert!(matches!(open(broken),
        Err(replay::Error::Channel(Error::Backend(repo::Error::Backend(e)))) if e == "injected"));
    let mut broken = db.clone();
    broken.put(record_key.clone(), vec![0x80]);
    assert!(matches!(
        open(broken),
        Err(replay::Error::Channel(Error::Backend(_)))
    ));
    let mut broken = db.clone();
    broken.remove(&repo::key(repo::NODES, root.0));
    assert!(matches!(
        open(broken),
        Err(replay::Error::Channel(Error::Backend(_)))
    ));
    let mut broken = db.clone();
    record.roots.state.channels = None;
    broken.put(record_key.clone(), record.encode());
    assert!(matches!(
        open(broken),
        Err(replay::Error::Channel(Error::Backend(
            repo::Error::Corrupt("channel state binding")
        )))
    ));
    let mut missing = db;
    missing.remove(&record_key);
    let view = View::load(missing.clone()).unwrap();
    assert!(matches!(
        replay::Cursor::for_watcher_status(&view, 6, top, channel, Default::default(), vec![]),
        Err(replay::Error::Repository(repo::Error::Corrupt(
            "watcher event state binding"
        )))
    ));
    missing.remove(&repo::key(repo::BLOCKS, tip.0));
    assert!(
        matches!(open(missing), Err(replay::Error::Repository(repo::Error::Missing(h))) if h==tip)
    );
}

pub(super) fn check_closing_event(
    mut db: Memory,
    channel: [u8; 32],
    closed_at: Hash256,
    top: Hash256,
) {
    use crate::channel::history::index;

    db.remove(&repo::key(repo::RECORDS, closed_at.0));
    db.remove(&repo::key(repo::RECORDS, top.0));
    let view = View::load(db).unwrap();
    let events = view.channel_events(closed_at).unwrap().unwrap();
    assert_eq!(events.len(), 1);
    let mut full = index::Index::new(index::Limits {
        entries: 1,
        ..Default::default()
    });
    full.record(channel, 0.into(), Hash256::ZERO, &[Hash256([7; 32])])
        .unwrap();
    let current = replay::metadata(&view, closed_at).unwrap();
    assert!(matches!(
        replay::Cursor::new(&view, 7, current, channel, full.clone(), vec![]),
        Err(replay::Error::Index(index::Error::ResourceLimit))
    ));
    for status_only in [false, true] {
        let create = if status_only {
            replay::Cursor::for_watcher_status
        } else {
            replay::Cursor::for_watcher
        };
        let resolve = |block, live, index| {
            let top = replay::metadata(&view, block).unwrap();
            let mut cursor = create(&view, 7, top, channel, index, live).unwrap();
            let resolved = cursor
                .next_page(&view, Default::default())
                .unwrap()
                .unwrap();
            assert!(resolved.status.is_none());
            resolved
        };
        // A retained close at this block or in its ancestry does not enter
        // live history during a fork audit, even with no index capacity left.
        for block in [top, closed_at] {
            let result = resolve(block, vec![], index::Index::default());
            assert!(result.index.is_empty() && result.notifications.is_empty());
        }
        let result = resolve(closed_at, vec![], full.clone());
        assert!(result.notifications.is_empty());
        assert_eq!(result.index.len(), 1);
        assert_eq!(result.index.retained_bytes(), full.retained_bytes());
        assert_eq!(result.index.latest(channel), full.latest(channel));
        assert!(matches!(
            create(&view, 7, current, channel, full.clone(), events.clone()),
            Err(replay::Error::Index(index::Error::ResourceLimit))
        ));
        // A conflicting live close enters history under its own hash, but
        // cannot supply a close report from the other transaction's journal.
        let mut unrelated = events[0];
        unrelated.transaction = Hash256::ZERO;
        let result = resolve(closed_at, vec![unrelated], index::Index::default());
        assert!(result.notifications.is_empty());
        assert_eq!(
            result
                .index
                .latest(channel)
                .unwrap()
                .unwrap()
                .entry
                .transaction,
            unrelated.transaction
        );
        let result = resolve(closed_at, events.clone(), index::Index::default());
        let entry = result.index.latest(channel).unwrap().unwrap().entry;
        assert_eq!(entry.block, closed_at);
        assert_eq!(entry.transaction, events[0].transaction);
        if status_only {
            assert!(result.notifications.is_empty());
        } else {
            assert_eq!(result.notifications.len(), 1);
            let replay::Notification::Closed { report, .. } = &result.notifications[0].0 else {
                panic!("close")
            };
            assert_eq!(report.fields.block, closed_at);
            assert_eq!(report.fields.transaction_hash, events[0].transaction);
        }
    }
}
