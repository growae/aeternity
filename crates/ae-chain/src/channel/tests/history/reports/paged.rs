use super::*;
use crate::channel::{history, report::replay};

fn aged() -> (Memory, Hash256, Hash256) {
    let channel = channel_id();
    let (mut db, mut tip, latest) = prepared(channel);
    let initial = View::load(db.clone()).unwrap();
    let record = initial.require_record(tip).unwrap();
    let ae_codec::headers::Header::Key(mut key) = initial.require_header(tip).unwrap() else {
        panic!()
    };
    for _ in 0..5000 {
        key.common.previous_hash = tip.0;
        key.common.previous_key_hash = tip.0;
        key.common.height += 1;
        key.nonce += 1;
        key.time += 1;
        let block = Block::Key(key.clone());
        tip = block.hash().unwrap();
        db.put(repo::key(repo::BLOCKS, tip.0), block.encode().unwrap());
        db.put(repo::key(repo::RECORDS, tip.0), record.encode());
        db.put(repo::key(repo::CANONICAL, tip.0), vec![]);
    }
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: 5005,
            tip: Some(tip),
        }
        .encode(),
    );
    (db, tip, latest)
}

#[test]
fn old_channel_reports_page_to_the_latest_effect_without_rebuilding_all_history() {
    let channel = channel_id();
    let (db, tip, latest) = aged();
    let view = View::load(db).unwrap();
    let top = replay::metadata(&view, tip).unwrap();
    assert!(matches!(
        replay::query(&view, 5005, top, channel, Default::default(), vec![]),
        Err(replay::Error::History(history::Error::ResourceLimit))
    ));
    let mut cursor =
        replay::Cursor::new(&view, 5005, top, channel, Default::default(), vec![]).unwrap();
    let mut pages = 0;
    let resolved = loop {
        pages += 1;
        assert!(pages < 100);
        if let Some(resolved) = cursor
            .next_page(
                &view,
                history::Limits {
                    blocks: 128,
                    ..Default::default()
                },
            )
            .unwrap()
        {
            break resolved;
        }
    };
    assert!(pages > 30 && cursor.is_complete());
    let selected = resolved.status.unwrap().latest.unwrap();
    assert_eq!(selected.block, latest);
    assert_eq!(
        selected.transaction.hash(),
        hash(&fixture()["transactions"][6]["hash"])
    );
    assert_eq!(resolved.index.len(), 1);
    assert!(matches!(
        cursor.next_page(&view, Default::default()),
        Err(replay::Error::History(history::Error::Completed))
    ));
}

#[test]
fn paged_reports_preserve_position_on_read_failure_and_follow_the_captured_branch() {
    let channel = channel_id();
    let (mut db, tip, latest) = aged();
    let original = View::load(db.clone()).unwrap();
    let top = replay::metadata(&original, tip).unwrap();
    let mut cursor =
        replay::Cursor::new(&original, 5005, top, channel, Default::default(), vec![]).unwrap();
    let small = history::Limits {
        blocks: 128,
        ..Default::default()
    };
    for _ in 0..3 {
        assert!(cursor.next_page(&original, small).unwrap().is_none());
    }
    let mut retry = cursor.clone();
    assert!(matches!(
        cursor.next_page(
            &original,
            history::Limits {
                reads: point::Limits {
                    reads: 1,
                    ..Default::default()
                },
                ..small
            }
        ),
        Err(replay::Error::Repository(repo::Error::ResourceLimit))
            | Err(replay::Error::History(history::Error::ResourceLimit))
    ));
    let mut foreign = db.clone();
    let mut identity = original.identity().clone();
    identity.network = b"foreign-report-source".to_vec();
    foreign.put(repo::IDENTITY.to_vec(), identity.encode());
    assert!(matches!(
        cursor.next_page(&View::load(foreign).unwrap(), small),
        Err(replay::Error::History(history::Error::SnapshotChanged))
    ));
    // The selected tip can move away while a publication still needs its
    // historical report. Retained immutable records remain the authority.
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: 5006,
            tip: Some(latest),
        }
        .encode(),
    );
    db.remove(&repo::key(repo::CANONICAL, tip.0));
    let moved = View::load(db.clone()).unwrap();
    let mut steps = [0, 0];
    for (index, cursor) in [&mut cursor, &mut retry].into_iter().enumerate() {
        loop {
            steps[index] += 1;
            assert!(steps[index] < 100);
            if let Some(report) = cursor.next_page(&moved, small).unwrap() {
                assert_eq!(report.status.unwrap().latest.unwrap().block, latest);
                break;
            }
        }
    }
    assert_eq!(steps[0], steps[1]);
    let mut retired =
        replay::Cursor::new(&original, 5005, top, channel, Default::default(), vec![]).unwrap();
    db.remove(&repo::key(repo::BLOCKS, tip.0));
    assert!(
        matches!(retired.next_page(&View::load(db).unwrap(), small), Err(replay::Error::History(history::Error::Repository(repo::Error::Missing(hash)))) if hash == tip)
    );
}
