use super::*;

#[test]
fn paginated_channel_history_matches_every_native_case_without_reordering_or_duplicates() {
    let fixture = fixture();
    for top in 1..=6 {
        let (db, hashes) = graph(&fixture, top);
        let view = View::load(db).unwrap();
        for row in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["top"] == top)
        {
            for (blocks, results) in [(1, 1), (2, 2), (4, 64)] {
                let cursor = query::Cursor::new(
                    &view,
                    hash(&row["channel"]).0,
                    stop(&row["stop"], &hashes),
                    Default::default(),
                );
                if row["result"]["status"] == "bad_stop_condition" {
                    assert!(matches!(cursor, Err(query::Error::BadStopCondition)));
                    continue;
                }
                let mut cursor = cursor.unwrap();
                let mut pages = vec![];
                for _ in 0..32 {
                    let page = cursor
                        .next_page(
                            &view,
                            query::Limits {
                                blocks,
                                results,
                                ..Default::default()
                            },
                        )
                        .unwrap();
                    assert_eq!(page.tip, hashes[top - 1]);
                    assert_eq!(page.revision, top as u64);
                    assert!(page.entries.len() <= results);
                    pages.push(page.entries);
                    if page.complete {
                        break;
                    }
                }
                assert!(cursor.is_complete(), "{row:?}");
                let entries = pages
                    .into_iter()
                    .rev()
                    .flatten()
                    .map(|entry| entry.transaction)
                    .collect::<Vec<_>>();
                assert_eq!(
                    entries,
                    row["result"]["hashes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(hash)
                        .collect::<Vec<_>>(),
                    "{row:?}"
                );
                assert!(matches!(
                    cursor.next_page(&view, Default::default()),
                    Err(query::Error::Completed)
                ));
            }
        }
    }
}

#[test]
fn history_pages_keep_positions_on_failure_accept_growth_and_reject_retired_anchors() {
    let fixture = fixture();
    let channel = hash(&fixture["cases"][0]["channel"]).0;
    let (mut db, hashes) = graph(&fixture, 6);
    let original = View::load(db.clone()).unwrap();
    let expected = query::read(
        &original,
        channel,
        query::Stop::Block(None),
        Default::default(),
    )
    .unwrap();
    let mut cursor = query::Cursor::new(
        &original,
        channel,
        query::Stop::Block(None),
        Default::default(),
    )
    .unwrap();
    for limits in [
        query::Limits {
            blocks: 0,
            ..Default::default()
        },
        query::Limits {
            results: 0,
            ..Default::default()
        },
        query::Limits {
            transactions: 0,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            cursor.next_page(&original, limits),
            Err(query::Error::InvalidPageLimits)
        ));
    }
    assert!(matches!(
        cursor.next_page(
            &original,
            query::Limits {
                reads: point::Limits {
                    reads: 3,
                    ..Default::default()
                },
                ..Default::default()
            }
        ),
        Err(query::Error::ResourceLimit)
    ));
    db.fault = Some(repo::key(repo::BLOCKS, hashes[4].0));
    assert!(matches!(
        cursor.next_page(&View::load(db.clone()).unwrap(), Default::default()),
        Err(query::Error::Repository(repo::Error::Backend(_)))
    ));
    db.fault = None;
    // A cumulative read budget ends a page after real progress; it does not
    // discard those entries or consume the block that could not be read.
    let page = cursor
        .next_page(
            &original,
            query::Limits {
                reads: point::Limits {
                    reads: 5,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(page.entries, expected.entries[expected.entries.len() - 1..]);
    assert!(!page.complete);
    assert!(matches!(
        cursor.next_page(
            &original,
            query::Limits {
                transactions: 1,
                ..Default::default()
            }
        ),
        Err(query::Error::ResourceLimit)
    ));
    let older = cursor.next_page(&original, Default::default()).unwrap();
    assert!(older.complete);
    assert_eq!([older.entries, page.entries].concat(), expected.entries);

    let (mut db, hashes) = graph(&fixture, 5);
    let before = View::load(db.clone()).unwrap();
    let mut cursor = query::Cursor::new(
        &before,
        channel,
        query::Stop::Block(None),
        Default::default(),
    )
    .unwrap();
    let expected = query::read(
        &before,
        channel,
        query::Stop::Block(None),
        Default::default(),
    )
    .unwrap();
    db.put(repo::key(repo::CANONICAL, hashes[5].0), vec![]);
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: 6,
            tip: Some(hashes[5]),
        }
        .encode(),
    );
    let mut growing = cursor.clone();
    let page = growing
        .next_page(&View::load(db.clone()).unwrap(), Default::default())
        .unwrap();
    assert_eq!(page.entries, expected.entries);
    assert_eq!(page.tip, hashes[4]);
    assert_eq!(page.revision, 5);
    db.remove(&repo::key(repo::CANONICAL, hashes[4].0));
    assert!(matches!(
        cursor.next_page(&View::load(db.clone()).unwrap(), Default::default()),
        Err(query::Error::SnapshotChanged)
    ));
    assert_eq!(
        cursor
            .next_page(&before, Default::default())
            .unwrap()
            .entries,
        expected.entries
    );
    let mut foreign = query::Cursor::new(
        &before,
        channel,
        query::Stop::Block(None),
        Default::default(),
    )
    .unwrap();
    let mut identity = before.identity().clone();
    identity.network = b"another-network".to_vec();
    db.put(repo::IDENTITY.to_vec(), identity.encode());
    assert!(matches!(
        foreign.next_page(&View::load(db).unwrap(), Default::default()),
        Err(query::Error::SnapshotChanged)
    ));
}

#[test]
fn old_channel_histories_finish_in_bounded_pages_across_thousands_of_key_blocks() {
    let fixture = fixture();
    let channel = hash(&fixture["cases"][0]["channel"]).0;
    let (mut db, hashes) = graph(&fixture, 6);
    let initial = View::load(db.clone()).unwrap();
    let expected = query::read(
        &initial,
        channel,
        query::Stop::Block(None),
        Default::default(),
    )
    .unwrap();
    let mut previous = hashes[5];
    let mut key = hashes[2];
    for height in 3..5003 {
        let block = Block::Key(KeyHeader {
            common: CommonHeader {
                version: 1,
                height,
                previous_hash: previous.0,
                previous_key_hash: key.0,
                state_hash: [0; 32],
            },
            miner: [0; 32],
            beneficiary: [0; 32],
            target: 0x2100ffff,
            seal: [0; 42],
            nonce: height,
            time: height,
            info: None,
            hole: false,
            end_of_epoch: false,
        });
        let hash = block.hash().unwrap();
        db.put(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
        db.put(repo::key(repo::CANONICAL, hash.0), vec![]);
        previous = hash;
        key = hash;
    }
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: 5006,
            tip: Some(previous),
        }
        .encode(),
    );
    let view = View::load(db).unwrap();
    assert!(matches!(
        query::read(&view, channel, query::Stop::Block(None), Default::default()),
        Err(query::Error::ResourceLimit)
    ));
    let mut cursor =
        query::Cursor::new(&view, channel, query::Stop::Block(None), Default::default()).unwrap();
    let mut pages = vec![];
    let mut empty = 0;
    for _ in 0..100 {
        let page = cursor
            .next_page(
                &view,
                query::Limits {
                    blocks: 128,
                    results: 1,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(page.tip, previous);
        assert_eq!(page.revision, 5006);
        if page.entries.is_empty() {
            empty += 1;
        }
        pages.push(page.entries);
        if page.complete {
            break;
        }
    }
    assert!(cursor.is_complete());
    assert!(empty > 30);
    assert_eq!(
        pages.into_iter().rev().flatten().collect::<Vec<_>>(),
        expected.entries
    );
}
