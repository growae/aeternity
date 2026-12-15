use super::*;
use crate::channel::report::{
    Previous,
    observation::{self, Error as ObserveError, Limits as ObserveLimits},
};
use serde_json::json;

mod paged;
mod recovery;
mod watcher_support;

fn prepared(channel: [u8; 32]) -> (Memory, Hash256, Hash256) {
    prepared_at(channel, 4, 0)
}
fn prepared_at(channel: [u8; 32], top: usize, seed: u64) -> (Memory, Hash256, Hash256) {
    let mut f = fixture();
    f["header_seed"] = json!(seed);
    let (mut db, hashes) = graph(&f, top);
    let state = super::super::fixture();
    let encoded = &state["dispatcher"][0]["channels"][0][1];
    let root = db.root(&json!([[hex::encode(channel), encoded]]));
    let record = Record {
        roots: Roots {
            state: StateRoots {
                channels: root,
                ..Default::default()
            },
            names: None,
            oracles: None,
        },
        difficulty: 1.into(),
        fees: 0.into(),
        fraud: false,
        fork: Hash256::ZERO,
    };
    let mut header = View::load(db.clone())
        .unwrap()
        .require_header(hashes[2])
        .unwrap();
    let ae_codec::headers::Header::Key(ref mut key) = header else {
        panic!("key")
    };
    key.common.height += 1;
    key.common.previous_hash = hashes[top - 1].0;
    key.common.state_hash = record.roots.state.hash().0;
    let block = Block::Key(key.clone());
    let tip = block.hash().unwrap();
    db.put(repo::key(repo::BLOCKS, tip.0), block.encode().unwrap());
    db.put(repo::key(repo::RECORDS, tip.0), record.encode());
    db.put(repo::key(repo::CANONICAL, tip.0), vec![]);
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: 5,
            tip: Some(tip),
        }
        .encode(),
    );
    (db, tip, hashes[3])
}

#[test]
fn report_audits_select_latest_chain_transaction_in_both_hash_orders() {
    let channel = channel_id();
    let f = fixture();
    let newer_tx = hash(&f["transactions"][11]["hash"]);
    let mut older_wins = 0;
    let mut newer_wins = 0;
    for seed in 0..16 {
        let (db, _, older_block) = prepared_at(channel, 6, seed);
        let view = View::load(db).unwrap();
        let newer_block = view.location(newer_tx).unwrap().unwrap();
        assert_eq!(
            view.require_header(older_block).unwrap().common().height,
            view.require_header(newer_block).unwrap().common().height
        );
        let selected = observation::read(&view, channel, &Previous::Unknown, Default::default())
            .unwrap()
            .status
            .unwrap()
            .latest
            .unwrap();
        if older_block > newer_block {
            older_wins += 1;
        } else {
            newer_wins += 1;
        }
        assert_eq!(selected.block, newer_block);
        assert_eq!(selected.transaction.hash(), newer_tx);
        // The first matching block on this branch is the complete answer;
        // older blocks need not be scanned merely to compare their hashes.
        let bounded = observation::read(
            &view,
            channel,
            &Previous::Unknown,
            ObserveLimits {
                blocks: 2,
                ..Default::default()
            },
        )
        .unwrap()
        .status
        .unwrap()
        .latest
        .unwrap();
        assert_eq!(bounded.block, newer_block);
        assert_eq!(bounded.transaction.hash(), newer_tx);
    }
    assert!(older_wins > 0 && newer_wins > 0);
}
fn channel_id() -> [u8; 32] {
    let f = fixture();
    let tx = SignedTransaction::decode(
        &hex::decode(f["transactions"][0]["signed"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    ae_execution::channels::channel_key(&tx).unwrap()
}

#[test]
fn committed_channel_events_report_the_new_microblock_in_both_hash_orders() {
    use crate::channel::{events::Event, history::index::Index, report::replay};
    let channel = channel_id();
    let latest_tx = hash(&fixture()["transactions"][11]["hash"]);
    let mut older_wins = 0;
    let mut newer_wins = 0;
    for seed in 0..16 {
        let (mut db, tip, older_block) = prepared_at(channel, 6, seed);
        let view = View::load(db.clone()).unwrap();
        let old_location = view.location(latest_tx).unwrap().unwrap();
        let record = view.require_record(tip).unwrap();
        let Block::Micro(mut micro) = view.require_block(old_location).unwrap() else {
            panic!("microblock")
        };
        micro.header.common.state_hash = record.roots.state.hash().0;
        let signed = micro.transactions.last().unwrap().clone();
        assert_eq!(signed.hash(), latest_tx);
        let block = Block::Micro(micro);
        let current = block.hash().unwrap();
        db.put(repo::key(repo::BLOCKS, current.0), block.encode().unwrap());
        db.put(repo::key(repo::RECORDS, current.0), record.encode());
        db.put(repo::key(repo::CANONICAL, current.0), vec![]);
        db.put(repo::key(repo::LOCATIONS, latest_tx.0), current.0.to_vec());
        db.put(
            repo::STATUS.to_vec(),
            Status {
                revision: 6,
                tip: Some(current),
            }
            .encode(),
        );
        let view = View::load(db).unwrap();
        let top = replay::metadata(&view, current).unwrap();
        assert_eq!(
            top.height,
            view.require_header(older_block).unwrap().common().height
        );
        let mut index = Index::default();
        // The cache can retain an older same-height event whose hash sorts
        // after the observed block. Runtime audits need only the latest entry
        // on this ancestry, not reconstruction of every older cache row.
        let older = query::latest_at(&view, older_block, channel, None, Default::default())
            .unwrap()
            .unwrap();
        index
            .record(
                channel,
                older.height,
                older_block,
                &[older.entry.transaction],
            )
            .unwrap();
        let audit = replay::query(&view, 6, top, channel, index, vec![]).unwrap();
        let selected = audit.status.unwrap().latest.unwrap();
        assert_eq!(selected.block, current);
        assert_eq!(selected.transaction.as_ref(), &signed);
        let native = audit.index.latest(channel).unwrap().unwrap().entry;
        if older_block > current {
            older_wins += 1;
            assert_eq!(native.block, older_block);
        } else {
            newer_wins += 1;
            assert_eq!(native.block, current);
        }
        // The runtime has an actual committed event. Its report must describe
        // that block, even when the reference index selects an older hash.
        let event = Event {
            channel,
            transaction: latest_tx,
            kind: signed.transaction().leaf().kind(),
        };
        let result = replay::query(&view, 6, top, channel, audit.index, vec![event]).unwrap();
        let selected = result.status.unwrap().latest.unwrap();
        assert_eq!(selected.block, current);
        assert_eq!(selected.transaction.as_ref(), &signed);
        assert_eq!(result.notifications.len(), 1);
        let replay::Notification::Change(change) = &result.notifications[0].0 else {
            panic!("channel change")
        };
        assert_eq!(change.latest.block, current);
        assert_eq!(change.transaction_hash(), latest_tx);
    }
    assert!(older_wins > 0 && newer_wins > 0);
}

#[test]
fn report_audits_read_latest_matching_signed_history_under_one_total_budget() {
    let channel = channel_id();
    let (db, tip, latest_block) = prepared(channel);
    let view = View::load(db.clone()).unwrap();
    db.trace.borrow_mut().clear();
    let observed =
        observation::read(&view, channel, &Previous::Unknown, Default::default()).unwrap();
    let reads = db.trace.borrow().len();
    assert_eq!(observed.tip, tip);
    assert_eq!(observed.revision, 5);
    let status = observed.status.unwrap();
    let latest = status.latest.as_ref().unwrap();
    assert_eq!(latest.block, latest_block);
    let f = fixture();
    // Native fallback includes the GA deposit, but not the newer paying-for
    // wrappers in the same microblock. Live event history must augment it.
    assert_eq!(
        latest.transaction.hash(),
        hash(&f["transactions"][6]["hash"])
    );
    assert_eq!(
        hex::encode(latest.transaction.encode()),
        f["transactions"][6]["signed"]
    );
    let mut limits = ObserveLimits::default();
    limits.state.reads.reads = reads - 1;
    assert!(matches!(
        observation::read(&view, channel, &Previous::Unknown, limits),
        Err(ObserveError::ResourceLimit)
    ));
    assert!(matches!(
        observation::read(
            &view,
            channel,
            &Previous::Unknown,
            ObserveLimits {
                blocks: 1,
                ..Default::default()
            }
        ),
        Err(ObserveError::ResourceLimit)
    ));
    let unchanged = observation::read(
        &view,
        channel,
        &Previous::Version(status.version),
        ObserveLimits {
            blocks: 0,
            ..Default::default()
        },
    )
    .unwrap()
    .status
    .unwrap();
    assert!(!unchanged.changed);
    assert!(unchanged.latest.is_none());
    assert!(
        observation::read(&view, [99; 32], &Previous::Stored, Default::default())
            .unwrap()
            .status
            .is_none()
    );
}

#[test]
fn report_audits_reject_missing_history_corrupt_locations_and_missing_state() {
    let channel = channel_id();
    let (mut db, tip, _) = prepared(channel);
    let original = View::load(db.clone()).unwrap();
    let tx = hash(&fixture()["transactions"][6]["hash"]);
    db.put(repo::key(repo::LOCATIONS, tx.0), tip.0.to_vec());
    assert!(matches!(
        observation::read(
            &View::load(db.clone()).unwrap(),
            channel,
            &Previous::Unknown,
            Default::default()
        ),
        Err(ObserveError::Repository(repo::Error::Corrupt(
            "channel report transaction location"
        )))
    ));
    assert!(observation::read(&original, channel, &Previous::Unknown, Default::default()).is_ok());
    db.remove(&repo::key(repo::RECORDS, tip.0));
    assert!(matches!(
        observation::read(
            &View::load(db).unwrap(),
            channel,
            &Previous::Stored,
            Default::default()
        ),
        Err(ObserveError::Channel(Error::NoStateTrees))
    ));
    let (db, _, _) = prepared([98; 32]);
    assert!(matches!(
        observation::read(
            &View::load(db).unwrap(),
            [98; 32],
            &Previous::Unknown,
            Default::default()
        ),
        Err(ObserveError::MissingLatest)
    ));
}
