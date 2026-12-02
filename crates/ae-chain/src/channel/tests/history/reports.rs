use super::*;
use crate::channel::report::{
    Previous,
    observation::{self, Error as ObserveError, Limits as ObserveLimits},
};
use serde_json::json;

fn prepared(channel: [u8; 32]) -> (Memory, Hash256, Hash256) {
    let f = fixture();
    let (mut db, hashes) = graph(&f, 4);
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
    key.common.previous_hash = hashes[3].0;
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
fn channel_id() -> [u8; 32] {
    let f = fixture();
    let tx = SignedTransaction::decode(
        &hex::decode(f["transactions"][0]["signed"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    ae_execution::channels::channel_key(&tx).unwrap()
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
