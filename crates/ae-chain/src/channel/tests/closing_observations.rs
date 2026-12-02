use super::*;
use crate::channel::closing;

#[test]
fn closing_observations_preserve_native_state_and_distinguish_missing_backing_data() {
    let fixture = fixture();
    let mut count = 0;
    for row in fixture["dispatcher"].as_array().unwrap() {
        if matches!(
            row["input"]["scenario"].as_str().unwrap(),
            "overload" | "unstable"
        ) {
            continue;
        }
        let Some(channel) = input(row) else { continue };
        count += 1;
        let (db, tip) = database(row);
        let view = View::load(db).unwrap();
        let observed = closing::observe(&view, channel, Default::default());
        match (
            row["code"].as_u64().unwrap(),
            row["body"]["error_code"].as_str(),
        ) {
            (200, _) => {
                let observed = observed.unwrap();
                assert_eq!(observed.tip, tip);
                assert_eq!(observed.height, 1000);
                assert_eq!(observed.revision, 1);
                let state = observed.channel.as_ref().unwrap();
                assert_eq!(state.for_client().unwrap(), row["body"]);
                assert_eq!(
                    observed.status(),
                    if state.is_active() {
                        closing::Status::Active
                    } else {
                        closing::Status::Locked {
                            until: state.locked_until.clone(),
                        }
                    }
                );
            }
            (404, Some("not_found")) => {
                let observed = observed.unwrap();
                assert!(observed.channel.is_none());
                assert_eq!(observed.status(), closing::Status::Absent);
            }
            (404, Some("no_state_trees")) => assert_eq!(observed, Err(Error::NoStateTrees)),
            (500, _) => assert!(observed.is_err()),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(count, 252);
}

#[test]
fn closing_observations_share_one_read_budget_and_one_authenticated_snapshot() {
    let f = fixture();
    let row = &f["dispatcher"][0];
    let (mut db, tip) = database(row);
    let view = View::load(db.clone()).unwrap();
    db.trace.borrow_mut().clear();
    let original = closing::observe(&view, key(), Default::default()).unwrap();
    let reads = db.trace.borrow().len();
    assert!(reads > 2);
    assert_eq!(
        closing::observe(
            &view,
            key(),
            Limits {
                reads: point::Limits {
                    reads: reads - 1,
                    ..Default::default()
                },
                ..Default::default()
            }
        ),
        Err(Error::ResourceLimit)
    );
    db.remove(&repo::key(repo::RECORDS, tip.0));
    assert_eq!(
        closing::observe(&View::load(db).unwrap(), key(), Default::default()),
        Err(Error::NoStateTrees)
    );
    assert_eq!(
        closing::observe(&view, key(), Default::default()).unwrap(),
        original
    );
    let (mut db, _) = database(row);
    let raw = db.data.get(&repo::key(repo::RECORDS, tip.0)).unwrap();
    let mut record = Record::decode(raw).unwrap();
    record.roots.state.channels = None;
    db.put(repo::key(repo::RECORDS, tip.0), record.encode());
    assert!(matches!(
        closing::observe(&View::load(db).unwrap(), key(), Default::default()),
        Err(Error::Backend(repo::Error::Corrupt(
            "channel state binding"
        )))
    ));
}
