use super::*;
use crate::repository::forks::{self, Error as Failure, Fork, Limits as Budget, Request};
use ae_protocol::{Activation, Protocol};
use std::sync::LazyLock;

static FIXTURE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../tests/fixtures/erlang_admin_forks.json")).unwrap()
});
fn setup(row: &J) -> Memory {
    let mut db = Memory::default();
    let network = NetworkProfile::custom(
        b"ae_forks".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Ceres,
        }],
    )
    .unwrap();
    let mut writes = Writes::new();
    let id = Identity::new(&network, h(&row["blocks"][0]["hash"]), Hash256::ZERO);
    writes.insert(IDENTITY.to_vec(), Some(id.encode()));
    for row in row["blocks"].as_array().unwrap() {
        let b = Block::decode(
            &hex::decode(row["block"].as_str().unwrap()).unwrap(),
            DecodeConfig::default(),
        )
        .unwrap();
        let hash = b.hash().unwrap();
        assert_eq!(hash, h(&row["hash"]));
        let record = Record {
            roots: Roots {
                state: StateRoots::default(),
                names: None,
                oracles: None,
            },
            difficulty: 1.into(),
            fees: 0.into(),
            fraud: false,
            fork: id.genesis,
        };
        store_block(&mut writes, &b, &record, &ReadConfig::default()).unwrap();
        if row["selected"] == true {
            writes.insert(key(CANONICAL, hash.0), Some(vec![]));
            if let Block::Key(k) = b {
                writes.insert(
                    key(KEYS, k.common.height.to_be_bytes()),
                    Some(hash.0.to_vec()),
                );
            }
        }
    }
    writes.insert(
        STATUS.to_vec(),
        Some(
            Status {
                revision: 1,
                tip: Some(h(&row["top"])),
            }
            .encode(),
        ),
    );
    db.apply(writes);
    db
}
fn row(name: &str) -> &'static J {
    FIXTURE["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == name)
        .unwrap()
}
fn named(row: &J, name: &str) -> Hash256 {
    h(&row["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == name)
        .unwrap()["hash"])
}
#[test]
fn native_fork_graphs_match_boundaries_order_and_all_micro_counts() {
    let (mut matches, mut corrected, mut missing) = (0, 0, 0);
    for row in FIXTURE["rows"].as_array().unwrap() {
        let db = setup(row);
        let view = View::load(db.clone()).unwrap();
        let request = Request {
            top: row["request"]["top"].as_u64().map(|h| h as u32),
            depth: row["request"]["depth"].as_u64().unwrap() as u32,
        };
        let result = forks::read(&view, request, Budget::default(), || false);
        if row["result"]["ok"].is_string() {
            let expected: Vec<_> = row["result"]["forks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| Fork {
                    height: f["height"].as_u64().unwrap(),
                    keys: f["keys"].as_u64().unwrap() as usize,
                    micros: f["micros"].as_u64().unwrap() as usize,
                    first: h(&f["first"]),
                    last: h(&f["last"]),
                })
                .collect();
            assert_eq!(
                result.unwrap().forks,
                expected,
                "{} {:?}",
                row["name"],
                request
            );
            matches += 1;
        } else if row["result"]["reason"] == "function_clause" {
            assert_eq!(row["name"], "shared_micro");
            let hash = named(row, "s2");
            assert_eq!(
                result.unwrap().forks,
                vec![Fork {
                    height: 2,
                    keys: 1,
                    micros: 1,
                    first: hash,
                    last: hash
                }]
            );
            corrected += 1;
        } else {
            let top = request
                .top
                .map(u64::from)
                .unwrap_or_else(|| view.require_header(h(&row["top"])).unwrap().common().height);
            assert_eq!(
                result,
                Err(Failure::Storage(Error::MissingCanonicalKey(top)))
            );
            missing += 1;
        }
        assert_eq!(view.status().revision, 1);
        assert_eq!(view.source().kv, db.kv);
    }
    assert_eq!((matches, corrected, missing), (34, 5, 11));
}
#[test]
fn fork_limits_cancel_complete_results_and_do_not_require_state() {
    let mut db = setup(row("branches"));
    // Querying headers must not read state, transaction bodies or fork records.
    Arc::make_mut(&mut db.kv).retain(|k, _| !matches!(k[0], NODES | RECORDS | TRANSACTIONS));
    let view = View::load(db).unwrap();
    let run = |limits| forks::read(&view, Request::default(), limits, || false);
    assert_eq!(run(Budget::default()).unwrap().forks.len(), 2);
    for limits in [
        Budget {
            heights: 0,
            ..Default::default()
        },
        Budget {
            entries: 0,
            ..Default::default()
        },
        Budget {
            work: 0,
            ..Default::default()
        },
        Budget {
            forks: 0,
            ..Default::default()
        },
        Budget {
            forks: 1,
            ..Default::default()
        },
        Budget {
            entries: 15,
            ..Default::default()
        },
    ] {
        assert_eq!(run(limits), Err(Failure::Storage(Error::ResourceLimit)));
    }
    for after in [0, 8, 25, 60] {
        let mut calls = 0;
        let result = forks::read(&view, Request::default(), Default::default(), || {
            calls += 1;
            calls > after
        });
        assert_eq!(result, Err(Failure::Cancelled));
    }
    assert_eq!(
        Budget {
            entries: usize::MAX,
            ..Default::default()
        }
        .retained_weight(),
        Err(Error::ResourceLimit)
    );
}
#[test]
fn fork_snapshot_survives_selection_changes_and_rejects_corrupt_indices() {
    let source = row("branches");
    let mut db = setup(source);
    let before = View::load(db.clone()).unwrap();
    let original = forks::read(&before, Request::default(), Default::default(), || false).unwrap();
    let mut changes = Writes::new();
    for (height, name) in [(1u64, "s1"), (2, "s2"), (3, "s3")] {
        changes.insert(
            key(KEYS, height.to_be_bytes()),
            Some(named(source, name).0.to_vec()),
        );
    }
    changes.insert(
        STATUS.to_vec(),
        Some(
            Status {
                revision: 2,
                tip: Some(named(source, "s3")),
            }
            .encode(),
        ),
    );
    db.apply(changes);
    let current = View::load(db).unwrap();
    let switched = forks::read(&current, Request::default(), Default::default(), || false).unwrap();
    assert_eq!(switched.revision, 2);
    assert_ne!(switched.forks, original.forks);
    assert_eq!(
        forks::read(&before, Request::default(), Default::default(), || false).unwrap(),
        original
    );
    let s3 = named(source, "s3");
    for (k, v) in [
        (key(KEYS, 3u64.to_be_bytes()), Some(vec![0; 33])),
        (
            key(KEYS, 3u64.to_be_bytes()),
            Some(named(source, "s31").0.to_vec()),
        ),
        (key(KEYS, 2u64.to_be_bytes()), None),
        (key(BLOCKS, s3.0), None),
        (key(BLOCKS, s3.0), Some(vec![0])),
        (
            key(
                HEIGHTS,
                [3u64.to_be_bytes().as_slice(), s3.0.as_slice()].concat(),
            ),
            Some(vec![1]),
        ),
        (
            key(
                HEIGHTS,
                [2u64.to_be_bytes().as_slice(), s3.0.as_slice()].concat(),
            ),
            Some(vec![]),
        ),
    ] {
        let mut db = setup(source);
        db.apply(Writes::from([(k, v)]));
        assert!(
            forks::read(
                &View::load(db).unwrap(),
                Request::default(),
                Default::default(),
                || false
            )
            .is_err()
        );
    }
}
