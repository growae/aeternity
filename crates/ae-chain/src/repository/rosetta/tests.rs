use super::*;
use crate::{block::Block, repository as repo, rosetta::tests as fixture};
use ae_trie::NodeReader;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Clone)]
struct Memory(
    Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
);
impl NodeReader for Memory {
    fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        Ok(self.0.get(&repo::key(repo::NODES, h.0)).cloned())
    }
}
impl Read for Memory {
    fn source_id(&self) -> u64 {
        27
    }
    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        Ok(self.0.get(k).cloned())
    }
    fn get_bounded(&self, k: &[u8], n: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        self.1.fetch_add(1, Ordering::Relaxed);
        match self.0.get(k) {
            Some(v) if v.len() > n => Err(repo::Error::ResourceLimit),
            v => {
                self.2.fetch_add(v.map_or(0, Vec::len), Ordering::Relaxed);
                Ok(v.cloned())
            }
        }
    }
    fn prefix(&self, _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("point reads only")
    }
    fn range(&self, _: &[u8], _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("point reads only")
    }
    fn visit_range(
        &self,
        _: &[u8],
        _: &[u8],
        _: usize,
        _: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        panic!("point reads only")
    }
}
fn seed(row: &serde_json::Value) -> (Memory, NetworkProfile, KeyHeader) {
    let net = fixture::profile(row["protocol"].as_u64().unwrap() as u32);
    let identity = repo::Identity::for_algorithm(
        &net,
        Hash256(fixture::bytes(&row["genesis"]).try_into().unwrap()),
        Hash256::ZERO,
        if row["hyperchain"] == true {
            ConsensusAlgorithm::Hyperchain
        } else {
            ConsensusAlgorithm::Cuckoo
        },
    );
    let trees = fixture::trees(row);
    let roots = repo::Roots::of(&trees);
    let mut db = BTreeMap::new();
    for tree in [
        trees.accounts.tree(),
        trees.calls.tree(),
        trees.channels.tree(),
        trees.contracts.tree(),
        trees.names.tree(),
        trees.names.cache(),
        trees.oracles.tree(),
        trees.oracles.cache(),
    ] {
        for (h, b) in tree.store().nodes() {
            db.insert(repo::key(repo::NODES, h.0), b.clone());
        }
    }
    let config = repo::ReadConfig {
        mode: identity.header_mode(),
        ..Default::default()
    };
    for h in row["history"].as_array().unwrap() {
        let header = fixture::header(&h["header"]);
        let block = Block::Key(header.clone());
        let hash = block.hash().unwrap();
        db.insert(
            repo::key(repo::BLOCKS, hash.0),
            repo::blocks::encode(&block, &config).unwrap(),
        );
        db.insert(
            repo::key(repo::KEYS, header.common.height.to_be_bytes()),
            hash.0.to_vec(),
        );
        db.insert(
            repo::key(repo::RECORDS, hash.0),
            repo::Record {
                roots: roots.clone(),
                difficulty: 1.into(),
                fees: fixture::amount(&h["fees"]),
                fraud: h["fraud"].as_bool().unwrap(),
                fork: Hash256::ZERO,
            }
            .encode(),
        );
    }
    let key = fixture::header(&row["header"]);
    let top = if row["closed"] == true {
        let next = fixture::header(&row["next"]);
        let block = Block::Key(next.clone());
        let hash = block.hash().unwrap();
        db.insert(
            repo::key(repo::BLOCKS, hash.0),
            repo::blocks::encode(&block, &config).unwrap(),
        );
        db.insert(
            repo::key(repo::KEYS, next.common.height.to_be_bytes()),
            hash.0.to_vec(),
        );
        hash
    } else {
        Header::Key(key.clone()).hash().unwrap()
    };
    db.insert(repo::IDENTITY.to_vec(), identity.encode());
    db.insert(
        repo::STATUS.to_vec(),
        repo::Status {
            revision: 1,
            tip: Some(top),
        }
        .encode(),
    );
    (
        Memory(Arc::new(db), Arc::default(), Arc::default()),
        net,
        key,
    )
}
fn view(db: Memory) -> View<Memory> {
    let identity = repo::Identity::decode(db.0.get(repo::IDENTITY).unwrap()).unwrap();
    View::load_with_config(
        db,
        repo::ReadConfig {
            mode: identity.header_mode(),
            ..Default::default()
        },
    )
    .unwrap()
}
fn row(hyperchain: bool) -> serde_json::Value {
    fixture::fixture()["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["protocol"] == 6
                && r["height"] == 5
                && r["delay"] == 2
                && r["closed"] == true
                && r["hyperchain"] == hyperchain
                && r["first_fraud"] == false
                && r["second_fraud"] == false
                && r["mode"] == "rich"
        })
        .unwrap()
        .clone()
}
fn run(
    view: &View<Memory>,
    net: &NetworkProfile,
    key: &KeyHeader,
    delay: u64,
    limits: Limits,
) -> Result<Vec<BlockEvent>, Error> {
    collect(
        view,
        key,
        Config {
            network: net,
            reward_delay: delay,
            reward_policy: &rewards::Policy::for_network(net, None),
            custom_forks: &Default::default(),
            preset_forks: &Default::default(),
        },
        limits,
    )
}
#[test]
fn repository_collects_native_rewards_then_expiry_without_rewriting_any_source() {
    let native = fixture::fixture();
    for row in native["rows"].as_array().unwrap() {
        let (db, net, key) = seed(row);
        let before = db.0.clone();
        let view = view(db.clone());
        let policy = rewards::Policy::for_network(&net, None);
        let custom = Default::default();
        let events = collect(
            &view,
            &key,
            Config {
                network: &net,
                reward_delay: row["delay"].as_u64().unwrap(),
                reward_policy: &policy,
                custom_forks: &custom,
                preset_forks: &Default::default(),
            },
            Default::default(),
        )
        .unwrap();
        let mut expected = row["reward"]["events"].as_array().unwrap().clone();
        expected.extend(row["expiry"]["events"].as_array().unwrap().clone());
        assert_eq!(
            fixture::events(&events),
            serde_json::Value::Array(expected),
            "protocol {} height {} HC {}",
            row["protocol"],
            row["height"],
            row["hyperchain"]
        );
        assert_eq!(db.0, before);
    }
}

#[test]
fn cumulative_read_and_output_limits_reject_the_entire_result() {
    let (db, net, key) = seed(&row(false));
    let view = view(db.clone());
    let before = db.0.clone();
    let events = run(&view, &net, &key, 2, Default::default()).unwrap();
    let reads = db.1.load(Ordering::Relaxed);
    let bytes = db.2.load(Ordering::Relaxed);
    assert!(reads > 20);
    let event_bytes = events
        .iter()
        .map(|e| {
            std::mem::size_of::<BlockEvent>()
                + match e {
                    BlockEvent::Reward { amount, .. }
                    | BlockEvent::Fork { amount, .. }
                    | BlockEvent::Balance(
                        ae_execution::Event::OracleRefund { amount, .. }
                        | ae_execution::Event::NameFeeLocked { amount },
                    ) => amount.as_bytes().len(),
                    _ => panic!("unexpected event"),
                }
        })
        .sum::<usize>();
    let exact = Limits {
        points: point::Limits {
            reads,
            read_bytes: bytes,
            ..Default::default()
        },
        events: rosetta::Limits {
            events: events.len(),
            bytes: event_bytes,
        },
        ..Default::default()
    };
    assert_eq!(run(&view, &net, &key, 2, exact).unwrap(), events);
    // A limit that individually fits each phase must still reject their sum.
    for events_limit in [
        rosetta::Limits {
            events: events.len() - 1,
            ..exact.events
        },
        rosetta::Limits {
            bytes: event_bytes - 1,
            ..exact.events
        },
    ] {
        assert!(matches!(
            run(
                &view,
                &net,
                &key,
                2,
                Limits {
                    events: events_limit,
                    ..exact
                }
            ),
            Err(Error::Capacity)
        ));
    }
    for points in [
        point::Limits {
            reads: reads - 1,
            ..exact.points
        },
        point::Limits {
            read_bytes: bytes - 1,
            ..exact.points
        },
        point::Limits {
            node_bytes: 1,
            ..exact.points
        },
        point::Limits {
            value_bytes: 1,
            ..exact.points
        },
    ] {
        let error = run(&view, &net, &key, 2, Limits { points, ..exact }).unwrap_err();
        assert!(format!("{error:?}").contains("ResourceLimit"), "{error:?}");
    }
    assert!(matches!(
        run(
            &view,
            &net,
            &key,
            2,
            Limits {
                history: 2,
                ..exact
            }
        ),
        Err(Error::Repository(repo::Error::ResourceLimit))
    ));
    for overlay in [
        OverlayLimits {
            nodes: 0,
            ..exact.overlay
        },
        OverlayLimits {
            bytes: 0,
            ..exact.overlay
        },
    ] {
        let error = run(&view, &net, &key, 2, Limits { overlay, ..exact }).unwrap_err();
        assert!(format!("{error:?}").contains("ResourceLimit"), "{error:?}");
    }
    assert_eq!(db.0, before);
}

#[test]
fn missing_canonical_successor_skips_expiry_but_cannot_hide_required_rewards() {
    for hyperchain in [false, true] {
        let (mut db, net, key) = seed(&row(hyperchain));
        Arc::make_mut(&mut db.0).remove(&repo::key(
            repo::KEYS,
            (key.common.height + 1).to_be_bytes(),
        ));
        let result = run(&view(db), &net, &key, 2, Default::default());
        if hyperchain {
            assert!(result.unwrap().is_empty());
        } else {
            assert!(matches!(
                result,
                Err(Error::Repository(repo::Error::MissingCanonicalKey(6)))
            ));
        }
    }
}

#[test]
fn missing_reward_ancestor_and_mismatched_expiry_state_are_errors() {
    let r = row(false);
    let (mut db, net, key) = seed(&r);
    let missing = Hash256(fixture::bytes(&r["history"][2]["hash"]).try_into().unwrap());
    Arc::make_mut(&mut db.0).remove(&repo::key(repo::RECORDS, missing.0));
    assert!(
        matches!(run(&view(db),&net,&key,2,Default::default()),Err(Error::Repository(repo::Error::Missing(h)))if h==missing)
    );
    let r = row(true);
    let (mut db, net, key) = seed(&r);
    let hash = Header::Key(key.clone()).hash().unwrap();
    let k = repo::key(repo::RECORDS, hash.0);
    let mut record = repo::Record::decode(db.0.get(&k).unwrap()).unwrap();
    record.roots.state.calls = Some(Hash256([77; 32]));
    Arc::make_mut(&mut db.0).insert(k, record.encode());
    assert!(matches!(
        run(&view(db), &net, &key, 2, Default::default()),
        Err(Error::Repository(repo::Error::Corrupt(
            "Rosetta expiry state binding"
        )))
    ));
}

#[test]
fn canonical_index_must_select_a_key_at_the_requested_successor_height() {
    let (mut db, net, key) = seed(&row(true));
    let hash = Header::Key(key.clone()).hash().unwrap();
    Arc::make_mut(&mut db.0).insert(
        repo::key(repo::KEYS, (key.common.height + 1).to_be_bytes()),
        hash.0.to_vec(),
    );
    assert!(matches!(
        run(&view(db), &net, &key, 2, Default::default()),
        Err(Error::Repository(repo::Error::Corrupt(
            "Rosetta canonical key height"
        )))
    ));
}

#[test]
fn expiry_uses_last_microblock_state_and_does_not_load_unrelated_trees() {
    let r = row(true);
    let (mut db, net, key) = seed(&r);
    let key_hash = Header::Key(key.clone()).hash().unwrap();
    let k = repo::key(repo::RECORDS, key_hash.0);
    let record = repo::Record::decode(db.0.get(&k).unwrap()).unwrap();
    let micro = Block::Micro(crate::block::MicroBlock {
        header: ae_codec::headers::MicroHeader {
            common: ae_codec::headers::CommonHeader {
                previous_hash: key_hash.0,
                previous_key_hash: key_hash.0,
                ..key.common.clone()
            },
            transactions_hash: Hash256::ZERO.0,
            time: key.time + 1,
            proof_of_fraud: None,
            signature: [0; 64],
        },
        transactions: vec![],
        proof: None,
    });
    let micro_hash = micro.hash().unwrap();
    let mut next = fixture::header(&r["next"]);
    next.common.previous_hash = micro_hash.0;
    let next = Block::Key(next);
    let next_hash = next.hash().unwrap();
    let config = repo::ReadConfig {
        mode: ae_codec::headers::HeaderMode::Hyperchain,
        ..Default::default()
    };
    let source = Arc::make_mut(&mut db.0);
    source.remove(&k);
    source.remove(&repo::key(repo::NODES, record.roots.state.calls.unwrap().0));
    source.insert(
        repo::key(repo::BLOCKS, micro_hash.0),
        repo::blocks::encode(&micro, &config).unwrap(),
    );
    source.insert(repo::key(repo::RECORDS, micro_hash.0), record.encode());
    source.insert(
        repo::key(repo::BLOCKS, next_hash.0),
        repo::blocks::encode(&next, &config).unwrap(),
    );
    source.insert(
        repo::key(repo::KEYS, (key.common.height + 1).to_be_bytes()),
        next_hash.0.to_vec(),
    );
    source.insert(
        repo::STATUS.to_vec(),
        repo::Status {
            revision: 2,
            tip: Some(next_hash),
        }
        .encode(),
    );
    let before = db.0.clone();
    let events = run(&view(db.clone()), &net, &key, 2, Default::default()).unwrap();
    assert_eq!(fixture::events(&events), r["expiry"]["events"]);
    assert_eq!(db.0, before);
}

#[test]
fn hyperchain_skips_the_top_lookup_while_pow_requires_it() {
    for hyperchain in [false, true] {
        let r = row(hyperchain);
        let (mut db, net, key) = seed(&r);
        Arc::make_mut(&mut db.0).insert(
            repo::STATUS.to_vec(),
            repo::Status {
                revision: 0,
                tip: None,
            }
            .encode(),
        );
        let result = run(&view(db), &net, &key, 2, Default::default());
        if hyperchain {
            assert_eq!(fixture::events(&result.unwrap()), r["expiry"]["events"]);
        } else {
            assert!(matches!(
                result,
                Err(Error::Repository(repo::Error::Uninitialized))
            ));
        }
    }
}

#[test]
fn custom_fork_events_follow_expiry_and_share_its_output_budget() {
    let native = fixture::fixture();
    let row = native["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["protocol"] == 6 && r["height"] == 0)
        .unwrap();
    let (db, net, key) = seed(row);
    let view = view(db);
    let account = ae_types::AccountPublicKey([7; 32]);
    let custom = [(
        ae_protocol::Protocol::Ceres,
        forks::Allocations {
            accounts: vec![(account, 0.into()), (account, 17.into())],
            extra: vec![(account, 99.into())],
        },
    )]
    .into_iter()
    .collect();
    let policy = rewards::Policy::for_network(&net, None);
    let presets = Default::default();
    let config = || Config {
        network: &net,
        reward_delay: 2,
        reward_policy: &policy,
        custom_forks: &custom,
        preset_forks: &presets,
    };
    let events = collect(&view, &key, config(), Default::default()).unwrap();
    assert_eq!(fixture::events(&events[..2]), row["expiry"]["events"]);
    assert_eq!(
        &events[2..],
        &[
            BlockEvent::Fork {
                account,
                amount: 0.into()
            },
            BlockEvent::Fork {
                account,
                amount: 17.into()
            }
        ]
    );
    assert!(matches!(
        collect(
            &view,
            &key,
            config(),
            Limits {
                events: rosetta::Limits {
                    events: 3,
                    ..Default::default()
                },
                ..Default::default()
            }
        ),
        Err(Error::Capacity)
    ));
}
