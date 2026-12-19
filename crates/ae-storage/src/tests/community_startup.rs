use super::*;
use ae_chain::{
    block::{Block, DecodeConfig},
    publication::{Effect, Origin},
    repository::{Change, Record, rollback},
};
use ae_state::StateRoots;
use std::collections::{BTreeMap, BTreeSet};

// Rebase the original offline rollback graph at the historical checkpoint.
// These trusted test records have empty state and unvalidated proofs/txs;
// they are not public blocks, a mainnet database or a checkpoint import API.
struct Fixture {
    identity: Identity,
    blocks: BTreeMap<Hash256, Block>,
    names: BTreeMap<String, Hash256>,
    selected: BTreeSet<Hash256>,
    survivors: BTreeSet<Hash256>,
    top: Hash256,
}
impl Fixture {
    fn new(mainnet: bool, shared: bool, top: &str) -> Self {
        let native: serde_json::Value = serde_json::from_str(include_str!(
            "../../../ae-chain/tests/fixtures/erlang_rollback.json"
        ))
        .unwrap();
        let row = native["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["offset"] == 0
                    && r["shared"] == shared
                    && r["mode"] == "height"
                    && r["height"] == 2
            })
            .unwrap();
        let mut rebased = BTreeMap::new();
        let mut blocks = BTreeMap::new();
        let mut names = BTreeMap::new();
        for item in row["blocks"].as_array().unwrap() {
            let mut block = Block::decode(
                &hex::decode(item["block"].as_str().unwrap()).unwrap(),
                DecodeConfig::default(),
            )
            .unwrap();
            let original = block.hash().unwrap();
            let common = match &mut block {
                Block::Key(k) => &mut k.common,
                Block::Micro(m) => &mut m.header.common,
            };
            if common.height != 0 {
                common.height += rollback::COMMUNITY_FORK_HEIGHT - 2;
            }
            for hash in [&mut common.previous_hash, &mut common.previous_key_hash] {
                if let Some(replacement) = rebased.get(&Hash256(*hash)) {
                    *hash = *replacement;
                }
            }
            assert_eq!(common.state_hash, StateRoots::default().hash().0);
            let hash = block.hash().unwrap();
            rebased.insert(original, hash.0);
            names.insert(item["name"].as_str().unwrap().to_owned(), hash);
            assert!(blocks.insert(hash, block).is_none());
        }
        assert_eq!(blocks.len(), 20);
        assert_eq!(
            hex::encode(names["k2"].0),
            native["startup"][0]["checkpoint"]
        );
        assert_ne!(names["k2"], rollback::community_fork_hash());
        let network = if mainnet {
            NetworkProfile::mainnet()
        } else {
            NetworkProfile::uat()
        };
        let identity = Identity::new(&network, names["g"], Hash256::ZERO);
        let top = names[top];
        let mut cursor = top;
        let mut selected = BTreeSet::new();
        loop {
            assert!(selected.insert(cursor) && selected.len() <= 9);
            if cursor == names["g"] {
                break;
            }
            cursor = Hash256(blocks[&cursor].header().common().previous_hash);
        }
        let survivors = row["after"]["headers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| {
                let original = Hash256(
                    hex::decode(h.as_str().unwrap())
                        .unwrap()
                        .try_into()
                        .unwrap(),
                );
                Hash256(rebased[&original])
            })
            .collect();
        Self {
            identity,
            blocks,
            names,
            selected,
            survivors,
            top,
        }
    }
    fn seed(&self, path: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let db = DB::open_default(path).unwrap();
        let mut batch = WriteBatch::default();
        batch.put(repo::IDENTITY, self.identity.encode());
        let mut ends = BTreeSet::new();
        for (hash, block) in &self.blocks {
            let header = block.header();
            batch.put(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
            batch.put(
                repo::key(repo::RECORDS, hash.0),
                Record {
                    roots: Roots {
                        state: StateRoots::default(),
                        names: None,
                        oracles: None,
                    },
                    difficulty: 1.into(),
                    fees: 0.into(),
                    fraud: false,
                    fork: self.identity.genesis,
                }
                .encode(),
            );
            let mut height = header.common().height.to_be_bytes().to_vec();
            height.extend(hash.0);
            batch.put(repo::key(repo::HEIGHTS, height), []);
            let mut child = header.common().previous_hash.to_vec();
            child.extend(hash.0);
            batch.put(repo::key(repo::CHILDREN, child), []);
            if self.selected.contains(hash) {
                batch.put(repo::key(repo::CANONICAL, hash.0), []);
                if let Block::Key(k) = block {
                    batch.put(repo::key(repo::KEYS, k.common.height.to_be_bytes()), hash.0);
                }
            }
            match block {
                Block::Key(_) => {
                    ends.insert(*hash);
                }
                Block::Micro(m) => {
                    for tx in &m.transactions {
                        batch.put(repo::key(repo::TRANSACTIONS, tx.hash().0), tx.encode());
                        if self.selected.contains(hash) {
                            batch.put(repo::key(repo::LOCATIONS, tx.hash().0), hash.0);
                        }
                    }
                }
            }
        }
        for block in self.blocks.values() {
            if let Block::Key(k) = block {
                ends.remove(&Hash256(k.common.previous_key_hash));
            }
        }
        for hash in ends {
            batch.put(repo::key(repo::ENDS, hash.0), []);
        }
        batch.put(
            repo::STATUS,
            Status {
                revision: 1,
                tip: Some(self.top),
            }
            .encode(),
        );
        batch.put(
            repo::key(repo::EVENTS, 1u64.to_be_bytes()),
            Change {
                revision: 1,
                inserted: Some(self.top),
                old_tip: None,
                new_tip: self.top,
                ancestor: None,
                detached: vec![],
                attached: self.selected.iter().copied().collect(),
                removed: vec![],
                discarded: vec![],
                requeue: vec![],
                confirm: vec![],
            }
            .encode(),
        );
        db.write_opt(batch, &write_options()).unwrap();
        rows(&db)
    }
    fn check_recovered(&self, db: &Database) {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        let target = self.names["k2"];
        assert_eq!(
            view.status(),
            Status {
                revision: 2,
                tip: Some(target)
            }
        );
        let change = view.event(2).unwrap().unwrap();
        assert_eq!(change.old_tip, Some(self.top));
        assert_eq!(change.new_tip, target);
        assert_eq!(change.ancestor, Some(target));
        assert!(
            change.inserted.is_none()
                && change.attached.is_empty()
                && change.requeue.is_empty()
                && change.confirm.is_empty()
        );
        let removed: BTreeSet<_> = self
            .blocks
            .keys()
            .copied()
            .filter(|h| !self.survivors.contains(h))
            .collect();
        assert_eq!(removed.len(), 6);
        assert_eq!(
            change.removed.iter().copied().collect::<BTreeSet<_>>(),
            removed
        );
        let mut detached = vec![];
        let mut cursor = self.top;
        while cursor != target {
            assert!(detached.len() < 9);
            detached.push(cursor);
            cursor = Hash256(self.blocks[&cursor].header().common().previous_hash);
        }
        assert_eq!(change.detached, detached);
        let mut transactions = BTreeMap::new();
        let mut locations = BTreeMap::new();
        let mut client_locations = BTreeMap::new();
        let mut all_transactions = BTreeSet::new();
        for (hash, block) in &self.blocks {
            let survives = self.survivors.contains(hash);
            let canonical = self.selected.contains(hash) && !detached.contains(hash);
            assert_eq!(view.block(*hash).unwrap(), survives.then(|| block.clone()));
            assert_eq!(view.record(*hash).unwrap().is_some(), survives);
            assert_eq!(view.is_canonical(*hash).unwrap(), canonical);
            let header = block.header();
            let mut height = header.common().height.to_be_bytes().to_vec();
            height.extend(hash.0);
            assert_eq!(
                view.source()
                    .get(&repo::key(repo::HEIGHTS, height))
                    .unwrap()
                    .is_some(),
                survives
            );
            let mut child = header.common().previous_hash.to_vec();
            child.extend(hash.0);
            assert_eq!(
                view.source()
                    .get(&repo::key(repo::CHILDREN, child))
                    .unwrap()
                    .is_some(),
                survives
            );
            if let Block::Micro(m) = block {
                for tx in &m.transactions {
                    all_transactions.insert(tx.hash());
                    if survives {
                        transactions.insert(tx.hash(), tx.clone());
                    }
                    if survives && self.selected.contains(hash) {
                        client_locations.insert(tx.hash(), *hash);
                    }
                    if canonical {
                        locations.insert(tx.hash(), *hash);
                    }
                }
            }
        }
        for hash in &all_transactions {
            assert_eq!(
                view.transaction(*hash).unwrap(),
                transactions.get(hash).cloned()
            );
            assert_eq!(view.location(*hash).unwrap(), locations.get(hash).copied());
            assert_eq!(
                view.client_location(*hash).unwrap(),
                client_locations.get(hash).copied()
            );
        }
        assert_eq!(
            change.discarded.iter().copied().collect::<BTreeSet<_>>(),
            all_transactions
                .into_iter()
                .filter(|h| !transactions.contains_key(h))
                .collect()
        );
        for name in ["g", "k1", "k2", "k3"] {
            let hash = self.names[name];
            let height = self.blocks[&hash].header().common().height;
            assert_eq!(
                view.canonical_key(height).unwrap(),
                (name != "k3").then_some(hash)
            );
        }
        assert!(view.chain_ends(20).unwrap().contains(&target));
        let mut markers = ["s1", "f2", "s3", "future999", "future1000", "future1001"]
            .map(|name| self.names[name]);
        markers.sort();
        assert_eq!(view.client_chain_ends(markers.len()).unwrap(), markers);
        assert_eq!(
            view.client_chain_ends(markers.len() - 1),
            Err(Error::ResourceLimit)
        );
        assert!(view.block(self.names["future1001"]).unwrap().is_some());
        assert_eq!(db.event_snapshot().unwrap().0.status(), view.status());
        assert_eq!(db.gc_event_snapshot().unwrap().0.status(), view.status());
    }
}
fn rows(db: &DB) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut result = BTreeMap::new();
    for item in db.iterator(IteratorMode::Start) {
        let (key, value) = item.unwrap();
        assert!(result.len() < 256);
        result.insert(key.to_vec(), value.to_vec());
    }
    result
}

#[test]
fn persisted_startup_recovery_preserves_native_height_boundaries_and_indexes() {
    for mainnet in [false, true] {
        for shared in [false, true] {
            for top in ["k1", "m12", "k2", "m22", "k3", "m31"] {
                let fixture = Fixture::new(mainnet, shared, top);
                let dir = Temp::new();
                let original = fixture.seed(&dir.0);
                let recover = mainnet && matches!(top, "k3" | "m31");
                let db = Database::open(&dir.0, fixture.identity.clone()).unwrap();
                let reader = db.events();
                if recover {
                    fixture.check_recovered(&db);
                    let batch = reader.after(&reader.at_revision(1).unwrap(), 2).unwrap();
                    assert_eq!(batch.records.len(), 1);
                    let payload = &batch.records[0];
                    assert_eq!(payload.context().origin, Origin::Rollback);
                    assert!(payload.context().block.is_none() && payload.body().is_none());
                    assert_eq!(
                        payload.effects().collect::<Vec<_>>(),
                        [Effect::Reverted(payload.change())]
                    );
                } else {
                    db.view().unwrap().verify_tip().unwrap();
                    assert_eq!(rows(&db.db), original);
                    assert_eq!(reader.info().records, 0);
                }
                assert!(
                    db.enforce_community_fork(Default::default())
                        .unwrap()
                        .is_none()
                );
                let settled = rows(&db.db);
                let cursor = reader.cursor();
                drop(db);
                assert!(reader.info().closed);
                let reopened = Database::open(&dir.0, fixture.identity.clone()).unwrap();
                assert_eq!(rows(&reopened.db), settled);
                if recover {
                    fixture.check_recovered(&reopened);
                }
                assert_eq!(reopened.events().info().records, 0);
                assert_eq!(
                    reopened.events().after(&cursor, 1).unwrap_err(),
                    events::Error::WrongSource
                );
            }
        }
    }
}

#[test]
fn writer_upgrade_precedes_community_recovery_and_retained_locations_survive_reopen() {
    use ae_trie::Value;
    let fixture = Fixture::new(true, false, "m31");
    let dir = Temp::new();
    let expected = fixture.seed(&dir.0);
    let id = &fixture.identity;
    let Value::List(mut fields) = Value::decode(&id.encode()).unwrap() else {
        panic!()
    };
    assert_eq!(fields[0], Value::Bytes(vec![25]));
    fields[0] = Value::Bytes(vec![21]);
    let raw = DB::open_default(&dir.0).unwrap();
    raw.put(repo::IDENTITY, Value::List(fields).encode())
        .unwrap();
    drop(raw);
    // The capability upgrade commits first. A failed recovery cannot expose
    // new locations under the old writer or partially detach the chain.
    let limits = rollback::Limits {
        transactions: 0,
        ..Default::default()
    };
    assert!(matches!(
        Database::open_with_recovery_limits(&dir.0, id.clone(), Default::default(), limits),
        Err(Error::ResourceLimit)
    ));
    let raw = DB::open_default(&dir.0).unwrap();
    assert_eq!(rows(&raw), expected);
    drop(raw);
    let db = Database::open(&dir.0, id.clone()).unwrap();
    fixture.check_recovered(&db);
    let recovered = rows(&db.db);
    assert!(recovered.keys().any(|k| k[0] == repo::RETAINED_LOCATIONS));
    drop(db);
    let db = Database::open(&dir.0, id.clone()).unwrap();
    fixture.check_recovered(&db);
    assert_eq!(rows(&db.db), recovered);
}

#[test]
fn startup_recovery_limits_leave_persisted_rows_unchanged_and_allow_reopen_retry() {
    for budget in 0..5 {
        let fixture = Fixture::new(true, true, "m31");
        let dir = Temp::new();
        let original = fixture.seed(&dir.0);
        let mut limits = rollback::Limits::default();
        match budget {
            0 => limits.blocks = 0,
            1 => limits.ancestry = 0,
            2 => limits.transactions = 0,
            3 => limits.reference_scan = 0,
            _ => limits.commit_bytes = 1,
        }
        assert!(matches!(
            Database::open_with_recovery_limits(
                &dir.0,
                fixture.identity.clone(),
                ReadConfig::default(),
                limits
            ),
            Err(Error::ResourceLimit)
        ));
        let raw = DB::open_default(&dir.0).unwrap();
        assert_eq!(rows(&raw), original);
        drop(raw);
        let db = Database::open(&dir.0, fixture.identity.clone()).unwrap();
        fixture.check_recovered(&db);
        assert_eq!(db.events().info().records, 1);
    }
}

#[test]
fn startup_recovery_keeps_durable_revision_when_transient_notification_is_too_small() {
    let fixture = Fixture::new(true, false, "m31");
    let dir = Temp::new();
    fixture.seed(&dir.0);
    let db = Database::open_with_events(
        &dir.0,
        fixture.identity.clone(),
        Default::default(),
        Default::default(),
        events::Config {
            records: 1,
            bytes: 1,
        },
    )
    .unwrap();
    fixture.check_recovered(&db);
    let reader = db.events();
    assert_eq!(reader.info().records, 0);
    assert_eq!(reader.info().unretained, 1);
    assert!(matches!(
        reader.after(&reader.at_revision(1).unwrap(), 1),
        Err(events::Error::Gap { missed: 1, .. })
    ));
    let persisted = rows(&db.db);
    drop(db);
    let reopened = Database::open(&dir.0, fixture.identity.clone()).unwrap();
    fixture.check_recovered(&reopened);
    assert_eq!(rows(&reopened.db), persisted);
    assert_eq!(reopened.events().info().unretained, 0);
    assert_eq!(reopened.events().cursor().revision(), 2);
}

// Derive the complete revision-2 image from the shared m31 graph, independently
// of rollback::prepare and the commit path being faulted.
fn shared_rollback_rows(
    fixture: &Fixture,
    mut image: BTreeMap<Vec<u8>, Vec<u8>>,
) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let names = &fixture.names;
    let tx = |name: &str| {
        let Block::Micro(m) = &fixture.blocks[&names[name]] else {
            panic!("micro")
        };
        assert_eq!(m.transactions.len(), 1);
        m.transactions[0].hash()
    };
    assert_eq!(tx("m11"), tx("s31"));
    let detached = ["m31", "k3", "m22", "m21"].map(|n| names[n]);
    let mut removed = ["k3", "m31", "s3", "s31", "future999", "future1000"].map(|n| names[n]);
    removed.sort();
    for hash in removed {
        let header = fixture.blocks[&hash].header();
        let mut height = header.common().height.to_be_bytes().to_vec();
        height.extend(hash.0);
        let mut child = header.common().previous_hash.to_vec();
        child.extend(hash.0);
        for key in [
            repo::key(repo::BLOCKS, hash.0),
            repo::key(repo::RECORDS, hash.0),
            repo::key(repo::HEIGHTS, height),
            repo::key(repo::CHILDREN, child),
        ] {
            assert!(image.remove(&key).is_some());
        }
    }
    for hash in detached {
        assert!(image.remove(&repo::key(repo::CANONICAL, hash.0)).is_some());
    }
    let height = (rollback::COMMUNITY_FORK_HEIGHT + 1).to_be_bytes();
    assert_eq!(
        image.remove(&repo::key(repo::KEYS, height)),
        Some(names["k3"].0.to_vec())
    );
    for n in ["m31", "m22", "m21"] {
        assert_eq!(
            image.remove(&repo::key(repo::LOCATIONS, tx(n).0)),
            Some(names[n].0.to_vec())
        );
    }
    for name in ["m21", "m22"] {
        assert!(
            image
                .insert(
                    repo::key(repo::RETAINED_LOCATIONS, tx(name).0),
                    names[name].0.to_vec()
                )
                .is_none()
        );
    }
    // s31 shares m11's transaction. m21 and m22 survive at the checkpoint
    // height without canonical locations. Only m31 loses its transaction.
    let discarded = tx("m31");
    assert!(
        image
            .remove(&repo::key(repo::TRANSACTIONS, discarded.0))
            .is_some()
    );
    // Discard also advances the previously empty pool's revision. Its
    // independent on-disk encoding is the RLP list [version 1, revision 1].
    assert!(
        image
            .insert(pool::REVISION.to_vec(), vec![0xc2, 1, 1])
            .is_none()
    );
    for n in ["s3", "future999", "future1000"] {
        assert!(image.remove(&repo::key(repo::ENDS, names[n].0)).is_some());
        assert!(
            image
                .insert(repo::key(repo::CLIENT_ENDS, names[n].0), vec![1])
                .is_none()
        );
    }
    let target = names["k2"];
    assert!(
        image
            .insert(repo::key(repo::ENDS, target.0), vec![])
            .is_none()
    );
    assert!(
        image
            .insert(repo::key(repo::CLIENT_ENDS, target.0), vec![0])
            .is_none()
    );
    image.insert(
        repo::STATUS.to_vec(),
        Status {
            revision: 2,
            tip: Some(target),
        }
        .encode(),
    );
    let change = Change {
        revision: 2,
        inserted: None,
        old_tip: Some(fixture.top),
        new_tip: target,
        ancestor: Some(target),
        detached: detached.to_vec(),
        attached: vec![],
        removed: removed.to_vec(),
        discarded: vec![discarded],
        requeue: vec![],
        confirm: vec![],
    };
    image.insert(repo::key(repo::EVENTS, 2u64.to_be_bytes()), change.encode());
    image
}

#[test]
fn community_height_rollback_reconciles_uncertain_writes_once_on_reopen() {
    let fixture = Fixture::new(false, true, "m31");
    let target = rollback::Target::Height(rollback::COMMUNITY_FORK_HEIGHT);
    for mode in [1, 2] {
        let dir = Temp::new();
        let original = fixture.seed(&dir.0);
        let recovered = shared_rollback_rows(&fixture, original.clone());
        let open = || Database::open(&dir.0, fixture.identity.clone()).unwrap();
        // The non-mainnet identity disables automatic startup rollback, so
        // reopening shows exactly what the uncertain write made durable.
        let db = open();
        assert_eq!(rows(&db.db), original);
        let chain = db.events();
        let gc = db.gc_events();
        let prior = db.event_snapshot().unwrap().1;
        let gc_prior = db.gc_event_snapshot().unwrap().1;
        assert_eq!(prior.revision(), 1);
        db.event_write_failure.store(mode, Ordering::Relaxed);
        assert!(matches!(
            db.rollback(target, Default::default()),
            Err(rollback::Failure::Repository(Error::Backend(_)))
        ));
        assert!(chain.info().closed && gc.info().closed);
        assert_eq!(chain.info().status.revision, 1);
        assert_eq!(chain.info().status.tip, Some(fixture.top));
        assert_eq!((chain.info().records, gc.info().records), (0, 0));
        assert_eq!(
            chain.after(&prior, 1).unwrap_err(),
            events::Error::Failed(events::Failure::UncertainWrite)
        );
        assert_eq!(
            gc.after(&gc_prior, 1).unwrap_err(),
            gc::events::Error::Failed(gc::events::Failure::UncertainWrite)
        );
        assert!(db.event_snapshot().is_err());
        assert!(db.gc_event_snapshot().is_err());
        let durable = if mode == 1 { &original } else { &recovered };
        assert_eq!(&rows(&db.db), durable);
        drop(db);

        let db = open();
        assert_eq!(&rows(&db.db), durable);
        let live = db.events();
        let cursor = db.event_snapshot().unwrap().1;
        assert_eq!(live.info().records, 0);
        assert_eq!(
            live.after(&prior, 1).unwrap_err(),
            events::Error::WrongSource
        );
        assert_eq!(
            db.gc_events().after(&gc_prior, 1).unwrap_err(),
            gc::events::Error::WrongSource
        );
        if mode == 1 {
            assert_eq!(cursor.revision(), 1);
            assert!(db.view().unwrap().event(2).unwrap().is_none());
            assert_eq!(db.pool_view().unwrap().revision(), 0);
            let committed = db.rollback(target, Default::default()).unwrap();
            let batch = live.after(&cursor, 2).unwrap();
            assert_eq!(batch.records.len(), 1);
            assert_eq!(batch.cursor.revision(), 2);
            let payload = &batch.records[0];
            assert_eq!(payload.context().origin, Origin::Rollback);
            assert_eq!(payload.change(), committed.change());
            assert_eq!(
                payload.effects().collect::<Vec<_>>(),
                [Effect::Reverted(committed.change())]
            );
        } else {
            assert_eq!(cursor.revision(), 2);
            // The journal survived acknowledgment loss. The reopened live
            // stream starts at that revision, without a synthetic replay.
            assert_eq!(
                live.after(&live.at_revision(1).unwrap(), 1).unwrap_err(),
                events::Error::Gap {
                    missed: 1,
                    resume: cursor.clone()
                }
            );
        }
        fixture.check_recovered(&db);
        assert_eq!(rows(&db.db), recovered);
        assert_eq!(db.pool_view().unwrap().revision(), 1);
        let ends = db.view().unwrap().chain_ends(20).unwrap();
        assert_eq!(
            ends.into_iter().collect::<BTreeSet<_>>(),
            ["s1", "f2", "k2", "future1001"]
                .map(|n| fixture.names[n])
                .into_iter()
                .collect::<BTreeSet<_>>()
        );
        assert!(live.after(&live.cursor(), 1).unwrap().records.is_empty());
        assert!(db.view().unwrap().event(3).unwrap().is_none());
        drop(db);

        let stable = open();
        fixture.check_recovered(&stable);
        assert_eq!(rows(&stable.db), recovered);
        assert_eq!(stable.events().info().records, 0);
        assert_eq!(stable.events().cursor().revision(), 2);
    }
}
