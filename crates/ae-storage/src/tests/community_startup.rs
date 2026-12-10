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
