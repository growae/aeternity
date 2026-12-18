use super::*;
use ae_chain::repository::Roots;

#[test]
fn maintenance_preserves_legacy_capabilities_until_normal_reopening() {
    for schema in [1, 9, 20, 21] {
        let directory = Temp::new();
        let db = database(&directory);
        let target = db.view().unwrap().status().tip.unwrap();
        let Value::List(mut fields) = Value::decode(&identity().encode()).unwrap() else {
            panic!()
        };
        fields[0] = Value::Bytes(vec![schema]);
        fields.truncate(if schema < 10 { 5 } else { 6 });
        let legacy = Value::List(fields).encode();
        assert_eq!(Identity::decode(&legacy).unwrap(), identity());
        db.db.put(repo::IDENTITY, &legacy).unwrap();
        let baseline = all(&db);
        let mut record = db.view().unwrap().require_record(target).unwrap();
        record.roots.state.accounts = Some(Hash256([41; 32]));
        db.db
            .put(repo::key(repo::RECORDS, target.0), record.encode())
            .unwrap();
        let damaged = all(&db);
        drop(db);
        assert!(Database::open(&directory.0, identity()).is_err());
        assert_eq!(raw_rows(&directory.0), damaged);
        let owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
        assert_eq!(all(&owner.database), damaged);
        assert!(
            owner
                .finish(Default::default(), Default::default())
                .is_err()
        );
        assert_eq!(raw_rows(&directory.0), damaged);
        let mut owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
        let plan = prepared(&owner, target);
        owner.commit_repair(plan).unwrap();
        assert_eq!(all(&owner.database), baseline);
        assert_eq!(
            owner.view().unwrap().source().get(repo::IDENTITY).unwrap(),
            Some(legacy)
        );
        owner
            .finish(Default::default(), Default::default())
            .unwrap();
        assert_eq!(raw_rows(&directory.0), baseline);
        let normal = Database::open(&directory.0, identity()).unwrap();
        let mut upgraded = baseline;
        upgraded.insert(repo::IDENTITY.to_vec(), identity().encode());
        assert_eq!(all(&normal), upgraded);
    }
}

#[test]
fn maintenance_uncertain_repair_requires_close_and_reloads_durable_outcome() {
    for failure in [1, 2] {
        let directory = Temp::new();
        let db = database(&directory);
        let target = db.view().unwrap().status().tip.unwrap();
        let baseline = all(&db);
        let record_key = repo::key(repo::RECORDS, target.0);
        let mut record = db.view().unwrap().require_record(target).unwrap();
        record.roots.names = Some(Hash256([31; 32]));
        db.db.put(&record_key, record.encode()).unwrap();
        let damaged = all(&db);
        drop(db);
        let mut owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
        let plan = prepared(&owner, target);
        let stale = prepared(&owner, target);
        let generation = owner.view().unwrap().resilience().generation;
        let reader = owner.database.events();
        let status = reader.info().status;
        owner
            .database
            .event_write_failure
            .store(failure, Ordering::Relaxed);
        assert!(matches!(owner.commit_repair(plan), Err(Error::Backend(_))));
        assert!(owner.recovery_required());
        assert_eq!(
            owner.database.view().unwrap().resilience().generation,
            generation + 1
        );
        assert!(matches!(owner.view(), Err(Error::RecoveryRequired)));
        assert!(matches!(
            owner.commit_repair(stale),
            Err(Error::RecoveryRequired)
        ));
        assert_eq!(reader.info().status, status);
        assert_eq!(reader.info().records, 0);
        assert_eq!(reader.info().failure, Some(events::Failure::UncertainWrite));
        let actual = if failure == 1 { &damaged } else { &baseline };
        assert_eq!(&all(&owner.database), actual);
        assert!(matches!(
            owner.finish(Default::default(), Default::default()),
            Err(Error::RecoveryRequired)
        ));
        assert_eq!(&raw_rows(&directory.0), actual);
        let mut owner = Maintenance::open(&directory.0, identity(), Default::default()).unwrap();
        assert!(!owner.recovery_required());
        assert_eq!(&all(&owner.database), actual);
        let plan = prepared(&owner, target);
        owner.commit_repair(plan).unwrap();
        assert_eq!(all(&owner.database), baseline);
        owner
            .finish(Default::default(), Default::default())
            .unwrap();
        assert_eq!(
            all(&Database::open(&directory.0, identity()).unwrap()),
            baseline
        );
    }
}

#[test]
fn maintenance_refuses_pending_community_recovery_without_rolling_back() {
    use ae_chain::{
        block::Block,
        repository::{Change, Record, rollback},
    };
    use ae_state::StateRoots;
    // Seed already-admitted persistence directly: this tests startup recovery,
    // not proof of work or a historical mainnet chain replay.
    let Header::Key(mut g) = genesis::header(Network::Uat).unwrap() else {
        panic!()
    };
    g.common.state_hash = StateRoots::default().hash().0;
    let genesis = Block::Key(g.clone());
    let gh = genesis.hash().unwrap();
    let mut k = g.clone();
    k.common.height = rollback::COMMUNITY_FORK_HEIGHT;
    k.common.previous_hash = gh.0;
    k.common.previous_key_hash = gh.0;
    k.time = 1000;
    let checkpoint = Block::Key(k.clone());
    let ch = checkpoint.hash().unwrap();
    k.common.height += 1;
    k.common.previous_hash = ch.0;
    k.common.previous_key_hash = ch.0;
    k.time = 2000;
    let top = Block::Key(k);
    let th = top.hash().unwrap();
    let id = Identity::new(&NetworkProfile::mainnet(), gh, Hash256::ZERO);
    let dir = Temp::new();
    let db = Database::open(&dir.0, id.clone()).unwrap();
    let record = Record {
        roots: Roots {
            state: StateRoots::default(),
            names: None,
            oracles: None,
        },
        difficulty: 1.into(),
        fees: 0.into(),
        fraud: false,
        fork: gh,
    };
    let mut batch = WriteBatch::default();
    for b in [&genesis, &checkpoint, &top] {
        let h = b.hash().unwrap();
        let header = b.header();
        batch.put(repo::key(repo::BLOCKS, h.0), b.encode().unwrap());
        batch.put(repo::key(repo::RECORDS, h.0), record.encode());
        batch.put(repo::key(repo::CANONICAL, h.0), []);
        batch.put(
            repo::key(repo::KEYS, header.common().height.to_be_bytes()),
            h.0,
        );
        let mut indexed = header.common().height.to_be_bytes().to_vec();
        indexed.extend(h.0);
        batch.put(repo::key(repo::HEIGHTS, indexed), []);
        let mut child = header.common().previous_hash.to_vec();
        child.extend(h.0);
        batch.put(repo::key(repo::CHILDREN, child), []);
    }
    batch.put(repo::key(repo::ENDS, th.0), []);
    batch.put(
        repo::STATUS,
        Status {
            revision: 1,
            tip: Some(th),
        }
        .encode(),
    );
    batch.put(
        repo::FINALIZED,
        repo::encode_finalized(rollback::COMMUNITY_FORK_HEIGHT + 12).unwrap(),
    );
    batch.put(
        repo::key(repo::EVENTS, 1u64.to_be_bytes()),
        Change {
            revision: 1,
            inserted: Some(th),
            removed: vec![],
            discarded: vec![],
            old_tip: None,
            new_tip: th,
            ancestor: None,
            detached: vec![],
            attached: vec![th],
            requeue: vec![],
            confirm: vec![],
        }
        .encode(),
    );
    db.db.write_opt(batch, &write_options()).unwrap();
    let baseline = all(&db);
    drop(db);
    assert!(matches!(
        Maintenance::open(&dir.0, id.clone(), Default::default()),
        Err(Error::Corrupt("pending community recovery"))
    ));
    assert_eq!(raw_rows(&dir.0), baseline);
    // Ordinary startup keeps its existing recovery behavior, separately from
    // any administrative state repair.
    let normal = Database::open(&dir.0, id).unwrap();
    assert_eq!(
        normal.view().unwrap().status(),
        Status {
            revision: 2,
            tip: Some(ch)
        }
    );
    assert!(normal.view().unwrap().block(th).unwrap().is_none());
}
