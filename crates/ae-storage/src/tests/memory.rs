use super::*;

fn memory() -> Database {
    Database::open_in_memory(identity(), Default::default(), Default::default()).unwrap()
}

#[test]
fn memory_databases_keep_atomic_snapshots_and_are_isolated_across_lifetimes() {
    let db = Arc::new(memory());
    let other = memory();
    assert!(!db.is_persistent());
    assert_ne!(db.source_id, other.source_id);
    let before = db.view().unwrap();
    let update = plan(&db);
    db.commit(update).unwrap();
    assert_eq!(before.status(), Status::default());
    assert_eq!(other.view().unwrap().status(), Status::default());
    let after = db.view().unwrap();
    after.verify_tip().unwrap();
    let status = after.status();
    assert_eq!(status.revision, 1);
    assert_eq!(status.tip, Some(identity().genesis));
    drop(before);
    drop(after);
    let retained = db.clone();
    drop(db);
    assert_eq!(retained.view().unwrap().status(), status);
    drop(retained);
    let fresh = memory();
    assert_eq!(fresh.view().unwrap().status(), Status::default());
    fresh.commit(plan(&fresh)).unwrap();
    fresh.view().unwrap().verify_tip().unwrap();
}

#[test]
fn memory_does_not_lock_or_change_an_open_persistent_database() {
    let dir = Temp::new();
    let disk = Database::open(&dir.0, identity()).unwrap();
    assert!(disk.is_persistent());
    disk.commit(plan(&disk)).unwrap();
    let original = disk.view().unwrap().status();
    let memory = memory();
    assert_eq!(memory.view().unwrap().status(), Status::default());
    memory.commit(plan(&memory)).unwrap();
    assert_eq!(disk.view().unwrap().status(), original);
    drop(memory);
    drop(disk);
    let disk = Database::open(&dir.0, identity()).unwrap();
    assert_eq!(disk.view().unwrap().status(), original);
    disk.view().unwrap().verify_tip().unwrap();
}
