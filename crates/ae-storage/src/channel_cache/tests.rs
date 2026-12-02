use super::*;
use crate::tests::{Temp, identity};
use ae_channels::cache::{Cache, Options, Token};
use ae_execution::channels::state::{Initial, State};

fn id(c: u8, a: u8) -> Id {
    Id {
        channel: [c; 32],
        account: AccountPublicKey([a; 32]),
    }
}
fn state() -> Arc<State> {
    Arc::new(
        State::new(&Initial {
            initiator: AccountPublicKey([1; 32]),
            responder: AccountPublicKey([2; 32]),
            initiator_amount: 100.into(),
            responder_amount: 50.into(),
            push_amount: 7.into(),
        })
        .unwrap(),
    )
}
fn record(n: u8) -> Persisted {
    Persisted {
        nonce: [n; 24],
        ciphertext: vec![n; 64],
        options: Options::from([("role".into(), vec![n])]),
    }
}
fn database(t: &Temp) -> Arc<Database> {
    Arc::new(Database::open(&t.0, identity()).unwrap())
}

#[test]
fn encrypted_cache_survives_database_reopen_and_keeps_canonical_state_unchanged() {
    let t = Temp::new();
    let token = Token::from_bytes([42; 32]);
    let initial = state();
    let serialized = initial.serialize(Default::default()).unwrap();
    let options = Options::from([("role".into(), b"initiator".to_vec())]);
    {
        let db = database(&t);
        let writer = Writer::start(db.clone(), Default::default()).unwrap();
        assert!(matches!(
            Writer::start(db.clone(), Default::default()),
            Err(Failure::AlreadyRunning)
        ));
        let before = db.view().unwrap().status();
        let mut cache = Cache::new(writer, Default::default());
        for identity in [id(10, 1), id(10, 2), id(20, 1)] {
            let monitor = cache
                .insert(identity, initial.clone(), options.clone(), token.clone())
                .unwrap();
            cache.down(monitor, false).unwrap();
            let raw = db.db.get(key(identity)).unwrap().unwrap();
            assert!(!raw.windows(serialized.len()).any(|b| b == serialized));
            let stored = Persisted::decode(&raw, Default::default()).unwrap();
            assert_eq!(stored.ciphertext.len(), serialized.len() + 16);
            assert_eq!(stored.options, options);
        }
        assert_eq!(db.view().unwrap().status(), before);
        assert_eq!(Metadata::read(&db).unwrap().records, 3);
    }
    {
        let db = database(&t);
        let writer = Writer::start(db.clone(), Default::default()).unwrap();
        let mut cache = Cache::new(writer, Default::default());
        assert!(matches!(
            cache.reestablish(id(10, 1), Token::from_bytes([43; 32])),
            Err(cache::Error::InvalidFsmId)
        ));
        let restored = cache.reestablish(id(10, 1), token.clone()).unwrap();
        assert_eq!(
            restored.state.serialize(Default::default()).unwrap(),
            serialized
        );
        assert_eq!(restored.options, options);
        assert!(cache.authenticate(id(10, 1), &token));
        assert_eq!(Metadata::read(&db).unwrap().records, 2);
        cache.delete_channel([10; 32]).unwrap();
        assert!(cache.status([10; 32]).unwrap().on_disk.is_empty());
        assert!(cache.status([10; 32]).unwrap().in_ram.is_empty());
        assert_eq!(
            cache.status([20; 32]).unwrap().on_disk,
            vec![AccountPublicKey([1; 32])]
        );
        assert_eq!(Metadata::read(&db).unwrap().records, 1);
        cache.delete_channel([20; 32]).unwrap();
        let metadata = Metadata::read(&db).unwrap();
        assert_eq!((metadata.records, metadata.bytes), (0, 0));
    }
}

#[test]
fn atomic_record_accounting_handles_failure_before_and_after_commit() {
    let t = Temp::new();
    let db = database(&t);
    let identity = id(10, 1);
    let first = record(1);
    let mut writer = Writer::start(db.clone(), Default::default()).unwrap();
    let failed = || Error::Backend("injected".into());
    assert!(
        writer
            .write_with(identity, &first, Default::default(), |_, _| Err(failed()))
            .is_err()
    );
    assert!(writer.load(identity, Default::default()).unwrap().is_none());
    assert_eq!(Metadata::read(&db).unwrap().records, 0);
    assert!(
        writer
            .write_with(identity, &first, Default::default(), |w, b| {
                w.commit(b)?;
                Err(failed())
            })
            .is_err()
    );
    assert_eq!(
        writer.load(identity, Default::default()).unwrap(),
        Some(first)
    );
    assert_eq!(Metadata::read(&db).unwrap().records, 1);
    let second = record(2);
    writer.write(identity, &second, Default::default()).unwrap();
    let metadata = Metadata::read(&db).unwrap();
    assert_eq!(metadata.records, 1);
    assert_eq!(
        metadata.bytes,
        second.encode(Default::default()).unwrap().len() as u64
    );
    assert!(writer.remove_with(identity, |_, _| Err(failed())).is_err());
    assert!(writer.load(identity, Default::default()).unwrap().is_some());
    assert!(
        writer
            .remove_with(identity, |w, b| {
                w.commit(b)?;
                Err(failed())
            })
            .is_err()
    );
    assert!(writer.load(identity, Default::default()).unwrap().is_none());
    writer.remove(identity).unwrap();
    assert_eq!(Metadata::read(&db).unwrap().bytes, 0);
    drop(writer);
    drop(db);
    let db = database(&t);
    assert_eq!(Metadata::read(&db).unwrap().records, 0);
    let writer = Writer::start(db, Default::default()).unwrap();
    assert!(writer.accounts([10; 32], 1).unwrap().is_empty());
}

#[test]
fn persistent_reader_cannot_raise_owner_decode_limits() {
    let t = Temp::new();
    let db = database(&t);
    let identity = id(10, 1);
    let mut writer = Writer::start(db.clone(), Default::default()).unwrap();
    let mut value = record(1);
    value.options.insert("second".into(), b"option".to_vec());
    writer.write(identity, &value, Default::default()).unwrap();
    let mut requested = cache::Limits {
        option_entries: 1,
        ..Default::default()
    };
    assert!(matches!(
        writer.load(identity, requested),
        Err(Error::ResourceLimit)
    ));
    requested.option_entries = usize::MAX;
    requested.option_bytes = usize::MAX;
    requested.state.max_input_bytes = usize::MAX;
    assert_eq!(writer.load(identity, requested).unwrap(), Some(value));
    drop(writer);
    let limits = Limits {
        cache: cache::Limits {
            option_entries: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let writer = Writer::start(db, limits).unwrap();
    assert!(matches!(
        writer.load(identity, Default::default()),
        Err(Error::ResourceLimit)
    ));
    assert!(matches!(
        writer.load(identity, requested),
        Err(Error::ResourceLimit)
    ));
}

#[test]
fn historical_vm_ledgers_survive_encrypted_database_recovery() {
    let corpus: serde_json::Value = serde_json::from_str(include_str!(
        "../../../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    ))
    .unwrap();
    let rows = corpus["vms"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    let t = Temp::new();
    {
        let db = database(&t);
        let writer = Writer::start(db, Default::default()).unwrap();
        let mut cache = Cache::new(writer, Default::default());
        for (i, row) in rows.iter().enumerate() {
            let last = row["steps"].as_array().unwrap().last().unwrap();
            let bytes = hex::decode(last["state"]["bytes"].as_str().unwrap()).unwrap();
            let state = Arc::new(
                State::deserialize(&bytes, Default::default(), Default::default()).unwrap(),
            );
            assert!(state.calls().root_hash().is_some());
            let m = cache
                .insert(
                    id(i as u8 + 1, 1),
                    state,
                    Options::new(),
                    Token::from_bytes([i as u8 + 42; 32]),
                )
                .unwrap();
            cache.down(m, false).unwrap();
        }
    }
    let db = database(&t);
    let writer = Writer::start(db.clone(), Default::default()).unwrap();
    let mut cache = Cache::new(writer, Default::default());
    for (i, row) in rows.iter().enumerate() {
        let restored = cache
            .reestablish(id(i as u8 + 1, 1), Token::from_bytes([i as u8 + 42; 32]))
            .unwrap();
        let last = row["steps"].as_array().unwrap().last().unwrap();
        assert_eq!(
            hex::encode(restored.state.serialize(Default::default()).unwrap()),
            last["state"]["bytes"]
        );
        assert_eq!(hex::encode(restored.state.hash().0), last["state"]["hash"]);
        assert!(restored.state.calls().root_hash().is_some());
    }
    assert_eq!(Metadata::read(&db).unwrap().records, 0);
}

#[test]
fn persistent_capacity_read_limits_and_delete_are_bounded() {
    let t = Temp::new();
    let db = database(&t);
    let mut writer = Writer::start(
        db.clone(),
        Limits {
            records: 1,
            ..Default::default()
        },
    )
    .unwrap();
    writer
        .write(id(10, 1), &record(1), Default::default())
        .unwrap();
    assert!(matches!(
        writer.write(id(10, 2), &record(2), Default::default()),
        Err(Error::ResourceLimit)
    ));
    assert!(matches!(
        writer.accounts([10; 32], 0),
        Err(Error::ResourceLimit)
    ));
    let mut small = cache::Limits::default();
    small.state.max_input_bytes = 1;
    assert!(writer.load(id(10, 1), small).is_err());
    assert_eq!(
        writer.accounts([10; 32], 1).unwrap(),
        vec![AccountPublicKey([1; 32])]
    );
    writer.delete_channel([10; 32]).unwrap();
    writer
        .write(id(20, 1), &record(2), Default::default())
        .unwrap();
    let before = Metadata::read(&db).unwrap().bytes;
    drop(writer);
    assert!(matches!(
        Writer::start(
            db.clone(),
            Limits {
                bytes: 1,
                ..Default::default()
            }
        ),
        Err(Failure::Storage(Error::ResourceLimit))
    ));
    let writer = Writer::start(db.clone(), Default::default()).unwrap();
    assert_eq!(Metadata::read(&db).unwrap().bytes, before);
    drop(writer);
    db.db.put(METADATA, [255]).unwrap();
    assert!(matches!(
        Writer::start(db, Default::default()),
        Err(Failure::Storage(Error::Corrupt(_)))
    ));
}
