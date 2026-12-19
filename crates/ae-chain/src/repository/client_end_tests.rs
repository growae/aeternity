use super::*;

fn id(index: usize) -> Hash256 {
    decode_block(&ROLLBACK["rows"][2]["blocks"][index]["block"])
        .hash()
        .unwrap()
}

fn single_branch() -> Memory {
    // Genesis through k3 and its first micro. This is a legacy image
    // containing only the original ENDS prefix.
    let mut row = ROLLBACK["rows"][2].clone();
    row["blocks"].as_array_mut().unwrap().truncate(9);
    setup(&row)
}

fn check(db: &Memory, mut internal: Vec<Hash256>, mut client: Vec<Hash256>) {
    internal.sort_unstable();
    client.sort_unstable();
    let view = View::load(db.clone()).unwrap();
    assert_eq!(view.chain_ends(internal.len()).unwrap(), internal);
    assert_eq!(view.client_chain_ends(client.len()).unwrap(), client);
    assert_eq!(view.client_chain_ends(usize::MAX).unwrap(), client);
    assert_eq!(
        view.client_chain_ends(client.len() - 1),
        Err(Error::ResourceLimit)
    );
    let mut expected = BTreeMap::new();
    for hash in &internal {
        if !client.contains(hash) {
            expected.insert(key(CLIENT_ENDS, hash.0), vec![0]);
        }
    }
    for hash in &client {
        if !internal.contains(hash) {
            expected.insert(key(CLIENT_ENDS, hash.0), vec![1]);
        }
    }
    assert_eq!(
        db.prefix(&[CLIENT_ENDS], expected.len()).unwrap(),
        expected.into_iter().collect::<Vec<_>>()
    );
}

fn cut(db: &mut Memory, target: Target) {
    let view = View::load(db.clone()).unwrap();
    let plan = rollback::prepare(&view, target, Default::default()).unwrap();
    db.apply(plan.writes);
}

#[test]
fn repeated_rollback_keeps_legacy_markers_and_charges_exact_write_bytes() {
    let mut db = single_branch();
    let (k1, k2, k3) = (id(1), id(4), id(7));
    check(&db, vec![k3], vec![k3]);
    // Remove only a micro at the current key height.
    cut(&mut db, Target::Key(k3));
    check(&db, vec![k3], vec![k3]);
    let pinned = View::load(db.clone()).unwrap();
    let prepare = |commit_bytes| {
        rollback::prepare(
            &pinned,
            Target::Micro(id(5)),
            rollback::Limits {
                commit_bytes,
                ..Default::default()
            },
        )
    };
    let plan = prepare(usize::MAX).unwrap();
    let mut total = 0;
    let mut sparse = 0;
    for (k, v) in plan.writes() {
        let size = k.len() + v.as_ref().map_or(0, Vec::len);
        total += size;
        if k[0] == CLIENT_ENDS {
            sparse += size;
        }
    }
    assert_eq!(sparse, 2 * (33 + 1));
    assert_eq!(
        prepare(total - 1).unwrap_err(),
        Failure::Repository(Error::ResourceLimit)
    );
    assert_eq!(prepare(total).unwrap().writes(), plan.writes());
    db.apply(plan.writes);
    check(&db, vec![k2], vec![k3]);
    assert!(View::load(db.clone()).unwrap().block(k3).unwrap().is_none());
    assert!(pinned.require_block(k3).is_ok());
    assert_eq!(pinned.chain_ends(1).unwrap(), vec![k3]);
    cut(&mut db, Target::Height(2));
    check(&db, vec![k2], vec![k3]);
    cut(&mut db, Target::Height(1));
    check(&db, vec![k1], vec![k3]);
    cut(&mut db, Target::Height(0));
    check(&db, vec![id(0)], vec![k3]);
}

// Isolate the same key-index mutation used by ledger::finish. No changes
// to block selection or the active tip are needed to update a side branch.
fn mark(db: &mut Memory, current: Hash256, previous: Hash256, clears: usize) {
    let view = View::load(db.clone()).unwrap();
    let mut writes = Writes::new();
    view.insert_key_ends(&mut writes, current, previous)
        .unwrap();
    assert_eq!(writes.len(), 2 + clears);
    assert_eq!(writes[&key(ENDS, current.0)], Some(vec![]));
    assert_eq!(writes[&key(ENDS, previous.0)], None);
    db.apply(writes);
}

#[test]
fn extension_replay_and_sibling_keys_clear_only_touched_differences() {
    let mut db = single_branch();
    let (k2, k3, sibling) = (id(4), id(7), id(15));
    let mut legacy = db.clone();
    mark(&mut legacy, sibling, k2, 0);
    check(&legacy, vec![k3, sibling], vec![k3, sibling]);
    cut(&mut db, Target::Micro(id(6)));
    check(&db, vec![k2], vec![k3]);
    let mut replay = db.clone();
    mark(&mut replay, k3, k2, 2);
    check(&replay, vec![k3], vec![k3]);
    mark(&mut db, sibling, k2, 1);
    check(&db, vec![sibling], vec![sibling, k3]);
    mark(&mut db, k3, k2, 1);
    check(&db, vec![sibling, k3], vec![sibling, k3]);
}

#[test]
fn malformed_differences_reject_reads_and_touched_writes() {
    let db = single_branch();
    let (k2, k3) = (id(4), id(7));
    for (hash, value) in [(k2, vec![0]), (k3, vec![1]), (k3, vec![2]), (k3, vec![])] {
        let mut bad = db.clone();
        Arc::make_mut(&mut bad.kv).insert(key(CLIENT_ENDS, hash.0), value);
        let view = View::load(bad).unwrap();
        let error = Error::Corrupt("client chain end");
        assert_eq!(view.chain_ends(1).unwrap(), vec![k3]);
        assert_eq!(view.client_chain_ends(1), Err(error.clone()));
        assert_eq!(
            view.insert_key_ends(&mut Writes::new(), k3, k2),
            Err(error.clone())
        );
        assert_eq!(
            rollback::prepare(&view, Target::Height(2), Default::default()).unwrap_err(),
            Failure::Repository(error)
        );
    }
    let mut malformed = db.clone();
    Arc::make_mut(&mut malformed.kv).insert(vec![CLIENT_ENDS], vec![1]);
    let view = View::load(malformed).unwrap();
    assert_eq!(
        view.client_chain_ends(1),
        Err(Error::Corrupt("client chain end"))
    );
    let mut oversized = db;
    Arc::make_mut(&mut oversized.kv).insert(key(CLIENT_ENDS, k3.0), vec![0, 1]);
    let view = View::load(oversized).unwrap();
    assert_eq!(
        view.client_chain_ends(1),
        Err(Error::Corrupt("client chain end"))
    );
    assert_eq!(
        view.insert_key_ends(&mut Writes::new(), k3, k2),
        Err(Error::ResourceLimit)
    );
}

#[derive(Clone)]
struct Unordered(Memory, u8, bool);

impl NodeReader for Unordered {
    fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        self.0.node(h)
    }
}

impl Read for Unordered {
    fn source_id(&self) -> u64 {
        self.0.source_id()
    }
    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.0.get(k)
    }
    fn prefix(&self, p: &[u8], limit: usize) -> Result<Entries, Error> {
        self.0.prefix(p, limit)
    }
    fn range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<Entries, Error> {
        self.0.range(start, end, limit)
    }
    fn visit_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: usize,
        visit: &mut Visitor<'_>,
    ) -> Result<(), Error> {
        if start != [self.1] {
            return self.0.visit_range(start, end, limit, visit);
        }
        let mut rows = self.range(start, end, limit)?;
        if self.2 {
            rows[1] = rows[0].clone();
        } else {
            rows.reverse();
        }
        for (k, v) in rows {
            visit(&k, &v)?;
        }
        Ok(())
    }
}

#[test]
fn duplicate_and_descending_keys_are_rejected_in_both_ranges() {
    let mut db = single_branch();
    for i in [1, 2] {
        Arc::make_mut(&mut db.kv).insert(key(ENDS, [i; 32]), vec![]);
        Arc::make_mut(&mut db.kv).insert(key(CLIENT_ENDS, [i; 32]), vec![0]);
    }
    for (prefix, error) in [
        (ENDS, "chain end order"),
        (CLIENT_ENDS, "client chain end order"),
    ] {
        for duplicate in [false, true] {
            let view = View::load(Unordered(db.clone(), prefix, duplicate)).unwrap();
            assert_eq!(view.client_chain_ends(4), Err(Error::Corrupt(error)));
        }
    }
}
