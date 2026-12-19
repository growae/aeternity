use super::*;
use ae_execution::transactions;
use repo::rollback::Target;

type Balances = BTreeMap<Vec<u8>, Vec<u8>>;

// Start from the checked 6998 state and its bounded history, then execute
// every block up to the previous test boundary. Only one segment is held
// while building this prefix. No 7214 state is injected into the database.
fn prefix(db: &Database, config: &transactions::Config<'_>, boundary: usize) -> (J, Balances) {
    let mut balances = {
        let view = db.view().unwrap();
        let tip = view.status().tip.unwrap();
        let state = view.trees(tip, Default::default()).unwrap();
        Balances::from_iter(continuation::entries(state.accounts.tree()))
    };
    assert_eq!(balances.len(), 1912);
    let mut keys = 0;
    let mut micros = 0;
    let mut changes = 0;
    let mut counts = HashMap::new();
    let mut last = J::Null;
    for &(path, digest) in &SEGMENTS[AFTER_7013 - 1..=boundary] {
        let mut data = checked_json(path, digest);
        let rows = data["rows"].as_array_mut().unwrap();
        for row in rows.iter() {
            let candidate = block(row);
            match &candidate {
                Block::Key(key) => {
                    keys += 1;
                    assert_eq!(key.common.height, 6998 + keys);
                }
                Block::Micro(micro) => {
                    micros += 1;
                    for tx in &micro.transactions {
                        *counts
                            .entry(tx.transaction().view().kind())
                            .or_insert(0usize) += 1;
                    }
                }
            }
            insert(db, config, row, &candidate);
            changes += continuation::advance_accounts(&mut balances, row);
        }
        last = rows.pop().unwrap();
    }
    assert_eq!((keys, micros, changes), (216, 784, 3065));
    assert_eq!(
        counts,
        HashMap::from([(Spend, 47_505), (ContractCreate, 4), (ContractCall, 2)])
    );
    assert_eq!(last["height"], 7214);
    assert_eq!(balances.len(), 1962);
    (last, balances)
}

fn insert(db: &Database, config: &transactions::Config<'_>, row: &J, candidate: &Block) {
    let id = hash(&row["hash"]);
    let old = db.view().unwrap();
    let before = old.status();
    assert_eq!(
        before.tip,
        Some(Hash256(candidate.header().common().previous_hash))
    );
    assert!(old.block(id).unwrap().is_none());
    let mut rules = execution::rules();
    let clock = ae_consensus::headers::timestamp(&candidate.header())
        .checked_sub(540_000)
        .unwrap();
    if candidate.header().common().height >= 7214 {
        // Exercise both sides of the timestamp boundary on the reduced history.
        use ae_chain::admission::PowError;
        use ae_consensus::headers::Error::FutureTimestamp;
        use ledger::InsertError;
        rules.admission.now_ms = clock;
        let Err(error) = ledger::prepare(&old, candidate, config, &rules, limits()) else {
            panic!("accepted future block {id:?}");
        };
        let future = match (candidate, &error) {
            (Block::Key(_), InsertError::Key(e)) => matches!(
                e.as_ref(),
                ae_chain::key::Error::Admission(PowError::Header(FutureTimestamp))
            ),
            (Block::Micro(_), InsertError::Micro(e)) => matches!(
                e.as_ref(),
                ae_chain::execution::Error::Admission(PowError::Header(FutureTimestamp))
            ),
            _ => false,
        };
        assert!(future && !error.is_operational(), "{id:?}: {error:?}");
        assert_eq!(db.view().unwrap().status(), before);
    }
    rules.admission.now_ms = clock + 1;
    let update = ledger::prepare(&old, candidate, config, &rules, limits())
        .unwrap_or_else(|error| panic!("height {} {id:?}: {error:?}", row["height"]));
    let committed = db.commit(update).unwrap();
    let change = committed.change();
    assert_eq!(change.old_tip, before.tip);
    assert_eq!(change.new_tip, id);
    assert_eq!(change.revision, before.revision + 1);
    assert_eq!(change.attached, [id]);
    assert!(change.detached.is_empty());
    assert!(old.block(id).unwrap().is_none());
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, Some(id));
    assert_eq!(view.status().revision, change.revision);
    let state = check_stored(&view, row, candidate);
    for delta in row["accounts"].as_array().unwrap() {
        continuation::account(&state.accounts, &delta["key"], &delta["after_state"]);
    }
}

fn reopen(db: Database, directory: &Temp, identity: &Identity, revision: u64) -> Database {
    let status = db.view().unwrap().status();
    assert_eq!(status.revision, revision);
    drop(db);
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status(), status);
    db.view().unwrap().verify_tip().unwrap();
    continuation::verify_history(&db, 6742);
    continuation::verify_boundary(&db, 6998);
    db
}

fn verify_window(db: &Database, rows: &[J], blocks: &[Block], boundary: &Balances) {
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, Some(hash(&rows[66]["hash"])));
    let mut before = check_stored(&view, &rows[0], &blocks[0]).accounts;
    let mut balances = Balances::from_iter(continuation::entries(before.tree()));
    assert_eq!(&balances, boundary);
    let mut touched = BTreeSet::new();
    let mut changes = 0;
    let mut micros = Vec::new();
    let mut seen = BTreeSet::from([hash(&rows[0]["roots"][0])]);
    // Continue the digest already pinned by the genesis replay at 7214.
    // Each new block has a distinct account root. Other trees are unchanged.
    let mut digest =
        hex::decode("80a4aff475c8624e6faa3a522437b0bc20f56219c012e81990b0c0abf67d1637").unwrap();
    for (row, candidate) in rows[1..].iter().zip(&blocks[1..]) {
        let after = check_stored(&view, row, candidate).accounts;
        if let Block::Micro(micro) = candidate {
            let [tx] = micro.transactions.as_slice() else {
                panic!("expected one spend")
            };
            let wire = ae_tx::WireTransaction::decode(&tx.transaction().view().encode()).unwrap();
            assert_eq!((wire.kind(), wire.version()), (Spend, 1));
            assert_eq!(tx.transaction().view().fee(), &number(&row["fees"]));
            assert_eq!(
                view.client_location(tx.hash()).unwrap(),
                Some(hash(&row["hash"]))
            );
            micros.push(micro.header.common.height);
        }
        let root = hash(&row["roots"][0]);
        assert!(seen.insert(root));
        for i in 1..8 {
            assert_eq!(row["roots"][i], rows[0]["roots"][i]);
        }
        for delta in row["accounts"].as_array().unwrap() {
            let key = &delta["key"];
            touched.insert(bytes(key));
            continuation::account(&before, key, &delta["before"]);
            continuation::account(&after, key, &delta["after_state"]);
        }
        changes += continuation::advance_accounts(&mut balances, row);
        let entries = continuation::entries(after.tree());
        assert_eq!(entries.len(), 1962);
        assert!(balances.iter().eq(entries.iter().map(|(k, v)| (k, v))));
        digest.push(0);
        digest.extend_from_slice(&root.0);
        for (key, value) in entries {
            for field in [key, value] {
                digest.extend_from_slice(&u32::try_from(field.len()).unwrap().to_be_bytes());
                digest.extend_from_slice(&field);
            }
        }
        digest = ae_crypto::blake2b_256(&digest).0.to_vec();
        before = after;
    }
    assert_eq!(micros, [7244, 7277]);
    assert_eq!((changes, touched.len()), (71, 8));
    assert_eq!(
        hex::encode(digest),
        "a7967675c4218c1f7a8b3610ebb7d96c6ed28dee3032fb4acf9ae534f42806f5"
    );
    recovery::check_rewards(&view, &rows[1..34], 17_000, 4_000_047_802_975);
    recovery::check_rewards(&view, &rows[34..], 18_080, 165_527_520);
}

#[test]
fn roma_after_key_7214_executes_from_checked_6998_anchor_and_reopens() {
    let directory = Temp::new();
    let checked = seed::Checked::fixture_6998();
    let identity = checked.identity().clone();
    checked.write_new(&directory.0);
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    checked.verify(&db);
    drop(checked);
    continuation::verify_history(&db, 6742);
    continuation::verify_boundary(&db, 6998);
    let boundary = SEGMENTS
        .iter()
        .position(|(path, _)| path.ends_with("mainnet_checkpoint_7214.json"))
        .unwrap();
    let (last, balances) = execution::configured(|config| prefix(&db, config, boundary));
    // The checked seed occupies one revision, including its retained history.
    let db = reopen(db, &directory, &identity, 1001);
    let mut rows = vec![last];
    let (path, digest) = SEGMENTS[boundary + 1];
    assert!(path.ends_with("mainnet_checkpoint_7278.json"));
    rows.append(checked_json(path, digest)["rows"].as_array_mut().unwrap());
    assert_eq!(rows.len(), 67);
    assert_eq!(rows[66]["height"], 7278);
    let blocks: Vec<_> = rows.iter().map(block).collect();
    let target = hash(&rows[0]["hash"]);
    let extend = |db: Database, revision| {
        let view = db.view().unwrap();
        assert_eq!(view.status().tip, Some(target));
        let state = check_stored(&view, &rows[0], &blocks[0]);
        assert_eq!(
            Balances::from_iter(continuation::entries(state.accounts.tree())),
            balances
        );
        drop(state);
        drop(view);
        execution::configured(|config| {
            for (row, candidate) in rows[1..].iter().zip(&blocks[1..]) {
                insert(&db, config, row, candidate);
                continuation::verify_history(&db, 6742);
            }
        });
        let db = reopen(db, &directory, &identity, revision);
        verify_window(&db, &rows, &blocks, &balances);
        db
    };
    let db = extend(db, 1067);
    let (db, change) = recovery::rollback(
        db,
        &directory,
        &identity,
        &rows,
        &blocks,
        Target::Key(target),
        (1, 0, 2),
        2,
    );
    assert_eq!(change.revision, 1068);
    let db = extend(db, 1134);
    assert_eq!(
        db.view().unwrap().event(change.revision).unwrap(),
        Some(change)
    );
}
