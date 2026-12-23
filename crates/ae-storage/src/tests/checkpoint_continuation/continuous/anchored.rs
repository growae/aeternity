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

pub(super) fn insert(db: &Database, config: &transactions::Config<'_>, row: &J, candidate: &Block) {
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

// Both reads use the same immutable snapshot. Keep at most one pair in
// flight and feed the account checks and rolling digest in block order.
fn paired_scans<T: Send>(len: usize, scan: impl Fn(usize) -> T + Sync, mut check: impl FnMut(T)) {
    use std::sync::mpsc::sync_channel;
    std::thread::scope(|scope| {
        let (request, jobs) = sync_channel(0);
        let (reply, results) = sync_channel(0);
        let scan = &scan;
        scope.spawn(move || {
            for index in jobs {
                if reply.send(scan(index)).is_err() {
                    break;
                }
            }
        });
        for pair in 0..len / 2 {
            request.send(2 * pair).unwrap();
            let second = scan(2 * pair + 1);
            check(results.recv().unwrap());
            check(second);
        }
        if len % 2 != 0 {
            check(scan(len - 1));
        }
    });
}

pub(super) fn verify_window(
    db: &Database,
    rows: &[J],
    blocks: &[Block],
    boundary: &Balances,
    extension: Option<(&str, &J)>,
) -> Balances {
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, Some(hash(&rows.last().unwrap()["hash"])));
    let mut before = check_stored(&view, &rows[0], &blocks[0]).accounts;
    let mut balances = Balances::from_iter(continuation::entries(before.tree()));
    assert_eq!(&balances, boundary);
    let mut touched = BTreeSet::new();
    let mut changes = 0;
    let mut micros = Vec::new();
    let mut seen = BTreeSet::from([hash(&rows[0]["roots"][0])]);
    // Each new block has a distinct account root. The last oracle expires at key 7400.
    let start = rows[0]["height"].as_u64().unwrap();
    let mut digest = hex::decode(match start {
        7214 => "80a4aff475c8624e6faa3a522437b0bc20f56219c012e81990b0c0abf67d1637",
        7278 => "a7967675c4218c1f7a8b3610ebb7d96c6ed28dee3032fb4acf9ae534f42806f5",
        7316 => "4e8f2d1742418dbc404db89c8830d3c1b8d5006bf395f5f31ce311ce08533a66",
        7344 => "a9b9ed186a37bcb04e416112f2c45adaad45fe3cf52850ad5ddf8fdf2581a7fc",
        _ => extension.expect("missing spend window").0,
    })
    .unwrap();
    let mut visits = 0;
    let mut spends = 0;
    let mut fees = Unsigned::from(0u64);
    assert_eq!(rows.len(), blocks.len());
    paired_scans(
        rows.len() - 1,
        |index| {
            let row = &rows[index + 1];
            let candidate = &blocks[index + 1];
            let after = check_stored(&view, row, candidate).accounts;
            let entries = continuation::entries(after.tree());
            (row, candidate, after, entries)
        },
        |(row, candidate, after, entries)| {
            if let Block::Micro(micro) = candidate {
                assert!(!micro.transactions.is_empty());
                for tx in &micro.transactions {
                    let wire =
                        ae_tx::WireTransaction::decode(&tx.transaction().view().encode()).unwrap();
                    assert_eq!((wire.kind(), wire.version()), (Spend, 1));
                    fees = fees.add(tx.transaction().view().fee());
                    assert_eq!(
                        view.client_location(tx.hash()).unwrap(),
                        Some(hash(&row["hash"]))
                    );
                    spends += 1;
                }
                micros.push(micro.header.common.height);
            }
            assert_eq!(fees, number(&row["fees"]));
            if matches!(candidate, Block::Key(_)) {
                fees = 0.into();
            }
            let root = hash(&row["roots"][0]);
            assert!(seen.insert(root));
            for i in 1..8 {
                if matches!(i, 5 | 7) && candidate.header().common().height >= 7400 {
                    assert_eq!(row["roots"][i], "");
                } else {
                    assert_eq!(row["roots"][i], rows[0]["roots"][i]);
                }
            }
            for delta in row["accounts"].as_array().unwrap() {
                let key = &delta["key"];
                touched.insert(bytes(key));
                continuation::account(&before, key, &delta["before"]);
                continuation::account(&after, key, &delta["after_state"]);
            }
            changes += continuation::advance_accounts(&mut balances, row);
            visits += entries.len();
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
        },
    );
    if let Some((_, window)) = extension {
        assert_eq!(window["spends"], spends);
        assert_eq!(window["changes"], changes);
        assert_eq!(window["touched"], touched.len());
        assert_eq!(window["visits"], visits);
        assert_eq!(window["accounts"], balances.len());
        assert_eq!(window["leaf_digest"], hex::encode(digest));
        if start < 7400 && window["end"].as_u64().unwrap() >= 7400 {
            expiry::boundary(&view);
        }
        recovery::check_spend_window(&view, &rows[1..], window, start);
    } else if start == 7214 {
        assert_eq!(micros, [7244, 7277]);
        assert_eq!((spends, changes, touched.len()), (2, 71, 8));
        assert_eq!((visits, balances.len()), (129_492, 1962));
        assert_eq!(
            hex::encode(digest),
            "a7967675c4218c1f7a8b3610ebb7d96c6ed28dee3032fb4acf9ae534f42806f5"
        );
        recovery::check_rewards(
            &view,
            &rows[1..34],
            32,
            17_000u64.into(),
            4_000_047_802_975u64.into(),
        );
        recovery::check_rewards(
            &view,
            &rows[34..],
            32,
            18_080u64.into(),
            165_527_520u64.into(),
        );
    } else if start == 7278 {
        assert_eq!((micros.len(), spends), (36, 52));
        assert_eq!((changes, touched.len()), (138, 62));
        assert_eq!((visits, balances.len()), (145_534, 1973));
        assert_eq!(
            hex::encode(digest),
            "4e8f2d1742418dbc404db89c8830d3c1b8d5006bf395f5f31ce311ce08533a66"
        );
        recovery::check_payments(&view, &rows[1..]);
    } else if start == 7316 {
        assert_eq!((micros.len(), spends), (52, 80));
        assert_eq!((changes, touched.len()), (179, 66));
        assert_eq!((visits, balances.len()), (158_324, 1982));
        assert_eq!(
            hex::encode(digest),
            "a9b9ed186a37bcb04e416112f2c45adaad45fe3cf52850ad5ddf8fdf2581a7fc"
        );
        recovery::check_payments(&view, &rows[1..]);
    } else {
        assert_eq!(start, 7344);
        assert_eq!((micros.len(), spends), (182, 352));
        assert_eq!((changes, touched.len()), (556, 338));
        assert_eq!((visits, balances.len()), (380_604, 2014));
        assert_eq!(
            hex::encode(digest),
            "4c1e64f6e737c418d993d528b2eb5d145d790dafd961f8361e8cb8fa15a0a2e3"
        );
        recovery::check_payments(&view, &rows[1..]);
    }
    balances
}

#[test]
fn roma_spend_windows_execute_from_checked_6998_anchor_and_reopen() {
    const READER: &str = "AE_STORAGE_REOPEN_ROMA_ANCHOR";
    const VERIFIED: &str = "Reopened 8237 blocks and 55584 transactions after key 6998";
    let checked = seed::Checked::fixture_6998();
    let identity = checked.identity().clone();
    if std::env::var_os(READER).is_some() {
        // Only the writer owns the temporary directory and removes it.
        let path = std::env::current_dir().unwrap();
        assert!(path.join("CURRENT").is_file());
        assert!(
            path.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("ae-store-unit-")
        );
        let db = Database::open(path, identity).unwrap();
        continuation::verify_history(&db, 6742);
        continuation::verify_boundary(&db, 6998);
        spend_windows::settlement::check_reopened(&db, true);
        println!("{VERIFIED}");
        return;
    }
    let directory = Temp::new();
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
    // Exercise each extension twice with an intervening rollback, then use
    // the reapplied tip as the only source for the next segment.
    let mut db = db;
    let mut parent = last;
    let mut balances = balances;
    let mut changes = Vec::new();
    for (offset, height, size, spends, first, second) in [
        (1, 7278, 66, 2, 1067, 1134),
        (2, 7316, 74, 52, 1208, 1283),
        (3, 7344, 80, 80, 1363, 1444),
        (4, 7353, 191, 352, 1635, 1827),
    ] {
        let mut rows = vec![parent];
        let (path, digest) = SEGMENTS[boundary + offset];
        assert!(path.ends_with(&format!("mainnet_checkpoint_{height}.json")));
        rows.append(checked_json(path, digest)["rows"].as_array_mut().unwrap());
        assert_eq!(rows.len(), size + 1);
        assert_eq!(rows[size]["height"], height);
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
            let next = verify_window(&db, &rows, &blocks, &balances, None);
            (db, next)
        };
        let (applied, expected) = extend(db, first);
        let (rolled, change) = recovery::rollback(
            applied,
            &directory,
            &identity,
            &rows,
            &blocks,
            Target::Key(target),
            (1, 0, spends),
            spends,
        );
        assert_eq!(change.revision, first + 1);
        changes.push(change);
        let (reapplied, actual) = extend(rolled, second);
        assert_eq!(expected, actual);
        db = reapplied;
        balances = actual;
        parent = rows.pop().unwrap();
    }
    let db = spend_windows::extend(db, &directory, &identity, |rolled| rolled);
    continuation::verify_boundary(&db, 6998);
    continuation::verify_history(&db, 6742);
    for change in changes {
        assert_eq!(
            db.view().unwrap().event(change.revision).unwrap(),
            Some(change)
        );
    }

    spend_windows::check_reopened_anchor(&db);
    let db = mixed::extend(db, &directory, &identity, true);
    mixed::check_reopened(&db, true);
    let db = spend_windows::after_mixed::extend(db, &directory, &identity, true);
    spend_windows::after_mixed::check_reopened(&db, true);
    let db = spend_windows::payouts::extend(db, &directory, &identity, true);
    spend_windows::payouts::check_reopened(&db, true);
    let db = spend_windows::issuance::extend(db, &directory, &identity, true);
    spend_windows::issuance::check_reopened(&db, true);
    let db = spend_windows::generations::extend(db, &directory, &identity, true);
    spend_windows::generations::check_reopened(&db, true);
    let db = spend_windows::rounding::extend(db, &directory, &identity, true);
    spend_windows::rounding::check_reopened(&db, true);
    let db = spend_windows::maturity::extend(db, &directory, &identity, true);
    spend_windows::maturity::check_reopened(&db, true);
    let db = spend_windows::selected::extend(db, &directory, &identity, true);
    spend_windows::selected::check_reopened(&db, true);
    let db = spend_windows::batches::extend(db, &directory, &identity, true);
    spend_windows::batches::check_reopened(&db, true);
    let db = spend_windows::zero_then_spend::extend(db, &directory, &identity, true);
    spend_windows::zero_then_spend::check_reopened(&db, true);
    let db = spend_windows::consecutive::extend(db, &directory, &identity, true);
    spend_windows::consecutive::check_reopened(&db, true);
    let db = spend_windows::existing_recipient::extend(db, &directory, &identity, true);
    spend_windows::existing_recipient::check_reopened(&db, true);
    let db = spend_windows::self_payments::extend(db, &directory, &identity, true);
    spend_windows::self_payments::check_reopened(&db, true);
    let db = spend_windows::pooled_credits::extend(db, &directory, &identity, true);
    spend_windows::pooled_credits::check_reopened(&db, true);
    let db = spend_windows::nonce_boundary::extend(db, &directory, &identity, true);
    spend_windows::nonce_boundary::check_reopened(&db, true);
    let db = spend_windows::pending_issuance::extend(db, &directory, &identity, true);
    spend_windows::pending_issuance::check_reopened(&db, true);
    let db = spend_windows::settlement::extend(db, &directory, &identity, true);

    // Drop the writer before a new process reads the persisted indexes.
    drop(db);
    let test = "tests::checkpoint_continuation::continuous::anchored::roma_spend_windows_execute_from_checked_6998_anchor_and_reopen";
    let reader = std::process::Command::new(std::env::current_exe().unwrap())
        .current_dir(&directory.0)
        .env(READER, "1")
        .args([test, "--exact", "--test-threads=1", "--nocapture"])
        .output()
        .unwrap();
    let output = String::from_utf8_lossy(&reader.stdout);
    assert!(
        reader.status.success() && output.matches(VERIFIED).count() == 1,
        "{output} {}",
        String::from_utf8_lossy(&reader.stderr)
    );
    println!("{VERIFIED}");
}
