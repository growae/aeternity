use super::*;
use ae_state::channels::{Nonce, channel_id};
use ae_tx::{TransactionLeaf, channels::Operation};
use continuation::{account, advance_accounts, entries, pairs};

mod larger;
mod matured;
mod payments;

const CREATE: usize = 129;
const PREFIX: usize = 201;
const READER: &str = "AE_STORAGE_REOPEN_ROMA_CHANNEL";
const VERIFIED: &str = "Reopened all channel and payment states through";

fn check_channel(view: &repo::View<Snapshot<'_>>, id: Hash256, fixture: &J, present: bool) {
    let state = view.trees(id, Default::default()).unwrap();
    let leaf = &fixture["channel"];
    let mut expected = pairs(&fixture["anchor_trees"]["channels"]);
    if present {
        expected.push((bytes(&leaf["key"]), bytes(&leaf["value"])));
        expected.sort();
    }
    assert_eq!(entries(state.channels.tree()), expected);
    let channel = state.channels.lookup(hash(&leaf["key"]).0).unwrap();
    if present {
        assert_eq!(channel.unwrap().serialize().unwrap(), bytes(&leaf["value"]));
    } else {
        assert!(channel.is_none());
    }
}

fn check_create(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block], fixture: &J) {
    let Block::Micro(m) = &blocks[CREATE] else {
        panic!("channel microblock")
    };
    assert_eq!(m.header.common.height, 9155);
    assert_eq!(m.transactions.len(), 1);
    let signed = &m.transactions[0];
    assert_eq!(signed.signatures().len(), 2);
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!("channel")
    };
    let Operation::Create {
        initiator,
        responder,
        initiator_amount,
        responder_amount,
        reserve,
        lock_period,
        state_hash,
        ..
    } = tx.operation()
    else {
        panic!("create")
    };
    assert_eq!(tx.fee(), &20_000u64.into());
    assert_eq!(tx.nonce(), &2u64.into());
    let key = channel_id(*initiator, Nonce::Number(tx.nonce()), *responder);
    assert_eq!(key, hash(&fixture["channel"]["key"]));
    let before = view
        .trees(hash(&rows[CREATE - 1]["hash"]), Default::default())
        .unwrap();
    let state = view
        .trees(hash(&rows[CREATE]["hash"]), Default::default())
        .unwrap();
    assert!(before.channels.lookup(key.0).unwrap().is_none());
    let channel = state.channels.lookup(key.0).unwrap().unwrap();
    assert!(channel.is_active());
    assert_eq!(channel.object_version, 1);
    assert_eq!(channel.round, 1u64.into());
    assert_eq!(channel.initiator, *initiator);
    assert_eq!(channel.responder, *responder);
    assert_eq!(&channel.initiator_amount, initiator_amount);
    assert_eq!(&channel.responder_amount, responder_amount);
    assert_eq!(&channel.channel_reserve, reserve);
    assert_eq!(&channel.lock_period, lock_period);
    assert_eq!(channel.state_hash, state_hash.as_slice());
    assert_eq!(channel.initiator_amount, 10u64.into());
    assert_eq!(channel.responder_amount, 10u64.into());
    assert_eq!(channel.channel_amount, 20u64.into());
    assert_eq!(channel.channel_reserve, 2u64.into());
    assert_eq!(channel.lock_period, 10u64.into());
    for (key, old, new, nonce, next) in [
        (*initiator, 980_000u64, 959_990u64, 1u64, 2u64),
        (*responder, 1_000_000, 999_990, 0, 0),
    ] {
        let a = before.accounts.lookup(key).unwrap().unwrap();
        let b = state.accounts.lookup(key).unwrap().unwrap();
        assert_eq!((a.balance(), a.nonce()), (&old.into(), &nonce.into()));
        assert_eq!((b.balance(), b.nonce()), (&new.into(), &next.into()));
    }
}

fn verify(db: &Database, rows: &[J], blocks: &[Block], fixture: &J, revision: u64) {
    continuation::verify_history(db, 8794);
    continuation::verify_boundary(db, 9050);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    let last = hash(&rows.last().unwrap()["hash"]);
    assert_eq!(view.status().tip, Some(last));
    assert_eq!(view.status().revision, revision);
    let mut prior = check_stored(&view, &rows[0], &blocks[0]);
    let mut balances = BTreeMap::from_iter(entries(prior.accounts.tree()));
    let opening = rows[0]["height"].as_u64().unwrap();
    let expected = match opening {
        9050 => 3362,
        9290 => 3422,
        9500 => 3509,
        _ => panic!("unexpected opening height {opening}"),
    };
    assert_eq!(balances.len(), expected);
    let mut touched = BTreeSet::new();
    let mut txs = BTreeSet::new();
    let mut counts = HashMap::new();
    let mut changes = 0;
    let mut micros = 0;
    let mut height = opening;
    for (i, (row, candidate)) in rows.iter().zip(blocks).enumerate().skip(1) {
        let id = hash(&row["hash"]);
        assert_eq!(
            candidate.header().common().previous_hash,
            hash(&rows[i - 1]["hash"]).0
        );
        let state = check_stored(&view, row, candidate);
        match candidate {
            Block::Key(_) => height += 1,
            Block::Micro(m) => {
                micros += 1;
                for tx in &m.transactions {
                    assert!(txs.insert(tx.hash()));
                    assert_eq!(view.client_location(tx.hash()).unwrap(), Some(id));
                    *counts
                        .entry(tx.transaction().view().kind())
                        .or_insert(0usize) += 1;
                }
            }
        }
        assert_eq!(candidate.header().common().height, height);
        for change in row["accounts"].as_array().unwrap() {
            touched.insert(hash(&change["key"]));
            account(&prior.accounts, &change["key"], &change["before"]);
            account(&state.accounts, &change["key"], &change["after_state"]);
        }
        changes += advance_accounts(&mut balances, row);
        assert!(
            balances
                .iter()
                .eq(entries(state.accounts.tree()).iter().map(|(k, v)| (k, v)))
        );
        if opening != 9050 {
            matured::channels(&state, fixture, i);
        } else {
            check_channel(&view, id, fixture, i >= CREATE);
        }
        for (name, tree) in [
            ("calls", state.calls.tree()),
            ("contracts", state.contracts.tree()),
            ("names", state.names.tree()),
            ("oracles", state.oracles.tree()),
            ("name_expiry", state.names.cache()),
            ("oracle_expiry", state.oracles.cache()),
        ] {
            assert_eq!(
                entries(tree),
                pairs(&fixture["anchor_trees"][name]),
                "{height} {name}"
            );
        }
        prior = state;
        if opening == 9050 && i + 1 == PREFIX {
            assert_eq!((height, micros, txs.len()), (9220, 30, 32));
            assert_eq!(counts, HashMap::from([(Spend, 31), (ChannelCreate, 1)]));
            assert_eq!((changes, touched.len(), balances.len()), (249, 56, 3370));
        }
    }
    assert_eq!(rows.len(), blocks.len());
    if opening == 9500 {
        assert_eq!(rows.len(), 309);
        assert_eq!((height, micros, txs.len()), (9750, 58, 60));
        assert_eq!(counts, HashMap::from([(Spend, 58), (ChannelCreate, 2)]));
        assert_eq!((changes, touched.len(), balances.len()), (401, 93, 3518));
        matured::verify(&view, rows, blocks, fixture);
        return;
    }
    if opening == 9290 {
        assert_eq!(rows.len(), 865);
        assert_eq!((height, micros, txs.len()), (9500, 654, 968));
        assert_eq!(counts, HashMap::from([(Spend, 965), (ChannelCreate, 3)]));
        assert_eq!((changes, touched.len(), balances.len()), (1879, 969, 3509));
        matured::verify(&view, rows, blocks, fixture);
        return;
    }
    if rows.len() != PREFIX {
        assert_eq!(rows.len(), 815);
        assert_eq!((height, micros, txs.len()), (9290, 574, 720));
        assert_eq!(counts, HashMap::from([(Spend, 719), (ChannelCreate, 1)]));
        assert_eq!((changes, touched.len(), balances.len()), (1570, 741, 3422));
        payments::verify(
            &view,
            &rows[PREFIX - 1..],
            &blocks[PREFIX - 1..],
            &fixture["payments"],
        );
    }
    check_create(&view, rows, blocks, fixture);
}

#[test]
fn roma_9050_channel_creation_and_payments_through_9750_survive_rollback_and_reopen() {
    let checked = seed::Checked::fixture_9050();
    let mut fixture = channel_window();
    let mut ledger = vec![rows(&settlement::window()).pop().unwrap()];
    ledger.append(fixture["rows"].as_array_mut().unwrap());
    assert_eq!(ledger.len(), 201);
    let mut blocks: Vec<_> = ledger.iter().map(block).collect();
    let key = hash(&ledger[CREATE - 1]["hash"]);
    let micro = hash(&ledger[CREATE]["hash"]);
    assert_eq!(ledger[CREATE - 1]["kind"], "key");
    assert_eq!(ledger[CREATE - 1]["height"], 9155);
    assert_eq!(ledger[CREATE + 1]["height"], 9156);
    let identity = checked.identity().clone();
    if let Ok(tip) = std::env::var(READER) {
        // The writer owns the directory. Reopen only its existing test store.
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
        match tip.as_str() {
            "9220" => verify(&db, &ledger, &blocks, &fixture, 418),
            "9290" => {
                payments::append(&mut ledger, &mut blocks, &mut fixture);
                verify(&db, &ledger, &blocks, &fixture, 1285);
            }
            "9500" => {
                check_create(&db.view().unwrap(), &ledger, &blocks, &fixture);
                matured::reopened(&db);
            }
            "9750" => {
                check_create(&db.view().unwrap(), &ledger, &blocks, &fixture);
                larger::reopened(&db);
            }
            _ => panic!("unexpected reader height"),
        }
        println!("{VERIFIED} {tip}");
        return;
    }
    let directory = Temp::new();
    checked.write_new(&directory.0);
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    checked.verify(&db);
    drop(checked);
    continuation::verify_history(&db, 8794);
    continuation::verify_boundary(&db, 9050);
    execution::configured(|config| {
        for (row, candidate) in ledger.iter().zip(&blocks).skip(1) {
            anchored::insert(&db, config, row, candidate);
            continuation::verify_history(&db, 8794);
        }
    });
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    verify(&db, &ledger, &blocks, &fixture, 201);

    // Selecting the micro keeps the channel canonical. Selecting its height
    // preserves the detached transaction and state. The key hash removes both.
    // The transaction budget includes the creation in all three scans. Each
    // rollback adds one event, followed by one per removed block restored.
    for (target, split, revision) in [
        (Target::Micro(micro), (130, 0, 6), 273),
        (Target::Height(9155), (129, 1, 6), 345),
        (Target::Key(key), (129, 0, 7), 418),
    ] {
        let (rolled, change) = recovery::rollback(
            db, &directory, &identity, &ledger, &blocks, target, split, 7,
        );
        let view = rolled.view().unwrap();
        check_channel(&view, key, &fixture, false);
        if split.0 + split.1 == 130 {
            check_channel(&view, micro, &fixture, true);
            check_create(&view, &ledger, &blocks, &fixture);
        } else {
            assert!(view.record(micro).unwrap().is_none());
        }
        drop(view);
        db = recovery::restore(rolled, &directory, &identity, &ledger, &blocks, &change);
        verify(&db, &ledger, &blocks, &fixture, revision);
    }
    drop(db);
    reopen(&directory, 9220);
    payments::extend(&directory, &identity, ledger, blocks, fixture);
    reopen(&directory, 9290);
    matured::extend(&directory, &identity);
    reopen(&directory, 9500);
    larger::extend(&directory, &identity);
    reopen(&directory, 9750);
}

fn reopen(directory: &Temp, height: u64) {
    let test = "tests::checkpoint_continuation::continuous::spend_windows::channel_create::roma_9050_channel_creation_and_payments_through_9750_survive_rollback_and_reopen";
    let reader = std::process::Command::new(std::env::current_exe().unwrap())
        .current_dir(&directory.0)
        .env(READER, height.to_string())
        .args([test, "--exact", "--test-threads=1", "--nocapture"])
        .output()
        .unwrap();
    let output = String::from_utf8_lossy(&reader.stdout);
    let expected = format!("{VERIFIED} {height}");
    assert!(
        reader.status.success() && output.matches(&expected).count() == 1,
        "{output} {}",
        String::from_utf8_lossy(&reader.stderr)
    );
    println!("{expected}");
}
