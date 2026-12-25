use super::super::super::continuation::{
    account, advance_accounts, entries, verify_boundary, verify_history,
};
use super::*;
use ae_types::AccountPublicKey;
mod accounts;
mod carry;
mod channels;
mod compact;
mod continuation;
mod contracts;
mod deposit;
mod force_progress;
mod interleaved;
mod lifecycle;
mod oracles;
mod ordered;
mod ordered_channels;
mod replay;
mod settlement;
use serde_json::json;

const FLOOR: u64 = 9750;
const BUSY_KEY: usize = 13;
const FINAL_REVISION: u64 = 701;
const READER: &str = "AE_STORAGE_REOPEN_ROMA_PAYMENTS";
const VERIFIED: &str = "Verified payment history through";

// The checkpoints end on keys. The first following micro belongs to
// the preceding key even if it is in the next capture.
fn append(db: &Database, rows: &[J], blocks: &[Block]) {
    assert_eq!(rows.len(), blocks.len());
    execution::configured(|config| {
        for (row, candidate) in rows.iter().zip(blocks) {
            anchored::insert(db, config, row, candidate);
            verify_history(db, FLOOR - 256);
        }
    });
}

fn verify(db: &Database, rows: &[J], blocks: &[Block], payments: &J, revision: u64) {
    assert_eq!(rows.len(), blocks.len());
    let start = rows[0]["height"].as_u64().unwrap();
    let floor = if start < 10000 { FLOOR } else { start };
    verify_history(db, floor - 256);
    verify_boundary(db, floor);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, revision);
    assert_eq!(view.status().tip, Some(hash(&rows.last().unwrap()["hash"])));
    let mut previous = check_stored(&view, &rows[0], &blocks[0]);
    let mut balances = BTreeMap::from_iter(entries(previous.accounts.tree()));
    let scan = accounts::Scan::new(view.source());
    let expected = match start {
        FLOOR => 3518,
        9760 => 3533,
        9851 => 3711,
        10000 => 3742,
        10235 => 3765,
        10243 => 3789,
        10380 => 3823,
        10381 => 3823,
        10650 => 3844,
        _ => usize::try_from(payments["summary"]["opening"].as_u64().unwrap()).unwrap(),
    };
    assert_eq!(balances.len(), expected);
    let mut ids = BTreeSet::new();
    let mut touched = BTreeSet::new();
    let mut changes = 0;
    let mut fees = Unsigned::from(0u64);
    let mut micros = 0;
    let mut height = start;
    let mut calls = BTreeMap::new();
    let mut contract_leaves = BTreeMap::from_iter(entries(previous.contracts.tree()));
    let mut creates = 0usize;
    let mut invocations = 0usize;
    let mut contract_gas = Unsigned::from(0u64);
    let mut pending_gas = Unsigned::from(0u64);
    let mut names = BTreeMap::from_iter(entries(previous.names.tree()));
    let mut expiry = BTreeMap::from_iter(entries(previous.names.cache()));
    let mut naming = payments
        .get("naming")
        .map(|_| seed::naming::History::new(&names, &expiry));
    let revocations = payments["revocations"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    assert!(previous.calls.root_hash().is_none());
    for (i, (row, candidate)) in rows.iter().zip(blocks).enumerate().skip(1) {
        let id = hash(&row["hash"]);
        assert_eq!(candidate.hash().unwrap(), id);
        assert_eq!(
            candidate.header().common().previous_hash,
            hash(&rows[i - 1]["hash"]).0
        );
        let state = check_stored(&view, row, candidate);
        let channel = match start {
            9851 if i == channels::CREATE => Some(ChannelCreate),
            10381 => lifecycle::kind(i),
            10650 => deposit::kind(i),
            _ => None,
        };
        assert_eq!(Roots::of(&state).state.hash(), hash(&row["state"]));
        let contract = contracts::action(&payments["events"], i);
        match candidate {
            Block::Micro(m) => {
                micros += 1;
                assert!(!m.transactions.is_empty());
                for (position, tx) in m.transactions.iter().enumerate() {
                    let channel = if let Some(events) = payments.get("events") {
                        compact::kind(events, i, position)
                    } else if start == 10774 {
                        ordered_channels::kind(i, position)
                    } else {
                        channel.filter(|_| position == 0)
                    };
                    // Solo transactions have one outer signature even
                    // when the embedded off-chain state has two.
                    let joint = matches!(
                        channel,
                        Some(ChannelCreate | ChannelDeposit | ChannelWithdraw | ChannelCloseMutual)
                    );
                    assert_eq!(tx.signatures().len(), if joint { 2 } else { 1 });
                    assert!(ids.insert(tx.hash()));
                    assert_eq!(view.client_location(tx.hash()).unwrap(), Some(id));
                    let payment = tx.transaction().view();
                    let wire = ae_tx::WireTransaction::decode(&payment.encode()).unwrap();
                    let kind = match payment.leaf() {
                        ae_tx::TransactionLeaf::Name(name) if naming.is_some() => {
                            name.operation().kind()
                        }
                        ae_tx::TransactionLeaf::Oracle(op) => {
                            oracles::kind(&payments["oracle"], i, position, tx.hash(), op)
                        }
                        ae_tx::TransactionLeaf::Contract(_) => {
                            let event = contract.expect("missing contract action");
                            assert_eq!(event["index"], position);
                            if event["create"].as_bool().unwrap() {
                                creates += 1;
                                ContractCreate
                            } else {
                                invocations += 1;
                                ContractCall
                            }
                        }
                        _ => channel.unwrap_or(Spend),
                    };
                    assert_eq!((wire.kind(), wire.version()), (kind, 1));
                    fees = fees.add(payment.fee());
                    if matches!(kind, ContractCreate | ContractCall) {
                        let action = contract.unwrap();
                        let (key, raw, charge) =
                            contracts::receipt(&previous, &state, tx, action, height);
                        assert!(calls.insert(key, raw).is_none());
                        seed::Checked::apply_contract_changes(&mut contract_leaves, action);
                        pending_gas = pending_gas.add(&charge);
                        contract_gas = contract_gas.add(&charge);
                    }
                    if kind == ChannelForceProgress {
                        let action = compact::actions(&payments["events"], i)
                            .iter()
                            .find(|e| e["index"] == position)
                            .unwrap();
                        let (key, raw, charge) = force_progress::receipt(&state.calls, tx, action);
                        assert!(calls.insert(key, raw).is_none());
                        pending_gas = pending_gas.add(&charge);
                    }
                }
            }
            Block::Key(_) => {
                height += 1;
                // Only the generation's successor key collects the gas
                // charges from the calls it prunes.
                fees = fees.add(&pending_gas);
                pending_gas = 0u64.into();
                calls.clear();
                if payments.get("events").is_some() {
                    // The issue schedule drops at 11624, but the lower
                    // subsidy is first credited at 11804.
                    for h in [height, height - 180] {
                        assert_eq!(
                            ae_protocol::coinbase::mining_reward(&h.into()),
                            recovery::scheduled_subsidy(h)
                        );
                    }
                }
            }
        }
        assert_eq!(height, candidate.header().common().height);
        assert_eq!(fees, number(&row["fees"]));
        if matches!(candidate, Block::Key(_)) {
            fees = 0u64.into();
        }
        for change in row["accounts"].as_array().unwrap() {
            touched.insert(hash(&change["key"]));
            account(&previous.accounts, &change["key"], &change["before"]);
            account(&state.accounts, &change["key"], &change["after_state"]);
        }
        changes += advance_accounts(&mut balances, row);
        scan.verify(state.accounts.tree().root_hash(), &balances);
        if let Some(events) = payments.get("events") {
            compact::transition(
                events,
                i,
                entries(previous.channels.tree()),
                entries(state.channels.tree()),
            );
        } else if start == 10774 {
            ordered_channels::transition(
                i,
                entries(previous.channels.tree()),
                entries(state.channels.tree()),
            );
        } else if channel.is_some() && start == 9851 {
            channels::creation(&view, blocks);
        } else if channel.is_some() && start == 10650 {
            deposit::transition(
                i,
                entries(previous.channels.tree()),
                entries(state.channels.tree()),
            );
        } else if channel.is_some() {
            lifecycle::transition(
                i,
                entries(previous.channels.tree()),
                entries(state.channels.tree()),
            );
        } else {
            assert_eq!(
                entries(previous.channels.tree()),
                entries(state.channels.tree())
            );
        }
        assert!(
            calls
                .iter()
                .eq(entries(state.calls.tree()).iter().map(|(k, v)| (k, v)))
        );
        if let Some(model) = &mut naming {
            model.apply(candidate, row);
            model.check(&previous.names, &state.names, i, &payments["naming"]);
        } else {
            for update in revocations.iter().filter(|u| u["row"] == i) {
                assert!(matches!(candidate, Block::Key(_)));
                assert_eq!(update["height"], height);
                seed::Checked::apply_revocation(&mut names, &mut expiry, update);
            }
            assert!(
                names
                    .iter()
                    .eq(entries(state.names.tree()).iter().map(|(k, v)| (k, v)))
            );
            assert!(
                expiry
                    .iter()
                    .eq(entries(state.names.cache()).iter().map(|(k, v)| (k, v)))
            );
        }
        assert!(
            contract_leaves
                .iter()
                .eq(entries(state.contracts.tree()).iter().map(|(k, v)| (k, v)))
        );
        if let Some(history) = payments.get("oracle") {
            oracles::check(history, i, &state.oracles);
        } else {
            assert_eq!(
                entries(previous.oracles.tree()),
                entries(state.oracles.tree())
            );
            assert_eq!(
                entries(previous.oracles.cache()),
                entries(state.oracles.cache())
            );
        }
        previous = state;
        if start == FLOOR && i == BUSY_KEY {
            assert_eq!((height, micros, ids.len()), (9759, 4, 4));
            assert_eq!((changes, touched.len(), balances.len()), (17, 9, 3520));
        }
    }
    assert_eq!(fees, 0u64.into());
    assert_eq!(height, payments["end"].as_u64().unwrap());
    if let Some(expected) = payments.get("contracts") {
        assert_eq!(expected["created"], creates);
        assert_eq!(expected["called"], invocations);
        assert_eq!(number(&expected["gas"]), contract_gas);
        assert!(calls.is_empty() && pending_gas == 0u64.into());
    }
    if let Some(model) = naming {
        let (main, cache) = model.finish(&payments["naming"]);
        assert_eq!(main, BTreeMap::from_iter(entries(previous.names.tree())));
        assert_eq!(cache, BTreeMap::from_iter(entries(previous.names.cache())));
    }
    if start == 9851 {
        channels::spends(&view, rows);
    } else if matches!(start, 10381 | 10650) {
        // Keep every closing key in the reward check. Only spend-only
        // micros use the payment journal. The mixed micro at 10719 has
        // its spend checked alongside channel creation in deposit::mixed.
        let channel = |i| {
            if start == 10381 {
                lifecycle::kind(i)
            } else {
                deposit::kind(i)
            }
        };
        let spends: Vec<_> = rows
            .iter()
            .enumerate()
            .skip(1)
            .filter(|(i, _)| channel(*i).is_none())
            .map(|(_, row)| row.clone())
            .collect();
        recovery::check_spend_window(&view, &spends, payments, start);
    } else {
        recovery::check_spend_window(&view, &rows[1..], payments, start);
    }
    let (same, split, delayed, subsidy) = maturity::payouts(&view, rows);
    // New windows carry the independent execution totals beside their
    // payment vectors. No per-height entry in the legacy table is needed.
    if let Some(summary) = payments.get("summary") {
        assert_eq!(summary["merged"], same);
        assert_eq!(summary["split"], split);
        assert_eq!(delayed, number(&payments["delayed"]));
        assert_eq!(subsidy, number(&summary["subsidy"]));
        assert_eq!(summary["micros"], micros);
        assert_eq!(summary["transactions"], ids.len());
        assert_eq!(summary["changes"], changes);
        assert_eq!(summary["distinct"], touched.len());
        assert_eq!(summary["closing"], balances.len());
        return;
    }
    if start >= 10000 {
        // Fee splits, delayed fees, paid AE, (tip, micros, transactions),
        // and (account changes, distinct keys, closing leaves).
        let (payouts, fees, paid, blocks, accounts) = match start {
            10000 => (
                (43, 28),
                16_090_100_013_178_390u64,
                109_753u64,
                (10235, 321, 361),
                (940, 365, 3765),
            ),
            10235 => ((0, 0), 0, 3736, (10243, 417, 592), (1144, 588, 3789)),
            10243 => (
                (6, 3),
                176_090,
                63_979,
                (10380, 342, 527),
                (1024, 562, 3823),
            ),
            10380 => ((0, 0), 0, 467, (10381, 82, 82), (165, 84, 3823)),
            10381 => (
                (81, 43),
                633_000_036_366_540,
                125_623,
                (10650, 188, 276),
                (783, 326, 3844),
            ),
            10650 => (
                (19, 10),
                200_000_001_035_915,
                57_908,
                (10774, 859, 1160),
                (2172, 1142, 3895),
            ),
            _ => unreachable!(),
        };
        assert_eq!((same, split), payouts);
        assert_eq!(delayed, fees.into());
        assert_eq!(
            subsidy,
            Unsigned::from(paid).mul_u64(1_000_000_000_000_000_000)
        );
        assert_eq!((height, micros, ids.len()), blocks);
        assert_eq!((changes, touched.len(), balances.len()), accounts);
        return;
    }
    assert_eq!(
        subsidy,
        Unsigned::from((height - start) * 468).mul_u64(1_000_000_000_000_000_000)
    );
    if start == 9851 {
        assert_eq!((same, split), (23, 14));
        assert_eq!(delayed, 12_502_000_027_383_820u64.into());
        assert_eq!((height, micros, ids.len()), (10000, 285, 571));
        assert_eq!((changes, touched.len(), balances.len()), (1044, 589, 3742));
        return;
    }
    if start == 9760 {
        assert_eq!((same, split), (12, 6));
        assert_eq!(delayed, 385_820u64.into());
        assert_eq!((height, micros, ids.len()), (9851, 351, 1178));
        assert_eq!((changes, touched.len(), balances.len()), (1744, 1094, 3711));
        return;
    }
    assert_eq!((same, split), (2, 0));
    assert_eq!(delayed, 210_000_000_018_080u64.into());
    if height == 9759 {
        assert_eq!(rows.len(), 14);
    } else {
        assert_eq!((height, micros, ids.len()), (9760, 276, 280));
        assert_eq!((changes, touched.len(), balances.len()), (568, 286, 3533));
        distribution(&view, &blocks[BUSY_KEY..]);
    }
}

// The first micro contains two spends from the same account to the
// same recipient. Each following micro includes one distribution payment
// by the beneficiary, sometimes with an unrelated transaction.
fn distribution(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    use existing_recipient::account as balance;
    assert_eq!(blocks.len(), 274);
    let Block::Key(key) = &blocks[0] else {
        panic!()
    };
    let sender = AccountPublicKey(key.beneficiary);
    let first = consecutive::spend(&blocks[1], 0);
    let second = consecutive::spend(&blocks[1], 1);
    assert_eq!(first.sender(), second.sender());
    assert_ne!(first.sender(), sender);
    assert_eq!(first.recipient(), second.recipient());
    assert_eq!(first.nonce(), &1u64.into());
    assert_eq!(second.nonce(), &2u64.into());
    let (mut funds, mut nonce) = balance(view, &blocks[0], sender).unwrap();
    assert_eq!(nonce, 7446u64.into());
    let mut recipients = BTreeSet::new();
    let mut total = Unsigned::from(0u64);
    let mut doubles = Vec::new();
    for (n, block) in blocks[1..273].iter().enumerate() {
        let Block::Micro(m) = block else { panic!() };
        assert_eq!(m.header.common.height, 9759);
        if m.transactions.len() == 2 {
            doubles.push(n);
        }
        let mut payments = 0;
        for i in 0..m.transactions.len() {
            let tx = consecutive::spend(block, i);
            assert_ne!(tx.recipient().value, sender.0);
            if tx.sender() != sender {
                continue;
            }
            payments += 1;
            assert!(recipients.insert(tx.recipient().value));
            nonce = nonce.add(&1u64.into());
            assert_eq!(&nonce, tx.nonce());
            assert_eq!(tx.fee(), &21_000u64.into());
            total = total.add(tx.amount());
            funds = funds.checked_sub(&tx.amount().add(tx.fee())).unwrap();
        }
        assert_eq!(payments, usize::from(n != 0));
        assert_eq!(
            balance(view, block, sender),
            Some((funds.clone(), nonce.clone()))
        );
    }
    assert_eq!(doubles, [0, 153, 221, 271]);
    assert_eq!(recipients.len(), 271);
    assert_eq!(nonce, 7717u64.into());
    assert_eq!(
        total,
        Unsigned::from_decimal("34415252100000000000000").unwrap()
    );
    for block in &blocks[272..] {
        assert_eq!(
            view.require_record(block.hash().unwrap()).unwrap().fees,
            5_783_040u64.into()
        );
    }
}

fn payment_window() -> J {
    checked_json(
        "tests/fixtures/mainnet_checkpoint_9760.json",
        "4e04c949d9cffcaac296fbd6e12cd36ec7cd9fda69b45e599d4bd5e0f6129ef3",
    )
}

#[test]
fn roma_9759_payments_through_9760_survive_rollback_and_reopen() {
    let (checked, anchor) = seed::Checked::fixture_9750();
    let mut fixture = payment_window();
    let mut rows = vec![anchor];
    rows.append(fixture["rows"].as_array_mut().unwrap());
    assert_eq!(rows.len(), 287);
    assert_eq!(rows[BUSY_KEY]["kind"], "key");
    assert_eq!(rows[BUSY_KEY]["height"], 9759);
    assert_eq!(
        rows[BUSY_KEY]["hash"],
        "2f6941f8f474c1cf71599245152754f31226ad4e573157fa2d7a9ad234af8900"
    );
    assert_eq!(
        rows[286]["hash"],
        "dbd43e32eac47f7f12cf2bb0f7d904b32fbae6ccf889698e6a63233dc6370874"
    );
    let blocks: Vec<_> = rows.iter().map(block).collect();
    let prefix = &rows[..=BUSY_KEY];
    let candidates = &blocks[..=BUSY_KEY];
    let initial = json!({
        "end":9759, "spends":4,"amount":"577880000000000000020",
        "fees":"75950","delayed":"210000000018080",
        "self_payments":[],"zero_payments":[],
        "micros_by_height":[1,0,0,2,1,0,0,0,0,0],
        "spends_by_height":[1,0,0,2,1,0,0,0,0,0]
    });
    let mut complete = fixture["payments"].take();
    complete["end"] = json!(9760);
    complete["self_payments"] = json!([]);
    complete["zero_payments"] = json!([]);
    complete["micros_by_height"] = json!([1, 0, 0, 2, 1, 0, 0, 0, 0, 272, 0]);
    complete["spends_by_height"] = json!([1, 0, 0, 2, 1, 0, 0, 0, 0, 276, 0]);
    let identity = checked.identity().clone();
    if let Ok(tip) = std::env::var(READER) {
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
            "9759" => verify(&db, prefix, candidates, &initial, 14),
            "9760" => verify(&db, &rows, &blocks, &complete, FINAL_REVISION),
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
    append(&db, &prefix[1..], &candidates[1..]);
    drop(db);
    reopen(&directory, 9759);
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    verify(&db, prefix, candidates, &initial, 14);
    append(&db, &rows[BUSY_KEY + 1..], &blocks[BUSY_KEY + 1..]);
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    verify(&db, &rows, &blocks, &complete, 287);

    // At micro 136 the kept generation and detached suffix are each
    // 137 blocks deep. The height retains all payments off the canonical
    // branch. The key hash removes them and their indexes altogether.
    for (target, split, revision) in [
        (Target::Micro(hash(&rows[149]["hash"])), (150, 0, 139), 425),
        (Target::Height(9759), (14, 272, 0), 427),
        (
            Target::Key(hash(&rows[BUSY_KEY]["hash"])),
            (14, 0, 276),
            FINAL_REVISION,
        ),
    ] {
        let (rolled, change) = recovery::rollback(
            db, &directory, &identity, &rows, &blocks, target, split, 276,
        );
        {
            let view = rolled.view().unwrap();
            if split.1 == 272 {
                for row in &rows[14..286] {
                    let state = view.trees(hash(&row["hash"]), Default::default()).unwrap();
                    assert_eq!(Roots::of(&state), roots(row));
                    for change in row["accounts"].as_array().unwrap() {
                        account(&state.accounts, &change["key"], &change["after_state"]);
                    }
                }
            }
            if split.0 == 150 {
                assert_eq!(
                    view.require_record(change.new_tip).unwrap().fees,
                    2_870_880u64.into()
                );
            }
        }
        db = recovery::restore(rolled, &directory, &identity, &rows, &blocks, &change);
        verify(&db, &rows, &blocks, &complete, revision);
    }
    drop(db);
    reopen(&directory, 9760);
}

fn reopen(directory: &Temp, height: u64) {
    let test = match height {
        9759 | 9760 => {
            "tests::checkpoint_continuation::continuous::spend_windows::busy::roma_9759_payments_through_9760_survive_rollback_and_reopen"
        }
        9851 => continuation::TEST_NAME,
        10000 => channels::TEST_NAME,
        10235 => settlement::TEST_NAME,
        10243 => interleaved::TEST_NAME,
        10380 => ordered::TEST_NAME,
        10381 => carry::TEST_NAME,
        10650 => lifecycle::TEST_NAME,
        10774 => deposit::TEST_NAME,
        11285 => ordered_channels::TEST_NAME,
        h => compact::test_name(h),
    };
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
