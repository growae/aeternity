use super::*;
use ae_execution::{Context, transactions::batch};
use ae_protocol::coinbase;

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::continuation::roma_9771_self_payments_and_9829_subsidy_survive_rollback_and_reopen";
const RESTORED: u64 = 823;

pub(super) fn window(opening: J) -> (Vec<J>, Vec<Block>, J) {
    let mut fixture = checked_json(
        "tests/fixtures/mainnet_checkpoint_9851.json",
        "bbc6cb93c1e5e0abc3939c7d439511b535f30fd2169dc8fa2ab00e8ffc1be25c",
    );
    let mut rows = vec![opening];
    rows.append(fixture["rows"].as_array_mut().unwrap());
    assert_eq!(rows.len(), 443);
    assert_eq!(rows[0]["height"], 9760);
    assert_eq!(rows[442]["height"], 9851);
    assert_eq!(
        rows[442]["hash"],
        "a071200fe7c0aa66751ab57d2bfd05a728b6f7837db6139e38620b7159d534d7"
    );
    let blocks = rows.iter().map(block).collect();
    let mut payments = fixture["payments"].take();
    payments["end"] = json!(9851);
    payments["self_payments"] = json!([[9771, 1], [9771, 2]]);
    payments["zero_payments"] = json!([]);
    // Key 9760 had no trailing microblocks. Both arrays begin at 9761.
    let micros: [usize; 91] = [
        0, 99, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 1, 0, 1, 1, 3, 1, 1, 0, 1, 1, 0, 1, 0, 0, 1, 0, 1,
        0, 28, 0, 100, 1, 0, 0, 0, 0, 18, 0, 0, 8, 1, 0, 2, 0, 0, 5, 0, 1, 0, 0, 0, 5, 0, 0, 0, 1,
        0, 0, 1, 1, 0, 0, 0, 0, 1, 40, 1, 1, 1, 4, 1, 0, 1, 1, 0, 1, 0, 8, 0, 1, 0, 1, 0, 0, 1, 1,
        0, 0,
    ];
    let spends: [usize; 91] = [
        0, 192, 0, 0, 0, 0, 0, 0, 0, 0, 215, 0, 2, 2, 0, 2, 1, 3, 1, 3, 0, 4, 1, 0, 1, 0, 0, 5, 0,
        11, 0, 92, 0, 287, 62, 0, 0, 0, 0, 149, 0, 0, 20, 3, 0, 2, 0, 0, 5, 0, 1, 0, 0, 0, 6, 0, 0,
        0, 3, 0, 0, 1, 1, 0, 0, 0, 0, 4, 72, 2, 1, 1, 4, 1, 0, 4, 1, 0, 1, 0, 8, 0, 1, 0, 1, 0, 0,
        1, 1, 0, 0,
    ];
    payments["micros_by_height"] = json!(micros.as_slice());
    payments["spends_by_height"] = json!(spends.as_slice());
    (rows, blocks, payments)
}

// Two consecutive self payments debit only the fee. Transaction four
// then transfers the same principal to another account. The four prefix
// commitments were reconstructed from the original raw trie and signed
// transaction bytes independently of the Rust execution.
fn self_payments(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let block = &blocks[111];
    let Block::Micro(m) = block else { panic!() };
    assert_eq!(m.header.common.height, 9771);
    assert_eq!(m.transactions.len(), 212);
    let sender = consecutive::spend(block, 1).sender();
    assert_ne!(consecutive::spend(block, 0).sender(), sender);
    let amount = Unsigned::from(501u64).mul_u64(1_000_000_000_000_000_000);
    for i in 1..=3 {
        let tx = consecutive::spend(block, i);
        assert_eq!(tx.sender(), sender);
        assert_eq!(tx.recipient().value == sender.0, i < 3);
        assert_eq!(tx.nonce(), &(i as u64).into());
        assert_eq!(tx.amount(), &amount);
        assert_eq!(tx.fee(), &840_000_000_000_000u64.into());
    }
    let parent = view
        .trees(Hash256(m.header.common.previous_hash), Default::default())
        .unwrap();
    let ctx = Context::transaction(9771, ae_protocol::Protocol::Roma);
    let original = parent.accounts.lookup(sender).unwrap().unwrap();
    assert_eq!(original.nonce(), &0u64.into());
    let expected = [
        (
            "25e31038d4e3d8a1f9505ea575a2035438e9225365dea946941551e07217e2cd",
            1000000000000u64,
        ),
        (
            "703d6132a9017ed20a7fdbffd7084b077c6f38e41f4e72007cdb7b1a36674253",
            841000000000000u64,
        ),
        (
            "88ba9f9cef87ef1652452e54872dde9539df278a3d3775b2b0ba6d9b8365caf7",
            1681000000000000u64,
        ),
        (
            "bc3decc88603ad3e19fcd0a9f4c575c9e198ee32ed5dbbb959a903e677a36349",
            2521000000000000u64,
        ),
    ];
    execution::configured(|config| {
        let mut funds = original.balance().clone();
        for (i, (state, fees)) in expected.into_iter().enumerate() {
            let mut trees = parent.clone();
            let receipt = batch::apply_micro(
                &m.transactions[..=i],
                &mut trees,
                &ctx,
                config,
                execution::rules().admission.configured_gas_limit,
                0.into(),
            )
            .unwrap();
            assert_eq!(receipt.fees, num_bigint::BigInt::from(fees));
            assert_eq!(hex::encode(trees.roots().hash().0), state);
            if i > 0 {
                funds = funds.checked_sub(&840_000_000_000_000u64.into()).unwrap();
            }
            if i == 3 {
                funds = funds.checked_sub(&amount).unwrap();
            }
            let account = trees.accounts.lookup(sender).unwrap().unwrap();
            assert_eq!(account.balance(), &funds);
            assert_eq!(account.nonce(), &(i as u64).into());
        }
        assert_eq!(
            existing_recipient::account(view, block, sender),
            Some((funds, 3u64.into()))
        );
    });
}

fn subsidy(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let state = |height: u64, key: &str, accounts: &str, pending: &str, total: &str| {
        after_mixed::supply_at(
            view,
            &json!({
                "height":height,"key":key,"accounts":accounts,"pending":pending,
                "contracts":"2717","channels":"104080","locked":"27","total":total
            }),
        )
    };
    let opening = state(
        9760,
        "dbd43e32eac47f7f12cf2bb0f7d904b32fbae6ccf889698e6a63233dc6370874",
        "93741214821557976627889844",
        "84240000840000006370740",
        "93825454822397976634367408",
    );
    let before = state(
        9828,
        "676eadae6fc9b922436a897524d1e7d4b95dc13cb193d95f21cf0b3d76c81eb1",
        "93773038809055976606802614",
        "84240013342000027457970",
        "93857278822397976634367408",
    );
    let after = state(
        9829,
        "85a9879dc7e8dddf0d87d446111feaba563816009ebb6b0030352edadb284ac3",
        "93773506808005876606784744",
        "84239014392100027475840",
        "93857745822397976634367408",
    );
    let closing = state(
        9851,
        "a071200fe7c0aa66751ab57d2bfd05a728b6f7837db6139e38620b7159d534d7",
        "93783802805265876604818184",
        "84217017132100029442400",
        "93868019822397976634367408",
    );
    let unit = Unsigned::from(1_000_000_000_000_000_000u64);
    let high = unit.mul_u64(468);
    let low = unit.mul_u64(467);
    assert_eq!(coinbase::mining_reward(&9828u64.into()), high);
    assert_eq!(coinbase::mining_reward(&9829u64.into()), low);
    assert_eq!(before.total, opening.total.add(&high.mul_u64(68)));
    assert_eq!(after.total, before.total.add(&low));
    assert_eq!(closing.total, after.total.add(&low.mul_u64(22)));

    // Key 9829 accrues 467 AE while key 9649 matures at 468 AE.
    // The 9828 micro's fees remain pending.
    assert_eq!(coinbase::REWARD_DELAY, 180);
    let due = view.canonical_key(9649).unwrap().unwrap();
    assert_eq!(view.require_record(due).unwrap().fees, 0u64.into());
    let Header::Key(header) = view.require_header(due).unwrap() else {
        panic!()
    };
    let payee = AccountPublicKey(header.beneficiary);
    assert_eq!(blocks[356].header().common().height, 9828);
    assert_eq!(blocks[357].hash().unwrap(), after.key);
    let (funds, nonce) = existing_recipient::account(view, &blocks[356], payee).unwrap();
    assert_eq!(
        existing_recipient::account(view, &blocks[357], payee),
        Some((funds.add(&high), nonce))
    );
    let fees = view.require_record(after.key).unwrap().fees;
    assert_eq!(fees, 1_050_100_000_017_870u64.into());
    assert_eq!(
        after.pending_rewards.add(&unit),
        before.pending_rewards.add(&fees)
    );
}

#[test]
fn roma_9771_self_payments_and_9829_subsidy_survive_rollback_and_reopen() {
    let (checked, _) = seed::Checked::fixture_9750();
    let previous = super::payment_window();
    let earlier = previous["rows"].as_array().unwrap();
    let (rows, blocks, payments) = window(earlier.last().unwrap().clone());
    let identity = checked.identity().clone();
    if let Ok(tip) = std::env::var(READER) {
        assert_eq!(tip, "9851");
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
        super::verify(&db, &rows, &blocks, &payments, RESTORED);
        subsidy(&db.view().unwrap(), &blocks);
        self_payments(&db.view().unwrap(), &blocks);
        println!("{VERIFIED} {tip}");
        return;
    }
    let directory = Temp::new();
    checked.write_new(&directory.0);
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    checked.verify(&db);
    drop(checked);
    let prior: Vec<_> = earlier.iter().map(block).collect();
    append(&db, earlier, &prior);
    assert_eq!(db.view().unwrap().status().revision, 287);
    assert_eq!(
        db.view().unwrap().status().tip,
        Some(hash(&rows[0]["hash"]))
    );

    let prefix = &rows[..114];
    let candidates = &blocks[..114];
    append(&db, &prefix[1..], &candidates[1..]);
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status().revision, 400);
    self_payments(&db.view().unwrap(), candidates);
    // Keep the 212-transaction micro first, then remove both micros by key.
    for (target, split, revision) in [
        (Target::Micro(hash(&rows[111]["hash"])), (112, 0, 3), 403),
        (Target::Key(hash(&rows[110]["hash"])), (111, 0, 215), 407),
    ] {
        let (rolled, change) = recovery::rollback(
            db, &directory, &identity, prefix, candidates, target, split, 215,
        );
        db = recovery::restore(rolled, &directory, &identity, prefix, candidates, &change);
        assert_eq!(db.view().unwrap().status().revision, revision);
        self_payments(&db.view().unwrap(), candidates);
    }
    append(&db, &rows[114..], &blocks[114..]);
    drop(db);
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    super::verify(&db, &rows, &blocks, &payments, 736);
    subsidy(&db.view().unwrap(), &blocks);
    let (rolled, change) = recovery::rollback(
        db,
        &directory,
        &identity,
        &rows,
        &blocks,
        Target::Height(9828),
        (356, 1, 99),
        103,
    );
    assert_eq!(rolled.view().unwrap().canonical_key(9829).unwrap(), None);
    let db = recovery::restore(rolled, &directory, &identity, &rows, &blocks, &change);
    super::verify(&db, &rows, &blocks, &payments, RESTORED);
    subsidy(&db.view().unwrap(), &blocks);
    drop(db);
    reopen(&directory, 9851);
}
