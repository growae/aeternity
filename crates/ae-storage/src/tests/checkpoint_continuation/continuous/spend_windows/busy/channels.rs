use super::*;
use ae_state::channels::{Nonce, channel_id};
use ae_tx::{TransactionLeaf, channels::Operation};

pub(super) const TEST_NAME: &str = "tests::checkpoint_continuation::continuous::spend_windows::busy::channels::roma_9851_to_10000_preserves_channel_creation_across_rollback_and_reopen";
pub(super) const CREATE: usize = 426;
const RESTORED: u64 = 1389;

fn fixture() -> J {
    checked_json(
        "tests/fixtures/mainnet_checkpoint_10000.json",
        "a9682f373ab9637880105789ee01dd1d08455c0df41d2519de37451a20f1595b",
    )
}

// The spend journal checks both account sides in transaction order.
// Generation 9994 has a single, separately checked channel microblock.
// Its closing key remains in the fee and reward checks.
pub(super) fn spends(view: &repo::View<Snapshot<'_>>, rows: &[J]) {
    let mut transfers = rows[1..].to_vec();
    let created = transfers.remove(CREATE - 1);
    assert_eq!(created["kind"], "micro");
    assert_eq!(created["height"], 9994);
    let micros: [usize; 150] = [
        128, 0, 9, 2, 0, 0, 1, 1, 5, 0, 0, 1, 0, 1, 0, 1, 0, 1, 21, 0, 0, 1, 0, 1, 1, 1, 0, 1, 2,
        0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 6,
        2, 0, 0, 0, 0, 0, 0, 1, 0, 1, 0, 1, 0, 0, 0, 33, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 6, 0,
        0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 1, 4, 1, 0, 1, 0, 1, 0, 0, 0, 0, 1, 3, 0, 2, 0, 0, 2, 0,
        3, 1, 0, 12, 0, 0, 3, 0, 2, 1, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 1,
        0,
    ];
    let counts: [usize; 150] = [
        212, 0, 24, 2, 0, 0, 1, 2, 5, 0, 0, 1, 0, 1, 0, 1, 0, 1, 28, 0, 0, 9, 0, 2, 1, 2, 0, 1, 2,
        0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 1, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 100, 0, 0, 6,
        2, 0, 0, 0, 0, 0, 0, 1, 0, 1, 0, 2, 0, 0, 0, 33, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 7, 0,
        0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 1, 4, 39, 0, 26, 0, 1, 0, 0, 0, 0, 2, 3, 0, 2, 0, 0, 2, 0,
        3, 1, 0, 15, 0, 0, 3, 0, 2, 1, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 1,
        0,
    ];
    let summary = json!({
        "end":10000,"spends":570,"fees":"11460000011099810",
        "delayed":"12502000027383820","amount":"230976759893209220107556",
        "self_payments":[],"zero_payments":[],
        "micros_by_height":micros.as_slice(),"spends_by_height":counts.as_slice()
    });
    recovery::check_spend_window(view, &transfers, &summary, 9851);
}

fn opening(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    use existing_recipient::account as balance;
    let Block::Key(key) = &blocks[0] else {
        panic!()
    };
    let sender = AccountPublicKey(key.beneficiary);
    let (mut funds, mut nonce) = balance(view, &blocks[0], sender).unwrap();
    assert_eq!(nonce, 8312u64.into());
    let mut recipients = BTreeSet::new();
    let mut total = Unsigned::from(0u64);
    let mut transactions = 0;
    for (i, block) in blocks[1..129].iter().enumerate() {
        let Block::Micro(m) = block else { panic!() };
        assert_eq!(m.header.common.height, 9851);
        transactions += m.transactions.len();
        let mut count = 0;
        for j in 0..m.transactions.len() {
            let tx = consecutive::spend(block, j);
            assert_ne!(tx.recipient().value, sender.0);
            if tx.sender() != sender {
                continue;
            }
            count += 1;
            assert!(recipients.insert(tx.recipient().value));
            nonce = nonce.add(&1u64.into());
            assert_eq!(tx.nonce(), &nonce);
            assert_eq!(tx.fee(), &21_000u64.into());
            funds = funds.checked_sub(&tx.amount().add(tx.fee())).unwrap();
            total = total.add(tx.amount());
        }
        assert_eq!(count, if i == 0 { 79 } else { 1 });
        assert_eq!(
            balance(view, block, sender),
            Some((funds.clone(), nonce.clone()))
        );
    }
    assert_eq!((transactions, recipients.len()), (212, 206));
    assert_eq!(nonce, 8518u64.into());
    assert_eq!(
        total,
        Unsigned::from_decimal("17362740500000000000000").unwrap()
    );
    for block in &blocks[128..=129] {
        assert_eq!(
            view.require_record(block.hash().unwrap()).unwrap().fees,
            2_310_000_004_343_870u64.into()
        );
    }
}

// Compare all serialized channel entries even when the creation survives
// only in a detached microblock. Later channels have the same terms as
// the previous two but are keyed by a distinct initiator nonce.
fn channel_state(view: &repo::View<Snapshot<'_>>, blocks: &[Block], index: usize, present: bool) {
    let state = |i: usize| {
        view.trees(blocks[i].hash().unwrap(), Default::default())
            .unwrap()
    };
    let mut expected = entries(state(0).channels.tree());
    assert_eq!(expected.len(), 7);
    let (key, value) = seed::Checked::channel_9994();
    if present {
        expected.push((key.clone(), value.clone()));
        expected.sort();
    }
    let actual = state(index);
    assert_eq!(entries(actual.channels.tree()), expected);
    let channel = actual.channels.lookup(key.try_into().unwrap()).unwrap();
    if present {
        let channel = channel.unwrap();
        assert!(channel.is_active());
        assert_eq!(channel.serialize().unwrap(), value);
    } else {
        assert!(channel.is_none());
    }
}

pub(super) fn creation(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let Block::Micro(m) = &blocks[CREATE] else {
        panic!()
    };
    assert_eq!((m.header.common.height, m.transactions.len()), (9994, 1));
    let signed = &m.transactions[0];
    assert_eq!(signed.signatures().len(), 2);
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!()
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
        panic!()
    };
    assert_eq!(tx.nonce(), &8u64.into());
    assert_eq!(tx.fee(), &20_000u64.into());
    let key = channel_id(*initiator, Nonce::Number(tx.nonce()), *responder);
    assert_eq!(key.0.as_slice(), seed::Checked::channel_9994().0.as_slice());
    channel_state(view, blocks, CREATE - 1, false);
    channel_state(view, blocks, CREATE, true);
    let state = view
        .trees(blocks[CREATE].hash().unwrap(), Default::default())
        .unwrap();
    let channel = state.channels.lookup(key.0).unwrap().unwrap();
    assert_eq!(channel.initiator, *initiator);
    assert_eq!(channel.responder, *responder);
    assert_eq!(&channel.initiator_amount, initiator_amount);
    assert_eq!(&channel.responder_amount, responder_amount);
    assert_eq!(&channel.channel_reserve, reserve);
    assert_eq!(&channel.lock_period, lock_period);
    assert_eq!(channel.state_hash, state_hash.as_slice());
    assert_eq!(channel.channel_amount, 2000u64.into());
    assert_eq!(channel.channel_reserve, 200u64.into());
    assert_eq!(channel.lock_period, 10u64.into());
    assert_eq!(channel.round, 1u64.into());
    for (participant, before, after, nonce, next) in [
        (*initiator, 857_960u64, 836_960u64, 7u64, 8u64),
        (*responder, 997_960, 996_960, 0, 0),
    ] {
        assert_eq!(
            existing_recipient::account(view, &blocks[CREATE - 1], participant),
            Some((before.into(), nonce.into()))
        );
        assert_eq!(
            existing_recipient::account(view, &blocks[CREATE], participant),
            Some((after.into(), next.into()))
        );
    }
}

fn verify_all(db: &Database, rows: &[J], blocks: &[Block], revision: u64) {
    super::verify(db, rows, blocks, &json!({"end":10000}), revision);
    let view = db.view().unwrap();
    opening(&view, blocks);
    assert_eq!(
        view.require_record(blocks[CREATE + 1].hash().unwrap())
            .unwrap()
            .fees,
        20_000u64.into()
    );
    channel_state(&view, blocks, 434, true);
}

#[test]
fn roma_9851_to_10000_preserves_channel_creation_across_rollback_and_reopen() {
    let (checked, _) = seed::Checked::fixture_9750();
    let initial = payment_window();
    let first = initial["rows"].as_array().unwrap();
    let (earlier, candidates, _) = continuation::window(first.last().unwrap().clone());
    let mut rows = vec![earlier.last().unwrap().clone()];
    rows.append(fixture()["rows"].as_array_mut().unwrap());
    assert_eq!(rows.len(), 435);
    assert_eq!(rows[0]["height"], 9851);
    assert_eq!(
        rows[434]["hash"],
        "e0c95af831a4891b72289286d16b8e798101e1c20c49ba3827aa94b4c7d38b14"
    );
    assert_eq!(
        rows[434]["state"],
        "6576f019b58c735506fc010b79a78bc0064f1905125b95bd1f726c9bdc563255"
    );
    let blocks: Vec<_> = rows.iter().map(block).collect();
    let identity = checked.identity().clone();
    if let Ok(tip) = std::env::var(READER) {
        assert_eq!(tip, "10000");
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
        verify_all(&db, &rows, &blocks, RESTORED);
        println!("{VERIFIED} {tip}");
        return;
    }
    let directory = Temp::new();
    checked.write_new(&directory.0);
    let db = Database::open(&directory.0, identity.clone()).unwrap();
    checked.verify(&db);
    drop(checked);
    let prior: Vec<_> = first.iter().map(block).collect();
    append(&db, first, &prior);
    append(&db, &earlier[1..], &candidates[1..]);
    assert_eq!(db.view().unwrap().status().revision, 729);
    assert_eq!(
        db.view().unwrap().status().tip,
        Some(hash(&rows[0]["hash"]))
    );
    let prefix = &rows[..130];
    let opening_blocks = &blocks[..130];
    append(&db, &prefix[1..], &opening_blocks[1..]);
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status().revision, 858);
    opening(&db.view().unwrap(), opening_blocks);

    // Split the opening generation exactly in half, detach all 128
    // micros by height, then remove them by the opening key hash.
    for (target, split, revision) in [
        (Target::Micro(hash(&rows[64]["hash"])), (65, 0, 67), 924),
        (Target::Height(9851), (1, 128, 0), 926),
        (Target::Key(hash(&rows[0]["hash"])), (1, 0, 212), 1056),
    ] {
        let (rolled, change) = recovery::rollback(
            db,
            &directory,
            &identity,
            prefix,
            opening_blocks,
            target,
            split,
            212,
        );
        db = recovery::restore(
            rolled,
            &directory,
            &identity,
            prefix,
            opening_blocks,
            &change,
        );
        assert_eq!(db.view().unwrap().status().revision, revision);
        opening(&db.view().unwrap(), opening_blocks);
    }
    append(&db, &rows[130..], &blocks[130..]);
    drop(db);
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    verify_all(&db, &rows, &blocks, 1361);

    // The same creation is canonical, detached but still discoverable,
    // or removed. Inspect the exact transaction and raw channel each time.
    for (target, split, revision) in [
        (
            Target::Micro(hash(&rows[CREATE]["hash"])),
            (427, 0, 2),
            1370,
        ),
        (Target::Height(9994), (426, 1, 2), 1379),
        (
            Target::Key(hash(&rows[CREATE - 1]["hash"])),
            (426, 0, 3),
            RESTORED,
        ),
    ] {
        let (rolled, change) =
            recovery::rollback(db, &directory, &identity, &rows, &blocks, target, split, 3);
        {
            let view = rolled.view().unwrap();
            let id = hash(&rows[CREATE]["hash"]);
            let Block::Micro(m) = &blocks[CREATE] else {
                panic!()
            };
            let tx = m.transactions[0].hash();
            assert_eq!(view.location(tx).unwrap(), (split.0 == 427).then_some(id));
            assert_eq!(
                view.client_location(tx).unwrap(),
                (split.0 + split.1 == 427).then_some(id)
            );
            channel_state(&view, &blocks, CREATE - 1, false);
            if split.0 + split.1 == 427 {
                creation(&view, &blocks);
            } else {
                assert!(view.record(id).unwrap().is_none());
            }
        }
        db = recovery::restore(rolled, &directory, &identity, &rows, &blocks, &change);
        verify_all(&db, &rows, &blocks, revision);
    }
    drop(db);
    reopen(&directory, 10000);
}
