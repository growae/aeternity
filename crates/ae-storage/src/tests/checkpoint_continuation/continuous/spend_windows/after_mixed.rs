use super::*;
use ae_chain::supply;
use ae_codec::headers::Header;
use ae_types::AccountPublicKey;

const OPENING_DIGEST: &str = "04017b33a6d889457585603c634d21fae6bf93011af8a37eebb915496d771220";

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_7790.json",
        "54729b472b7d7294c48041f914a458a2bb366b5163e855e4fad08d66a076eeba",
    );
    assert_eq!(data["end"], 7790);
    assert_eq!(
        data["digest"],
        "77eaf002a30af1ae2207d0fad3ce5edd473beaa5ff2ff87e5be1e6e328f952f7"
    );
    data
}

fn ledger(window: &J) -> (Vec<J>, Vec<Block>) {
    let mut ledger = vec![mixed::ledger().0.pop().unwrap()];
    ledger.extend(rows(window));
    assert_eq!(ledger.len(), 164);
    assert_eq!(ledger[0]["height"], 7662);
    assert_eq!(ledger[163]["cumulative_work"], "17207467665232385");
    let blocks = ledger.iter().map(block).collect();
    (ledger, blocks)
}

pub(super) fn supply_at(view: &repo::View<Snapshot<'_>>, expected: &J) -> supply::Reply {
    let height = expected["height"].as_u64().unwrap();
    let reply = supply::at_height(
        view,
        height.into(),
        &supply::Rules {
            gc_enabled: false,
            reward_delay: 180,
            fixed_coinbase: None,
        },
        supply::Limits {
            reward_headers: 180,
            ..Default::default()
        },
        || Ok(()),
    )
    .unwrap();
    assert_eq!(reply.height, height);
    assert_eq!(reply.key, hash(&expected["key"]));
    for (name, value) in reply.state.fields() {
        if matches!(name, "accounts" | "contracts" | "channels" | "locked") {
            assert_eq!(value, &number(&expected[name]));
        } else {
            assert_eq!(value, &0u64.into());
        }
    }
    assert_eq!(reply.pending_rewards, number(&expected["pending"]));
    assert_eq!(reply.total, number(&expected["total"]));
    reply
}

// The payout at 7780 releases the fees settled at 7600, including the six
// calls in 7599. Both shares go to one beneficiary. The new fee from 7779
// enters the pending window at the same time.
fn rewards(view: &repo::View<Snapshot<'_>>, window: &J) {
    let points: Vec<_> = window["supply"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| supply_at(view, row))
        .collect();
    let [opening, before, after, closing] = points.as_slice() else {
        panic!()
    };
    assert_eq!(
        [opening.height, before.height, after.height, closing.height],
        [7662, 7779, 7780, 7790]
    );
    let due = view.canonical_key(7600).unwrap().unwrap();
    let Header::Key(key) = view.require_header(due).unwrap() else {
        panic!()
    };
    let Header::Key(prior) = view
        .require_header(Hash256(key.common.previous_key_hash))
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(prior.common.height, 7599);
    assert_eq!(prior.beneficiary, key.beneficiary);
    let payee = AccountPublicKey(key.beneficiary);
    let previous = Hash256(key.common.previous_hash);
    let carried = view.require_record(previous).unwrap().fees;
    let settled = view.require_record(due).unwrap().fees;
    assert_eq!(carried, 210_000_009_933_760u64.into());
    assert_eq!(settled, carried.add(&6537u64.into()));
    let charged = view.require_record(after.key).unwrap().fees;
    assert_eq!(charged, 840_000_000_000_000u64.into());
    assert_eq!(
        after.pending_rewards,
        before
            .pending_rewards
            .checked_sub(&settled)
            .unwrap()
            .add(&charged)
    );
    let parent = Hash256(
        view.require_header(after.key)
            .unwrap()
            .common()
            .previous_hash,
    );
    let balance = |id| {
        view.trees(id, Default::default())
            .unwrap()
            .accounts
            .lookup(payee)
            .unwrap()
            .unwrap()
            .balance()
            .clone()
    };
    let issued = Unsigned::from(470u64).mul_u64(1_000_000_000_000_000_000);
    assert_eq!(
        balance(after.key),
        balance(parent).add(&issued).add(&settled)
    );
    assert_eq!(after.total, before.total.add(&issued));
    assert_eq!(closing.total, opening.total.add(&issued.mul_u64(128)));
}

// Seventeen transfers from one sender create distinct recipients. The third
// recipient then spends twice to itself inside a twelve-payment microblock.
fn payments(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let mut source = None;
    let mut funded = BTreeSet::new();
    let mut third = None;
    let amount = Unsigned::from(10_000_000_000_000_000_000u64);
    let mut balance = Unsigned::from_decimal("1000000000000000000000").unwrap();
    for (index, number) in (116..=130).chain([132, 134]).zip(1u64..=17) {
        let Block::Micro(m) = &blocks[index] else {
            panic!()
        };
        assert_eq!(m.header.common.height, 7765 + number.saturating_sub(15));
        assert_eq!(m.transactions.len(), 1);
        let ae_tx::TransactionLeaf::Spend(p) = m.transactions[0].transaction().view().leaf() else {
            panic!()
        };
        assert_eq!(*source.get_or_insert(p.sender()), p.sender());
        assert_eq!(p.nonce(), &number.into());
        assert_eq!(p.amount(), &amount);
        assert_eq!(p.ttl(), &9_007_199_254_740_991u64.into());
        let fee = Unsigned::from(if number == 1 { 92_876u64 } else { 17_000 });
        assert_eq!(p.fee(), &fee);
        balance = balance.checked_sub(&amount.add(&fee)).unwrap();
        let recipient = AccountPublicKey(p.recipient().value);
        assert!(funded.insert(recipient));
        if number == 3 {
            third = Some(recipient);
        }
        let parent = Hash256(m.header.common.previous_hash);
        let previous = view.trees(parent, Default::default()).unwrap().accounts;
        assert!(previous.lookup(recipient).unwrap().is_none());
        let current = view
            .trees(blocks[index].hash().unwrap(), Default::default())
            .unwrap()
            .accounts;
        assert_eq!(
            current.lookup(p.sender()).unwrap().unwrap().balance(),
            &balance
        );
        let account = current.lookup(recipient).unwrap().unwrap();
        assert_eq!(account.balance(), &amount);
        assert_eq!(account.nonce(), &0u64.into());
    }
    assert_eq!(funded.len(), 17);
    let third = third.unwrap();
    let mut returning = BTreeSet::new();
    let mut destinations = BTreeMap::new();
    for (index, count) in [(155, 12), (156, 1)] {
        let Block::Micro(m) = &blocks[index] else {
            panic!()
        };
        assert_eq!(m.header.common.height, 7784);
        assert_eq!(m.transactions.len(), count);
        for (i, tx) in m.transactions.iter().enumerate() {
            let ae_tx::TransactionLeaf::Spend(p) = tx.transaction().view().leaf() else {
                panic!()
            };
            if funded.contains(&p.sender()) {
                returning.insert(p.sender());
            }
            let recipient = AccountPublicKey(p.recipient().value);
            *destinations.entry(recipient).or_insert(0usize) += 1;
            if index == 155 && matches!(i, 7 | 8) {
                assert_eq!((p.sender(), recipient), (third, third));
                assert_eq!(p.nonce(), &u64::try_from(i - 6).unwrap().into());
                assert_eq!(p.fee(), &17_000u64.into());
                assert_eq!(p.amount(), &1_000_000_000_000_000_000u64.into());
            }
        }
    }
    assert_eq!(returning.len(), 11);
    assert_eq!(destinations.values().max(), Some(&10));
    let state = view
        .trees(blocks[155].hash().unwrap(), Default::default())
        .unwrap();
    let account = state.accounts.lookup(third).unwrap().unwrap();
    assert_eq!(account.nonce(), &2u64.into());
    assert_eq!(
        account.balance(),
        &amount.checked_sub(&34_000u64.into()).unwrap()
    );
}

// Both spend windows continue from the database left by the preceding replay.
pub(super) fn append(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
    ledger: &[J],
    blocks: &[Block],
) -> (Database, BTreeMap<Vec<u8>, Vec<u8>>, u64) {
    append_observing(db, directory, identity, anchor, ledger, blocks, |_, _| {})
}

pub(super) fn append_observing(
    mut db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
    ledger: &[J],
    blocks: &[Block],
    observe: impl Fn(&Database, &J),
) -> (Database, BTreeMap<Vec<u8>, Vec<u8>>, u64) {
    assert_eq!(ledger.len(), blocks.len());
    let opening = hash(&ledger[0]["hash"]);
    let (balances, revision) = {
        let view = db.view().unwrap();
        assert_eq!(view.status().tip, Some(opening));
        let first = check_stored(&view, &ledger[0], &blocks[0]);
        (
            BTreeMap::from_iter(continuation::entries(first.accounts.tree())),
            view.status().revision,
        )
    };
    execution::configured(|config| {
        for (row, candidate) in ledger.iter().zip(blocks).skip(1) {
            anchored::insert(&db, config, row, candidate);
            observe(&db, row);
            continuation::verify_history(&db, if anchor { 6742 } else { 0 });
        }
    });
    let status = db.view().unwrap().status();
    assert_eq!(
        status.revision,
        revision + u64::try_from(ledger.len() - 1).unwrap()
    );
    drop(db);
    db = Database::open(&directory.0, identity.clone()).unwrap();
    assert_eq!(db.view().unwrap().status(), status);
    (db, balances, revision)
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let window = window();
    let (ledger, blocks) = ledger(&window);
    let opening = hash(&ledger[0]["hash"]);
    let (mut db, balances, revision) = append(db, directory, identity, anchor, &ledger, &blocks);
    assert_eq!(balances.len(), 2204);
    assert_eq!(db.view().unwrap().status().revision, revision + 163);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        payments(&view, &blocks);
        rewards(&view, &window);
        anchored::verify_window(
            db,
            &ledger,
            &blocks,
            &balances,
            Some((OPENING_DIGEST, &window)),
        )
    };
    let expected = verify(&db);
    prefixes::check_window(
        &db.view().unwrap(),
        &blocks,
        &window["prefixes"],
        (35, 46, 112),
    );
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[130]["hash"])), (131, 0, 19), 34),
        (Target::Height(7765), (116, 15, 19), 34),
        (Target::Micro(hash(&ledger[148]["hash"])), (149, 0, 15), 16),
        (Target::Micro(hash(&ledger[155]["hash"])), (156, 0, 2), 14),
        (Target::Height(7784), (155, 2, 1), 14),
        (Target::Key(opening), (1, 0, 46), 46),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            if split.0 == 149 {
                assert_eq!(change.new_tip, hash(&ledger[148]["hash"]));
                assert_eq!(view.canonical_key(7780).unwrap(), None);
                supply_at(&view, &window["supply"][1]);
            }
            if split.1 > 0 {
                let last = split.0 + split.1 - 1;
                let id = hash(&ledger[last]["hash"]);
                let detached = view.trees(id, Default::default()).unwrap();
                assert_eq!(detached.roots().hash(), hash(&ledger[last]["state"]));
                assert!(!view.is_canonical(id).unwrap());
                assert_eq!(
                    view.require_record(id).unwrap().fees,
                    number(&ledger[last]["fees"])
                );
            }
        }
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
    }
    assert_eq!(db.view().unwrap().status().revision, revision + 428);
    db
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let window = window();
    let (mut suffix, _) = mixed::ledger();
    suffix.remove(0);
    suffix.extend(rows(&window));
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 5892 } else { 29_636 });
    assert_eq!(view.status().tip, Some(hash(&window["tip"])));
    rewards(&view, &window);
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (792, 2032, 49_462, 2854)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (7791, 5762, 67_123, 13_544)
        );
    }
}
