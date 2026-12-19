use super::*;
use ae_codec::headers::Header;
use ae_types::AccountPublicKey;

const OPENING_DIGEST: &str = "2b79241cb65b57d8d54877bc1baf632b2aef73b079ef5ba4f688aa1e264f34e4";

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_7833.json",
        "c3d64a41311817e6c84d1cd65d8dbf06e210f19325072f4bee9d5221b282d0c6",
    );
    assert_eq!(data["end"], 7833);
    assert_eq!(
        data["digest"],
        "05a4d0f9de6b8dbd447d3b1cc91ccf4b4d4adc04f85235f3c95655ccd1efa048"
    );
    data
}

// The six stored AEVM calls disappear when key 7623 settles their gas.
// Its two beneficiaries receive the split fees 180 heights later.
fn rewards(view: &repo::View<Snapshot<'_>>, window: &J) -> AccountPublicKey {
    let points: Vec<_> = window["supply"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| after_mixed::supply_at(view, row))
        .collect();
    let [opening, before, after, closing] = points.as_slice() else {
        panic!()
    };
    assert_eq!(
        [opening.height, before.height, after.height, closing.height],
        [7790, 7802, 7803, 7833]
    );

    let sender = settlement(
        view,
        before,
        after,
        &[
            (26, 865),
            (27, 865),
            (28, 1212),
            (29, 1374),
            (30, 23185),
            (31, 1413),
        ],
        (210_000_010_087_370, 28_914),
        (84_000_004_046_513, 6),
    );
    let issued = Unsigned::from(470u64).mul_u64(1_000_000_000_000_000_000);
    assert_eq!(closing.total, opening.total.add(&issued.mul_u64(43)));
    sender
}

// Both windows include a fee split between different beneficiaries.
// Check gas against the last stored call tree before the clearing key.
pub(super) fn settlement(
    view: &repo::View<Snapshot<'_>>,
    before: &ae_chain::supply::Reply,
    after: &ae_chain::supply::Reply,
    calls_due: &[(u64, u64)],
    (explicit, gas_fee): (u64, u64),
    (share, remainder_due): (u64, u64),
) -> AccountPublicKey {
    let height = after.height - 180;
    let settled_at = view.canonical_key(height).unwrap().unwrap();
    let Header::Key(key) = view.require_header(settled_at).unwrap() else {
        panic!()
    };
    let Header::Key(prior) = view
        .require_header(Hash256(key.common.previous_key_hash))
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(prior.common.height, height - 1);
    assert_ne!(key.beneficiary, prior.beneficiary);
    let previous = Hash256(key.common.previous_hash);
    let calls = view.trees(previous, Default::default()).unwrap().calls;
    let mut charges = BTreeMap::new();
    for (path, encoded) in continuation::entries(calls.tree()) {
        assert_eq!(path.len(), 64);
        let id = path[32..].try_into().unwrap();
        let call = calls.lookup(&path[..32], id).unwrap().unwrap();
        assert_eq!(call.serialize().unwrap(), encoded);
        assert_eq!(call.height, (height - 1).into());
        assert_eq!(call.gas_price, 1u64.into());
        assert!(charges.insert(call.nonce, call.gas_used).is_none());
    }
    assert!(
        view.trees(settled_at, Default::default())
            .unwrap()
            .calls
            .root_hash()
            .is_none()
    );
    let mut gas = Unsigned::from(0u64);
    for &(nonce, expected) in calls_due {
        let used = charges.remove(&Unsigned::from(nonce)).unwrap();
        assert_eq!(used, expected.into());
        gas = gas.add(&used);
    }
    assert!(charges.is_empty());
    assert_eq!(gas, gas_fee.into());
    let carried = view.require_record(previous).unwrap().fees;
    assert_eq!(carried, explicit.into());
    let settled = view.require_record(settled_at).unwrap().fees;
    assert_eq!(settled, carried.add(&gas));
    assert_eq!(view.require_record(after.key).unwrap().fees, 0u64.into());
    assert_eq!(before.pending_rewards, after.pending_rewards.add(&settled));
    let issued = Unsigned::from(470u64).mul_u64(1_000_000_000_000_000_000);
    let (first, remainder) = settled.mul_u64(4).div_rem_u64(10).unwrap();
    assert_eq!(remainder, remainder_due);
    assert_eq!(first, share.into());
    let second = issued.add(&settled.checked_sub(&first).unwrap());
    let parent = Hash256(
        view.require_header(after.key)
            .unwrap()
            .common()
            .previous_hash,
    );
    assert_eq!(parent, before.key);
    let old = view.trees(parent, Default::default()).unwrap().accounts;
    let new = view.trees(after.key, Default::default()).unwrap().accounts;
    for (beneficiary, share) in [(prior.beneficiary, first), (key.beneficiary, second)] {
        let address = AccountPublicKey(beneficiary);
        let from = old.lookup(address).unwrap().unwrap();
        let to = new.lookup(address).unwrap().unwrap();
        assert_eq!(to.nonce(), from.nonce());
        assert_eq!(to.balance(), &from.balance().add(&share));
    }
    assert_eq!(after.total, before.total.add(&issued));
    AccountPublicKey(key.beneficiary)
}

// The second beneficiary later funds 264 distinct accounts. Four payments
// from other senders are interleaved with that sequence at 7829 and 7830.
fn payments(view: &repo::View<Snapshot<'_>>, blocks: &[Block], sender: AccountPublicKey) {
    let Block::Micro(wide) = &blocks[18] else {
        panic!()
    };
    assert_eq!(wide.header.common.height, 7804);
    let ae_tx::TransactionLeaf::Spend(tx) = wide.transactions[0].transaction().view().leaf() else {
        panic!()
    };
    assert_eq!(tx.ttl(), &9_007_199_254_740_991u64.into());
    assert_eq!(tx.nonce(), &1u64.into());
    assert_eq!(tx.amount(), &8_190_000_000_000_000_000u64.into());
    assert_eq!(tx.fee(), &17_000u64.into());
    let mut recipients = BTreeSet::new();
    let mut new = 0usize;
    let mut total = Unsigned::from(0u64);
    let mut nonce = 2618u64;
    let mut counts = [0usize; 4];
    let mut batches = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        let Block::Micro(m) = block else { continue };
        let height = m.header.common.height;
        if height < 7829 {
            continue;
        }
        if m.transactions.len() > 1 {
            batches.push((index, m.transactions.len()));
        }
        let before = view
            .trees(Hash256(m.header.common.previous_hash), Default::default())
            .unwrap()
            .accounts;
        let from = before.lookup(sender).unwrap().unwrap();
        assert_eq!(from.nonce(), &nonce.into());
        let mut balance = from.balance().clone();
        for signed in &m.transactions {
            let ae_tx::TransactionLeaf::Spend(p) = signed.transaction().view().leaf() else {
                panic!()
            };
            let recipient = AccountPublicKey(p.recipient().value);
            assert_ne!(recipient, sender);
            if p.sender() != sender {
                continue;
            }
            nonce += 1;
            counts[usize::try_from(height - 7829).unwrap()] += 1;
            assert_eq!(p.nonce(), &nonce.into());
            assert_eq!(p.ttl(), &0u64.into());
            assert_eq!(p.payload(), b"Hello, Miner! /Yours Beepool./");
            assert_eq!(p.fee(), &21_000u64.into());
            assert!(recipients.insert(recipient));
            new += usize::from(before.lookup(recipient).unwrap().is_none());
            total = total.add(p.amount());
            balance = balance.checked_sub(&p.amount().add(p.fee())).unwrap();
        }
        let after = view
            .trees(block.hash().unwrap(), Default::default())
            .unwrap()
            .accounts;
        let account = after.lookup(sender).unwrap().unwrap();
        assert_eq!(account.balance(), &balance);
        assert_eq!(account.nonce(), &nonce.into());
    }
    assert_eq!(
        batches,
        [
            (55, 44),
            (72, 2),
            (96, 39),
            (98, 2),
            (125, 2),
            (137, 12),
            (139, 13)
        ]
    );
    assert_eq!(counts, [82, 78, 12, 92]);
    assert_eq!((nonce, recipients.len(), new), (2882, 264, 27));
    assert_eq!(
        total,
        Unsigned::from_decimal("45229263100000000000000").unwrap()
    );
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let window = window();
    let mut ledger = vec![rows(&after_mixed::window()).pop().unwrap()];
    ledger.extend(rows(&window));
    assert_eq!(ledger.len(), 220);
    assert_eq!(ledger[0]["height"], 7790);
    assert_eq!(ledger[219]["cumulative_work"], "17609669483222724");
    let blocks: Vec<_> = ledger.iter().map(block).collect();
    let opening = hash(&ledger[0]["hash"]);
    let (mut db, balances, revision) =
        after_mixed::append(db, directory, identity, anchor, &ledger, &blocks);
    assert_eq!(balances.len(), 2224);
    assert_eq!(db.view().unwrap().status().revision, revision + 219);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        let sender = rewards(&view, &window);
        payments(&view, &blocks, sender);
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
        (176, 283, 2117),
    );
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[218]["hash"])), (219, 0, 0), 92),
        (Target::Height(7832), (139, 80, 0), 92),
        (Target::Micro(hash(&ledger[96]["hash"])), (97, 0, 145), 184),
        (Target::Height(7829), (55, 40, 184), 268),
        (Target::Micro(hash(&ledger[55]["hash"])), (56, 0, 224), 268),
        (Target::Key(hash(&ledger[13]["hash"])), (14, 0, 282), 282),
        (Target::Key(opening), (1, 0, 283), 283),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            if split.0 == 14 {
                assert_eq!(change.new_tip, hash(&ledger[13]["hash"]));
                assert_eq!(view.canonical_key(7803).unwrap(), None);
                after_mixed::supply_at(&view, &window["supply"][1]);
            }
            if split.1 > 0 {
                let last = split.0 + split.1 - 1;
                let id = hash(&ledger[last]["hash"]);
                let held = view.trees(id, Default::default()).unwrap();
                assert_eq!(held.roots().hash(), hash(&ledger[last]["state"]));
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
    assert_eq!(db.view().unwrap().status().revision, revision + 1065);
    db
}

pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let window = window();
    let (mut suffix, _) = mixed::ledger();
    suffix.remove(0);
    suffix.extend(rows(&after_mixed::window()));
    suffix.extend(rows(&window));
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 6957 } else { 30_701 });
    assert_eq!(view.status().tip, Some(hash(&window["tip"])));
    rewards(&view, &window);
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (835, 2208, 49_745, 3073)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (7834, 5938, 67_406, 13_763)
        );
    }
}
