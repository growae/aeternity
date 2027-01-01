use super::*;
use ae_chain::publication::{Effect, Origin};
use repo::rollback::{Failure, Target};

const THROUGH_7150: usize = 807;
const THROUGH_7182: usize = 882;
const THROUGH_7214: usize = 919;
const THROUGH_7278: usize = 985;
const THROUGH_7316: usize = 1059;
const THROUGH_7344: usize = 1139;

// The native continuation records only the changed accounts. Check the
// complete account tree after each step against the previous tree plus
// those changes, including the delayed rewards on otherwise empty keys.
// Keep only the account handles opened by check_stored on this snapshot.
// Loading trees again would re-decode the full block and all of its transactions.
pub(super) fn check_accounts<'db>(
    view: &repo::View<Snapshot<'db>>,
    rows: &[J],
    checked: Vec<ae_state::accounts::Accounts<TreeStore<'db>>>,
) {
    assert_eq!(checked.len(), rows.len());
    let mut parent = view.canonical_key(7013).unwrap().unwrap();
    let mut before = view.trees(parent, Default::default()).unwrap().accounts;
    let mut accounts = BTreeMap::from_iter(continuation::entries(before.tree()));
    assert_eq!(accounts.len(), 1915);
    let mut changes = 0;
    let mut touched = BTreeSet::new();
    for (i, (row, after)) in rows.iter().zip(checked).enumerate() {
        if i == 26 {
            assert_eq!(Some(parent), view.canonical_key(7029).unwrap());
            assert_eq!((changes, touched.len()), (47, 15));
        }
        if i == 52 {
            assert_eq!(Some(parent), view.canonical_key(7045).unwrap());
            assert_eq!((changes, touched.len()), (82, 21));
            assert_eq!(accounts.len(), 1915);
        }
        if i == 96 {
            assert_eq!(Some(parent), view.canonical_key(7061).unwrap());
            assert_eq!((changes, touched.len()), (158, 27));
            assert_eq!(accounts.len(), 1917);
        }
        if i == 128 {
            assert_eq!(Some(parent), view.canonical_key(7077).unwrap());
            assert_eq!((changes, touched.len()), (207, 29));
            assert_eq!(accounts.len(), 1917);
        }
        if i == 157 {
            assert_eq!(Some(parent), view.canonical_key(7093).unwrap());
            assert_eq!((changes, touched.len()), (253, 33));
            assert_eq!(accounts.len(), 1919);
        }
        if i == 243 {
            assert_eq!(Some(parent), view.canonical_key(7102).unwrap());
            assert_eq!((changes, touched.len()), (575, 39));
            assert_eq!(accounts.len(), 1921);
        }
        if i == 402 {
            assert_eq!(Some(parent), view.canonical_key(7106).unwrap());
            assert_eq!((changes, touched.len()), (1196, 39));
            assert_eq!(accounts.len(), 1921);
        }
        if i == 597 {
            assert_eq!(Some(parent), view.canonical_key(7108).unwrap());
            assert_eq!((changes, touched.len()), (1965, 39));
            assert_eq!(accounts.len(), 1921);
        }
        if i == 746 {
            assert_eq!(Some(parent), view.canonical_key(7118).unwrap());
            assert_eq!((changes, touched.len()), (2523, 39));
            assert_eq!(accounts.len(), 1921);
        }
        if i == 768 {
            assert_eq!(Some(parent), view.canonical_key(7134).unwrap());
            assert_eq!((changes, touched.len()), (2554, 42));
            assert_eq!(accounts.len(), 1923);
        }
        if i == THROUGH_7150 {
            assert_eq!(Some(parent), view.canonical_key(7150).unwrap());
            assert_eq!((changes, touched.len(), accounts.len()), (2680, 106, 1948));
        }
        if i == THROUGH_7182 {
            assert_eq!(Some(parent), view.canonical_key(7182).unwrap());
            assert_eq!((changes, touched.len(), accounts.len()), (2813, 136, 1961));
        }
        if i == THROUGH_7214 {
            assert_eq!(Some(parent), view.canonical_key(7214).unwrap());
            assert_eq!((changes, touched.len(), accounts.len()), (2858, 140, 1962));
        }
        if i == THROUGH_7278 {
            assert_eq!(Some(parent), view.canonical_key(7278).unwrap());
            assert_eq!((changes, touched.len(), accounts.len()), (2929, 144, 1962));
        }
        if i == THROUGH_7316 {
            assert_eq!(Some(parent), view.canonical_key(7316).unwrap());
            assert_eq!((changes, touched.len(), accounts.len()), (3067, 199, 1973));
        }
        if i == THROUGH_7344 {
            assert_eq!(Some(parent), view.canonical_key(7344).unwrap());
            assert_eq!((changes, touched.len(), accounts.len()), (3246, 238, 1982));
        }
        let id = hash(&row["hash"]);
        let header = view.require_header(id).unwrap();
        assert_eq!(header.common().previous_hash, parent.0);
        let store = after.tree().store();
        assert!(store.pending().is_empty());
        assert!(std::sync::Arc::ptr_eq(
            &store.base().snapshot,
            &view.source().snapshot
        ));
        assert_eq!(after.root_hash(), roots(row).state.accounts);
        for delta in row["accounts"].as_array().unwrap() {
            let key = &delta["key"];
            touched.insert(bytes(key));
            continuation::account(&before, key, &delta["before"]);
            continuation::account(&after, key, &delta["after_state"]);
        }
        changes += continuation::advance_accounts(&mut accounts, row);
        assert!(
            accounts.iter().eq(continuation::entries(after.tree())
                .iter()
                .map(|(key, value)| (key, value)))
        );
        before = after;
        parent = id;
    }
    if rows.len() == THROUGH_7150 {
        assert_eq!((rows.len(), changes, touched.len()), (807, 2680, 106));
        assert_eq!(accounts.len(), 1948);
    } else if rows.len() == THROUGH_7182 {
        assert_eq!((rows.len(), changes, touched.len()), (882, 2813, 136));
        assert_eq!(accounts.len(), 1961);
    } else if rows.len() == THROUGH_7214 {
        assert_eq!((rows.len(), changes, touched.len()), (919, 2858, 140));
        assert_eq!(accounts.len(), 1962);
    } else if rows.len() == THROUGH_7278 {
        assert_eq!((rows.len(), changes, touched.len()), (985, 2929, 144));
        assert_eq!(accounts.len(), 1962);
    } else if rows.len() == THROUGH_7316 {
        assert_eq!((rows.len(), changes, touched.len()), (1059, 3067, 199));
        assert_eq!(accounts.len(), 1973);
    } else if rows.len() == THROUGH_7344 {
        assert_eq!((rows.len(), changes, touched.len()), (1139, 3246, 238));
        assert_eq!(accounts.len(), 1982);
    } else {
        assert_eq!((rows.len(), changes, touched.len()), (1330, 3802, 517));
        assert_eq!(accounts.len(), 2014);
        check_payments(view, &rows[THROUGH_7344..]);
    }
    if rows.len() >= THROUGH_7344 {
        check_payments(view, &rows[THROUGH_7316..THROUGH_7344]);
    }
    if rows.len() >= THROUGH_7316 {
        check_payments(view, &rows[THROUGH_7278..THROUGH_7316]);
    }
    if rows.len() >= THROUGH_7278 {
        let (first, second) = rows[THROUGH_7214..THROUGH_7278].split_at(33);
        check_rewards(
            view,
            first,
            32,
            17_000u64.into(),
            4_000_047_802_975u64.into(),
        );
        check_rewards(view, second, 32, 18_080u64.into(), 165_527_520u64.into());
    }
    if rows.len() >= THROUGH_7214 {
        check_rewards(
            view,
            &rows[THROUGH_7182..THROUGH_7214],
            32,
            87_610u64.into(),
            3_000_177_197_745u64.into(),
        );
        check_preclaim_expiry(view);
    }
    if rows.len() >= THROUGH_7182 {
        check_rewards(
            view,
            &rows[THROUGH_7150..THROUGH_7182],
            32,
            84_304_328u64.into(),
            6_366_148u64.into(),
        );
    }
    // The same Roma owner creates three distinct contracts. Only the
    // second constructor follows another micro in its generation.
    check_creation(view, rows, 56, 7048, 1, 193, 0);
    check_creation(view, rows, 756, 7125, 2, 1383, 17_000);
    check_creation(view, rows, 764, 7132, 3, 1383, 0);
    assert_eq!(view.status().tip, Some(parent));
    // The first two new micros extend an already committed key.
    for (i, height, fees) in [
        (768usize, 7134u64, 17_000u64),
        (769, 7134, 34_000),
        (770, 7135, 34_000),
        (788, 7139, 580_000),
        (789, 7139, 1_655_600),
        (790, 7140, 1_658_063),
        (803, 7147, 7_040_000),
        (804, 7148, 7_040_000),
    ] {
        assert_eq!(rows[i]["height"], height);
        assert_eq!(number(&rows[i]["fees"]), fees.into());
    }
    for row in [&rows[788], &rows[789], &rows[790], &rows[THROUGH_7150 - 1]] {
        check_call_state(view, rows, row);
    }
    receipts::check(view);
}

// The reference schedule reduces issuance at 7844 and 8867.
// Keep this expectation independent of the production reward schedule.
pub(super) fn scheduled_subsidy(height: u64) -> Unsigned {
    let coins = match height {
        6736..=7843 => 470u64,
        7844..=8866 => 469u64,
        8867..=9828 => 468u64,
        9829..=10744 => 467u64,
        10745..=11623 => 466u64,
        11624..=12472 => 465u64,
        12473..=13296 => 464u64,
        13297..=14098 => 463u64,
        14099..=14882 => 462u64,
        14883..=15650 => 461u64,
        15651..=16403 => 460u64,
        16404..=17143 => 459u64,
        17144..=17873 => 458u64,
        17874..=18591 => 457u64,
        h => panic!("uncovered Roma subsidy at {h}"),
    };
    Unsigned::from(coins).mul_u64(1_000_000_000_000_000_000)
}
pub(super) fn matured_subsidy(height: u64) -> Unsigned {
    scheduled_subsidy(height - 180)
}
pub(super) fn check_rewards(
    view: &repo::View<Snapshot<'_>>,
    rows: &[J],
    keys: u64,
    charged: Unsigned,
    delayed: Unsigned,
) {
    let mut matured = Unsigned::from(0u64);
    let mut fees = Unsigned::from(0u64);
    let mut rewards = Unsigned::from(0u64);
    assert_eq!(
        rows.iter().filter(|r| r["kind"] == "key").count(),
        keys as usize
    );
    for key in rows.iter().filter(|r| r["kind"] == "key") {
        fees = fees.add(&number(&key["fees"]));
        let mut credit = Unsigned::from(0u64);
        for delta in key["accounts"].as_array().unwrap() {
            let prior = if delta["before"].is_null() {
                Unsigned::from(0u64)
            } else {
                number(&delta["before"]["balance"])
            };
            let current = number(&delta["after_state"]["balance"]);
            credit = credit.add(&current.checked_sub(&prior).unwrap());
        }
        let height = key["height"].as_u64().unwrap();
        let due = view.canonical_key(height - 180).unwrap().unwrap();
        let settled = view.require_record(due).unwrap().fees;
        if height == 7193 {
            // The last micro at 7012 carries the fees. Key 7013 adds
            // 193 gas for the constructor and 192 for the subsequent call.
            let previous = Hash256(view.require_header(due).unwrap().common().previous_hash);
            let carried = view.require_record(previous).unwrap().fees;
            assert_eq!(carried, 63_831_360u64.into());
            assert_eq!(settled, carried.add(&385u64.into()));
        } else if height == 7229 {
            // The constructor in generation 7048 adds 193 gas at key 7049.
            let previous = Hash256(view.require_header(due).unwrap().common().previous_hash);
            let carried = view.require_record(previous).unwrap().fees;
            assert_eq!(carried, 1_655_760u64.into());
            assert_eq!(settled, carried.add(&193u64.into()));
        } else if matches!(height, 7306 | 7313) {
            // Both initialization calls used 1,383 gas. Only the first
            // generation includes a spend before the creation.
            let previous = Hash256(view.require_header(due).unwrap().common().previous_hash);
            let carried = view.require_record(previous).unwrap().fees;
            let fees = if height == 7306 {
                1_672_760u64
            } else {
                1_655_760
            };
            assert_eq!(carried, fees.into());
            assert_eq!(settled, carried.add(&1_383u64.into()));
        } else if height == 15472 {
            // The 15291 force-progress micro carries the origin fee.
            // Its failed off-chain contract call uses the full gas limit.
            // The charge enters the next key and matures 180 keys later.
            let micro = Hash256(view.require_header(due).unwrap().common().previous_hash);
            let record = view.require_record(micro).unwrap();
            assert_eq!(record.fees, 85_180u64.into());
            assert!(record.roots.state.calls.is_some());
            let next = view.require_record(due).unwrap();
            assert!(next.roots.state.calls.is_none());
            assert_eq!(settled, record.fees.add(&1_000_000u64.into()));
        } else if height == 7320 {
            // The last micro in generation 7139 contains the call. Its
            // gas is added at key 7140 before calls are cleared.
            let previous = Hash256(view.require_header(due).unwrap().common().previous_hash);
            let carried = view.require_record(previous).unwrap().fees;
            assert_eq!(carried, 1_655_600u64.into());
            let (path, digest) = SEGMENTS[23];
            let fixture = checked_json(path, digest);
            let row = fixture["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| hash(&r["hash"]) == previous)
                .unwrap();
            let receipt = &row["contract_receipts"][0];
            let contract = hash(&receipt["contract"]["pubkey"]).0;
            let id = hash(&receipt["id"]).0;
            let calls = view.trees(previous, Default::default()).unwrap().calls;
            let call = calls.lookup(&contract, id).unwrap().unwrap();
            assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
            assert_eq!(call.height, 7139u64.into());
            assert_eq!(call.gas_used, 2463u64.into());
            assert_eq!(call.gas_price, 1u64.into());
            assert_eq!(settled, carried.add(&call.gas_used));
            assert!(
                view.trees(due, Default::default())
                    .unwrap()
                    .calls
                    .lookup(&contract, id)
                    .unwrap()
                    .is_none()
            );
        }
        let coinbase = matured_subsidy(height);
        matured = matured.add(&coinbase);
        assert_eq!(credit, coinbase.add(&settled), "reward at {height}");
        rewards = rewards.add(&credit);
    }
    assert_eq!(fees, charged);
    assert_eq!(rewards, matured.add(&delayed));
}

// Derive every payment from the preceding block so that multiple spends
// from one sender in a single micro use the updated balance and nonce.
pub(super) fn check_payments(view: &repo::View<Snapshot<'_>>, rows: &[J]) {
    let first = rows[0]["height"].as_u64().unwrap();
    match first {
        7279 => {
            assert_eq!(rows.len(), 74);
            check_rewards(
                view,
                rows,
                38,
                13_520_000_000_683_050u64.into(),
                948_867_893u64.into(),
            );
        }
        7317 => {
            assert_eq!(rows.len(), 80);
            check_rewards(
                view,
                rows,
                28,
                6_090_000_001_187_880u64.into(),
                93_428_227u64.into(),
            );
        }
        7345 => {
            assert_eq!(rows.len(), 191);
            check_rewards(
                view,
                rows,
                9,
                5_990_000_007_074_530u64.into(),
                137_164u64.into(),
            );
        }
        _ => panic!("unexpected payment window {first}"),
    }
    check_spend_balances(view, rows, first, None);
}

pub(super) fn check_spend_window(
    view: &repo::View<Snapshot<'_>>,
    rows: &[J],
    window: &J,
    start: u64,
) {
    let keys = window["end"].as_u64().unwrap() - start;
    check_rewards(
        view,
        rows,
        keys,
        number(&window["fees"]),
        number(&window["delayed"]),
    );
    // A previous checkpoint can end on a key with micros still to come.
    let first = rows[0]["height"].as_u64().unwrap();
    assert!(first == start || first == start + 1);
    check_spend_balances(view, rows, first, Some(window));
    if let Some(settlements) = window["settlements"].as_array() {
        for item in settlements {
            check_delayed_gas(view, rows, item);
        }
    }
}
// Historical receipt leaves are outside the materialized state range of
// this checkpoint. Rebuild the calls trie from those bytes and bind it
// to the last microblock before the key that collected their gas.
fn check_delayed_gas(view: &repo::View<Snapshot<'_>>, rows: &[J], event: &J) {
    use ae_codec::headers::Header;
    use ae_state::calls::{Call, Calls, call_id};
    use ae_types::AccountPublicKey;
    let height = event["height"].as_u64().unwrap();
    let beneficiary = |h| {
        let id = view.canonical_key(h).unwrap().unwrap();
        let Header::Key(key) = view.require_header(id).unwrap() else {
            panic!()
        };
        AccountPublicKey(key.beneficiary)
    };
    let due = height - 180;
    let settlement = view.canonical_key(due).unwrap().unwrap();
    let prior = Hash256(
        view.require_header(settlement)
            .unwrap()
            .common()
            .previous_hash,
    );
    let before = view.require_record(prior).unwrap();
    let collected = view.require_record(settlement).unwrap();
    let mut calls = Calls::default();
    let mut gas = Unsigned::from(0u64);
    for receipt in event["receipts"].as_array().unwrap() {
        let tx_hash = hash(&receipt["transaction"]);
        let location = view.location(tx_hash).unwrap().unwrap();
        assert_eq!(
            view.require_header(location).unwrap().common().height,
            due - 1
        );
        let signed = view.transaction(tx_hash).unwrap().unwrap();
        assert_eq!(signed.hash(), tx_hash);
        let ae_tx::TransactionLeaf::Contract(tx) = signed.transaction().leaf() else {
            panic!()
        };
        let raw = bytes(&receipt["encoded"]);
        let call = Call::deserialize(hash(&receipt["id"]).0, &raw).unwrap();
        assert_eq!(call.serialize().unwrap(), raw);
        assert_eq!(call.caller.value, tx.signer().0);
        assert_eq!(&call.nonce, tx.nonce());
        assert_eq!(call.height, (due - 1).into());
        assert_eq!(
            call.id,
            call_id(call.caller.value, &call.nonce, call.contract).0
        );
        assert_eq!(&call.gas_price, tx.gas_price());
        gas = gas.add(&call.gas_price.mul_u64(call.gas_used.to_u64().unwrap()));
        calls.insert(&call).unwrap();
    }
    assert_eq!(calls.root_hash(), before.roots.state.calls);
    assert!(collected.roots.state.calls.is_none());
    assert_eq!(gas, number(&event["gas"]));
    // Two consecutive keys have no intermediate fees. Do not carry
    // forward the previous key's already collected total.
    let ordinary = match view.require_header(prior).unwrap() {
        Header::Key(_) => 0u64.into(),
        Header::Micro(_) => before.fees,
    };
    assert_eq!(ordinary, number(&event["ordinary"]));
    let total = ordinary.add(&gas);
    assert_eq!(total, collected.fees);
    let first = total.mul_u64(2).div_rem_u64(5).unwrap().0;
    let reward = matured_subsidy(height);
    assert_eq!(reward, number(&event["subsidy"]));
    let second = reward.add(&total.checked_sub(&first).unwrap());
    assert_eq!(first, number(&event["first"]));
    assert_eq!(second, number(&event["second"]));

    // At 17327 and 17328 the two beneficiaries swap roles. Use the
    // actual two persisted account states across each payout boundary.
    let key = view.canonical_key(height).unwrap().unwrap();
    let parent = Hash256(view.require_header(key).unwrap().common().previous_hash);
    let prior = view.trees(parent, Default::default()).unwrap().accounts;
    let paid = view.trees(key, Default::default()).unwrap().accounts;
    let mut credits = BTreeMap::new();
    if first != 0u64.into() {
        credits.insert(beneficiary(due - 1), first);
    }
    let amount = credits
        .entry(beneficiary(due))
        .or_insert_with(|| 0u64.into());
    *amount = amount.add(&second);
    let row = &rows[usize::try_from(event["row"].as_u64().unwrap()).unwrap() - 1];
    assert_eq!(hash(&row["hash"]), key);
    assert_eq!(row["accounts"].as_array().unwrap().len(), credits.len());
    for (id, credit) in credits {
        let a = prior.lookup(id).unwrap().unwrap();
        let b = paid.lookup(id).unwrap().unwrap();
        assert_eq!(a.nonce(), b.nonce());
        assert_eq!(&a.balance().add(&credit), b.balance());
    }
}

fn check_spend_balances(
    view: &repo::View<Snapshot<'_>>,
    rows: &[J],
    first: u64,
    window: Option<&J>,
) {
    use ae_types::{AccountPublicKey, IdTag};
    let mut transfers = 0;
    let mut total = Unsigned::from(0u64);
    let mut self_payments = Vec::new();
    let mut full_balance_self_payments = Vec::new();
    let mut zero_payments = Vec::new();
    let mut zero_positions = Vec::new();
    let heights = rows.last().unwrap()["height"]
        .as_u64()
        .unwrap()
        .checked_sub(first)
        .unwrap()
        + 1;
    let mut micros_by_height = vec![0usize; usize::try_from(heights).unwrap()];
    let mut spends_by_height = vec![0usize; micros_by_height.len()];
    for row in rows.iter().filter(|r| r["kind"] == "micro") {
        let id = hash(&row["hash"]);
        let Block::Micro(micro) = view.require_block(id).unwrap() else {
            panic!()
        };
        if first == 7345 || window.is_some() {
            let index = usize::try_from(micro.header.common.height - first).unwrap();
            micros_by_height[index] += 1;
            // The mixed close in generation 11206 sits between two
            // runs of payments. The window checks channel effects separately.
            spends_by_height[index] += micro
                .transactions
                .iter()
                .filter(|tx| {
                    matches!(
                        tx.transaction().view().leaf(),
                        ae_tx::TransactionLeaf::Spend(_)
                    )
                })
                .count();
        }
        let prior = Hash256(micro.header.common.previous_hash);
        let before = view.trees(prior, Default::default()).unwrap().accounts;
        let after = view.trees(id, Default::default()).unwrap().accounts;
        let initial = |key| {
            before
                .lookup(key)
                .unwrap()
                .map_or((Unsigned::from(0u64), Unsigned::from(0u64)), |a| {
                    (a.balance().clone(), a.nonce().clone())
                })
        };
        let mut expected = BTreeMap::new();
        for (tx_index, tx) in micro.transactions.iter().enumerate() {
            let p = match tx.transaction().view().leaf() {
                ae_tx::TransactionLeaf::Spend(p) => p,
                // The contract journal verifies payer and recipient together
                // with the actual gas receipt and deposit.
                ae_tx::TransactionLeaf::Contract(_)
                    if window.is_some_and(|w| w.get("contracts").is_some()) =>
                {
                    continue;
                }
                ae_tx::TransactionLeaf::Oracle(p)
                    if window.is_some_and(|w| w.get("oracle").is_some()) =>
                {
                    use ae_tx::OracleOperation;
                    let owner = p.account();
                    let (balance, nonce) = expected.entry(owner).or_insert_with(|| initial(owner));
                    *nonce = nonce.add(&1u64.into());
                    assert_eq!(&*nonce, p.nonce());
                    *balance = balance.checked_sub(p.fee()).unwrap();
                    match p.operation() {
                        OracleOperation::Query { query_fee, .. } => {
                            *balance = balance.checked_sub(query_fee).unwrap();
                        }
                        OracleOperation::Response { query_id, .. } => {
                            // In 17875-0 the answered query is already present
                            // in the parent. The three following spends have
                            // no effect on this oracle's recovered escrow.
                            assert_eq!(tx_index, 0);
                            let original = view.trees(prior, Default::default()).unwrap();
                            let query = original
                                .oracles
                                .query(owner.0, query_id.as_slice().try_into().unwrap())
                                .unwrap()
                                .unwrap();
                            assert!(query.is_open());
                            *balance = balance.add(&query.fee);
                        }
                        OracleOperation::Register { .. } | OracleOperation::Extend { .. } => {}
                    }
                    continue;
                }
                ae_tx::TransactionLeaf::Name(p)
                    if window.is_some_and(|w| w["naming"].is_object()) =>
                {
                    // Roma v1 claim fees move to the locked account. Only
                    // the ordinary transaction fee goes to the beneficiary.
                    let owner = p.account();
                    let (balance, nonce) = expected.entry(owner).or_insert_with(|| initial(owner));
                    *nonce = nonce.add(&1u64.into());
                    assert_eq!(&*nonce, p.nonce());
                    *balance = balance.checked_sub(p.fee()).unwrap();
                    if matches!(
                        p.operation(),
                        ae_tx::NameOperation::Claim { name_fee: None, .. }
                    ) {
                        *balance = balance.checked_sub(&3u64.into()).unwrap();
                        let locked = AccountPublicKey::ZERO;
                        let (balance, _) =
                            expected.entry(locked).or_insert_with(|| initial(locked));
                        *balance = balance.add(&3u64.into());
                    }
                    continue;
                }
                ae_tx::TransactionLeaf::Channel(_)
                    if window.is_some_and(|w| w["end"] == 11285 || w["events"].is_array()) =>
                {
                    continue;
                }
                _ => panic!("unexpected transaction in spend journal"),
            };
            assert_eq!(p.recipient().tag, IdTag::Account);
            let src = p.sender();
            let dst = AccountPublicKey(p.recipient().value);
            let (balance, nonce) = expected.entry(src).or_insert_with(|| initial(src));
            *nonce = nonce.add(&1u64.into());
            assert_eq!(&*nonce, p.nonce());
            *balance = balance.checked_sub(&p.amount().add(p.fee())).unwrap();
            // The 13224 self-transfer uses the full available balance.
            // Observe the zero debit balance before crediting the same key.
            if src == dst && *balance == 0u64.into() {
                full_balance_self_payments
                    .push((micro.header.common.height, p.nonce().to_u64().unwrap()));
            }
            let (balance, _) = expected.entry(dst).or_insert_with(|| initial(dst));
            *balance = balance.add(p.amount());
            if src == dst {
                self_payments.push((micro.header.common.height, p.nonce().to_u64().unwrap()));
            }
            if p.amount() == &0u64.into() {
                let height = micro.header.common.height;
                let nonce = p.nonce().to_u64().unwrap();
                if let Some(window) = window {
                    expiry::payment_prefixes(view, &micro, window, tx_index);
                    let fee = num_bigint::BigUint::from_bytes_be(p.fee().as_bytes());
                    let index = usize::try_from(height - first).unwrap();
                    zero_positions.push(serde_json::json!({
                        "height": height,
                        "micro": micros_by_height[index] - 1,
                        "index": tx_index,
                        "nonce": nonce,
                        "fee": fee.to_string(),
                        "ttl": p.ttl().to_u64().unwrap()
                    }));
                } else {
                    assert_eq!(height, if first == 7279 { 7295 } else { 7334 });
                    let recipient = before.lookup(dst).unwrap().unwrap();
                    assert_eq!(after.lookup(dst).unwrap(), Some(recipient));
                    zero_payments.push((nonce, p.fee().clone()));
                }
            }
            total = total.add(p.amount());
            transfers += 1;
        }
        for (key, (balance, nonce)) in expected {
            let actual = after.lookup(key).unwrap().unwrap();
            assert_eq!(actual.balance(), &balance);
            assert_eq!(actual.nonce(), &nonce);
        }
    }
    if let Some(window) = window {
        assert_eq!(window["spends"], transfers);
        assert_eq!(total, number(&window["amount"]));
        assert_eq!(serde_json::json!(self_payments), window["self_payments"]);
        if let Some(expected) = window.get("full_balance_self_payments") {
            assert_eq!(&serde_json::json!(full_balance_self_payments), expected);
        }
        assert_eq!(serde_json::json!(zero_positions), window["zero_payments"]);
        assert_eq!(
            serde_json::json!(micros_by_height),
            window["micros_by_height"]
        );
        assert_eq!(
            serde_json::json!(spends_by_height),
            window["spends_by_height"]
        );
        return;
    }
    if first == 7345 {
        assert_eq!(transfers, 352);
        assert_eq!(
            total,
            Unsigned::from_decimal("91424990060100000200000").unwrap()
        );
        assert!(self_payments.is_empty() && zero_payments.is_empty());
        assert_eq!(micros_by_height, [15, 71, 1, 80, 1, 0, 13, 1, 0]);
        assert_eq!(spends_by_height, [16, 74, 21, 111, 3, 0, 108, 19, 0]);
        return;
    }
    if first == 7317 {
        assert_eq!(transfers, 80);
        assert_eq!(
            total,
            Unsigned::from_decimal("180938759666666000000000").unwrap()
        );
        assert!(self_payments.is_empty());
        assert_eq!(zero_payments, [(1, Unsigned::from(18_080u64))]);
        return;
    }
    assert_eq!(transfers, 52);
    assert_eq!(
        total,
        Unsigned::from_decimal("27921028590010000000000").unwrap()
    );
    assert_eq!(self_payments, [(7293, 1), (7294, 2), (7295, 3)]);
    assert_eq!(
        zero_payments,
        [
            (3, Unsigned::from(840_000_000_000_000u64)),
            (4, Unsigned::from(210_000_000_000_000u64)),
        ]
    );
}

// The 6898 preclaim is the only naming change between these two pairs
// of keys. Expiration returns both roots to previously visited values.
fn check_preclaim_expiry(view: &repo::View<Snapshot<'_>>) {
    let id: [u8; 32] =
        hex::decode("cf55dc15dca553556e053f1494e503b4e7b5d51be102256a1341c16a14a9a3cd")
            .unwrap()
            .try_into()
            .unwrap();
    let names = |height| {
        let key = view.canonical_key(height).unwrap().unwrap();
        view.trees(key, Default::default()).unwrap().names
    };
    let before = names(7198);
    let after = names(7199);
    let entry = before.commitment(id).unwrap().unwrap();
    assert_eq!(entry.created, 6898u64.into());
    assert_eq!(entry.expires_by, 7198u64.into());
    assert!(after.commitment(id).unwrap().is_none());
    assert_ne!(before.tree().root_hash(), after.tree().root_hash());
    assert_ne!(before.cache().root_hash(), after.cache().root_hash());
    for (current, original, records, expiries) in [(&before, 6899, 10, 19), (&after, 6898, 9, 18)] {
        let historical = names(original);
        assert_eq!(current.tree().root_hash(), historical.tree().root_hash());
        assert_eq!(current.cache().root_hash(), historical.cache().root_hash());
        let objects = continuation::entries(current.tree());
        let cache = continuation::entries(current.cache());
        assert_eq!((objects.len(), cache.len()), (records, expiries));
        assert_eq!(objects, continuation::entries(historical.tree()));
        assert_eq!(cache, continuation::entries(historical.cache()));
    }
}

// The init call is only present before the next key prunes calls.
// Recheck the historical microstate after each rollback and reopen.
fn check_creation(
    view: &repo::View<Snapshot<'_>>,
    rows: &[J],
    index: usize,
    height: u64,
    nonce: u64,
    gas: u64,
    carried: u64,
) {
    use ae_codec::api::{self, ApiType};
    use ae_state::contracts::{Nonce, contract_id};
    use ae_types::AccountPublicKey;

    let (previous, created, next) = (&rows[index - 1], &rows[index], &rows[index + 1]);
    if carried == 0 {
        assert_eq!(previous["kind"], "key");
    } else {
        assert_eq!(previous["kind"], "micro");
        assert_eq!(number(&previous["fees"]), carried.into());
    }
    assert_eq!(created["height"], height);
    assert_eq!(created["kind"], "micro");
    assert_eq!(number(&created["fees"]), (carried + 1_655_760).into());
    assert_eq!(next["height"], height + 1);
    assert_eq!(next["kind"], "key");
    assert_eq!(number(&next["fees"]), (carried + 1_655_760 + gas).into());
    let [receipt] = created["contract_receipts"].as_array().unwrap().as_slice() else {
        panic!("expected one initialization receipt");
    };
    let tx = hash(&receipt["transaction_hash"]);
    assert_eq!(view.location(tx).unwrap(), Some(hash(&created["hash"])));
    let expected = &receipt["contract"];
    let key = hash(&expected["pubkey"]).0;
    let id = hash(&receipt["id"]).0;
    let public = &receipt["public"];
    assert_eq!(
        public["caller_id"],
        rows[56]["contract_receipts"][0]["public"]["caller_id"]
    );
    assert_eq!(public["height"], height);
    assert_eq!(public["caller_nonce"], nonce);
    assert_eq!(public["gas_used"], gas);
    assert_eq!(public["gas_price"], 1);
    assert_eq!(public["return_type"], "ok");
    let owner = AccountPublicKey(
        api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap(),
        )
        .unwrap()
        .try_into()
        .unwrap(),
    );
    let sequence = Unsigned::from(nonce);
    assert_eq!(contract_id(owner, Nonce::Number(&sequence)).0, key);
    assert_eq!(
        api::decode_as(
            ApiType::ContractPubkey,
            public["contract_id"].as_str().unwrap()
        )
        .unwrap(),
        key
    );
    assert_eq!(ae_state::calls::call_id(owner.0, &sequence, key).0, id);
    let before = view
        .trees(hash(&previous["hash"]), Default::default())
        .unwrap();
    assert!(
        before
            .contracts
            .lookup(key, Default::default())
            .unwrap()
            .is_none()
    );
    assert!(
        before
            .accounts
            .lookup(AccountPublicKey(key))
            .unwrap()
            .is_none()
    );
    let sender = before.accounts.lookup(owner).unwrap().unwrap();
    assert_eq!(sender.nonce(), &Unsigned::from(nonce - 1));
    // Only the third contract changes after key 7134. Its post-call
    // store and balance are checked separately by check_call_state.
    let last = if nonce == 3 {
        &rows[788]
    } else {
        rows.last().unwrap()
    };
    for (row, pruned) in [
        (next, true),
        (created, false),
        (&rows[767], true),
        (last, true),
    ] {
        let state = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let (loaded, code) = state
            .contracts
            .lookup_with_code(key, Default::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            loaded.contract.serialize().unwrap(),
            bytes(&expected["encoded"])
        );
        assert_eq!(loaded.contract.deposit, 4u64.into());
        assert_eq!(loaded.contract.owner, owner);
        assert_eq!(
            (loaded.contract.version.vm, loaded.contract.version.abi),
            (1, 1)
        );
        assert_eq!(code, bytes(&expected["code"]));
        let store = loaded.store.unwrap().contents().unwrap();
        if nonce == 1 {
            assert_eq!(store.len(), 2);
        } else {
            // The one-byte zero key and the 32-byte zero key are distinct.
            assert_eq!(store.len(), 4);
            assert_eq!(store[&[0u8][..]].len(), 64);
            assert_eq!(store[&[0u8; 32][..]].len(), 320);
            assert_eq!(store[&[1u8][..]].len(), 384);
            assert_eq!(store[&[2u8][..]].len(), 32);
        }
        assert_eq!(
            store.into_iter().collect::<continuation::Pairs>(),
            continuation::pairs(&expected["store"])
        );
        let account = state
            .accounts
            .lookup(ae_types::AccountPublicKey(key))
            .unwrap()
            .unwrap();
        assert_eq!(account.balance(), &Unsigned::from(1u64));
        assert_eq!(account.nonce(), &Unsigned::from(0u64));
        let call = state.calls.lookup(&key, id).unwrap();
        if pruned {
            assert!(call.is_none());
            assert!(continuation::entries(state.calls.tree()).is_empty());
        } else {
            let debited = state.accounts.lookup(owner).unwrap().unwrap();
            assert_eq!(debited.nonce(), &sequence);
            // The owner pays the transaction fee, actual gas, deposit and amount.
            assert_eq!(
                sender.balance(),
                &debited.balance().add(&(1_655_760 + gas + 4 + 1).into())
            );
            let call = call.unwrap();
            assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
            assert_eq!(
                continuation::entries(state.calls.tree()),
                vec![(
                    [key.as_slice(), id.as_slice()].concat(),
                    bytes(&receipt["encoded"])
                )]
            );
            assert_eq!(call.id, id);
            assert_eq!(call.contract, key);
            assert_eq!(call.caller.value, loaded.contract.owner.0);
            assert_eq!(call.nonce, sequence);
            assert_eq!(call.height, height.into());
            assert_eq!(call.gas_used, gas.into());
            assert_eq!(call.gas_price, 1u64.into());
            assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
            assert!(call.return_value.is_empty() && call.log.is_empty());
        }
    }
}

// At 7139 the owner of the third contract adds an entry keyed by its
// account. The next key settles the gas and prunes the receipt, but
// the account transfer and updated map persist.
fn check_call_state(view: &repo::View<Snapshot<'_>>, rows: &[J], row: &J) {
    use ae_codec::api::{self, ApiType};
    use ae_types::AccountPublicKey;

    let init = &rows[764]["contract_receipts"][0];
    let [receipt] = rows[789]["contract_receipts"]
        .as_array()
        .unwrap()
        .as_slice()
    else {
        panic!("expected a single contract call")
    };
    let public = &receipt["public"];
    assert_eq!(public["caller_id"], init["public"]["caller_id"]);
    assert_eq!(public["contract_id"], init["public"]["contract_id"]);
    assert_eq!(public["caller_nonce"], 4);
    assert_eq!(public["height"], 7139);
    assert_eq!(public["gas_used"], 2463);
    assert_eq!(public["gas_price"], 1);
    assert_eq!(public["return_type"], "ok");
    assert!(public["log"].as_array().unwrap().is_empty());
    let key = hash(&init["contract"]["pubkey"]).0;
    let owner = AccountPublicKey(
        api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap(),
        )
        .unwrap()
        .try_into()
        .unwrap(),
    );
    let id = ae_state::calls::call_id(owner.0, &4u64.into(), key).0;
    assert_eq!(id, hash(&receipt["id"]).0);
    let live = row["hash"] == rows[789]["hash"];
    let applied = live || row["height"].as_u64().unwrap() > 7139;
    let state = view.trees(hash(&row["hash"]), Default::default()).unwrap();
    let (loaded, code) = state
        .contracts
        .lookup_with_code(key, Default::default())
        .unwrap()
        .unwrap();
    let before = &init["contract"];
    let after = &receipt["contract"];
    assert_eq!(before["pubkey"], after["pubkey"]);
    assert_eq!(before["encoded"], after["encoded"]);
    assert_eq!(before["code"], after["code"]);
    assert_eq!(
        loaded.contract.serialize().unwrap(),
        bytes(&before["encoded"])
    );
    assert_eq!(code, bytes(&before["code"]));
    let store = loaded.store.unwrap().contents().unwrap();
    let map_key = [&[0u8; 32][..], owner.0.as_slice()].concat();
    if applied {
        assert_eq!(store.len(), 6);
        let value = &store[map_key.as_slice()];
        assert_eq!(value.len(), 160);
        assert_eq!(&value[128..136], b"testtest");
        assert_eq!(store[&[2u8][..]][31], 1);
    } else {
        assert_eq!(store.len(), 4);
        assert!(!store.contains_key(map_key.as_slice()));
        assert_eq!(store[&[2u8][..]][31], 0);
    }
    let expected = if applied { after } else { before };
    assert_eq!(
        store.into_iter().collect::<continuation::Pairs>(),
        continuation::pairs(&expected["store"])
    );
    let account = state
        .accounts
        .lookup(AccountPublicKey(key))
        .unwrap()
        .unwrap();
    assert_eq!(
        account.balance(),
        &Unsigned::from(if applied { 2u64 } else { 1u64 })
    );
    assert_eq!(account.nonce(), &Unsigned::from(0u64));
    let caller = state.accounts.lookup(owner).unwrap().unwrap();
    let debit = rows[789]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| hash(&d["key"]).0 == owner.0)
        .unwrap();
    let balance = number(&debit["before"]["balance"]);
    if applied {
        assert_eq!(caller.nonce(), &Unsigned::from(4u64));
        assert_eq!(balance, caller.balance().add(&1_658_064u64.into()));
    } else {
        assert_eq!(caller.nonce(), &Unsigned::from(3u64));
        assert_eq!(caller.balance(), &balance);
    }
    let call = state.calls.lookup(&key, id).unwrap();
    if live {
        let call = call.unwrap();
        assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
        assert_eq!(call.id, id);
        assert_eq!(call.contract, key);
        assert_eq!(call.caller.value, owner.0);
        assert_eq!(call.nonce, 4u64.into());
        assert_eq!(call.height, 7139u64.into());
        assert_eq!(call.gas_used, 2463u64.into());
        assert_eq!(call.gas_price, 1u64.into());
        assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
        assert_eq!(call.return_value, vec![0u8; 32]);
        assert_eq!(
            call.return_value,
            api::decode_as(
                ApiType::ContractBytearray,
                public["return_value"].as_str().unwrap()
            )
            .unwrap()
        );
        assert!(call.log.is_empty());
        assert_eq!(continuation::entries(state.calls.tree()).len(), 1);
    } else {
        assert!(call.is_none());
        assert!(continuation::entries(state.calls.tree()).is_empty());
    }
}

// At 7151 six accounts each send and receive 464 identical payments. Their
// amounts cancel, leaving the fees and the per-sender nonce increments.
fn check_spend_cycle(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block]) {
    use ae_types::{AccountPublicKey, IdTag};

    let mut counts = BTreeMap::<AccountPublicKey, (usize, usize)>::new();
    for (index, block) in blocks[808..=815].iter().enumerate() {
        let Block::Micro(micro) = block else { panic!() };
        assert_eq!(micro.header.common.height, 7151);
        assert_eq!(micro.transactions.len(), if index == 7 { 342 } else { 349 });
        for (i, tx) in micro.transactions.iter().enumerate() {
            let ae_tx::TransactionLeaf::Spend(payment) = tx.transaction().view().leaf() else {
                panic!("expected spend")
            };
            if (index, i) == (7, 0) {
                assert_eq!(payment.fee(), &17_000u64.into());
                continue;
            }
            assert_eq!(payment.recipient().tag, IdTag::Account);
            assert_eq!(payment.amount(), &20_000u64.into());
            assert_eq!(payment.fee(), &30_000u64.into());
            counts.entry(payment.sender()).or_default().0 += 1;
            let recipient = AccountPublicKey(payment.recipient().value);
            counts.entry(recipient).or_default().1 += 1;
        }
    }
    assert_eq!(counts.len(), 6);
    let accounts = |i: usize| {
        view.trees(hash(&rows[i]["hash"]), Default::default())
            .unwrap()
            .accounts
    };
    let before = accounts(807);
    let after = accounts(815);
    for (key, payments) in counts {
        assert_eq!(payments, (464, 464));
        let start = before.lookup(key).unwrap().unwrap();
        let end = after.lookup(key).unwrap().unwrap();
        assert_eq!(start.nonce().add(&464u64.into()), *end.nonce());
        assert_eq!(end.balance().add(&13_920_000u64.into()), *start.balance());
    }
    for (i, fees) in [
        (814, 73_290_000u64),
        (815, 83_537_000),
        (816, 83_557_000),
        (817, 83_557_000),
        (818, 20_000),
        (819, 57_000),
        (840, 477_000),
        (841, 477_000),
    ] {
        assert_eq!(number(&rows[i]["fees"]), fees.into());
    }
}

fn check_transfers(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block]) {
    use ae_types::{AccountPublicKey, IdTag};

    let mut directions = Vec::new();
    for (i, height, nonce, amount, fee, ttl, accumulated) in [
        (
            882usize,
            7182u64,
            1u64,
            "10000000000000000000",
            17_000u64,
            9_007_199_254_740_991u64,
            17_000u64,
        ),
        (887, 7186, 5, "13370000000000000", 17_870, 10_000, 17_870),
        (
            891,
            7189,
            3,
            "6039700000000000000000",
            17_870,
            10_000,
            17_870,
        ),
        (892, 7189, 1, "18000", 17_000, 9_007_199_254_740_991, 34_870),
        (905, 7201, 4, "12120000000000000", 17_870, 10_000, 17_870),
    ] {
        let Block::Micro(micro) = &blocks[i] else {
            panic!()
        };
        assert_eq!(micro.header.common.height, height);
        let [tx] = micro.transactions.as_slice() else {
            panic!()
        };
        let ae_tx::TransactionLeaf::Spend(payment) = tx.transaction().view().leaf() else {
            panic!("expected spend")
        };
        assert_eq!(payment.recipient().tag, IdTag::Account);
        assert_eq!(payment.nonce(), &nonce.into());
        assert_eq!(payment.amount(), &Unsigned::from_decimal(amount).unwrap());
        assert_eq!(payment.fee(), &fee.into());
        assert_eq!(payment.ttl(), &ttl.into());
        assert!(payment.payload().is_empty());
        assert_eq!(number(&rows[i]["fees"]), accumulated.into());
        if height == 7186 || height == 7201 {
            directions.push((
                payment.sender(),
                AccountPublicKey(payment.recipient().value),
            ));
        }
    }
    // The two participants reverse roles fifteen heights later. Both
    // advance their nonce once and pay 17,870 on their own transfer.
    let (a, b) = directions[0];
    assert_ne!(a, b);
    assert_eq!(directions[1], (b, a));
    let before = view
        .trees(hash(&rows[886]["hash"]), Default::default())
        .unwrap()
        .accounts;
    let after = view
        .trees(hash(&rows[905]["hash"]), Default::default())
        .unwrap()
        .accounts;
    for key in [a, b] {
        let first = before.lookup(key).unwrap().unwrap();
        let last = after.lookup(key).unwrap().unwrap();
        assert_eq!(first.nonce().add(&1u64.into()), *last.nonce());
        if key == a {
            assert_eq!(
                last.balance().add(&1_250_000_000_017_870u64.into()),
                *first.balance()
            );
        } else {
            assert_eq!(
                first.balance().add(&1_249_999_999_982_130u64.into()),
                *last.balance()
            );
        }
    }
}

pub(super) fn rollback_and_reapply(
    db: Database,
    directory: &Temp,
    identity: Identity,
    rows: &[J],
) -> Database {
    let initial = db.view().unwrap().status().revision;
    // Only the expected fixture is shared. Each database view still
    // decodes and compares the blocks and transactions it reads.
    let blocks: Vec<_> = rows.iter().map(block).collect();
    // Keep the first 79 of 80 micros at 7348 by hash. The independent
    // height rollback retains all 71 micros at 7346 off the canonical path.
    let Block::Micro(micro) = &blocks[1308] else {
        panic!()
    };
    assert_eq!(micro.header.common.height, 7348);
    assert_eq!(rows[1309]["height"], 7348);
    assert_eq!(rows[1310]["height"], 7349);
    let mut db = db;
    for (target, expected, budget) in [
        (
            Target::Micro(hash(&rows[1308]["hash"])),
            (1309, 0, 131),
            241,
        ),
        (Target::Height(7346), (1156, 71, 262), 336),
    ] {
        let (rolled, change) = rollback(
            db, directory, &identity, rows, &blocks, target, expected, budget,
        );
        db = reapply(rolled, directory, &identity, rows, &blocks, &change);
    }
    let (db, extension) = rollback(
        db,
        directory,
        &identity,
        rows,
        &blocks,
        Target::Key(hash(&rows[THROUGH_7344 - 1]["hash"])),
        (THROUGH_7344, 0, 352),
        352,
    );
    let db = through_7344(
        db,
        directory,
        &identity,
        &rows[..THROUGH_7344],
        &blocks[..THROUGH_7344],
    );
    assert_eq!(
        db.view().unwrap().status().revision,
        extension.revision + 49 + 13_064
    );
    let db = reapply(db, directory, &identity, rows, &blocks, &extension);
    assert_eq!(db.view().unwrap().status().revision, initial + 52 + 13_379);
    db
}

fn through_7344(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
) -> Database {
    // A rollback to height 7317 retains fifteen micros. A later target
    // selects the single ten-spend micro at 7324 by its hash.
    let Block::Micro(micro) = &blocks[1095] else {
        panic!()
    };
    assert_eq!(micro.header.common.height, 7324);
    assert_eq!(micro.transactions.len(), 10);
    let mut db = db;
    for (target, expected, budget) in [
        (Target::Micro(hash(&rows[1095]["hash"])), (1096, 0, 36), 46),
        (Target::Height(7317), (1060, 15, 61), 80),
    ] {
        let (rolled, change) = rollback(
            db, directory, identity, rows, blocks, target, expected, budget,
        );
        db = reapply(rolled, directory, identity, rows, blocks, &change);
    }
    let (db, extension) = rollback(
        db,
        directory,
        identity,
        rows,
        blocks,
        Target::Key(hash(&rows[THROUGH_7316 - 1]["hash"])),
        (THROUGH_7316, 0, 80),
        80,
    );
    let db = through_7316(
        db,
        directory,
        identity,
        &rows[..THROUGH_7316],
        &blocks[..THROUGH_7316],
    );
    assert_eq!(
        db.view().unwrap().status().revision,
        extension.revision + 46 + 12_877
    );
    reapply(db, directory, identity, rows, blocks, &extension)
}

fn through_7316(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
) -> Database {
    // The third micro at 7295 is the first zero-value transfer. Its
    // sender pays the fee and advances from nonce 2 to 3. Rolling back
    // by height keeps all five micros, with their client locations.
    assert_eq!(rows[1013]["height"], 7295);
    assert_eq!(rows[1016]["height"], 7295);
    let mut db = db;
    for (target, expected) in [
        (Target::Micro(hash(&rows[1016]["hash"])), (1017, 0, 26)),
        (Target::Height(7295), (1014, 5, 24)),
    ] {
        let (rolled, change) =
            rollback(db, directory, identity, rows, blocks, target, expected, 29);
        db = reapply(rolled, directory, identity, rows, blocks, &change);
    }
    let (db, extension) = rollback(
        db,
        directory,
        identity,
        rows,
        blocks,
        Target::Key(hash(&rows[THROUGH_7278 - 1]["hash"])),
        (THROUGH_7278, 0, 52),
        52,
    );
    let db = through_7278(
        db,
        directory,
        identity,
        &rows[..THROUGH_7278],
        &blocks[..THROUGH_7278],
    );
    assert_eq!(
        db.view().unwrap().status().revision,
        extension.revision + 43 + 12_721
    );
    reapply(db, directory, identity, rows, blocks, &extension)
}

fn through_7278(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
) -> Database {
    let (db, extension) = rollback(
        db,
        directory,
        identity,
        rows,
        blocks,
        Target::Key(hash(&rows[THROUGH_7214 - 1]["hash"])),
        (THROUGH_7214, 0, 2),
        2,
    );
    let db = through_7214(
        db,
        directory,
        identity,
        &rows[..THROUGH_7214],
        &blocks[..THROUGH_7214],
    );
    assert_eq!(
        db.view().unwrap().status().revision,
        extension.revision + 42 + 12_655
    );
    reapply(db, directory, identity, rows, blocks, &extension)
}

fn through_7214(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
) -> Database {
    check_spend_cycle(&db.view().unwrap(), rows, blocks);
    check_transfers(&db.view().unwrap(), rows, blocks);
    // Both 7189 micros remain client-visible, while the later spend at
    // 7201 disappears. The transaction limit must account for all three.
    let (rolled, change) = rollback(
        db,
        directory,
        identity,
        rows,
        blocks,
        Target::Height(7189),
        (891, 2, 1),
        3,
    );
    let db = reapply(rolled, directory, identity, rows, blocks, &change);
    // Key 7182 now has a microblock. Roll back by key hash to remove it
    // before repeating the previous 40 controls from the original boundary.
    let (db, extension) = rollback(
        db,
        directory,
        identity,
        rows,
        blocks,
        Target::Key(hash(&rows[THROUGH_7182 - 1]["hash"])),
        (THROUGH_7182, 0, 5),
        5,
    );
    let db = through_7182(
        db,
        directory,
        identity,
        &rows[..THROUGH_7182],
        &blocks[..THROUGH_7182],
    );
    assert_eq!(
        db.view().unwrap().status().revision,
        extension.revision + 40 + 12_592
    );
    reapply(db, directory, identity, rows, blocks, &extension)
}

fn through_7182(
    mut db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
) -> Database {
    // The second micro at 7152 includes two spends. Its generation has 23
    // micros containing 24 spends, and another 11 spends follow it.
    let key = hash(&rows[817]["hash"]);
    let micro = hash(&rows[819]["hash"]);
    let Block::Micro(selected) = &blocks[819] else {
        panic!()
    };
    assert_eq!(selected.header.common.height, 7152);
    assert_eq!(selected.header.common.previous_key_hash, key.0);
    assert_eq!(selected.transactions.len(), 2);
    for (target, expected) in [
        (Target::Micro(micro), (820, 0, 32)),
        (Target::Height(7152), (818, 23, 11)),
        (Target::Key(key), (818, 0, 35)),
    ] {
        let (rolled, change) =
            rollback(db, directory, identity, rows, blocks, target, expected, 35);
        db = reapply(rolled, directory, identity, rows, blocks, &change);
    }
    // Restore the precise 7150 tip for the historical boundary checks. In
    // particular, the 7147 micro target keeps seven blocks and detaches three.
    let (db, extension) = rollback(
        db,
        directory,
        identity,
        rows,
        blocks,
        Target::Height(7150),
        (THROUGH_7150, 0, 2821),
        2821,
    );
    let db = earlier_cases(
        db,
        directory,
        identity,
        &rows[..THROUGH_7150],
        &blocks[..THROUGH_7150],
    );
    assert_eq!(
        db.view().unwrap().status().revision,
        extension.revision + 36 + 12_350
    );
    reapply(db, directory, identity, rows, blocks, &extension)
}

fn earlier_cases(
    mut db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
) -> Database {
    // Cross ten spend generations, the second create and a later call.
    // Key and micro hash targets scan the entire target height. Height
    // targets keep those micros on disk but detach them from the chain.
    for (key_index, height, micro_index, micro_discard, height_discard, key_discard, retained) in [
        (6, 7019, 7, 40535, 38878, 40884, 7),
        (127, 7077, 135, 34520, 34309, 37312, 9),
        (159, 7096, 162, 33258, 31796, 34305, 39),
        (203, 7101, 209, 29702, 28168, 31796, 38),
        (242, 7102, 247, 26423, 20352, 28168, 155),
        (401, 7106, 408, 17909, 11704, 20352, 154),
        (556, 7107, 558, 11006, 9252, 11704, 39),
        (596, 7108, 598, 8554, 3776, 9252, 114),
        (713, 7111, 721, 1018, 612, 3776, 25),
        (754, 7125, 756, 283, 283, 285, 2),
        (788, 7139, 789, 244, 244, 245, 1),
        (797, 7147, 803, 0, 0, 244, 6),
    ] {
        let key = hash(&rows[key_index]["hash"]);
        let micro = hash(&rows[micro_index]["hash"]);
        let Block::Micro(selected) = &blocks[micro_index] else {
            panic!()
        };
        assert_eq!(selected.header.common.height, height);
        assert_eq!(
            selected.header.common.previous_hash,
            hash(&rows[micro_index - 1]["hash"]).0
        );
        assert_eq!(selected.header.common.previous_key_hash, key.0);
        if matches!(height, 7125 | 7139) {
            let [tx] = selected.transactions.as_slice() else {
                panic!()
            };
            let expected = if height == 7125 {
                ContractCreate
            } else {
                ContractCall
            };
            assert_eq!(tx.transaction().view().kind(), expected);
            assert_eq!(
                tx.hash(),
                hash(&rows[micro_index]["contract_receipts"][0]["transaction_hash"])
            );
        } else if height == 7147 {
            assert_eq!(selected.transactions.len(), 54);
            assert!(
                selected
                    .transactions
                    .iter()
                    .all(|tx| tx.transaction().view().kind() == Spend)
            );
        } else {
            assert_eq!(selected.transactions.len(), 349);
        }
        for (target, expected) in [
            (Target::Micro(micro), (micro_index + 1, 0, micro_discard)),
            (
                Target::Height(height),
                (key_index + 1, retained, height_discard),
            ),
            (Target::Key(key), (key_index + 1, 0, key_discard)),
        ] {
            let (rolled, change) = rollback(
                db,
                directory,
                identity,
                rows,
                blocks,
                target,
                expected,
                key_discard,
            );
            db = reapply(rolled, directory, identity, rows, blocks, &change);
        }
    }
    db
}

#[test]
fn rollback_accepts_exact_empty_and_nonempty_transaction_budgets() {
    let (path, digest) = SEGMENTS[3];
    let fixture = checked_json(path, digest);
    let rows = &fixture["rows"].as_array().unwrap()[..7];
    let blocks: Vec<_> = rows.iter().map(block).collect();
    let seed = seed::Checked::fixture();
    let directory = Temp::new();
    seed.write_new(&directory.0);
    let identity = seed.identity();
    let mut db = Database::open(&directory.0, identity.clone()).unwrap();
    execution::configured(|config| {
        let rules = execution::rules();
        for candidate in &blocks {
            let update =
                ledger::prepare(&db.view().unwrap(), candidate, config, &rules, limits()).unwrap();
            db.commit(update).unwrap();
        }
    });

    // First detach just key 4056, then key 4055 and the two transactions in generation 4054.
    for (end, keep, transactions) in [(7, 6, 0), (6, 4, 2)] {
        (db, _) = rollback(
            db,
            &directory,
            identity,
            &rows[..end],
            &blocks[..end],
            Target::Key(hash(&rows[keep - 1]["hash"])),
            (keep, 0, transactions),
            transactions,
        );
    }
}

pub(super) fn rollback(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
    target: Target,
    (canonical, retained, discarded): (usize, usize, usize),
    transaction_budget: usize,
) -> (Database, repo::Change) {
    assert_eq!(rows.len(), blocks.len());
    let (kept_blocks, suffix_blocks) = blocks.split_at(canonical);
    let (off_chain_blocks, removed_blocks) = suffix_blocks.split_at(retained);
    let (keep, suffix) = rows.split_at(canonical);
    let (off_chain, removed) = suffix.split_at(retained);
    let id = hash(&keep.last().unwrap()["hash"]);
    let removed_transactions: BTreeSet<_> = removed_blocks
        .iter()
        .flat_map(|candidate| match candidate {
            Block::Micro(m) => m
                .transactions
                .iter()
                .map(|tx| tx.hash())
                .collect::<Vec<_>>(),
            Block::Key(_) => vec![],
        })
        .collect();
    assert_eq!(removed_transactions.len(), discarded);

    // The two ancestry walks have separate bounds. The last micro at
    // 7147 keeps six micros and their key while detaching only three keys.
    let kept_depth = keep
        .iter()
        .rev()
        .take_while(|r| r["kind"] == "micro")
        .count()
        + 1;
    let ancestry = suffix.len().max(kept_depth);
    if matches!(target, Target::Micro(_)) && keep.last().unwrap()["height"] == 7147 {
        assert_eq!((suffix.len(), ancestry), (3, 7));
    } else if matches!(target, Target::Micro(_)) && keep.last().unwrap()["height"] == 7348 {
        assert_eq!((suffix.len(), kept_depth, ancestry), (21, 80, 80));
    } else if matches!(target, Target::Micro(_)) && keep.last().unwrap()["height"] == 7355 {
        assert_eq!((suffix.len(), kept_depth, ancestry), (8, 80, 80));
    } else if matches!(target, Target::Micro(_)) && keep.last().unwrap()["height"] == 7832 {
        // The last of 80 micros keeps its entire generation. Only the following key is removed.
        assert_eq!((suffix.len(), kept_depth, ancestry), (1, 81, 81));
    } else if matches!(target, Target::Micro(_)) && keep.last().unwrap()["height"] == 7903 {
        // The 173rd micro needs its key as well as the preceding 172 micros.
        assert_eq!((suffix.len(), kept_depth, ancestry), (102, 174, 174));
    } else if matches!(target, Target::Micro(_)) && keep.last().unwrap()["height"] == 9289 {
        // The 245th microblock keeps the key and 245 micros. Only the last
        // microblock and the next key need to be detached.
        assert_eq!((suffix.len(), kept_depth, ancestry), (2, 246, 246));
    } else if matches!(target, Target::Micro(_)) && keep.last().unwrap()["height"] == 12658 {
        // The two adjacent cuts retain 256 or 257 micros and the key.
        // Both predecessor walks exceed the detached suffix.
        assert!(matches!(
            (suffix.len(), kept_depth, ancestry),
            (44, 257, 257) | (43, 258, 258)
        ));
    } else if let Target::Micro(_) = target
        && keep.last().unwrap()["height"].as_u64().unwrap() >= 13117
    {
        // Derive the retained walk independently from the micro's
        // previous-key link. In generation 13125 the final micro keeps
        // 281 blocks even though only its successor key is removed.
        let leader = kept_blocks
            .last()
            .unwrap()
            .header()
            .common()
            .previous_key_hash;
        let key = keep
            .iter()
            .rposition(|row| row["kind"] == "key" && hash(&row["hash"]).0 == leader)
            .unwrap();
        let depth = keep.len() - key;
        assert_eq!(kept_depth, depth);
        assert_eq!(ancestry, depth.max(suffix.len()));
    } else {
        assert_eq!(ancestry, suffix.len());
    }
    let (old, cursor) = db.event_snapshot().unwrap();
    let reader = db.events();
    let original = old.status();
    let check_short = |short| {
        assert!(matches!(
            db.rollback(target, short),
            Err(Failure::Repository(Error::ResourceLimit))
        ));
        assert_eq!(db.view().unwrap().status(), original);
        assert_eq!(reader.cursor(), cursor);
        assert!(reader.after(&cursor, 1).unwrap().records.is_empty());
    };
    check_short(repo::rollback::Limits {
        ancestry: ancestry - 1,
        ..Default::default()
    });
    // A transaction-free suffix can have an exact budget of zero.
    if let Some(transactions) = transaction_budget.checked_sub(1) {
        check_short(repo::rollback::Limits {
            transactions,
            ..Default::default()
        });
    }
    let outcome = db
        .rollback(
            target,
            repo::rollback::Limits {
                ancestry,
                transactions: transaction_budget,
                ..Default::default()
            },
        )
        .unwrap();
    let change = outcome.change();
    assert_eq!(change.inserted, None);
    assert!(change.confirm.is_empty());
    let batch = reader.after(&cursor, 1).unwrap();
    assert_eq!(batch.records.len(), 1);
    assert_eq!(batch.cursor.revision(), change.revision);
    let event = &batch.records[0];
    assert_eq!(event.change(), change);
    assert_eq!(event.context().origin, Origin::Rollback);
    assert!(event.body().is_none());
    assert_eq!(
        event.effects().collect::<Vec<_>>(),
        [Effect::Reverted(change)]
    );
    assert_eq!(change.old_tip, original.tip);
    assert_eq!(change.new_tip, id);
    assert_eq!(change.ancestor, Some(id));
    assert_eq!(change.revision, original.revision + 1);
    assert!(change.attached.is_empty() && change.requeue.is_empty());
    let detached: Vec<_> = suffix.iter().rev().map(|row| hash(&row["hash"])).collect();
    assert_eq!(change.detached, detached);
    assert_eq!(
        change.removed,
        BTreeSet::from_iter(removed.iter().map(|row| hash(&row["hash"])))
            .into_iter()
            .collect::<Vec<_>>()
    );
    assert_eq!(
        change.discarded,
        removed_transactions.iter().copied().collect::<Vec<_>>()
    );
    for (row, expected) in suffix.iter().zip(suffix_blocks) {
        check_stored(&old, row, expected);
    }
    let rolled = db.view().unwrap().status();
    assert_eq!(rolled.tip, Some(id));
    assert_eq!(rolled.revision, change.revision);
    assert!(old.event(change.revision).unwrap().is_none());
    drop(old);
    drop(db);
    assert!(reader.info().closed);

    let db = Database::open(&directory.0, identity.clone()).unwrap();
    {
        let view = db.view().unwrap();
        assert_eq!(view.status(), rolled);
        assert_eq!(view.event(rolled.revision).unwrap().as_ref(), Some(change));
        assert!(matches!(
            db.events().after(&batch.cursor, 1),
            Err(crate::events::Error::WrongSource)
        ));
        assert_eq!(db.events().info().status, rolled);
        let key = keep.iter().rev().find(|r| r["kind"] == "key").unwrap();
        assert_eq!(view.chain_ends(2).unwrap(), [hash(&key["hash"])]);
        view.verify_tip().unwrap();
        for (row, expected) in keep.iter().zip(kept_blocks) {
            check_stored(&view, row, expected);
        }
        let tip_height = rows.last().unwrap()["height"].as_u64().unwrap();
        for h in key["height"].as_u64().unwrap() + 1..=tip_height {
            assert_eq!(view.canonical_key(h).unwrap(), None);
        }
        if key["height"] == 7125 {
            let created = &rows[756];
            let receipt = &created["contract_receipts"][0];
            let contract = hash(&receipt["contract"]["pubkey"]).0;
            let call = hash(&receipt["id"]).0;
            let selected = matches!(target, Target::Micro(_));
            let state = view.trees(id, Default::default()).unwrap();
            assert_eq!(
                state
                    .contracts
                    .lookup(contract, Default::default())
                    .unwrap()
                    .is_some(),
                selected
            );
            assert_eq!(
                state.calls.lookup(&contract, call).unwrap().is_some(),
                selected
            );
            // A height rollback can still open the detached constructor
            // state. A key rollback removes its block and state record.
            if matches!(target, Target::Height(_)) {
                let held = view
                    .trees(hash(&created["hash"]), Default::default())
                    .unwrap();
                let init = held.calls.lookup(&contract, call).unwrap().unwrap();
                assert_eq!(init.serialize().unwrap(), bytes(&receipt["encoded"]));
            }
        }
        if key["height"] == 7139 {
            check_call_state(&view, rows, keep.last().unwrap());
            if matches!(target, Target::Height(_)) {
                check_call_state(&view, rows, &rows[789]);
            }
        }
        // Height rollback keeps the client-visible location from the
        // original database without counting a detached block as canonical.
        for (row, candidate) in off_chain.iter().zip(off_chain_blocks) {
            let h = hash(&row["hash"]);
            assert!(!view.is_canonical(h).unwrap());
            assert_eq!(view.require_record(h).unwrap().roots, roots(row));
            assert_eq!(
                view.require_block(h).unwrap().encode().unwrap(),
                bytes(&row["block"])
            );
            let Block::Micro(m) = candidate else { panic!() };
            for tx in &m.transactions {
                assert!(view.location(tx.hash()).unwrap().is_none());
                assert_eq!(view.client_location(tx.hash()).unwrap(), Some(h));
                assert_eq!(
                    view.transaction(tx.hash()).unwrap().unwrap().encode(),
                    tx.encode()
                );
            }
        }
        for row in removed {
            let hash = hash(&row["hash"]);
            assert!(view.block(hash).unwrap().is_none());
            assert!(view.record(hash).unwrap().is_none());
        }
        for tx in removed_transactions {
            assert!(view.location(tx).unwrap().is_none());
            assert!(view.client_location(tx).unwrap().is_none());
            assert!(view.transaction(tx).unwrap().is_none());
        }
    }
    continuation::verify_history(&db, 0);
    (db, change.clone())
}

fn reapply(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
    change: &repo::Change,
) -> Database {
    let db = restore(db, directory, identity, rows, blocks, change);
    let view = db.view().unwrap();
    let checked = rows
        .iter()
        .zip(blocks)
        .map(|(row, expected)| check_stored(&view, row, expected).accounts)
        .collect();
    check_accounts(&view, rows, checked);
    drop(view);
    db
}

pub(super) fn restore(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
    change: &repo::Change,
) -> Database {
    let rolled = db.view().unwrap().status();
    assert_eq!(rolled.tip, Some(change.new_tip));
    let canonical = rows.len() - change.detached.len();
    let first_removed = rows.len() - change.removed.len();
    let off_chain = &rows[canonical..first_removed];
    let removed = &rows[first_removed..];
    let removed_blocks = &blocks[first_removed..];
    execution::configured(|config| {
        let rules = execution::rules();
        let mut expected = off_chain
            .iter()
            .map(|row| hash(&row["hash"]))
            .collect::<Vec<_>>();
        for (row, candidate) in removed.iter().zip(removed_blocks) {
            let update =
                ledger::prepare(&db.view().unwrap(), candidate, config, &rules, limits()).unwrap();
            let committed = db.commit(update).unwrap();
            let change = committed.change();
            expected.push(hash(&row["hash"]));
            assert_eq!(change.attached, expected);
            let view = db.view().unwrap();
            let mut confirmed = Vec::new();
            for &h in expected.iter().rev() {
                if let Block::Micro(m) = view.require_block(h).unwrap() {
                    confirmed.extend(m.transactions.iter().map(|tx| (tx.hash(), h)));
                }
            }
            assert_eq!(change.confirm, confirmed);
            expected.clear();
            assert!(change.detached.is_empty());
            check_stored(&db.view().unwrap(), row, candidate);
        }
    });
    drop(db);

    let db = Database::open(&directory.0, identity.clone()).unwrap();
    let view = db.view().unwrap();
    assert_eq!(
        view.status().revision,
        rolled.revision + removed.len() as u64
    );
    assert_eq!(view.status().tip, change.old_tip);
    assert_eq!(view.event(change.revision).unwrap().as_ref(), Some(change));
    assert_eq!(db.events().info().status, view.status());
    assert_eq!(view.chain_ends(2).unwrap(), [change.old_tip.unwrap()]);
    view.verify_tip().unwrap();
    // Canonical lookup takes precedence. Check the retained index itself
    // after reopening, only for transactions reattached from kept blocks.
    for block in &blocks[canonical..first_removed] {
        let Block::Micro(m) = block else { panic!() };
        for tx in &m.transactions {
            let key = repo::key(repo::RETAINED_LOCATIONS, tx.hash().0);
            assert!(view.source().get(&key).unwrap().is_none());
        }
    }
    continuation::verify_history(&db, 0);
    drop(view);
    db
}
