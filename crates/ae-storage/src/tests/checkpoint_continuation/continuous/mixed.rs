use super::*;
use ae_types::{AccountPublicKey, IdTag};
use num_bigint::BigInt;
use repo::rollback::Target;

mod contracts;

const CHUNK: (&str, &str) = (
    "tests/fixtures/mainnet_checkpoint_7662.json",
    "cac8b38117e34e85719f0feb0d8db11b139c51d6d93825557c46f213cde9b0e8",
);

pub(super) fn ledger() -> (Vec<J>, Vec<Block>) {
    let mut rows = vec![spend_windows::last_key()];
    rows.append(
        checked_json(CHUNK.0, CHUNK.1)["rows"]
            .as_array_mut()
            .unwrap(),
    );
    assert_eq!(rows.len(), 250);
    assert_eq!(rows[0]["height"], 7534);
    assert_eq!(rows[249]["height"], 7662);
    assert_eq!(rows[249]["kind"], "key");
    assert_eq!(rows[249]["cumulative_work"], "15781032728455519");
    let blocks = rows.iter().map(block).collect();
    (rows, blocks)
}

type State<'a> = Trees<TreeStore<'a>, TreeStore<'a>>;

struct Totals {
    spends: usize,
    amounts: Unsigned,
    payments: Vec<(u64, u64, bool, Unsigned, Unsigned)>,
    receipts: Vec<(u64, u64, u64)>,
    fees: Unsigned,
    gas: Unsigned,
    reserved: BigInt,
    calls: BTreeMap<Vec<u8>, Vec<u8>>,
}

fn micro(
    view: &repo::View<Snapshot<'_>>,
    row: &J,
    m: &ae_chain::block::MicroBlock,
    before: &State<'_>,
    after: &State<'_>,
    totals: &mut Totals,
) -> (Unsigned, Unsigned) {
    let height = m.header.common.height;
    let id = hash(&row["hash"]);
    let mut fees = Unsigned::from(0u64);
    let mut gas = Unsigned::from(0u64);
    let mut receipts = row["contract_receipts"].as_array().into_iter().flatten();
    let mut expected = BTreeMap::new();
    let initial = |key| {
        before
            .accounts
            .lookup(key)
            .unwrap()
            .map_or((Unsigned::from(0u64), Unsigned::from(0u64)), |a| {
                (a.balance().clone(), a.nonce().clone())
            })
    };
    let mut reserved = BigInt::default();
    for signed in &m.transactions {
        let tx = signed.transaction().view();
        let wire = ae_tx::WireTransaction::decode(&tx.encode()).unwrap();
        assert_eq!((wire.kind(), wire.version()), (tx.kind(), 1));
        assert!(tx.layers().is_empty());
        assert_eq!(view.client_location(signed.hash()).unwrap(), Some(id));
        let src = tx.leaf().origin().unwrap();
        let nonce = tx.leaf().nonce();
        let fee = tx.fee();
        fees = fees.add(fee);
        let mut debit = fee.clone();
        let (dst, amount, base) = match tx.leaf() {
            ae_tx::TransactionLeaf::Spend(p) => {
                assert_eq!(p.recipient().tag, IdTag::Account);
                let recipient = AccountPublicKey(p.recipient().value);
                if p.amount() == &0u64.into() || recipient == src {
                    totals.payments.push((
                        height,
                        nonce.to_u64().unwrap(),
                        src == recipient,
                        p.amount().clone(),
                        fee.clone(),
                    ));
                    assert_eq!(p.ttl(), &10_000u64.into());
                    assert_eq!(m.transactions.len(), 1);
                    if recipient != src {
                        assert_eq!(
                            before.accounts.lookup(recipient).unwrap(),
                            after.accounts.lookup(recipient).unwrap()
                        );
                    }
                }
                totals.spends += 1;
                totals.amounts = totals.amounts.add(p.amount());
                (recipient, p.amount(), 15_000)
            }
            ae_tx::TransactionLeaf::Contract(t) => {
                let receipt = receipts.next().unwrap();
                assert_eq!(hash(&receipt["transaction_hash"]), signed.hash());
                let (key, used) = contracts::receipt(view, id, t, receipt, after);
                totals
                    .receipts
                    .push((height, nonce.to_u64().unwrap(), used));
                let cost = t.gas_price().mul_u64(used);
                gas = gas.add(&cost);
                debit = debit.add(&cost);
                let raw_key = [key.as_slice(), bytes(&receipt["id"]).as_slice()].concat();
                assert!(
                    totals
                        .calls
                        .insert(raw_key, bytes(&receipt["encoded"]))
                        .is_none()
                );
                let base = match t.operation() {
                    ae_tx::ContractOperation::Create { deposit, .. } => {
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
                        debit = debit.add(deposit);
                        75_000
                    }
                    ae_tx::ContractOperation::Call { .. } => 450_000,
                };
                assert_eq!(t.gas(), &1_579_000u64.into());
                (AccountPublicKey(key), t.amount(), base + 1_579_000)
            }
            kind => panic!("unexpected Roma transaction {kind:?}"),
        };
        let limit: BigInt = BigInt::from(base) + BigInt::from(tx.leaf().wire_size()) * 20;
        assert_eq!(
            tx.gas_limit(&height.into(), ae_protocol::Protocol::Roma),
            limit
        );
        reserved += limit;
        let (balance, sequence) = expected.entry(src).or_insert_with(|| initial(src));
        *sequence = sequence.add(&1u64.into());
        assert_eq!(&*sequence, nonce);
        *balance = balance.checked_sub(&debit.add(amount)).unwrap();
        let (balance, outgoing) = expected.entry(dst).or_insert_with(|| initial(dst));
        *balance = balance.add(amount);
        // At nonce 30 the second contract sends back its entire balance.
        if height == 7622 && tx.kind() == ContractCall && nonce == &30u64.into() {
            assert_eq!(&*balance, &1_339u64.into());
            assert_eq!(&*outgoing, &0u64.into());
            *outgoing = 1u64.into();
            *balance = 0u64.into();
            let sender = expected.get_mut(&src).unwrap();
            sender.0 = sender.0.add(&1_339u64.into());
        }
    }
    assert!(receipts.next().is_none());
    assert!(reserved <= BigInt::from(6_000_000));
    let stats = ae_chain::gas_prices::Stats::transactions(
        &m.transactions,
        &height.into(),
        ae_protocol::Protocol::Roma,
        after,
        &6_000_000.into(),
        Default::default(),
        || Ok(()),
    )
    .unwrap();
    assert_eq!(stats.used, reserved);
    if height == 7622 && m.transactions.len() == 4 {
        assert_eq!(reserved, BigInt::from(5_878_840));
    }
    totals.reserved += reserved;
    for (key, (balance, nonce)) in expected {
        let current = after.accounts.lookup(key).unwrap().unwrap();
        assert_eq!(current.balance(), &balance);
        assert_eq!(current.nonce(), &nonce);
    }
    totals.fees = totals.fees.add(&fees);
    totals.gas = totals.gas.add(&gas);
    (fees, gas)
}

fn verify(view: &repo::View<Snapshot<'_>>, rows: &[J], blocks: &[Block]) {
    view.verify_tip().unwrap();
    assert_eq!(view.status().tip, Some(hash(&rows[249]["hash"])));
    let mut previous = check_stored(view, &rows[0], &blocks[0]);
    let mut balances = BTreeMap::from_iter(continuation::entries(previous.accounts.tree()));
    assert_eq!(balances.len(), 2186);
    let mut totals = Totals {
        spends: 0,
        amounts: 0u64.into(),
        payments: Vec::new(),
        receipts: Vec::new(),
        fees: 0u64.into(),
        gas: 0u64.into(),
        reserved: BigInt::default(),
        calls: BTreeMap::new(),
    };
    let mut changes = 0;
    let mut touched = BTreeSet::new();
    let mut digest =
        hex::decode("b6dfe341a7f155b74eb7d9b090e2f881c53cc82e738828a5eee3ac366302f2fd").unwrap();
    let mut seen = BTreeSet::new();
    let mut visits = [0usize; 8];
    let mut fees = Unsigned::from(0u64);
    let mut gas = Unsigned::from(0u64);
    let mut micros = 0;
    for (index, (row, candidate)) in rows.iter().zip(blocks).enumerate().skip(1) {
        let state = check_stored(view, row, candidate);
        match candidate {
            Block::Micro(m) => {
                micros += 1;
                let (fee, cost) = micro(view, row, m, &previous, &state, &mut totals);
                fees = fees.add(&fee);
                gas = gas.add(&cost);
                assert_eq!(number(&row["fees"]), fees);
            }
            Block::Key(key) => {
                // Actual call gas settles at the next key. Receipt lookup is
                // still possible at earlier micros after their calls are pruned.
                let expected: u64 = match key.common.height {
                    7600 => 6537,
                    7623 => 28914,
                    7661 => 1335,
                    _ => 0,
                };
                assert_eq!(gas, Unsigned::from(expected));
                assert_eq!(number(&row["fees"]), fees.add(&gas));
                totals.calls.clear();
                gas = 0u64.into();
                fees = 0u64.into();
            }
        }
        assert!(
            totals
                .calls
                .iter()
                .eq(continuation::entries(state.calls.tree())
                    .iter()
                    .map(|(k, v)| (k, v)))
        );
        for delta in row["accounts"].as_array().unwrap() {
            let key = &delta["key"];
            touched.insert(bytes(key));
            continuation::account(&previous.accounts, key, &delta["before"]);
            continuation::account(&state.accounts, key, &delta["after_state"]);
        }
        changes += continuation::advance_accounts(&mut balances, row);
        for (i, tree) in [
            state.accounts.tree(),
            state.calls.tree(),
            state.channels.tree(),
            state.contracts.tree(),
            state.names.tree(),
            state.oracles.tree(),
            state.names.cache(),
            state.oracles.cache(),
        ]
        .into_iter()
        .enumerate()
        {
            let root = &row["roots"][i];
            if !matches!(i, 0 | 1 | 3) {
                assert_eq!(*root, rows[0]["roots"][i]);
                continue;
            }
            if root == "" || root == &rows[0]["roots"][i] || !seen.insert((i, hash(root))) {
                assert_ne!(i, 0, "reused account root at row {index}");
                continue;
            }
            let entries = continuation::entries(tree);
            if i == 0 {
                assert!(balances.iter().eq(entries.iter().map(|(k, v)| (k, v))));
            }
            visits[i] += entries.len();
            digest.push(u8::try_from(i).unwrap());
            digest.extend_from_slice(&hash(root).0);
            for (key, value) in entries {
                for field in [key, value] {
                    digest.extend_from_slice(&u32::try_from(field.len()).unwrap().to_be_bytes());
                    digest.extend_from_slice(&field);
                }
            }
            digest = ae_crypto::blake2b_256(&digest).0.to_vec();
        }
        previous = state;
    }
    assert_eq!((micros, totals.spends), (121, 127));
    assert_eq!(
        totals.amounts,
        Unsigned::from_decimal("52702109000100202000002").unwrap()
    );
    assert_eq!(totals.fees, 13_240_000_023_073_640u64.into());
    assert_eq!(totals.gas, 36_786u64.into());
    assert_eq!(totals.reserved, BigInt::from(28_091_820));
    assert_eq!(
        totals.payments,
        [
            (7566, 6, true, 0u64.into(), 17_870u64.into()),
            (7572, 2, false, 0u64.into(), 18_080u64.into()),
            (
                7599,
                1,
                true,
                1_000_000_000_000_000_000u64.into(),
                210_000_000_000_000u64.into()
            )
        ]
    );
    assert_eq!(
        totals.receipts,
        [
            (7599, 20, 1094),
            (7599, 21, 1283),
            (7599, 22, 853),
            (7599, 23, 865),
            (7599, 24, 1221),
            (7599, 25, 1221),
            (7622, 26, 865),
            (7622, 27, 865),
            (7622, 28, 1212),
            (7622, 29, 1374),
            (7622, 30, 23185),
            (7622, 31, 1413),
            (7660, 5, 1335)
        ]
    );
    assert_eq!((changes, touched.len(), balances.len()), (417, 117, 2204));
    assert_eq!(seen.len(), 260);
    assert_eq!(visits, [546_466, 29, 0, 132, 0, 0, 0, 0]);
    assert_eq!(
        hex::encode(digest),
        "04017b33a6d889457585603c634d21fae6bf93011af8a37eebb915496d771220"
    );
    recovery::check_rewards(
        view,
        &rows[1..],
        128,
        totals.fees.add(&totals.gas),
        Unsigned::from_decimal("185042460000017336348").unwrap(),
    );
}

// Restore both constructor generations, the transfer inside the second
// contract and the final call to the older contract. A height rollback keeps
// detached micros readable while removing their canonical locations.
fn rollback_cases(
    mut db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
) -> Database {
    for (target, split, budget) in [
        (Target::Micro(hash(&rows[138]["hash"])), (139, 0, 61), 64),
        (Target::Micro(hash(&rows[171]["hash"])), (172, 0, 43), 50),
        (Target::Height(7622), (170, 10, 35), 50),
        (Target::Micro(hash(&rows[245]["hash"])), (246, 0, 2), 4),
        (Target::Key(hash(&rows[0]["hash"])), (1, 0, 140), 140),
    ] {
        let (rolled, change) =
            recovery::rollback(db, directory, identity, rows, blocks, target, split, budget);
        {
            let view = rolled.view().unwrap();
            let state = view.trees(change.new_tip, Default::default()).unwrap();
            let first = &rows[138]["contract_receipts"][0];
            let second = &rows[170]["contract_receipts"][2];
            for (created, cutoff) in [(first, 138), (second, 170)] {
                let key = hash(&created["contract"]["pubkey"]).0;
                assert_eq!(
                    state
                        .contracts
                        .lookup(key, Default::default())
                        .unwrap()
                        .is_some(),
                    split.0 > cutoff
                );
                assert_eq!(
                    state
                        .accounts
                        .lookup(AccountPublicKey(key))
                        .unwrap()
                        .is_some(),
                    split.0 > cutoff
                );
            }
            if split.1 != 0 {
                let held = view
                    .trees(hash(&rows[171]["hash"]), Default::default())
                    .unwrap();
                let contract = hash(&second["contract"]["pubkey"]).0;
                let account = held
                    .accounts
                    .lookup(AccountPublicKey(contract))
                    .unwrap()
                    .unwrap();
                assert_eq!(account.balance(), &0u64.into());
                assert_eq!(account.nonce(), &1u64.into());
                let init = held
                    .calls
                    .lookup(&contract, hash(&second["id"]).0)
                    .unwrap()
                    .unwrap();
                assert_eq!(init.serialize().unwrap(), bytes(&second["encoded"]));
            }
            let expected = &rows[split.0 - 1];
            assert_eq!(change.new_tip, hash(&expected["hash"]));
            if let Some(receipts) = expected["contract_receipts"].as_array() {
                for receipt in receipts {
                    let contract = hash(&receipt["contract"]["pubkey"]).0;
                    let call = state
                        .calls
                        .lookup(&contract, hash(&receipt["id"]).0)
                        .unwrap()
                        .unwrap();
                    assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
                }
            } else {
                assert!(continuation::entries(state.calls.tree()).is_empty());
            }
        }
        db = recovery::restore(rolled, directory, identity, rows, blocks, &change);
        verify(&db.view().unwrap(), rows, blocks);
    }
    db
}

pub(super) fn extend(
    mut db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let (rows, blocks) = ledger();
    let start = db.view().unwrap().status();
    assert_eq!(start.tip, Some(hash(&rows[0]["hash"])));
    execution::configured(|config| {
        for (row, candidate) in rows.iter().zip(&blocks).skip(1) {
            anchored::insert(&db, config, row, candidate);
            continuation::verify_history(&db, if anchor { 6742 } else { 0 });
        }
    });
    let status = db.view().unwrap().status();
    assert_eq!(status.revision, start.revision + 249);
    drop(db);
    db = Database::open(&directory.0, identity.clone()).unwrap();
    {
        let view = db.view().unwrap();
        assert_eq!(view.status(), status);
        verify(&view, &rows, &blocks);
        mixed_prefixes::check(&view, &blocks[1..]);
    }
    db = rollback_cases(db, directory, identity, &rows, &blocks);
    assert_eq!(db.view().unwrap().status().revision, start.revision + 766);
    db
}

pub(super) fn check_reopened(db: &Database, anchor: bool) {
    let (mut rows, blocks) = ledger();
    let view = db.view().unwrap();
    assert_eq!(view.status().revision, if anchor { 5464 } else { 29_208 });
    verify(&view, &rows, &blocks);
    drop(view);
    rows.remove(0);
    spend_windows::check_extended(db, rows, anchor);
}
