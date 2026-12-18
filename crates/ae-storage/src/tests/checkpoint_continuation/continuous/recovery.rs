use super::*;
use ae_chain::publication::{Effect, Origin};
use repo::rollback::{Failure, Target};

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
    assert_eq!((rows.len(), changes, touched.len()), (768, 2554, 42));
    assert_eq!(accounts.len(), 1923);
    // The same Roma owner creates three distinct contracts. Only the
    // second constructor follows another micro in its generation.
    check_creation(view, rows, 56, 7048, 1, 193, 0);
    check_creation(view, rows, 756, 7125, 2, 1383, 17_000);
    check_creation(view, rows, 764, 7132, 3, 1383, 0);
    assert_eq!(view.status().tip, Some(parent));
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
    for (row, pruned) in [(next, true), (created, false), (rows.last().unwrap(), true)] {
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

pub(super) fn rollback_and_reapply(
    mut db: Database,
    directory: &Temp,
    identity: Identity,
    rows: &[J],
) {
    // Only the expected fixture is shared. Each database view still
    // decodes and compares the blocks and transactions it reads.
    let blocks: Vec<_> = rows.iter().map(block).collect();
    // Cross nine dense spend generations and the second create at 7125.
    // Key and micro hash targets scan the entire target height. Height
    // targets keep those micros on disk but detach them from the chain.
    for (key_index, height, micro_index, micro_discard, height_discard, key_discard, retained) in [
        (6, 7019, 7, 40254, 38597, 40603, 7),
        (127, 7077, 135, 34239, 34028, 37031, 9),
        (159, 7096, 162, 32977, 31515, 34024, 39),
        (203, 7101, 209, 29421, 27887, 31515, 38),
        (242, 7102, 247, 26142, 20071, 27887, 155),
        (401, 7106, 408, 17628, 11423, 20071, 154),
        (556, 7107, 558, 10725, 8971, 11423, 39),
        (596, 7108, 598, 8273, 3495, 8971, 114),
        (713, 7111, 721, 737, 331, 3495, 25),
        (754, 7125, 756, 2, 2, 4, 2),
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
        if height == 7125 {
            let [tx] = selected.transactions.as_slice() else {
                panic!()
            };
            assert_eq!(tx.transaction().view().kind(), ContractCreate);
            assert_eq!(
                tx.hash(),
                hash(&rows[micro_index]["contract_receipts"][0]["transaction_hash"])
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
            db = round_trip(
                db,
                directory,
                &identity,
                rows,
                &blocks,
                target,
                expected,
                key_discard,
            );
        }
    }
}

fn round_trip(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    rows: &[J],
    blocks: &[Block],
    target: Target,
    (canonical, retained, discarded): (usize, usize, usize),
    transaction_budget: usize,
) -> Database {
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

    let (old, cursor) = db.event_snapshot().unwrap();
    let reader = db.events();
    let original = old.status();
    for short in [
        repo::rollback::Limits {
            ancestry: suffix.len() - 1,
            ..Default::default()
        },
        repo::rollback::Limits {
            transactions: transaction_budget - 1,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            db.rollback(target, short),
            Err(Failure::Repository(Error::ResourceLimit))
        ));
        assert_eq!(db.view().unwrap().status(), original);
        assert_eq!(reader.cursor(), cursor);
        assert!(reader.after(&cursor, 1).unwrap().records.is_empty());
    }
    let outcome = db
        .rollback(
            target,
            repo::rollback::Limits {
                ancestry: suffix.len(),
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
        for h in key["height"].as_u64().unwrap() + 1..=7134 {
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
        // The original height rollback leaves location rows pointing at
        // detached micros. Rust keeps the signed bytes and clears the
        // canonical locations until the branch is selected again.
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
            assert!(view.transaction(tx).unwrap().is_none());
        }
    }
    continuation::verify_history(&db, 0);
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
    assert_eq!(view.status().tip, original.tip);
    assert_eq!(view.event(rolled.revision).unwrap().as_ref(), Some(change));
    assert_eq!(db.events().info().status, view.status());
    assert_eq!(view.chain_ends(2).unwrap(), [original.tip.unwrap()]);
    view.verify_tip().unwrap();
    continuation::verify_history(&db, 0);
    let checked = rows
        .iter()
        .zip(blocks)
        .map(|(row, expected)| check_stored(&view, row, expected).accounts)
        .collect();
    check_accounts(&view, rows, checked);
    drop(view);
    db
}
