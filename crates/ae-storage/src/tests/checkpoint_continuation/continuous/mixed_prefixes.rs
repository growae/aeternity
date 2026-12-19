use super::*;
use ae_chain::dry_run::Selector;
use ae_execution::{
    Context,
    transactions::{self, batch},
};
use ae_state::calls::ReturnType;
use ae_tx::{ContractOperation, ContractTransaction, TransactionLeaf};
use ae_types::AccountPublicKey;
use num_bigint::BigInt;

type State<'db> = Trees<TreeStore<'db>, TreeStore<'db>>;

fn field(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(&u32::try_from(value.len()).unwrap().to_be_bytes());
    out.extend_from_slice(value);
}

fn state(out: &mut Vec<u8>, trees: &State<'_>) {
    let roots = trees.roots();
    for root in [
        roots.accounts,
        roots.calls,
        roots.channels,
        roots.contracts,
        roots.names,
        roots.oracles,
        trees.names.cache().root_hash(),
        trees.oracles.cache().root_hash(),
    ] {
        field(out, root.as_ref().map_or(&[][..], AsRef::as_ref));
    }
    out.extend_from_slice(roots.hash().as_ref());
}

fn accounts<'db>(
    out: &mut Vec<u8>,
    before: &State<'db>,
    after: &State<'db>,
    keys: [AccountPublicKey; 2],
) {
    for key in keys {
        out.extend_from_slice(key.as_bytes());
        for trees in [before, after] {
            match trees.accounts.lookup(key).unwrap() {
                Some(a) => field(out, &a.serialize().unwrap()),
                None => field(out, &[]),
            }
        }
    }
}

fn contract<'db>(
    out: &mut Vec<u8>,
    before: &State<'db>,
    after: &State<'db>,
    end: &State<'db>,
    tx: &ContractTransaction,
    receipt: &transactions::Receipt,
) -> u64 {
    let call = receipt.call.as_ref().unwrap();
    let key = call.contract;
    let address = AccountPublicKey(key);
    let nonce = tx.nonce().to_u64().unwrap();
    assert_eq!(call.nonce, *tx.nonce());
    assert_eq!(call.caller, tx.actor());
    assert_eq!(call.height, receipt.context.height.into());
    assert_eq!(call.return_type, ReturnType::Ok);
    assert!(call.log.is_empty());
    assert_eq!(call.gas_price, *tx.gas_price());
    assert!(call.gas_used <= *tx.gas());
    assert_eq!(receipt.gas, tx.used_gas(&call.gas_used));
    let cost = call.gas_price.to_u64().unwrap() * call.gas_used.to_u64().unwrap();
    assert!(before.calls.lookup(&key, call.id).unwrap().is_none());
    for trees in [after, end] {
        assert_eq!(
            trees.calls.lookup(&key, call.id).unwrap().as_ref(),
            Some(call)
        );
    }

    let (loaded, code) = after
        .contracts
        .lookup_with_code(key, Default::default())
        .unwrap()
        .unwrap();
    let version = loaded.contract.version;
    assert_eq!((version.vm, version.abi), (1, 1));
    let deposit = match tx.operation() {
        ContractOperation::Create { deposit, .. } => {
            assert!(!before.contracts.is_contract(key).unwrap());
            assert_eq!(loaded.contract.owner, tx.signer());
            assert_eq!(loaded.contract.deposit, *deposit);
            assert_eq!(deposit, &4.into());
            assert!(call.return_value.is_empty());
            deposit.to_u64().unwrap()
        }
        ContractOperation::Call { contract, .. } => {
            assert_eq!(contract.value, key);
            assert_eq!(
                before.contracts.record(key).unwrap().as_ref(),
                Some(&loaded.contract)
            );
            0
        }
    };

    // Nonce 30 sends the entire credited balance back to the caller.
    let mut refund = 0u64;
    if nonce == 30 {
        let prior = before.accounts.lookup(address).unwrap().unwrap();
        let next = after.accounts.lookup(address).unwrap().unwrap();
        assert_eq!(prior.balance(), &1338.into());
        assert_eq!(prior.nonce(), &0.into());
        assert_eq!(next.balance(), &0.into());
        assert_eq!(next.nonce(), &1.into());
        assert_eq!(tx.amount(), &1.into());
        refund = 1339;
    }
    let caller = before.accounts.lookup(tx.signer()).unwrap().unwrap();
    let paid = after.accounts.lookup(tx.signer()).unwrap().unwrap();
    assert_eq!(paid.nonce(), tx.nonce());
    assert_eq!(
        paid.balance()
            .add(tx.fee())
            .add(tx.amount())
            .add(&(cost + deposit).into()),
        caller.balance().add(&refund.into())
    );

    // Deployment 20 and call 21 share a block. The receipt survives unchanged,
    // but the store after creation differs from the one at the end of the block.
    let store = loaded.store.unwrap().contents().unwrap();
    let final_store = end
        .contracts
        .lookup(key, Default::default())
        .unwrap()
        .unwrap()
        .store
        .unwrap()
        .contents()
        .unwrap();
    assert_eq!(store != final_store, nonce == 20);
    accounts(out, before, after, [tx.signer(), address]);
    out.extend_from_slice(&call.id);
    field(out, &call.serialize().unwrap());
    field(out, &loaded.contract.serialize().unwrap());
    field(out, &code);
    out.extend_from_slice(&u32::try_from(store.len()).unwrap().to_be_bytes());
    for (k, v) in store {
        field(out, &k);
        field(out, &v);
    }
    cost
}

// Each native digest binds a real parent, block, prefix length, last signed
// transaction, running fees, both account images and all eight roots on each
// side. Contract rows also bind the immediate call, code, record and full store.
pub(super) fn check(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let expected = checked_json(
        "tests/fixtures/mainnet_mixed_prefixes_7662.json",
        "c01d878f2307a0646540fc34ad3e8d110f0c5e37ad3baa3de3e68e4e526ffee4",
    );
    let mut rows = expected.as_array().unwrap().iter();
    let mut counts = (0, 0, 0);
    let mut kinds = Vec::new();
    let mut unusual = Vec::new();
    let mut mixed = Vec::new();
    let mut gas_at_key = Vec::new();
    let mut total_fees = 0u64;
    let mut wide = 0;
    assert_eq!(blocks.len(), 249);
    execution::configured(|template| {
        let snapshot = repo::execution::snapshot(
            view.clone(),
            view.identity(),
            template.network,
            repo::execution::Config {
                aevm: template.aevm.cloned(),
                ..Default::default()
            },
        )
        .unwrap();
        let mut fees = 0u64;
        let mut pending = 0u64;
        for block in blocks {
            let id = block.hash().unwrap();
            let height = block.header().common().height;
            let stored = view.require_record(id).unwrap();
            let Block::Micro(micro) = block else {
                assert_eq!(stored.fees, (fees + pending).into());
                if pending != 0 {
                    gas_at_key.push((height, pending));
                    assert!(stored.roots.state.calls.is_none());
                }
                fees = 0;
                pending = 0;
                continue;
            };
            let parent = Hash256(micro.header.common.previous_hash);
            let expected = rows.next().unwrap().as_array().unwrap();
            let txs = &micro.transactions;
            assert_eq!(expected.len(), txs.len());
            let order: Vec<_> = txs
                .iter()
                .map(|tx| tx.transaction().view().kind())
                .collect();
            // Resolve the historical AEVM environment and parent trees through
            // the repository, including the leader and this microblock's clock.
            let selected = order.iter().any(|k| *k != Spend).then(|| {
                if order.contains(&Spend) {
                    mixed.push((height, order.clone()));
                }
                snapshot.dry_run_view(&Selector::InMicro(id)).unwrap()
            });
            let config = transactions::Config {
                aevm: selected.as_ref().and_then(|v| v.aevm.as_ref()),
                ..transactions::Config::primitives(template.network)
            };
            let context = Context::transaction(height, ae_protocol::Protocol::Roma);
            let base = view.trees(parent, Default::default()).unwrap();
            let end = view.trees(id, Default::default()).unwrap();
            if let Some(v) = &selected {
                assert_eq!(Roots::of(v.trees.as_ref()), Roots::of(&base));
                assert_eq!(
                    v.environment.key_hash,
                    micro.header.common.previous_key_hash
                );
                assert_eq!(v.environment.timestamp, BigInt::from(micro.header.time));
            }
            let mut before = base.clone();
            let incoming = fees;
            let mut used = 0u64;
            let mut reserved = 0u64;
            counts.0 += 1;
            for (i, signed) in txs.iter().enumerate() {
                let tx = signed.transaction().view();
                let mut after = base.clone();
                let result = batch::apply_micro(
                    &txs[..=i],
                    &mut after,
                    &context,
                    &config,
                    6_000_000.into(),
                    incoming.into(),
                )
                .unwrap();
                fees += tx.fee().to_u64().unwrap();
                total_fees += tx.fee().to_u64().unwrap();
                assert_eq!(result.fees, BigInt::from(fees));
                assert!(result.transactions.rejected.is_empty());
                assert_eq!(result.transactions.accepted.len(), i + 1);
                let (index, receipt) = &result.transactions.accepted[i];
                assert_eq!(*index, i);
                assert_eq!(receipt.transaction_hash, Some(signed.hash()));
                let mut bytes = Vec::new();
                bytes.extend_from_slice(parent.as_ref());
                bytes.extend_from_slice(id.as_ref());
                bytes.extend_from_slice(&u32::try_from(i + 1).unwrap().to_be_bytes());
                bytes.extend_from_slice(signed.hash().as_ref());
                field(&mut bytes, Unsigned::from(fees).as_bytes());
                match tx.leaf() {
                    TransactionLeaf::Spend(p) => {
                        assert!(receipt.call.is_none());
                        assert_eq!(receipt.gas, ae_execution::spend_gas(p));
                        reserved += receipt.gas.to_u64().unwrap();
                        let from = p.sender();
                        let to = AccountPublicKey(p.recipient().value);
                        accounts(&mut bytes, &before, &after, [from, to]);
                        if p.amount() > &Unsigned::from(u64::MAX) {
                            wide += 1;
                        }
                        if from == to || p.amount() == &0.into() {
                            let prior = before.accounts.lookup(from).unwrap().unwrap();
                            let paid = after.accounts.lookup(from).unwrap().unwrap();
                            assert_eq!(paid.balance().add(p.fee()), *prior.balance());
                            assert_eq!(paid.nonce(), p.nonce());
                            if from != to {
                                assert_eq!(
                                    before.accounts.lookup(to).unwrap(),
                                    after.accounts.lookup(to).unwrap()
                                );
                            }
                            unusual.push((
                                height,
                                from == to,
                                p.amount().to_u64().unwrap(),
                                p.fee().to_u64().unwrap(),
                            ));
                        }
                    }
                    TransactionLeaf::Contract(t) => {
                        kinds.push((height, tx.kind(), t.nonce().to_u64().unwrap()));
                        pending += contract(&mut bytes, &before, &after, &end, t, receipt);
                        reserved += t.gas_limit().to_u64().unwrap();
                    }
                    _ => panic!("unexpected Roma transaction"),
                }
                used += receipt.gas.to_u64().unwrap();
                assert!(used <= reserved && reserved <= 6_000_000);
                assert_eq!(
                    result.transactions.remaining_gas,
                    Some((6_000_000 - used).into())
                );
                state(&mut bytes, &before);
                state(&mut bytes, &after);
                assert_eq!(
                    ae_crypto::blake2b_256(&bytes),
                    hash(&expected[i]),
                    "height {height}, block {id:?}, transaction {i}"
                );
                before = after;
                counts.1 += 1;
                counts.2 += i + 1;
            }
            if height == 7622 && txs.len() == 4 {
                assert_eq!(reserved, 5_878_840);
            }
            assert_eq!(stored.fees, fees.into());
            assert_eq!(stored.roots, Roots::of(&before));
        }
        assert_eq!((fees, pending), (0, 0));
    });
    assert!(rows.next().is_none());
    assert_eq!(counts, (121, 140, 166));
    assert_eq!(wide, 74);
    assert_eq!(total_fees, 13_240_000_023_073_640);
    assert_eq!(gas_at_key, [(7600, 6537), (7623, 28914), (7661, 1335)]);
    assert_eq!(
        unusual,
        [
            (7566, true, 0, 17870),
            (7572, false, 0, 18080),
            (7599, true, 1_000_000_000_000_000_000, 210_000_000_000_000),
        ]
    );
    assert_eq!(
        mixed,
        [
            (
                7622,
                vec![Spend, ContractCall, ContractCall, ContractCreate]
            ),
            (7622, vec![ContractCall, ContractCall, Spend]),
            (7660, vec![Spend, ContractCall]),
        ]
    );
    assert_eq!(
        kinds,
        [
            (7599, ContractCreate, 20),
            (7599, ContractCall, 21),
            (7599, ContractCall, 22),
            (7599, ContractCall, 23),
            (7599, ContractCall, 24),
            (7599, ContractCall, 25),
            (7622, ContractCall, 26),
            (7622, ContractCall, 27),
            (7622, ContractCreate, 28),
            (7622, ContractCall, 29),
            (7622, ContractCall, 30),
            (7622, ContractCall, 31),
            (7660, ContractCall, 5),
        ]
    );
}
