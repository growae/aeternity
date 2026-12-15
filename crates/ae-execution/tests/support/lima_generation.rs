use super::*;
use ae_crypto::blake2b_256;
use ae_state::accounts::Account;
use num_bigint::BigInt;
use transactions::batch::{Failure, apply_micro};

// Only the registry creation is carried over from 164578. Rebuild the
// selected senders at the key block, after the old calls tree is pruned.
// This compact initial state excludes unrelated mainnet accounts.
fn initial(generation: &J, profile: &J) -> Trees {
    let registry = &DATA["rows"][3];
    assert_eq!(registry["height"], 164578);
    let mut state = trees(&registry["initial"]);
    execute(registry, profile, &mut state, &registry["steps"][0]);
    state.calls.prune();
    let accounts = generation["seed"].as_array().unwrap();
    assert_eq!(accounts.len(), 6);
    for seed in accounts {
        assert_eq!(seed["kind"], "basic");
        assert_eq!(seed["payable"], true);
        let id = AccountPublicKey(
            api::decode_as(ApiType::AccountPubkey, seed["id"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        assert!(state.accounts.lookup(id).unwrap().is_none());
        let mut account = Account::new(id, number(&seed["balance"]));
        account.set_nonce(number(&seed["nonce"]));
        state.accounts.enter(&account).unwrap();
    }
    assert_eq!(state.roots().hash().0, key(&generation["initial"]));
    state
}

fn body(steps: &[J], root: [u8; 32]) -> Vec<SignedTransaction<Transaction>> {
    let encoded: Vec<_> = steps
        .iter()
        .map(|step| api::decode_as(ApiType::Transaction, step["tx"].as_str().unwrap()).unwrap())
        .collect();
    assert_eq!(
        ae_trie::transaction_root(encoded.iter().map(Vec::as_slice))
            .unwrap()
            .0,
        root
    );
    encoded
        .into_iter()
        .map(|wire| {
            let tx = SignedTransaction::<Transaction>::decode(&wire).unwrap();
            assert_eq!(tx.encode(), wire);
            assert_eq!(tx.hash(), blake2b_256(&wire));
            tx
        })
        .collect()
}

fn replay(g: &J, profile: &J) {
    let key_block = Header::decode(&bytes(&g["key"]), HeaderMode::ProofOfWork).unwrap();
    let id = key_block.hash().unwrap().0;
    let Header::Key(first) = key_block else {
        panic!()
    };
    assert_eq!((first.common.height, first.common.version), (164583, 4));
    let mut state = initial(g, profile);
    let mut env = json!({"height":first.common.height,"protocol":first.common.version,
        "key_hash":hex::encode(id),"beneficiary":hex::encode(first.beneficiary),"difficulty":g["difficulty"]});
    let mut previous = id;
    let mut minimum_time = first.time + 1;
    let mut fees = BigInt::from(0);
    let mut calls = Vec::new();
    let (mut count, mut total_gas, mut event_count, mut logs) = (0, 0u64, 0, 0);
    let rows = g["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 356);
    for (i, row) in rows.iter().enumerate() {
        let header = Header::decode(&bytes(&row["header"]), HeaderMode::ProofOfWork).unwrap();
        let message = header.signature_bytes().unwrap();
        let hash = header.hash().unwrap().0;
        let Header::Micro(micro) = header else {
            panic!()
        };
        assert_eq!(micro.common.previous_hash, previous);
        assert_eq!(micro.common.previous_key_hash, id);
        assert_eq!((micro.common.height, micro.common.version), (164583, 4));
        assert!(micro.proof_of_fraud.is_none() && micro.time >= minimum_time);
        assert!(ae_crypto::verify_ed25519(
            &AccountPublicKey(first.miner),
            &message,
            &ae_types::Signature(micro.signature)
        ));
        previous = hash;
        minimum_time = micro.time + 3000;
        env["time"] = json!(micro.time);
        let steps = row["steps"].as_array().unwrap();
        let signed = body(steps, micro.transactions_hash);
        let gas = row["gas"].as_u64().unwrap();
        count += steps.len();
        total_gas += gas;
        configured(&env, profile, |ctx, config| {
            let before = state.roots();
            let err = apply_micro(
                &signed,
                &mut state,
                ctx,
                config,
                (gas - 1).into(),
                fees.clone(),
            )
            .unwrap_err();
            assert_eq!(err.index, steps.len() - 1);
            assert!(matches!(err.failure, Failure::GasLimitExceeded));
            assert_eq!(state.roots(), before);

            let mut sequential = state.clone();
            for (j, (step, tx)) in steps.iter().zip(&signed).enumerate() {
                let receipt =
                    transactions::execute_signed(tx, &mut sequential, ctx, config).unwrap();
                assert_eq!(
                    sequential.roots().hash().0,
                    key(&step["state"]),
                    "micro {i} transaction {j}"
                );
                check_receipt(&receipt, step);
                if let Some(call) = receipt.call {
                    calls.push((i, j));
                    logs += call.log.len();
                }
            }

            let mut exact = state.clone();
            let limited =
                apply_micro(&signed, &mut exact, ctx, config, gas.into(), fees.clone()).unwrap();
            assert_eq!(limited.transactions.remaining_gas, Some(0.into()));
            let applied = apply_micro(
                &signed,
                &mut state,
                ctx,
                config,
                6_000_000.into(),
                fees.clone(),
            )
            .unwrap();
            assert_eq!(
                applied.transactions.remaining_gas,
                Some((6_000_000 - gas).into())
            );
            assert_eq!(limited.fees, applied.fees);
            fees = applied.fees;
            assert_eq!(fees, BigInt::from(row["fees"].as_u64().unwrap()));
            assert_eq!(exact.roots(), sequential.roots());
            assert_eq!(state.roots(), sequential.roots());
            // The header commits to the full chain state.
            assert_ne!(state.roots().hash().0, micro.common.state_hash);
            let batch = applied.transactions;
            assert_eq!(batch.events, limited.transactions.events);
            assert!(batch.rejected.is_empty() && limited.transactions.rejected.is_empty());
            assert_eq!(batch.accepted.len(), steps.len());
            assert_eq!(limited.transactions.accepted.len(), steps.len());
            for receipts in [&batch.accepted, &limited.transactions.accepted] {
                for (j, (index, receipt)) in receipts.iter().enumerate() {
                    assert_eq!(j, *index);
                    assert_eq!(receipt.transaction_hash, Some(signed[j].hash()));
                    check_receipt(receipt, &steps[j]);
                }
            }
            event_count += batch.events.len();
            let events: Vec<_> = batch.events.iter().map(event).collect();
            assert_eq!(
                blake2b_256(&serde_json::to_vec(&events).unwrap()).0,
                key(&row["events"]),
                "events at micro {i}"
            );
        });
    }
    let Header::Key(next) =
        Header::decode(&bytes(&g["next_key"]), HeaderMode::ProofOfWork).unwrap()
    else {
        panic!()
    };
    assert_eq!(next.common.height, 164584);
    assert_eq!(next.common.previous_key_hash, id);
    assert_eq!(next.common.previous_hash, previous);
    assert_eq!(
        (count, total_gas, event_count, logs),
        (460, 10_127_168, 928, 7)
    );
    assert_eq!(fees, BigInt::from(11_993_540_000_000_000u64));
    assert_eq!(
        calls,
        [
            (94, 0),
            (98, 2),
            (106, 1),
            (223, 2),
            (225, 0),
            (281, 0),
            (295, 1),
            (304, 1)
        ]
    );
    assert_eq!(snapshot(&state), sorted_snapshot(&g["final"]));
    assert_eq!(g["public_accounts_after"].as_array().unwrap().len(), 6);
    public_accounts(g, &state);
}

#[test]
fn lima_poll_generation_applies_all_bodies_with_continuous_compact_state() {
    let raw = include_bytes!("../fixtures/mainnet_lima_generation.json");
    assert_eq!(
        hex::encode(blake2b_256(raw).0),
        "902664db0214fcc4fe3e4bef669e809f828888cd02b666fb63fb2ebe8b15d6fe"
    );
    let generation: J = serde_json::from_slice(raw).unwrap();
    let calls: J =
        serde_json::from_str(include_str!("../fixtures/mainnet_fate_calls.json")).unwrap();
    let complete: J =
        serde_json::from_str(include_str!("../fixtures/mainnet_complete_bodies.json")).unwrap();
    let mut profiles = Vec::new();
    for case in [&generation, &*DATA, &calls, &complete] {
        for profile in case["profiles"].as_array().unwrap() {
            if !profiles.contains(&profile) {
                profiles.push(profile);
            }
        }
    }
    assert_eq!(profiles.len(), 12);
    for profile in profiles {
        replay(&generation, profile);
    }
}
