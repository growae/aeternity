// Full native blocks have the original signed gas limits. Lower limits here
// are isolated processor probes with independently projected failure roots.
use super::*;
use ae_tx::{ContractOperation, TransactionLeaf};

pub(super) fn reopened(
    db: &ae_storage::Database,
    execution: &transactions::owned::Owned,
    fixture: &J,
    last: usize,
) {
    if last != 214 {
        return;
    }
    // [block index, exact gas, one-short state hash, one-short dry-run state hash].
    let data = include_bytes!("../fixtures/minerva_mutable_gas_projection.json").as_slice();
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(data).0),
        "7ef4ba98cf436bd424b7546f0c0e96d280ee05755bbe2d0b541f18d41fd0da76"
    );
    let projections: Vec<(usize, u64, J, J)> = serde_json::from_slice(data).unwrap();
    let rows = fixture["blocks"].as_array().unwrap();
    let indices: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row["receipts"][0]["contract"]["abi_version"] == 1)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(indices.len(), 18);
    assert_eq!(indices, projections.iter().map(|p| p.0).collect::<Vec<_>>());
    let view = db.view().unwrap();
    let before = view.status();
    let cursor = db.events().cursor();
    let owner = AccountPublicKey(hash(&fixture["owner"]).0);
    let mut creates = 0;
    for (index, gas, failure, diagnostic) in projections {
        let row = &rows[index];
        let expected = &row["receipts"][0];
        let parent = hash(&rows[index - 1]["hash"]);
        let id = hash(&row["hash"]);
        let from = view.require_record(parent).unwrap();
        let destination = view.require_record(id).unwrap();
        let Block::Micro(micro) = block(row) else {
            panic!("contract micro")
        };
        let [signed] = micro.transactions.as_slice() else {
            panic!("single transaction")
        };
        let TransactionLeaf::Contract(tx) = signed.transaction().leaf() else {
            panic!("contract leaf")
        };
        assert_eq!(tx.signer(), owner);
        assert_eq!(tx.gas(), &100_000.into());
        assert_eq!(expected["gas_used"], gas);
        let create = matches!(tx.operation(), ContractOperation::Create { .. });
        creates += usize::from(create);
        let target = hash(&expected["contract"]["pubkey"]).0;
        let call_key = call_id(owner.0, tx.nonce(), target).0;
        let common = &micro.header.common;
        assert_eq!(common.previous_hash, parent.0);
        let protocol = Protocol::try_from(common.version).unwrap();
        let ae_codec::headers::Header::Key(key) = view
            .require_header(Hash256(common.previous_key_hash))
            .unwrap()
        else {
            panic!("key header")
        };
        assert_eq!(failure == diagnostic, protocol <= Protocol::Fortuna);
        execution.with_config(|base| {
            let mut vm = base.aevm.unwrap().clone();
            vm.environment.key_hash = common.previous_key_hash;
            vm.environment.beneficiary = AccountPublicKey(key.beneficiary);
            vm.environment.difficulty =
                BigInt::from_bytes_be(Sign::Plus, &ae_consensus::on_demand::TAG.to_be_bytes());
            vm.environment.timestamp_ms = micro.header.time.into();
            let config = transactions::Config {
                aevm: Some(&vm),
                ..*base
            };
            for (limit, dry) in [
                (100_000, false),
                (gas, false),
                (gas - 1, false),
                (gas - 1, true),
            ] {
                let mut trees = from
                    .roots
                    .load(Overlay::new(
                        view.source().clone(),
                        OverlayLimits {
                            nodes: 10_000,
                            bytes: 16 * 1024 * 1024,
                        },
                    ))
                    .unwrap();
                let mut context = ae_execution::Context::transaction(common.height, protocol);
                context.dry_run = dry;
                let prior = trees.accounts.lookup(owner).unwrap().unwrap();
                let recipient = AccountPublicKey(target);
                let prior_recipient = trees.accounts.lookup(recipient).unwrap();
                assert_eq!(prior_recipient.is_none(), create);
                assert!(trees.calls.lookup(&target, call_key).unwrap().is_none());
                let receipt = if limit == 100_000 {
                    let result =
                        transactions::execute_signed(signed, &mut trees, &context, &config)
                            .unwrap();
                    assert_eq!(result.transaction_hash, Some(signed.hash()));
                    result
                } else {
                    let mut altered = tx.clone();
                    altered.set_gas(limit.into());
                    let probe = Transaction::new(TransactionLeaf::Contract(altered));
                    let result =
                        transactions::process(&probe, &mut trees, &context, &config).unwrap();
                    assert!(result.transaction_hash.is_none());
                    result
                };
                let call = receipt.call.unwrap();
                assert_eq!(
                    trees.calls.lookup(&target, call_key).unwrap().unwrap(),
                    call
                );
                assert_eq!(call.gas_used, limit.min(gas).into());
                assert_eq!(&call.gas_price, tx.gas_price());
                let after = trees.accounts.lookup(owner).unwrap().unwrap();
                assert_eq!(after.nonce(), tx.nonce());
                if limit >= gas {
                    assert_eq!(call.return_type, ReturnType::Ok);
                    assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
                    assert_eq!(
                        Roots::of(&trees),
                        destination.roots,
                        "success {index} gas {limit}"
                    );
                } else {
                    assert_eq!(call.return_type, ReturnType::Error);
                    assert!(call.log.is_empty());
                    if protocol <= Protocol::Fortuna || dry {
                        assert_eq!(call.return_value, b"out_of_gas");
                    } else {
                        assert!(call.return_value.is_empty());
                    }
                    let charge = tx.fee().add(&tx.gas_price().mul_u64(limit));
                    assert_eq!(
                        *after.balance(),
                        prior.balance().checked_sub(&charge).unwrap()
                    );
                    assert_eq!(trees.roots().contracts, from.roots.state.contracts);
                    let current = trees.accounts.lookup(recipient).unwrap();
                    if create && protocol < Protocol::Fortuna {
                        let empty = current.unwrap();
                        assert_eq!(empty.balance(), &0.into());
                        assert_eq!(empty.nonce(), &0.into());
                    } else {
                        assert_eq!(current, prior_recipient);
                    }
                    assert_eq!(
                        trees.roots().hash(),
                        hash(if dry { &diagnostic } else { &failure }),
                        "failure {index} dry {dry}"
                    );
                }
            }
        });
        assert_eq!(view.location(signed.hash()).unwrap(), Some(id));
        assert_eq!(db.view().unwrap().require_record(parent).unwrap(), from);
        assert_eq!(db.view().unwrap().require_record(id).unwrap(), destination);
    }
    assert_eq!(creates, 5);
    assert_eq!(db.view().unwrap().status(), before);
    assert_eq!(db.events().cursor(), cursor);
    assert!(db.pool_view().unwrap().members(32).unwrap().is_empty());
}
