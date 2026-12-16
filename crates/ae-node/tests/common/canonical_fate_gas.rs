// Probe each newly retained FATE predecessor after the database reopens.
// Only the unmodified signed transactions are part of this private history.
use super::*;
use ae_tx::{ContractOperation, TransactionLeaf};

#[tokio::test]
async fn original_canonical_fate_gas_across_lima_iris_ceres_profile_0() {
    replay_gas(0).await;
}

#[tokio::test]
async fn original_canonical_fate_gas_across_lima_iris_ceres_profile_1() {
    replay_gas(1).await;
}

async fn replay_gas(profile_index: usize) {
    let base = include_bytes!("../fixtures/lima_iris_ceres_canonical.json");
    let probe = include_bytes!("../fixtures/fate_gas_forks.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(base).0),
        "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a"
    );
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(probe).0),
        "2e3d96353cf3ea60240dc02dc5428293f52cb3e0c9af79ebf267d3c69fb5cc26"
    );
    let mut fixture: J = serde_json::from_slice(base).unwrap();
    let mut native: J = serde_json::from_slice(probe).unwrap();
    // The two gas captures replayed the same history with their own OTP atom indices.
    fixture["fate_profiles"] = native["fate_profiles"].take();
    fixture["fate_gas"] = native["measurements"].take();
    replay_checked(fixture, Protocol::Ceres, profile_index, Some(reopened)).await;
}

pub(super) const REOPENS: [usize; 11] = [182, 185, 190, 195, 201, 208, 217, 225, 232, 241, 248];

fn counted(buffer: &mut Vec<u8>, data: &[u8]) {
    buffer.extend(u32::try_from(data.len()).unwrap().to_be_bytes());
    buffer.extend_from_slice(data);
}

fn reopened(
    db: &ae_storage::Database,
    execution: &transactions::owned::Owned,
    fixture: &J,
    last: usize,
) {
    let (previous, count) = match last {
        208 => (201, 2),
        217 => (208, 4),
        225 => (217, 3),
        232 => (225, 4),
        241 => (232, 4),
        248 => (241, 5),
        _ => return,
    };
    let rows = fixture["blocks"].as_array().unwrap();
    let measurements: Vec<(usize, u64, String)> =
        serde_json::from_value(fixture["fate_gas"].clone()).unwrap();
    let indices: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row["receipts"][0]["contract"]["abi_version"] == 3)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(indices.len(), 22);
    assert_eq!(
        indices,
        measurements.iter().map(|x| x.0).collect::<Vec<_>>()
    );
    let view = db.view().unwrap();
    let before = view.status();
    assert_eq!(before.tip, Some(hash(&rows[last]["hash"])));
    let cursor = db.events().cursor();
    let owner = AccountPublicKey(hash(&fixture["owner"]).0);
    let mut checked = 0;
    for (index, gas, digest) in measurements {
        if index <= previous || index > last {
            continue;
        }
        let row = &rows[index];
        let expected = &row["receipts"][0];
        let target = hash(&expected["contract"]["pubkey"]).0;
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
        let call_key = call_id(owner.0, tx.nonce(), target).0;
        let common = &micro.header.common;
        assert_eq!(common.previous_hash, parent.0);
        let protocol = Protocol::try_from(common.version).unwrap();
        // Iris adds 2,000 gas for the first persistent register read, including on VM5.
        assert_eq!(gas > 2_000, protocol >= Protocol::Iris && !create);
        let ae_codec::headers::Header::Key(key) = view
            .require_header(Hash256(common.previous_key_hash))
            .unwrap()
        else {
            panic!("key header")
        };
        let mut observed = Vec::new();
        execution.with_config(|base| {
            let template = base.fate.unwrap();
            let mut environment = template.environment.clone();
            environment.key_hash = common.previous_key_hash;
            environment.beneficiary = key.beneficiary;
            environment.difficulty =
                BigInt::from_bytes_be(Sign::Plus, &ae_consensus::on_demand::TAG.to_be_bytes());
            environment.timestamp = micro.header.time.into();
            let fate = ae_execution::contracts::fate::Config {
                environment: &environment,
                ..template.with_control(None)
            };
            let config = transactions::Config {
                fate: Some(&fate),
                ..*base
            };
            for (limit, dry) in [
                (100_000, false),
                (gas, false),
                (gas - 1, false),
                (gas - 1, true),
                (2_000, false),
                (2_000, true),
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
                let mut altered = tx.clone();
                altered.set_gas(limit.into());
                let probe = Transaction::new(TransactionLeaf::Contract(altered));
                let receipt = if limit == 100_000 {
                    assert_eq!(probe.encode(), signed.transaction().encode());
                    let result =
                        transactions::execute_signed(signed, &mut trees, &context, &config)
                            .unwrap();
                    assert_eq!(result.transaction_hash, Some(signed.hash()));
                    result
                } else {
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
                assert_eq!(
                    call.gas_used,
                    limit.min(gas).into(),
                    "index {index}, limit {limit}, dry {dry}"
                );
                assert_eq!(&call.gas_price, tx.gas_price());
                assert!(call.log.is_empty());
                let after = trees.accounts.lookup(owner).unwrap().unwrap();
                assert_eq!(after.nonce(), tx.nonce());
                let wire = call.serialize().unwrap();
                if limit >= gas {
                    assert_eq!(
                        call.return_type,
                        ReturnType::Ok,
                        "index {index}, limit {limit}, dry {dry}"
                    );
                    assert_eq!(wire, bytes(&expected["encoded"]));
                    assert_eq!(Roots::of(&trees), destination.roots);
                    verify_contract(&trees, target, &expected["contract"]);
                } else {
                    assert_eq!(
                        call.return_type,
                        ReturnType::Error,
                        "index {index}, limit {limit}, dry {dry}"
                    );
                    if dry {
                        assert_eq!(call.return_value, b"Out of gas");
                    } else {
                        assert!(call.return_value.is_empty());
                    }
                    let charge = tx.fee().add(&tx.gas_price().mul_u64(limit));
                    assert_eq!(
                        *after.balance(),
                        prior.balance().checked_sub(&charge).unwrap()
                    );
                    assert_eq!(trees.roots().contracts, from.roots.state.contracts);
                    assert_eq!(trees.accounts.lookup(recipient).unwrap(), prior_recipient);
                }
                // The native digest binds all six dry flags, transaction and call
                // encodings (u32 big-endian lengths), and post-state hashes in order.
                observed.push(u8::from(dry));
                counted(&mut observed, &probe.encode());
                counted(&mut observed, &wire);
                observed.extend(trees.roots().hash().0);
            }
        });
        assert_eq!(
            hex::encode(ae_crypto::blake2b_256(&observed).0),
            digest,
            "index {index}"
        );
        assert_eq!(view.location(signed.hash()).unwrap(), Some(id));
        assert_eq!(db.view().unwrap().require_record(parent).unwrap(), from);
        assert_eq!(db.view().unwrap().require_record(id).unwrap(), destination);
        checked += 1;
    }
    assert_eq!(checked, count);
    assert_eq!(db.view().unwrap().status(), before);
    assert_eq!(db.events().cursor(), cursor);
    assert!(db.pool_view().unwrap().members(32).unwrap().is_empty());
}
