// Roll back the same private chain repeatedly. The native fixture contains
// complete contract snapshots at the cuts and the delayed reward boundaries.
use super::*;
use ae_storage::Database;
use ae_tx::{ContractOperation, ContractTransaction};

const TIP: usize = 438;

// Index of the last retained microblock, protocol, owner nonce, transaction
// count, gas used and rejected execution probes in the replayed interval.
const CUTS: [(usize, u64, u64, usize, u64, usize); 8] = [
    (253, 6, 53, 2, 1_218_470, 0),
    (252, 6, 52, 3, 1_225_705, 0),
    (251, 6, 51, 4, 1_243_734, 0),
    (232, 5, 36, 19, 1_317_374, 2),
    (217, 4, 25, 30, 1_329_895, 5),
    (201, 3, 13, 42, 1_330_412, 9),
    (190, 2, 6, 49, 1_330_790, 11),
    (182, 1, 2, 53, 1_331_002, 12),
];

// Recover the three balance deltas observed on each original insertion.
// The upfront payment includes the gas limit, the refund uses actual gas.
fn contract_events(row: &J) -> J {
    let [receipt] = row["receipts"].as_array().unwrap().as_slice() else {
        panic!("expected one ordinary contract receipt")
    };
    let tx = ContractTransaction::decode(&bytes(&receipt["unsigned"])).unwrap();
    let caller = hex::encode(tx.actor().value);
    let contract = &receipt["contract"]["pubkey"];
    let (kind, deposit) = match tx.operation() {
        ContractOperation::Create { deposit, .. } => ("contract_create_tx", deposit.clone()),
        ContractOperation::Call { contract: id, .. } => {
            assert_eq!(hex::encode(id.value), contract.as_str().unwrap());
            ("contract_call_tx", 0.into())
        }
    };
    assert_eq!(receipt["return_type"], "ok");
    assert_eq!(tx.gas_price(), &number(&receipt["gas_price"]));
    let gas = tx.gas().to_u64().unwrap();
    let used = receipt["gas_used"].as_u64().unwrap();
    let prepaid = tx
        .fee()
        .add(&tx.gas_price().mul_u64(gas))
        .add(tx.amount())
        .add(&deposit);
    let refund = tx.gas_price().mul_u64(gas.checked_sub(used).unwrap());
    let decimal = |v: &Unsigned| BigInt::from_bytes_be(Sign::Plus, v.as_bytes()).to_string();
    json!({
        "block": row["hash"], "transaction_hash": receipt["transaction_hash"], "transaction_type": kind,
        "events": [
            {"kind":"delta","account":caller,"amount":format!("-{}", decimal(&prepaid)), "info":"Contract.amount"},
            {"kind":"delta","account":contract,"amount":decimal(tx.amount()), "info":"Contract.amount"},
            {"kind":"delta","account":caller,"amount":decimal(&refund), "info":"Chain.refund"}
        ]
    })
}

fn check(db: &Database, fixture: &J, last: usize) {
    let rows = &fixture["blocks"];
    let view = db.view().unwrap();
    let tip = hash(&rows[last]["hash"]);
    let trees = view.trees(tip, Default::default()).unwrap();
    // Each later deployment must disappear completely when crossing back
    // over its activation, even if its old nodes are still on disk.
    for (created, contract) in [
        (207, &fixture["fate_contract"]),
        (224, &fixture["fate2_contract"]),
        (240, &fixture["fate3_contract"]),
        (250, &fixture["shared_map"]["contract"]),
    ] {
        let key = hash(contract).0;
        let account = trees.accounts.lookup(AccountPublicKey(key)).unwrap();
        assert_eq!(account.is_some(), last >= created);
        if last < created {
            assert!(!trees.contracts.is_contract(key).unwrap());
        } else {
            let current = rows.as_array().unwrap()[created..=last]
                .iter()
                .rev()
                .flat_map(|r| r["receipts"].as_array().unwrap())
                .find(|r| r["contract"]["pubkey"] == *contract)
                .unwrap();
            verify_contract(&trees, key, &current["contract"]);
        }
    }

    if last == TIP {
        verify(db, fixture);
        return;
    }
    assert!(
        view.canonical_key(rows[last]["height"].as_u64().unwrap() + 1)
            .unwrap()
            .is_none()
    );
    if last < 250 {
        return;
    }
    let contract = hash(&fixture["shared_map"]["contract"]).0;
    let owner = hash(&fixture["owner"]).0;
    // In the same generation the retained calls survive by ID. Later
    // calls must not leak across the rollback or its database reopen.
    for nonce in 50u64..=55 {
        let key = call_id(owner, &nonce.into(), contract);
        let call = trees.calls.lookup(&contract, key.0).unwrap();
        assert_eq!(call.is_some(), nonce <= (last - 200) as u64);
    }
    let (loaded, _) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    let store = loaded.store.unwrap().contents().unwrap();
    let Value::Map(metadata) = decode(&store[&vec![0, 0]]) else {
        panic!("map metadata")
    };
    let phase = last - 250;
    assert_eq!(
        materialize(decode(&store[&vec![0, 4]]), &metadata, &store, 0),
        board(phase)
    );
    // The split allocates child 7. Deleting the last alias of child 0
    // removes both the descriptor and its underlying key prefix.
    let counts = match last {
        251 => [2, 1, 0],
        252 => [1, 1, 1],
        253 => [0, 2, 1],
        _ => unreachable!(),
    };
    for (id, references) in [0u32, 1, 7].into_iter().zip(counts) {
        let mut prefix = vec![1];
        prefix.extend(id.to_be_bytes());
        let key = Value::Integer(id.into());
        let physical = store.keys().filter(|k| k.starts_with(&prefix)).count();
        if references == 0 {
            assert!(!metadata.contains_key(&key));
            assert_eq!(physical, 0);
        } else {
            assert_eq!(physical, 6);
            let Value::Tuple(fields) = &metadata[&key] else {
                panic!("map descriptor")
            };
            assert_eq!(fields[0], key);
            assert_eq!(fields[1], Value::Integer(references.into()));
        }
    }
}

async fn run(profile: usize) {
    let mut fixture = fixture([
        (
            include_str!("../fixtures/lima_iris_ceres_canonical.json"),
            "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
        ),
        (
            include_str!("../fixtures/ceres_shared_maps_canonical_tail.json"),
            "54202a1ef3cb25b94782847e1c6a020bc6cfeb7a2a2787b16f6cc7ae575114cf",
        ),
    ]);
    for row in fixture["blocks"].as_array_mut().unwrap() {
        if row["kind"] == "micro" {
            row["contract_insertion"] = contract_events(row);
        }
    }
    let chain = Box::pin(replay_phases(
        fixture,
        Protocol::Ceres,
        profile,
        None,
        false,
    ))
    .await;
    let rows = chain.2["blocks"].as_array().unwrap();
    assert_eq!(rows.len(), TIP + 1);
    for (cut, protocol, nonce, transactions, gas, refusals) in CUTS {
        assert_eq!(rows[cut]["kind"], "micro");
        assert_eq!(rows[cut]["protocol"], protocol);
        assert_eq!(rows[cut]["owner"]["nonce"], nonce);
        if protocol < 6 {
            assert_eq!(rows[cut + 1]["kind"], "key");
            assert_eq!(rows[cut + 1]["protocol"], protocol + 1);
        }
        let receipts = rows[cut + 1..]
            .iter()
            .flat_map(|r| r["receipts"].as_array().unwrap());
        assert_eq!(receipts.clone().count(), transactions);
        assert_eq!(
            receipts
                .map(|r| r["gas_used"].as_u64().unwrap())
                .sum::<u64>(),
            gas
        );
        Box::pin(minerva_rollback::replay_suffix(
            &chain,
            Protocol::Ceres,
            cut,
            refusals,
            check,
        ))
        .await;
    }
}

#[tokio::test]
async fn shared_map_aliases_and_all_five_upgrades_survive_rollback_profile_0() {
    run(0).await;
}

#[tokio::test]
async fn shared_map_aliases_and_all_five_upgrades_survive_rollback_profile_1() {
    run(1).await;
}
