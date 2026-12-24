// Ceres FATE3 contract creation and calls by a mutable FATE1 generalized account.
use super::*;
use ae_state::{
    calls::{Call, ga_call_id},
    contracts::{Nonce, contract_id},
};
use ae_sync::chain::query::transactions::{self as queries, Request};
use ae_tx::{ContractOperation, TransactionLeaf, Wrapper};
use ae_vm_fate::value::Value;
use ga_nested::{account, integer};
use std::collections::BTreeSet;

const FEE: u64 = 1_000_000_000_000;
const PRICE: u64 = 1_000_000;
const LABELS: [&str; 6] = [
    "direct_create",
    "sponsored_create",
    "nested_create",
    "direct_bump",
    "sponsored_bump",
    "resumed_bump",
];

pub(super) fn fixture(fixtures: [(&str, &str); 3]) -> J {
    let result = ga_nested::tail_fixture(fixtures, "ga_create", 192);
    let data = &result["ga_create"];
    let rows = data["blocks"].as_array().unwrap();
    assert_eq!(rows[0]["previous"], result["blocks"][416]["hash"]);
    assert_eq!(rows[0]["height"], 383);
    assert_eq!(rows.last().unwrap()["height"], 568);
    assert_eq!(rows.iter().filter(|r| r["kind"] == "micro").count(), 6);
    assert_eq!(
        rows.iter().filter(|r| r.get("snapshot").is_some()).count(),
        18
    );
    assert_eq!(data["contracts"].as_array().unwrap().len(), 3);
    assert_eq!(data["closing"].as_array().unwrap().len(), 3);
    assert_eq!(data["rewards"].as_array().unwrap().len(), 3);
    result
}

#[path = "canonical_ga_limits.rs"]
mod limits;
#[path = "canonical_ga_named.rs"]
mod named;
#[path = "canonical_ga_named_amount.rs"]
mod named_amount;
#[path = "canonical_ga_named_http.rs"]
mod named_http;
#[path = "canonical_ga_create_recovery.rs"]
mod recovery;
#[path = "canonical_ga_rosetta.rs"]
mod rosetta;

pub(super) fn rosetta_fixture(fixtures: [(&str, &str); 3]) -> J {
    let mut input = fixture(fixtures);
    rosetta::attach(&mut input, fixtures[2].1);
    input
}

pub(super) async fn replay(lab: &Lab, specification: &Specification, fixture: &J) {
    ga_nested::replay_tail(
        lab,
        specification,
        fixture,
        &fixture["ga_create"],
        [192, 13, 6],
        observations,
    )
    .await;
    if let Some(data) = fixture.get("ga_named") {
        ga_nested::replay_tail(
            lab,
            specification,
            fixture,
            data,
            [9, 6, 6],
            named::observations,
        )
        .await;
        Box::pin(named_http::recovery(lab, specification, fixture)).await;
    }
    if let Some(data) = fixture.get("ga_named_amount") {
        ga_nested::replay_tail(
            lab,
            specification,
            fixture,
            data,
            [10, 7, 7],
            named_amount::observations,
        )
        .await;
    }
    if fixture.get("ga_limits").is_some() {
        limits::verify_reopened(lab, specification, fixture);
    }
    if fixture.get("rosetta").is_some() {
        rosetta::compare(lab, specification, fixture).await;
    }
}

fn state_value<S: NodeReader>(trees: &Trees<S, S>, key: [u8; 32], slot: u8) -> Value {
    let contract = trees
        .contracts
        .lookup(key, Default::default())
        .unwrap()
        .unwrap();
    let store = contract.store.unwrap().contents().unwrap();
    ae_vm_fate::encoding::decode(&store[&vec![0, slot]], Default::default()).unwrap()
}

fn receipt<S: NodeReader>(
    trees: &Trees<S, S>,
    expected: &J,
    prefix: [u8; 32],
    id: Hash256,
    owner: AccountPublicKey,
    height: &Unsigned,
) -> Call {
    assert_eq!(hash(&expected["tree_prefix"]).0, prefix);
    assert_eq!(hash(&expected["id"]), id);
    let call = trees.calls.lookup(&prefix, id.0).unwrap().unwrap();
    assert_eq!(call.id, id.0);
    assert_eq!(call.contract, hash(&expected["contract"]).0);
    assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
    assert_eq!(
        ae_node::http::transaction::calls::call(&call, Default::default()).unwrap(),
        expected["public"]
    );
    assert_eq!(call.caller.value, owner.0);
    assert_eq!(call.nonce, 0.into());
    assert_eq!(&call.height, height);
    assert_eq!(call.gas_price, PRICE.into());
    assert_eq!(call.return_type, ReturnType::Ok);
    assert!(call.log.is_empty());
    call
}

fn verify_leaf<S: NodeReader>(
    trees: &Trees<S, S>,
    step: &J,
    tx: &ae_tx::ContractTransaction,
    owner: AccountPublicKey,
    auth: Hash256,
    height: &Unsigned,
    create: bool,
) -> u64 {
    let target = hash(&step["target"]);
    assert_eq!(tx.signer(), owner);
    assert_eq!(tx.actor().tag, ae_types::IdTag::Account);
    assert_eq!(tx.nonce(), &0.into());
    assert_eq!(tx.ttl(), &0.into());
    assert_eq!(tx.fee(), &FEE.into());
    assert_eq!(tx.gas(), &100_000.into());
    assert_eq!(tx.gas_price(), &PRICE.into());
    let operation = tx.operation();
    let function: &[u8] = if create { b"init" } else { b"bump" };
    let data = ae_vm_fate::abi::create_calldata(function, vec![], Default::default()).unwrap();
    assert_eq!(operation.call_data(), data.as_slice());
    match operation {
        ContractOperation::Create {
            version,
            deposit,
            code,
            ..
        } => {
            assert!(create);
            assert_eq!((version.vm, version.abi), (8, 3));
            assert_eq!(deposit, &11.into());
            assert_eq!(tx.amount(), &7.into());
            assert_eq!(*code, bytes(&step["created"]["code"]));
            assert_eq!(target, contract_id(owner, Nonce::Hash(auth.0)));
        }
        ContractOperation::Call {
            contract,
            abi_version,
            ..
        } => {
            assert!(!create);
            assert_eq!(contract.tag, ae_types::IdTag::Contract);
            assert_eq!(contract.value, target.0);
            assert_eq!(abi_version, &3.into());
            assert_eq!(tx.amount(), &0.into());
        }
    }
    let zero = contract_id(owner, Nonce::Number(tx.nonce()));
    assert_ne!(target, zero);
    assert!(!trees.contracts.is_contract(zero.0).unwrap());
    let id = ga_call_id(auth.0, target.0);
    let regular = call_id(owner.0, tx.nonce(), target.0);
    assert_ne!(id, regular);
    assert!(trees.calls.lookup(&target.0, regular.0).unwrap().is_none());
    assert!(trees.calls.lookup(&owner.0, id.0).unwrap().is_none());
    let call = receipt(trees, &step["leaf"], target.0, id, owner, height);
    assert_eq!(call.contract, target.0);
    if create {
        assert!(call.return_value.is_empty());
        assert_eq!(call.gas_used, 61.into());
    } else {
        assert_eq!(
            ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap(),
            Value::Integer(43.into())
        );
        assert_eq!(call.gas_used, 2062.into());
    }
    let value = if create { 42 } else { 43 };
    assert_eq!(step["value"], value);
    assert_eq!(
        state_value(trees, target.0, 1),
        Value::Integer(value.into())
    );
    let deployed = trees.contracts.record(target.0).unwrap().unwrap();
    assert_eq!(deployed.owner, owner);
    assert_eq!((deployed.version.vm, deployed.version.abi), (8, 3));
    assert_eq!(deployed.deposit, 11.into());
    assert!(deployed.active);
    assert_eq!(hash(&step["created"]["pubkey"]), target);
    verify_contract(trees, target.0, &step["created"]);
    account(trees, &step["target_account"]);
    assert_eq!(hash(&step["target_account"]["public"]), target);
    assert_eq!(number(&step["target_account"]["balance"]), 7.into());
    call.gas_used.to_u64().unwrap()
}

#[path = "http_get.rs"]
mod http_get;

pub(super) async fn transaction_info(http: &ae_node::http::Handle, step: &J) {
    // GetTransactionInfoByHash selects its serializer by the outer type.
    // The original dispatcher treats a sponsored GA as an ordinary call
    // and returns 500, even when the underlying contract call succeeded.
    let (code, expected) = match step["label"].as_str().unwrap() {
        "sponsored_create" | "sponsored_bump" => (500, json!({"reason":"Internal server error"})),
        "direct_create" | "nested_create" | "direct_bump" | "resumed_bump" => {
            (200, json!({"ga_info":step["info"]}))
        }
        label => panic!("unexpected contract step {label}"),
    };
    let id = step["lookup"]["body"]["hash"].as_str().unwrap();
    for version in ["v2", "v3"] {
        let path = format!("/{version}/transactions/{id}/info");
        let (status, body) = http_get::get(http, &path).await;
        assert_eq!(status, code, "{path}: {body}");
        assert_eq!(body, expected, "{path}");
    }
}

fn info_after_reopen(db: &ae_storage::Database, step: &J, index: usize) {
    let request = Request::Info(hash(&step["transaction_hash"]));
    let info = ga_nested::ga_info(queries::read(db.view().unwrap(), request).unwrap());
    assert_eq!(info, step["info"]);
    // aehttp_helpers:meta_auth_id uses the outer envelope for lookup.
    // A type-only inner object can coexist with a successful stored call.
    let inner = &info["inner_object"];
    match index {
        1 => assert_eq!(inner, &json!({"tx_info":"contract_create_tx"})),
        2 => assert_eq!(
            inner["ga_info"]["inner_object"],
            json!({"tx_info":"contract_create_tx"})
        ),
        4 => assert_eq!(inner, &json!({"tx_info":"contract_call_tx"})),
        _ => assert_eq!(inner["call_info"], step["leaf"]["public"]),
    }
}

fn charge<S: NodeReader>(
    trees: &Trees<S, S>,
    step: &J,
    tx: &Transaction,
    height: &Unsigned,
    gas: u64,
    create: bool,
    sponsored: bool,
) -> BigInt {
    let deep = transactions::accounting::deep_fee(tx.view(), trees).unwrap();
    assert_eq!(
        deep,
        BigInt::from(FEE) * BigInt::from(1 + tx.layers().len())
    );
    assert_eq!(deep, integer(&step["deep_fee"]));
    let used =
        transactions::accounting::used_gas(tx.view(), height, Protocol::Ceres, trees).unwrap();
    assert_eq!(used, integer(&step["used_gas"]));
    let gas_fee = BigInt::from(gas) * BigInt::from(PRICE);
    assert_eq!(gas_fee, integer(&step["gas_fee"]));
    let total = deep + gas_fee;
    assert_eq!(total, integer(&step["charge"]));
    let paid =
        |who: &str| integer(&step["before"][who]["balance"]) - integer(&step[who]["balance"]);
    let value = BigInt::from(if create { 18 } else { 0 });
    if sponsored {
        assert_eq!(paid("owner"), value);
        assert_eq!(paid("sponsor"), total);
    } else {
        assert_eq!(paid("owner"), value + &total);
        assert_eq!(paid("sponsor"), BigInt::ZERO);
    }
    total
}

fn observations(db: &ae_storage::Database, fixture: &J) {
    let view = db.view().unwrap();
    let data = &fixture["ga_create"];
    let ga = &fixture["ga_forks"];
    let owner = AccountPublicKey(hash(&ga["owner"]).0);
    let sponsor = AccountPublicKey(hash(&ga["sponsor"]).0);
    let auth_contract = hash(&ga["contract"]).0;
    let rows = data["blocks"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    let stages = data["stages"].as_array().unwrap();
    let targets: Vec<_> = data["contracts"]
        .as_array()
        .unwrap()
        .iter()
        .map(hash)
        .collect();
    assert_eq!(targets.iter().collect::<BTreeSet<_>>().len(), 3);
    let mut auth_ids = BTreeSet::new();
    let mut auth_hashes = BTreeSet::new();
    let mut counter = 8u64;
    let mut charges = Vec::new();
    let micros = rows.iter().filter(|r| r["kind"] == "micro");
    for (index, (step, row)) in steps.iter().zip(micros).enumerate() {
        let create = index < 3;
        let sponsored = matches!(index, 1 | 4);
        let nested = index == 2;
        let target = targets[index % 3];
        assert_eq!(step["label"], LABELS[index]);
        assert_eq!(step["hash"], row["hash"]);
        assert_eq!(step["previous"], row["previous"]);
        assert_eq!(step, &stages[[1usize, 2, 4, 5, 7, 8][index]]);
        assert_eq!(row["height"], 383 + 2 * (index / 2));
        assert_eq!(row["protocol"], 6);
        let height = number(&row["height"]);
        assert_eq!(hash(&step["target"]), target);
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let before = view
            .trees(hash(&row["previous"]), Default::default())
            .unwrap();
        assert_eq!(
            state_value(&before, auth_contract, 1),
            Value::Integer(counter.into())
        );
        if create {
            assert!(!before.contracts.is_contract(target.0).unwrap());
            assert!(
                before
                    .accounts
                    .lookup(AccountPublicKey(target.0))
                    .unwrap()
                    .is_none()
            );
        } else {
            verify_contract(&before, target.0, &steps[index - 3]["created"]);
            assert_eq!(state_value(&before, target.0, 1), Value::Integer(42.into()));
        }
        for (key, who) in [(owner, "owner"), (sponsor, "sponsor")] {
            account(&before, &step["before"][who]);
            assert_eq!(hash(&step["before"][who]["public"]).0, key.0);
            assert_eq!(hash(&step[who]["public"]).0, key.0);
        }
        verify_contract(&before, auth_contract, &step["before"]["contract"]);
        assert_eq!(step["sponsor"]["nonce"], [2, 3, 3, 3, 4, 4][index]);
        let Block::Micro(m) = block(row) else {
            panic!("GA micro")
        };
        let [signed] = m.transactions.as_slice() else {
            panic!("one transaction per GA micro")
        };
        assert_eq!(signed.encode(), bytes(&step["signed"]));
        assert_eq!(signed.hash(), hash(&step["transaction_hash"]));
        assert_eq!(signed.signatures().len(), usize::from(sponsored));
        let tx = signed.transaction();
        let mut current = tx.view();
        if sponsored {
            let layer = current.layer().unwrap();
            let Wrapper::PayingFor(p) = layer.wrapper() else {
                panic!("expected sponsor")
            };
            assert_eq!(p.payer, sponsor);
            assert_eq!(p.nonce, number(&step["sponsor"]["nonce"]));
            assert_eq!(p.fee, FEE.into());
            assert!(layer.inner_signatures().is_empty());
            current = current.inner().unwrap();
        }
        let layers = step["layers"].as_array().unwrap();
        assert_eq!(layers.len(), 1 + usize::from(nested));
        let mut gas = 0u64;
        for (depth, observed) in layers.iter().enumerate() {
            let layer = current.layer().unwrap();
            let Wrapper::GaMeta(meta) = layer.wrapper() else {
                panic!("expected GA authorization")
            };
            assert!(layer.inner_signatures().is_empty());
            assert_eq!(meta.account, owner);
            assert_eq!(meta.fee, FEE.into());
            assert_eq!(meta.gas, 50_000.into());
            assert_eq!(meta.gas_price, PRICE.into());
            assert_eq!(meta.abi_version, 3.into());
            assert_eq!(meta.ttl, None);
            counter += 1;
            let data = ae_vm_fate::abi::create_calldata(
                b"authorize",
                vec![Value::Integer(counter.into())],
                Default::default(),
            )
            .unwrap();
            assert_eq!(meta.auth_data, data);
            assert_eq!(meta.auth_data, bytes(&observed["auth_data"]));
            let auth = meta.auth_id();
            assert_eq!(auth, hash(&observed["auth_id"]));
            assert!(auth_ids.insert(auth));
            let inner = current.inner().unwrap();
            let mut wire = fixture["network_id"].as_str().unwrap().as_bytes().to_vec();
            wire.extend(inner.encode());
            let digest = ae_crypto::blake2b_256(&meta.serialize_auth_data(&wire));
            assert_eq!(digest, hash(&observed["auth_hash"]));
            auth_hashes.insert(digest);
            let id = ga_call_id(auth.0, auth_contract);
            assert_eq!(id, hash(&observed["call_id"]));
            assert!(trees.calls.lookup(&auth_contract, id.0).unwrap().is_none());
            let call = receipt(&trees, &observed["call"], owner.0, id, owner, &height);
            assert_eq!(call.contract, auth_contract);
            assert_eq!(call.gas_used, 2326.into());
            assert_eq!(
                ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap(),
                Value::Boolean(true)
            );
            gas += call.gas_used.to_u64().unwrap();
            if nested && depth == 0 {
                let other = contract_id(owner, Nonce::Hash(auth.0));
                assert_ne!(other, target);
                assert!(!trees.contracts.is_contract(other.0).unwrap());
                assert!(
                    trees
                        .calls
                        .lookup(&target.0, ga_call_id(auth.0, target.0).0)
                        .unwrap()
                        .is_none()
                );
            }
            current = inner;
        }
        assert!(current.layers().is_empty());
        let TransactionLeaf::Contract(contract) = current.leaf() else {
            panic!("contract leaf")
        };
        let effective = layers.last().unwrap();
        let digest = hash(&effective["auth_hash"]);
        if create {
            // Each innermost Create wraps the same bytes, including nonce zero.
            assert_eq!(digest, hash(&steps[0]["layers"][0]["auth_hash"]));
            if nested {
                assert_ne!(digest, hash(&layers[0]["auth_hash"]));
            }
        }
        assert_eq!(
            state_value(&trees, auth_contract, 2),
            Value::Variant {
                arities: vec![0.into(), 1.into()],
                tag: 1,
                values: vec![Value::Bytes(digest.0.to_vec())]
            }
        );
        assert_eq!(step["counter"], counter);
        gas += verify_leaf(
            &trees,
            step,
            contract,
            owner,
            hash(&effective["auth_id"]),
            &height,
            create,
        );
        assert_eq!(entries(trees.calls.tree()).len(), [2, 4, 3, 5, 2, 4][index]);
        info_after_reopen(db, step, index);
        charges.push(charge(&trees, step, tx, &height, gas, create, sponsored));
    }
    assert_eq!((counter, auth_ids.len()), (15, 7));
    assert_eq!(auth_hashes.len(), 5);
    for stage in stages {
        ga_nested::stage(db, fixture, stage);
    }
    rewards(db, data, &targets, &charges);
}

fn rewards(db: &ae_storage::Database, data: &J, targets: &[Hash256], charges: &[BigInt]) {
    let view = db.view().unwrap();
    let rows = data["blocks"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    for (index, reward) in data["rewards"].as_array().unwrap().iter().enumerate() {
        let height = 384 + index * 2;
        let closing = &data["closing"][index];
        let row = rows.iter().find(|r| &r["hash"] == closing).unwrap();
        let fees = charges[index * 2..index * 2 + 2].iter().sum::<BigInt>();
        assert_eq!(row["height"], height);
        assert_eq!(row["kind"], "key");
        assert_eq!(integer(&row["fees"]), fees);
        assert_eq!(reward["closing"], height);
        assert_eq!(reward["height"], height + 180);
        assert_eq!(integer(&reward["generation_fees"]), fees);
        let before = view
            .trees(hash(&reward["before_hash"]), Default::default())
            .unwrap();
        let after = view
            .trees(hash(&reward["after_hash"]), Default::default())
            .unwrap();
        let payout = rows
            .iter()
            .find(|r| r["hash"] == reward["after_hash"])
            .unwrap();
        assert_eq!(payout["height"], height + 180);
        assert_eq!(payout["previous"], reward["before_hash"]);
        let deltas = reward["deltas"].as_array().unwrap();
        assert_eq!(deltas.len(), 2);
        for delta in deltas {
            let key = AccountPublicKey(hash(&delta["public"]).0);
            let a = before.accounts.lookup(key).unwrap().unwrap();
            let b = after.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(a.balance(), &number(&delta["before"]));
            assert_eq!(b.balance(), &number(&delta["after"]));
            assert_eq!(b.balance(), &a.balance().add(&number(&delta["amount"])));
        }
        for row_hash in [closing, &reward["after_hash"]] {
            let state = view.trees(hash(row_hash), Default::default()).unwrap();
            assert!(state.calls.root_hash().is_none());
            let executed = if row_hash == closing {
                2 * (index + 1)
            } else {
                6
            };
            for (n, id) in targets.iter().enumerate() {
                if n >= executed {
                    assert!(!state.contracts.is_contract(id.0).unwrap());
                    continue;
                }
                // Each target is created at n, then called at n + 3.
                let latest = if n + 3 < executed { n + 3 } else { n };
                verify_contract(&state, id.0, &steps[latest]["created"]);
                account(&state, &steps[latest]["target_account"]);
            }
        }
    }
}
