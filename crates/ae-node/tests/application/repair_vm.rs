use super::{Lab, profile};
use ae_chain::{block::Block, repository as repo};
use ae_codec::{
    api::{self, ApiType},
    headers::Header,
};
use ae_crypto::Ed25519SecretKey;
use ae_node::{
    application::repair,
    bootstrap::configured,
    configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
    },
};
use ae_state::{
    Trees,
    calls::{ReturnType, call_id},
    contracts::{Nonce, contract_id},
};
use ae_tx::{
    CanonicalTransaction, ContractTransaction, SignedTransaction, Transaction, TransactionLeaf,
};
use ae_types::{AccountPublicKey, Hash256, Id, IdTag};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, sync::Arc};

fn payer() -> Ed25519SecretKey {
    Ed25519SecretKey::from_seed(&[41; 32])
}

fn prepared(lab: &Lab, protocol: u32) -> configured::Prepared {
    let mut config = lab.config();
    config["chain"]["hard_forks"] = if protocol == 1 {
        json!({"1":0})
    } else {
        json!({"1":0, protocol.to_string():1})
    };
    lab.write("node.json", &config);
    lab.write("alloc.json", &json!({api::encode(ApiType::AccountPubkey, &payer().public_key().0):1_000_000_000_000_000_000u64}));
    let configuration = Configuration::from_value(config).unwrap();
    let context = Context::new(Directories {
        home: lab.0.to_string_lossy().into(),
        data: lab.0.join("resources").to_string_lossy().into(),
        log: lab.0.join("log").to_string_lossy().into(),
    })
    .unwrap();
    let initial = Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    configured::Prepared::load(
        &configuration.resolve(&context).unwrap(),
        None,
        &lab.0,
        &initial,
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
}

fn resolve<'a>(mut value: &'a Value, pool: &'a Value) -> &'a Value {
    while let Some(index) = value.get("$ref").and_then(Value::as_u64) {
        value = &pool[index as usize];
    }
    value
}

fn contract(open: &configured::Open, protocol: u32, fate: bool) -> SignedTransaction<Transaction> {
    // Original captured initializer bytecode, rebased onto this tiny chain.
    // The resulting Rust state is an integration expectation, not a native
    // oracle for the adapted owner, nonce, gas price or network.
    let fixture: Value = serde_json::from_str(if fate {
        include_str!("../../../ae-execution/tests/fixtures/erlang_contract_create.json")
    } else {
        include_str!("../../../ae-execution/tests/fixtures/erlang_aevm_create_preparation.json")
    })
    .unwrap();
    let pool = &fixture["values"];
    let rows = resolve(&fixture["root"][if fate { "cases" } else { "runs" }], pool);
    let row = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|row| resolve(row, pool))
        .find(|row| {
            row["protocol"] == protocol
                && if fate {
                    row["case_id"] == 0
                        && row["gas"] == 100000
                        && resolve(&row["result"], pool)["kind"] == "ok"
                } else {
                    row["case_name"] == "return" && row["dry_run"] == false
                }
        })
        .unwrap();
    let encoded = resolve(&row["transaction"], pool);
    let encoded = if fate { encoded } else { &encoded[1] };
    let old =
        ContractTransaction::decode(&hex::decode(encoded.as_str().unwrap()).unwrap()).unwrap();
    let mut tx = ContractTransaction::new(
        Id::new(IdTag::Account, payer().public_key().0),
        old.operation().clone(),
    )
    .unwrap();
    tx.set_nonce(1.into());
    tx.set_fee(100_000_000_000_000u64.into());
    tx.set_gas(100000.into());
    tx.set_gas_price(1_000_000_000u64.into());
    let mut payload = open.chain().settings().profile().signing_prefix(false);
    payload.extend(tx.encode());
    SignedTransaction::new(
        Transaction::new(TransactionLeaf::Contract(tx)),
        vec![payer().sign(&payload)],
    )
}

fn populate(
    open: &configured::Open,
    protocol: u32,
    fate: bool,
) -> (Hash256, repo::Record, repo::Status) {
    let db = open.chain().database();
    let identity = open.chain().identity();
    let owned = open.execution().execution();
    let mut rules = open.pow_rules(3000, Default::default());
    rules.admission.now_ms = 1_000_000;
    let leader = Ed25519SecretKey::from_seed(&[42; 32]);
    let key = owned.with_config(|config| {
        repo::pow::key::prepare(
            &db.view().unwrap(),
            identity,
            config,
            &rules,
            repo::pow::key::Input {
                parent: identity.genesis,
                production: ae_chain::key::candidate::Input {
                    miner: leader.public_key(),
                    beneficiary: leader.public_key(),
                    calculation_time: 10_000,
                    release_info: 0,
                },
            },
            Default::default(),
        )
        .unwrap()
        .finish(10_000)
        .unwrap()
    });
    assert_eq!(key.common.version, protocol);
    let key = Block::Key(key);
    let parent = key.hash().unwrap();
    let update = owned.with_config(|config| {
        repo::ledger::prepare(
            &db.view().unwrap(),
            &key,
            config,
            &rules,
            Default::default(),
        )
        .unwrap()
    });
    db.commit(update).unwrap();
    let config = owned.with_config(|config| {
        let fate = config.fate.unwrap();
        repo::pow::Config {
            identity: identity.clone(),
            profile: Arc::new(repo::execution::Profile {
                contracts: ae_hyperchain::consensus_contract::Contracts {
                    owner: AccountPublicKey([0; 32]),
                    election: [0; 32],
                    staking: [0; 32],
                    rewards: [0; 32],
                },
                network: config.network.clone(),
                context: fate.context.clone(),
                order: fate.order.clone(),
                overrides: fate.overrides.clone(),
                diagnostic: fate.diagnostic_profile,
                limits: config.fate_limits,
                maximum_steps: config.maximum_fate_steps,
                maximum_history_reads: 1024,
            }),
            execution: repo::execution::Config {
                aevm: config.aevm.cloned(),
                ..Default::default()
            },
            micro_cycle_ms: 3000,
        }
    });
    let view = db.view().unwrap();
    let mut candidate = repo::pow::micro(
        &view,
        &config,
        repo::pow::Input {
            parent,
            now: 14_000,
            limits: Default::default(),
        },
    )
    .unwrap();
    candidate.reader = candidate
        .reader
        .with_owned_execution(Arc::new(owned.clone()));
    let applied = candidate
        .candidate
        .update::<(), _, _>(&[contract(open, protocol, fate)], &candidate.reader)
        .unwrap();
    assert_eq!(applied.accepted, [0]);
    assert!(applied.rejected.is_empty());
    let mut micro = candidate.candidate.block().clone();
    micro.header.signature = leader
        .sign(
            &Header::Micro(micro.header.clone())
                .signature_bytes()
                .unwrap(),
        )
        .0;
    let block = Block::Micro(micro);
    let target = block.hash().unwrap();
    let update = owned.with_config(|config| {
        repo::ledger::prepare(&view, &block, config, &rules, Default::default()).unwrap()
    });
    db.commit(update).unwrap();
    let view = db.view().unwrap();
    let trees = view.trees(target, Default::default()).unwrap();
    let contract = contract_id(payer().public_key(), Nonce::Number(&1.into()));
    let call = trees
        .calls
        .lookup(
            &contract.0,
            call_id(payer().public_key().0, &1.into(), contract.0).0,
        )
        .unwrap()
        .unwrap();
    assert_eq!(call.return_type, ReturnType::Ok);
    assert!(call.gas_used > 0.into());
    assert!(
        trees
            .contracts
            .lookup(contract.0, Default::default())
            .unwrap()
            .is_some()
    );
    (target, view.require_record(target).unwrap(), view.status())
}

fn raw(path: &Path) -> rocksdb::DB {
    rocksdb::DB::open(&rocksdb::Options::default(), path).unwrap()
}
fn contents(db: &rocksdb::DB) -> BTreeMap<Vec<u8>, Vec<u8>> {
    db.iterator(rocksdb::IteratorMode::Start)
        .map(|entry| {
            let (key, value) = entry.unwrap();
            (key.to_vec(), value.to_vec())
        })
        .collect()
}

#[test]
fn configured_offline_repair_restores_persisted_aevm_and_fate_call_roots() {
    for (protocol, fate) in [(1, false), (3, false), (4, true), (6, true)] {
        let lab = Lab::new("on_demand", true);
        let configured = prepared(&lab, protocol);
        let identity = configured.identity().unwrap();
        let open = configured
            .clone()
            .open("chain", Default::default())
            .unwrap();
        let (target, record, status) = populate(&open, protocol, fate);
        drop(open);
        let path = lab.0.join("chain");
        let db = raw(&path);
        let before = contents(&db);
        let lost = repo::key(repo::NODES, record.roots.state.calls.unwrap().0);
        assert!(before.contains_key(&lost));
        db.delete(&lost).unwrap();
        assert_eq!(contents(&db).len() + 1, before.len());
        drop(db);
        assert!(ae_storage::Database::open(&path, identity.clone()).is_err());
        let target =
            repair::Target::parse(&api::encode(ApiType::MicroBlockHash, &target.0)).unwrap();
        for _ in 0..2 {
            let receipt = repair::Prepared::from_configured(
                configured.clone(),
                path.clone(),
                Default::default(),
                target,
                None,
                Default::default(),
            )
            .unwrap()
            .run()
            .unwrap();
            assert_eq!(receipt.target, target.hash());
            assert_eq!(receipt.status, status);
            assert_eq!(receipt.roots, record.roots);
            assert!(receipt.nodes > 0);
            let db = raw(&path);
            assert_eq!(contents(&db), before, "protocol {protocol}, fate {fate}");
        }
        let db = ae_storage::Database::open(&path, identity).unwrap();
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        assert_eq!(view.require_record(target.hash()).unwrap(), record);
        assert_eq!(view.status(), status);
    }
}
