// Original Roma-to-Minerva candidate execution with synthetic funded state and
// header history. Native Cuckoo key admission and canonical publication are not
// claimed. Every successor consumes the previous persisted Rust state.
use super::*;
use ae_chain::{
    block::Block,
    execution::{self, Parent, PreviousGeneration},
    key, rewards,
};
use ae_codec::{
    api::{self, ApiType},
    headers::KeyHeader,
};
use ae_consensus::target::Target;
use ae_execution::{chain_history, contracts::aevm, transactions};
use ae_state::calls::{ReturnType, call_id};
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_tx::CanonicalTransaction;
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, Sign};
use serde_json::{Value as J, json};
use std::collections::BTreeMap;

const FIXTURE: &str = include_str!("../../tests/fixtures/erlang_roma_minerva_continuous.json");
const DIGEST: &str = "baf163c5ad1e18af2c80381170b3f5a5f338377c01f9059f40e48d139fa736e4";
const FIRST: u64 = 47543;
const ANCHOR: u64 = 47799;
const NAMES: [&str; 8] = [
    "accounts",
    "calls",
    "channels",
    "contracts",
    "names",
    "oracles",
    "name_expiry",
    "oracle_expiry",
];

fn bytes(value: &J) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn hash(value: &J) -> Hash256 {
    Hash256(bytes(value).try_into().unwrap())
}
fn number(value: &J) -> Unsigned {
    Unsigned::from_decimal(value.to_string().trim_matches('"')).unwrap()
}
fn integer(value: &Unsigned) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, value.as_bytes())
}
fn marker(hash: Hash256) -> Vec<u8> {
    [b"test/roma-minerva-candidate-state/".as_slice(), &hash.0].concat()
}
fn roots(row: &J) -> Roots {
    let [accounts, calls, channels, contracts, names, oracles, nc, oc] = row["roots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| (!value.as_str().unwrap().is_empty()).then(|| hash(value)))
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    Roots {
        state: ae_state::StateRoots {
            accounts,
            calls,
            channels,
            contracts,
            names,
            oracles,
        },
        names: nc,
        oracles: oc,
    }
}
fn block(row: &J) -> Block {
    let raw = bytes(&row["block"]);
    let block = Block::decode(&raw, Default::default()).unwrap();
    assert_eq!(block.encode().unwrap(), raw);
    assert_eq!(block.hash().unwrap(), hash(&row["hash"]));
    assert_eq!(block.header().encode().unwrap(), bytes(&row["header"]));
    assert_eq!(
        block.header().common().height,
        row["height"].as_u64().unwrap()
    );
    assert_eq!(
        row["kind"],
        if matches!(block, Block::Key(_)) {
            "key"
        } else {
            "micro"
        }
    );
    block
}
fn key_header(row: &J) -> KeyHeader {
    let raw = bytes(&row["header"]);
    let Header::Key(key) =
        Header::decode(&raw, ae_codec::headers::HeaderMode::ProofOfWork).unwrap()
    else {
        panic!("key context")
    };
    assert_eq!(Header::Key(key.clone()).encode().unwrap(), raw);
    assert_eq!(Header::Key(key.clone()).hash().unwrap(), hash(&row["hash"]));
    assert_eq!(key.common.height, row["height"].as_u64().unwrap());
    key
}
fn pairs(raw: &J) -> Vec<(Vec<u8>, Vec<u8>)> {
    let values: Vec<_> = raw
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (bytes(&row["key"]), bytes(&row["value"])))
        .collect();
    assert!(values.windows(2).all(|pair| pair[0].0 < pair[1].0));
    values
}
fn entries<S: NodeReader>(tree: &Trie<S>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut values: Vec<_> = tree
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<u8> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Value::Bytes(value) = value else {
                panic!("raw leaf")
            };
            (key, value)
        })
        .collect();
    values.sort_by(|a, b| a.0.cmp(&b.0));
    values
}
fn collections<S: NodeReader>(trees: &Trees<S, S>) -> [(&'static str, &Trie<S>); 8] {
    [
        ("accounts", trees.accounts.tree()),
        ("calls", trees.calls.tree()),
        ("channels", trees.channels.tree()),
        ("contracts", trees.contracts.tree()),
        ("names", trees.names.tree()),
        ("oracles", trees.oracles.tree()),
        ("name_expiry", trees.names.cache()),
        ("oracle_expiry", trees.oracles.cache()),
    ]
}
fn verify<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    assert_eq!(Roots::of(trees), roots(row));
    assert_eq!(trees.roots().hash(), hash(&row["state"]));
    assert_eq!(
        block(row).header().common().state_hash,
        trees.roots().hash().0
    );
    for field in ["owner", "preset_recipient"] {
        let expected = &row[field];
        assert_eq!(expected["present"], true);
        let account = trees
            .accounts
            .lookup(AccountPublicKey(hash(&expected["pubkey"]).0))
            .unwrap()
            .unwrap();
        assert_eq!(account.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(account.balance(), &number(&expected["balance"]));
        assert_eq!(account.nonce(), &number(&expected["nonce"]));
    }
    for (name, tree) in collections(trees) {
        assert_eq!(
            entries(tree),
            pairs(&row["trees"][name]),
            "{} {name}",
            row["phase"]
        );
    }
}
fn add_nodes(into: &mut BTreeMap<Hash256, Vec<u8>>, from: &BTreeMap<Hash256, Vec<u8>>) {
    for (hash, bytes) in from {
        assert_eq!(blake2b_256(bytes), *hash);
        if let Some(previous) = into.insert(*hash, bytes.clone()) {
            assert_eq!(previous, *bytes);
        }
    }
}
fn write(db: &Database, id: Hash256, record: repo::Record, nodes: BTreeMap<Hash256, Vec<u8>>) {
    assert!(nodes.len() <= 10_000);
    assert!(nodes.values().map(Vec::len).sum::<usize>() <= 16 * 1024 * 1024);
    let mut batch = WriteBatch::default();
    for (hash, bytes) in nodes {
        batch.put(repo::key(repo::NODES, hash.0), bytes);
    }
    // This private marker is not a canonical chain record or import API.
    batch.put(marker(id), record.encode());
    db.db.write_opt(batch, &write_options()).unwrap();
}
fn read_record(db: &Database, id: Hash256) -> repo::Record {
    repo::Record::decode(&db.db.get(marker(id)).unwrap().unwrap()).unwrap()
}
fn seed(db: &Database, row: &J) {
    let expected = roots(row);
    let mut nodes = BTreeMap::new();
    let mut store = MemoryStore::default();
    for (name, root) in NAMES.into_iter().zip(expected.array()) {
        let mut tree = Trie::default();
        for (key, value) in pairs(&row["trees"][name]) {
            tree.put(&Nibbles::from_bytes(&key), Value::Bytes(value))
                .unwrap();
        }
        assert_eq!(tree.root_hash(), root, "seed {name}");
        add_nodes(&mut nodes, tree.store().nodes());
    }
    for (hash, bytes) in &nodes {
        store.put_node(*hash, bytes.clone()).unwrap();
    }
    verify(&expected.load(store).unwrap(), row);
    write(
        db,
        hash(&row["hash"]),
        repo::Record {
            roots: expected,
            difficulty: number(&row["cumulative_work"]),
            fees: 0.into(),
            fraud: false,
            fork: genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
        },
        nodes,
    );
}
fn verify_stored(db: &Database, rows: &[J]) {
    let view = db.view().unwrap();
    assert_eq!(
        view.status().tip,
        None,
        "synthetic candidate test never admits a chain"
    );
    for row in rows {
        let id = hash(&row["hash"]);
        let record = read_record(db, id);
        assert_eq!(record.fees, number(&row["fees"]));
        assert_eq!(record.difficulty, number(&row["cumulative_work"]));
        assert!(!record.fraud);
        assert_eq!(
            record.fork,
            genesis::header(Network::Mainnet).unwrap().hash().unwrap()
        );
        verify(&record.roots.load(view.source().clone()).unwrap(), row);
    }
}
fn reopen(db: Arc<Database>, directory: &Temp, identity: &Identity, rows: &[J]) -> Arc<Database> {
    let weak = Arc::downgrade(&db);
    drop(db);
    assert!(
        weak.upgrade().is_none(),
        "all database/snapshot owners must drop"
    );
    let db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    verify_stored(&db, rows);
    db
}
fn rules() -> key::Rules {
    key::Rules::new(
        ae_chain::admission::PowRules {
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            edge_bits: Default::default(),
            body_limits: Default::default(),
        },
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
    )
}
fn history(rows: &[J]) -> (rewards::History, chain_history::Snapshot) {
    assert_eq!(rows.len(), 258);
    let network = NetworkProfile::mainnet();
    let mut rewards = rewards::History::new();
    let mut vm = chain_history::Snapshot::default();
    let mut previous: Option<KeyHeader> = None;
    let mut work = Unsigned::from(0u64);
    for (index, row) in rows.iter().enumerate() {
        let key = key_header(row);
        let id = Header::Key(key.clone()).hash().unwrap();
        assert_eq!(
            key.common.version,
            network.scheduled_protocol_at(key.common.height) as u32
        );
        if let Some(previous) = &previous {
            let previous_hash = Header::Key(previous.clone()).hash().unwrap();
            assert_eq!(key.common.previous_hash, previous_hash.0);
            assert_eq!(key.common.previous_key_hash, previous_hash.0);
            assert_eq!(key.common.height, FIRST + index as u64 - 1);
            if index > 1 {
                assert_eq!(key.common.height, previous.common.height + 1);
            }
            if index < 257 {
                assert_eq!(key.common.state_hash, [0; 32]);
            }
        } else {
            assert_eq!(
                Header::Key(key.clone()),
                genesis::header(Network::Mainnet).unwrap()
            );
        }
        work = work.add(&Target(key.target).difficulty().unwrap());
        assert_eq!(work, number(&row["cumulative_work"]));
        assert_eq!(number(&row["fees"]), 0.into());
        assert_eq!(row["fraud"], false);
        assert_eq!(
            hash(&row["single_branch_fork_id"]),
            genesis::header(Network::Mainnet).unwrap().hash().unwrap()
        );
        assert!(
            rewards
                .insert(
                    id,
                    rewards::Record {
                        header: key.clone(),
                        fees: Some(0.into()),
                        reported_fraud: Some(false)
                    }
                )
                .is_none()
        );
        vm.selected.insert(key.common.height, id.0);
        vm.headers.insert(
            id.0,
            chain_history::HeaderLink {
                height: key.common.height,
                previous_key: key.common.previous_key_hash,
            },
        );
        previous = Some(key);
    }
    (rewards, vm)
}
fn check_history(vm: &chain_history::Snapshot, key: &KeyHeader) {
    let id = Header::Key(key.clone()).hash().unwrap().0;
    for height in key.common.height - 256..key.common.height {
        let selected = chain_history::select(vm, height, id, || Ok(())).unwrap();
        assert_eq!(selected.selected, vm.selected[&height]);
        assert_eq!(selected.branch, selected.selected);
    }
    assert!(matches!(
        chain_history::select(vm, FIRST - 1, id, || Ok(())),
        Err(chain_history::Error::NeedHeight(_))
    ));
}
fn receipts<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    let Block::Micro(micro) = block(row) else {
        assert!(row["contract_receipts"].as_array().unwrap().is_empty());
        return;
    };
    let expected = row["contract_receipts"].as_array().unwrap();
    assert_eq!(micro.transactions.len(), expected.len());
    for (transaction, expected) in micro.transactions.iter().zip(expected) {
        assert_eq!(transaction.encode(), bytes(&expected["signed"]));
        assert_eq!(transaction.hash(), hash(&expected["transaction_hash"]));
        assert_eq!(
            transaction.transaction().encode(),
            bytes(&expected["unsigned"])
        );
        let public = &expected["public"];
        let contract: [u8; 32] = api::decode_as(
            ApiType::ContractPubkey,
            public["contract_id"].as_str().unwrap(),
        )
        .unwrap()
        .try_into()
        .unwrap();
        let caller: [u8; 32] = api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap(),
        )
        .unwrap()
        .try_into()
        .unwrap();
        let id = call_id(caller, &number(&public["caller_nonce"]), contract);
        let call = trees.calls.lookup(&contract, id.0).unwrap().unwrap();
        assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(call.caller.value, caller);
        assert_eq!(call.contract, contract);
        assert_eq!(call.nonce, number(&public["caller_nonce"]));
        assert_eq!(call.height, number(&public["height"]));
        assert_eq!(call.gas_used, number(&public["gas_used"]));
        assert_eq!(call.gas_price, number(&public["gas_price"]));
        assert_eq!(call.return_type, ReturnType::Ok);
        assert_eq!(call.gas_used, number(&expected["gas_used"]));
        assert_eq!(call.gas_price, number(&expected["gas_price"]));
        assert_eq!(call.return_value, bytes(&expected["return_value"]));
        assert_eq!(
            call.return_value,
            api::decode_as(
                ApiType::ContractBytearray,
                public["return_value"].as_str().unwrap()
            )
            .unwrap()
        );
        let logs = public["log"].as_array().unwrap();
        assert_eq!(call.log.len(), logs.len());
        for (actual, expected) in call.log.iter().zip(logs) {
            assert_eq!(
                actual.address,
                api::decode_as(
                    ApiType::ContractPubkey,
                    expected["address"].as_str().unwrap()
                )
                .unwrap()
            );
            assert_eq!(
                actual.data,
                api::decode_as(
                    ApiType::ContractBytearray,
                    expected["data"].as_str().unwrap()
                )
                .unwrap()
            );
            let topics = expected["topics"].as_array().unwrap();
            assert_eq!(actual.topics.len(), topics.len());
            for (actual, expected) in actual.topics.iter().zip(topics) {
                let number = number(expected);
                let mut word = [0; 32];
                let raw = number.as_bytes();
                assert!(raw.len() <= 32);
                word[32 - raw.len()..].copy_from_slice(raw);
                assert_eq!(actual, &word);
            }
        }
        let (loaded, code) = trees
            .contracts
            .lookup_with_code(contract, Default::default())
            .unwrap()
            .unwrap();
        let expected = &expected["contract"];
        assert_eq!(
            loaded.contract.serialize().unwrap(),
            bytes(&expected["encoded"])
        );
        assert_eq!(code, bytes(&expected["code"]));
        assert_eq!(
            u64::from(loaded.contract.version.vm),
            expected["vm_version"].as_u64().unwrap()
        );
        assert_eq!(
            u64::from(loaded.contract.version.abi),
            expected["abi_version"].as_u64().unwrap()
        );
        assert_eq!(
            loaded
                .store
                .unwrap()
                .contents()
                .unwrap()
                .into_iter()
                .collect::<Vec<_>>(),
            pairs(&expected["store"])
        );
    }
}

fn events(actual: &[transactions::batch::Event], expected: &J) {
    let values: Vec<_> = actual
        .iter()
        .map(|event| {
            let (account, amount, debit, info) = match &event.value {
                transactions::Event::Contract(ae_execution::contracts::Event::Delta {
                    account,
                    amount,
                    debit,
                    info,
                }) => (account, amount, *debit, *info),
                transactions::Event::Primitive(ae_execution::Event::ContractDelta {
                    account,
                    amount,
                    debit,
                    info,
                }) => (account, amount, *debit, *info),
                other => panic!("unexpected scalar-contract event: {other:?}"),
            };
            let amount = integer(amount);
            let amount = if debit { -amount } else { amount };
            json!({"account": hex::encode(account.0), "amount": amount.to_string(),
            "info": hex::encode(info.as_bytes()),
            "transaction_hash": hex::encode(event.transaction_hash.0),
            "transaction_type": event.transaction_type.native_name()})
        })
        .collect();
    assert_eq!(values.as_slice(), expected.as_array().unwrap());
}

fn configured<R>(
    history: Arc<chain_history::Snapshot>,
    f: impl FnOnce(&transactions::Config<'_>) -> R,
) -> R {
    let network = NetworkProfile::mainnet();
    // The native scalar program ran under 64-bit OTP 26. This finite sequence
    // does not claim a new arbitrary map-order or FATE-profile witness.
    let aevm = aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash: [0; 32],
            history,
            beneficiary: AccountPublicKey([0; 32]),
            difficulty: 0.into(),
            timestamp_ms: 0.into(),
            block_gas_limit: 6_000_000.into(),
            auth_tx_hash: None,
        },
        network_id: Arc::from(network.network_id()),
        event_context: ae_execution::aevm_chain::EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Crc32c,
    };
    f(&transactions::Config {
        aevm: Some(&aevm),
        ..transactions::Config::primitives(&network)
    })
}

fn transition(
    db: &Database,
    previous: &J,
    row: &J,
    reward_history: &rewards::History,
    vm_history: Arc<chain_history::Snapshot>,
) -> repo::Record {
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, None);
    let old = read_record(db, hash(&previous["hash"]));
    let overlay = Overlay::new(
        view.source().clone(),
        OverlayLimits {
            nodes: 10_000,
            bytes: 16 * 1024 * 1024,
        },
    );
    let mut trees = old.roots.load(overlay).unwrap();
    verify(&trees, previous);
    let previous_header = block(previous).header();
    let previous_key = match &previous_header {
        Header::Key(key) => key.clone(),
        Header::Micro(micro) => reward_history[&Hash256(micro.common.previous_key_hash)]
            .header
            .clone(),
    };
    let mut recent: Vec<_> = reward_history.values().map(|r| r.header.clone()).collect();
    recent.sort_by_key(|key| key.common.height);
    let parent = Parent {
        headers: ae_consensus::headers::Context {
            previous: &previous_header,
            previous_key: &previous_key,
            recent_keys: &recent,
        },
        previous_generation: PreviousGeneration::Unavailable,
        fees: if matches!(previous_header, Header::Key(_)) {
            0.into()
        } else {
            integer(&old.fees)
        },
        reported_fraud: false,
    };
    let current = block(row);
    let settings = rules();
    assert_eq!(settings.reward_delay, 180);
    assert_eq!(parent.fees, integer(&number(&row["incoming_base_fees"])));
    let prior_gas = key::gas_fees(&trees.calls, settings.max_calls).unwrap();
    assert_eq!(prior_gas, number(&row["prior_call_gas_fees"]));
    check_history(&vm_history, &previous_key);
    let fees = configured(vm_history, |config| match &current {
        Block::Key(header) => {
            // Candidate state only: no synthetic Cuckoo proof is admitted.
            let prepared =
                key::prepare(&trees, header, &parent, reward_history, config, &settings).unwrap();
            assert_eq!(integer(prepared.fees()), &parent.fees + integer(&prior_gas));
            let next = prepared.trees();
            assert!(entries(next.calls.tree()).is_empty());
            assert_eq!(
                entries(next.contracts.tree()),
                entries(trees.contracts.tree())
            );
            let award = prepared.reward().unwrap();
            let preset = AccountPublicKey(hash(&row["preset_recipient"]["pubkey"]).0);
            for (key, amount) in &award.beneficiaries {
                assert_ne!(
                    *key, preset,
                    "allocation check must not be masked by a reward"
                );
                let before = trees
                    .accounts
                    .lookup(*key)
                    .unwrap()
                    .map_or(0.into(), |a| a.balance().clone());
                let after = next
                    .accounts
                    .lookup(*key)
                    .unwrap()
                    .map_or(0.into(), |a| a.balance().clone());
                assert_eq!(after, before.add(amount));
            }
            assert!(row["events"].as_array().unwrap().is_empty());
            let fees = prepared.fees().clone();
            trees = prepared.into_trees();
            fees
        }
        Block::Micro(micro) => {
            let result =
                execution::pow_micro(micro, &mut trees, &parent, config, &settings.admission)
                    .unwrap();
            assert!(!result.reported_fraud());
            assert_eq!(result.hash(), current.hash().unwrap());
            assert_eq!(result.fees(), &integer(&number(&row["fees"])));
            assert_ne!(result.fees().sign(), Sign::Minus);
            events(result.events(), &row["events"]);
            Unsigned::from_field_bytes(&result.fees().to_bytes_be().1).unwrap()
        }
    });
    verify(&trees, row);
    receipts(&trees, row);
    let work = match &current {
        Block::Key(key) => old
            .difficulty
            .add(&Target(key.target).difficulty().unwrap()),
        Block::Micro(_) => old.difficulty,
    };
    let record = repo::Record {
        roots: Roots::of(&trees),
        difficulty: work,
        fees,
        fraud: false,
        fork: old.fork,
    };
    assert_eq!(record.fees, number(&row["fees"]));
    assert_eq!(record.difficulty, number(&row["cumulative_work"]));
    let mut nodes = BTreeMap::new();
    for (_, tree) in collections(&trees) {
        add_nodes(&mut nodes, tree.store().pending());
    }
    write(db, current.hash().unwrap(), record.clone(), nodes);
    record
}

fn stored_bytes(db: &Database) -> Vec<(Vec<u8>, Vec<u8>)> {
    let rows: Vec<_> = db
        .db
        .iterator(rocksdb::IteratorMode::Start)
        .map(|entry| {
            let (key, value) = entry.unwrap();
            (key.to_vec(), value.to_vec())
        })
        .collect();
    assert!(rows.len() <= 100_000);
    assert!(rows.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() <= 32 * 1024 * 1024);
    rows
}

fn rejected_creation(
    db: &Database,
    previous: &J,
    negative: &J,
    rewards: &rewards::History,
    history: Arc<chain_history::Snapshot>,
) {
    assert_eq!(negative["after_row"], previous["id"]);
    assert_eq!(negative["protocol"], 2);
    assert_eq!(negative["nonce"], 4);
    let durable_before = stored_bytes(db);
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, None);
    let record = read_record(db, hash(&previous["hash"]));
    let mut trees = record
        .roots
        .load(Overlay::new(
            view.source().clone(),
            OverlayLimits {
                nodes: 10_000,
                bytes: 16 * 1024 * 1024,
            },
        ))
        .unwrap();
    verify(&trees, previous);
    let signed =
        ae_tx::SignedTransaction::<ae_tx::Transaction>::decode(&bytes(&negative["signed"]))
            .unwrap();
    assert_eq!(signed.encode(), bytes(&negative["signed"]));
    assert_eq!(signed.transaction().encode(), bytes(&negative["unsigned"]));
    assert_eq!(signed.transaction().leaf().nonce(), &4.into());
    let Block::Micro(parent) = block(previous) else {
        panic!("failed-create parent")
    };
    let key = &rewards[&Hash256(parent.header.common.previous_key_hash)].header;
    let context = ae_execution::Context::transaction(
        parent.header.common.height,
        ae_protocol::Protocol::Minerva,
    );
    configured(history, |config| {
        let mut vm = config.aevm.unwrap().clone();
        vm.environment.key_hash = parent.header.common.previous_key_hash;
        vm.environment.beneficiary = AccountPublicKey(key.beneficiary);
        vm.environment.difficulty = integer(&Target(key.target).difficulty().unwrap());
        vm.environment.timestamp_ms = (parent.header.time + 3000).into();
        let config = transactions::Config {
            aevm: Some(&vm),
            ..*config
        };
        // Native used verify followed by aetx:process, not block insertion.
        let error =
            transactions::execute_signed(&signed, &mut trees, &context, &config).unwrap_err();
        let reason = transactions::reasons::transaction(&error).unwrap();
        assert!(!reason.tuple);
        assert_eq!(reason.tag, negative["reason"].as_str().unwrap());
    });
    verify(&trees, previous);
    assert_eq!(read_record(db, hash(&previous["hash"])), record);
    assert_eq!(
        stored_bytes(db),
        durable_before,
        "no marker, record or trie-node publication on refusal"
    );
    assert_eq!(db.view().unwrap().status().tip, None);
}

#[test]
fn created_aevm1_state_survives_minerva_allocations_and_reopen() {
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], 1);
    assert_eq!(fixture["word_size"], 64);
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 8);
    assert_eq!(
        rows.iter()
            .map(|r| r["id"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        (0u64..8).collect::<Vec<_>>()
    );
    assert_eq!(rows[0]["height"], ANCHOR);
    assert_eq!(rows[2]["height"], 47800);
    assert_eq!(rows[7]["height"], 47802);
    assert_eq!(rows[1]["protocol"], 1);
    assert!(rows[2..].iter().all(|r| r["protocol"] == 2));
    assert_eq!(
        rows.iter()
            .map(|r| r["owner"]["nonce"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [0, 2, 2, 3, 4, 4, 5, 5]
    );
    assert_eq!(rows[0]["trees"]["accounts"].as_array().unwrap().len(), 2);
    for &name in &NAMES[1..] {
        assert!(rows[0]["trees"][name].as_array().unwrap().is_empty());
    }
    let owner = AccountPublicKey(hash(&fixture["owner"]).0);
    let recipient = AccountPublicKey(hash(&fixture["allocation"]["recipient"]).0);
    assert_ne!(owner, recipient);
    assert_eq!(rows[0]["owner"]["pubkey"], fixture["owner"]);
    assert_eq!(rows[0]["owner"]["balance"], "100000000000000000000");
    assert_eq!(rows[0]["preset_recipient"]["balance"], "777");
    let allocation = number(&fixture["allocation"]["allocation"]);
    for row in &rows[2..] {
        assert_eq!(
            number(&row["preset_recipient"]["balance"]),
            allocation.add(&777.into())
        );
    }
    let (mut rewards, mut vm) = history(fixture["context"].as_array().unwrap());
    assert_eq!(rewards.len() + rows.len() - 1, 265);
    let identity = Identity::new(
        &NetworkProfile::mainnet(),
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
        blake2b_256(b"Roma-Minerva/carried-AEVM1/OTP26-word64/candidate-only/v1"),
    );
    let directory = Temp::new();
    let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    seed(&db, &rows[0]);
    verify_stored(&db, &rows[..1]);
    let recovery_rows: Vec<_> = fixture["recovery_rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| usize::try_from(r.as_u64().unwrap()).unwrap())
        .collect();
    assert_eq!(recovery_rows, [2, 5, 7]);
    let mut transaction_count = 0;
    let mut reopen_count = 0;
    for index in 1..rows.len() {
        let record = transition(
            &db,
            &rows[index - 1],
            &rows[index],
            &rewards,
            Arc::new(vm.clone()),
        );
        match block(&rows[index]) {
            Block::Key(key) => {
                let id = Header::Key(key.clone()).hash().unwrap();
                vm.selected.insert(key.common.height, id.0);
                vm.headers.insert(
                    id.0,
                    chain_history::HeaderLink {
                        height: key.common.height,
                        previous_key: key.common.previous_key_hash,
                    },
                );
                rewards.insert(
                    id,
                    rewards::Record {
                        header: key,
                        fees: Some(record.fees),
                        reported_fraud: Some(false),
                    },
                );
            }
            Block::Micro(micro) => {
                transaction_count += micro.transactions.len();
            }
        }
        if index == 3 {
            rejected_creation(
                &db,
                &rows[index],
                &fixture["negative"],
                &rewards,
                Arc::new(vm.clone()),
            );
        }
        if index == 4 {
            let Block::Micro(micro) = block(&rows[index]) else {
                panic!("same-generation creation")
            };
            assert_eq!(micro.header.common.previous_hash, hash(&rows[3]["hash"]).0);
            assert_eq!(
                micro.header.common.previous_key_hash,
                hash(&rows[2]["hash"]).0
            );
            assert_eq!(
                micro.transactions[0].transaction().leaf().nonce(),
                &4.into()
            );
        }
        if recovery_rows.contains(&index) {
            db = reopen(db, &directory, &identity, &rows[..=index]);
            reopen_count += 1;
        }
    }
    assert_eq!(transaction_count, 5);
    assert_eq!(reopen_count, 3);
    verify_stored(&db, rows);
    for row in fixture["context"].as_array().unwrap().iter().take(257) {
        assert!(
            db.db.get(marker(hash(&row["hash"]))).unwrap().is_none(),
            "no fabricated historical state"
        );
    }
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, None);
    let record = read_record(&db, hash(&rows[7]["hash"]));
    let trees = record.roots.load(view.source().clone()).unwrap();
    assert_eq!(
        trees.accounts.lookup(owner).unwrap().unwrap().nonce(),
        &5.into()
    );
    assert_eq!(
        trees.accounts.lookup(recipient).unwrap().unwrap().balance(),
        &allocation.add(&777.into())
    );
    check_history(&vm, &key_header(&rows[7]));
}
