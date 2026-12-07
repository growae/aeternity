// Original fa2a6d7 VM5/FATE1 candidate-state execution across Iris with synthetic state
// and header history. This does not certify PoW, public roots, or ancestry.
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
use ae_execution::{
    chain_history,
    contracts::{aevm, fate},
    transactions,
};
use ae_state::{
    calls::{ReturnType, call_id},
    contracts::{Nonce, contract_id},
};
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_tx::{CanonicalTransaction, ContractOperation, TransactionLeaf};
use ae_types::{AccountPublicKey, Id, IdTag, Unsigned};
use ae_vm_fate::{
    machine,
    maps::{
        listing::Overrides,
        order::{Atom, Mixing, Otp26, WordSize},
    },
    value::{ObjectKind, ObjectPayload, Value as FateValue},
};
use num_bigint::{BigInt, Sign};
use serde_json::Value as J;
use std::collections::BTreeMap;

const FIXTURE: &str = include_str!("../../tests/fixtures/erlang_iris_map_listing.json");
const DIGEST: &str = "06e1526875a9498c8fcf2b5fce7945d29cee1ba22fedb1fc303abdb08f0b2acc";
const FIRST: u64 = 441187;
const ANCHOR: u64 = 441443;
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
    [
        b"test/iris-map-listing-candidate-state/".as_slice(),
        &hash.0,
    ]
    .concat()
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
    let Block::Key(key) = block(row) else {
        panic!("key context")
    };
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
fn verify<S: NodeReader + Clone>(trees: &Trees<S, S>, row: &J) {
    assert_eq!(Roots::of(trees), roots(row));
    assert_eq!(trees.roots().hash(), hash(&row["state"]));
    assert_eq!(
        block(row).header().common().state_hash,
        trees.roots().hash().0
    );
    for (name, tree) in collections(trees) {
        assert_eq!(
            entries(tree),
            pairs(&row["trees"][name]),
            "{} {name}",
            row["phase"]
        );
    }
    map_state(
        trees,
        &row["map_observation"],
        block(row).header().common().version,
    );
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
        let trees = record.roots.load(view.source().clone()).unwrap();
        verify(&trees, row);
        receipts(&trees, row);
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
fn map_state<S: NodeReader + Clone>(trees: &Trees<S, S>, expected: &J, protocol: u32) {
    if expected["present"] == false {
        assert!(entries(trees.contracts.tree()).is_empty());
        return;
    }
    let contract = hash(&expected["contract"]).0;
    let (loaded, _) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (5, 3)
    );
    let backend = loaded.store.unwrap();
    let raw = backend.contents().unwrap();
    let decode = |raw: &[u8]| ae_vm_fate::encoding::decode(raw, Default::default()).unwrap();
    assert_eq!(
        decode(&raw[&vec![0, 1]]),
        FateValue::Object(
            ObjectKind::Contract,
            ObjectPayload::Bytes(contract.to_vec())
        )
    );
    assert_eq!(hash(&expected["updater"]).0, contract);
    let FateValue::StoreMap { id, cache } = decode(&raw[&vec![0, 2]]) else {
        panic!("persisted map register")
    };
    assert!(cache.is_empty());
    assert_eq!(id, integer(&number(&expected["logical_id"])));
    assert_eq!(expected["refcount"], 1);
    assert_eq!(raw[&vec![0, 0]], bytes(&expected["metadata_bytes"]));
    let metadata = BTreeMap::from([(
        FateValue::Integer(id.clone()),
        FateValue::Tuple(vec![
            FateValue::Integer(integer(&number(&expected["raw_id"]))),
            FateValue::Integer(1.into()),
            FateValue::Integer(integer(&number(&expected["count"]))),
        ]),
    )]);
    assert_eq!(decode(&raw[&vec![0, 0]]), FateValue::Map(metadata));
    let prefix = ae_vm_fate::store::map_prefix(&integer(&number(&expected["raw_id"])));
    assert_eq!(prefix.as_slice(), bytes(&expected["prefix"]));
    assert_eq!(raw[prefix.as_slice()], [0]);
    assert_eq!(bytes(&expected["marker"]), vec![0]);
    let entries = backend.subtree(&prefix).unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Vec<_>>(),
        pairs(&expected["entries"])
    );
    let decoded: BTreeMap<_, _> = entries
        .iter()
        .map(|(k, v)| (decode(k), decode(v)))
        .collect();
    let count = expected["count"].as_u64().unwrap();
    assert!(matches!(count, 32 | 33));
    let wanted: BTreeMap<_, _> = (1..=count)
        .map(|n| {
            (
                FateValue::Integer(n.into()),
                FateValue::String(b"order".to_vec()),
            )
        })
        .collect();
    assert_eq!(decoded, wanted);
    let encoded =
        ae_vm_fate::encoding::encode(&FateValue::Map(decoded.clone()), Default::default()).unwrap();
    assert_eq!(encoded, bytes(&expected["map_encoded"]));
    assert_eq!(encoded.len() as u64, expected["serialized_map_bytes"]);
    assert!(encoded.len() >= 100);
    let mut namespace = BTreeMap::from([(prefix.as_slice().to_vec(), vec![0])]);
    for (key, value) in entries {
        let mut full = prefix.as_slice().to_vec();
        full.extend_from_slice(&key);
        assert!(namespace.insert(full, value).is_none());
    }
    assert_eq!(
        namespace,
        raw.iter()
            .filter(|(k, _)| k.first() == Some(&1))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<BTreeMap<_, _>>()
    );
    assert_eq!(
        raw.len(),
        namespace.len() + 3,
        "metadata and exactly two registers"
    );
    let version = ae_vm_fate::store::Version::for_protocol(protocol);
    assert_eq!(
        version,
        if protocol == 4 {
            ae_vm_fate::store::Version::Lima
        } else {
            ae_vm_fate::store::Version::Ceres
        }
    );
    assert_eq!(
        expected["storage_backend"],
        if protocol == 4 {
            "aefa_stores_lima"
        } else {
            "aefa_stores_ceres"
        }
    );
    let mut stores = ae_vm_fate::store::Stores::new(version);
    let tree = trees
        .contracts
        .tree()
        .owned_read_only_subtree(&Nibbles::from_bytes(&ae_state::contracts::store_id(
            contract,
        )))
        .unwrap();
    stores.put_contract(
        contract,
        ae_execution::fate_store::Backend(ae_state::contracts::store::Store::new(tree)),
    );
    assert_eq!(
        stores.map_size(&contract, &id, Default::default()).unwrap(),
        FateValue::Integer(count.into())
    );
    for (key, expected) in decoded {
        let (actual, gas) = stores
            .map_lookup(
                &contract,
                &id,
                &key,
                ae_vm_fate::store::Gas::Unmetered,
                Default::default(),
            )
            .unwrap();
        assert_eq!(actual.as_ref(), Some(&expected));
        assert_eq!(gas, ae_vm_fate::store::Gas::Unmetered);
    }
}

fn receipts<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    let Block::Micro(micro) = block(row) else {
        assert!(row["contract_receipts"].as_array().unwrap().is_empty());
        assert!(row["transactions"].as_array().unwrap().is_empty());
        assert!(entries(trees.calls.tree()).is_empty());
        return;
    };
    let expected_transactions = row["transactions"].as_array().unwrap();
    let expected_calls = row["contract_receipts"].as_array().unwrap();
    assert_eq!(micro.transactions.len(), expected_transactions.len());
    assert_eq!(expected_calls.len(), micro.transactions.len());
    let mut final_nonces = BTreeMap::new();
    for ((transaction, wire), expected) in micro
        .transactions
        .iter()
        .zip(expected_transactions)
        .zip(expected_calls)
    {
        assert!(transaction.transaction().layers().is_empty());
        assert_eq!(transaction.encode(), bytes(&wire["signed"]));
        assert_eq!(transaction.hash(), hash(&wire["transaction_hash"]));
        let raw = transaction.transaction().encode();
        assert_eq!(raw, bytes(&wire["unsigned"]));
        assert_eq!(
            ae_codec::object::decode_envelope(&raw).unwrap().version,
            number(&wire["version"])
        );
        assert_eq!(transaction.encode(), bytes(&expected["signed"]));
        assert_eq!(transaction.hash(), hash(&expected["transaction_hash"]));
        let TransactionLeaf::Contract(tx) = transaction.transaction().leaf() else {
            panic!("contract transaction")
        };
        let (target, abi) = match tx.operation() {
            ContractOperation::Create {
                version, deposit, ..
            } => {
                assert_eq!(wire["kind"], "aect_create_tx");
                assert_eq!((version.vm, version.abi), (5, 3));
                assert_eq!(deposit, &0.into());
                (
                    contract_id(tx.signer(), Nonce::Number(tx.nonce())).0,
                    Unsigned::from(u64::from(version.abi)),
                )
            }
            ContractOperation::Call {
                contract,
                abi_version,
                ..
            } => {
                assert_eq!(wire["kind"], "aect_call_tx");
                assert_eq!(contract.tag, IdTag::Contract);
                (contract.value, abi_version.clone())
            }
        };
        final_nonces.insert(tx.signer(), tx.nonce().clone());
        assert_eq!(tx.amount(), &0.into());
        assert_eq!(tx.ttl(), &0.into());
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
        assert_eq!(caller, tx.signer().0);
        assert_eq!(tx.nonce(), &number(&public["caller_nonce"]));
        assert_eq!(tx.gas_price(), &number(&public["gas_price"]));
        assert_eq!(target, contract);
        assert_eq!(target, hash(&expected["call_tree_prefix"]).0);
        assert_eq!(contract, hash(&expected["resolved_contract"]).0);
        let id = call_id(caller, tx.nonce(), target);
        assert_eq!(id, hash(&expected["call_id"]));
        let call = trees.calls.lookup(&target, id.0).unwrap().unwrap();
        assert_eq!(call.id, id.0);
        assert_eq!(call.target(), target.as_slice());
        assert!(call.call_target.is_none());
        assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(call.caller.value, caller);
        assert_eq!(call.contract, contract);
        assert_eq!(call.nonce, number(&public["caller_nonce"]));
        assert_eq!(call.height, number(&public["height"]));
        assert_eq!(call.gas_used, number(&public["gas_used"]));
        assert_eq!(call.gas_price, number(&public["gas_price"]));
        assert_eq!(call.return_type, ReturnType::Ok);
        assert_eq!(
            call.return_value,
            api::decode_as(
                ApiType::ContractBytearray,
                public["return_value"].as_str().unwrap()
            )
            .unwrap()
        );
        let action = &row["action_result"];
        if matches!(tx.operation(), ContractOperation::Create { .. }) {
            assert!(call.return_value.is_empty());
            assert_eq!(action["action"], "create");
            assert_eq!(action["empty_constructor_return"], true);
        } else if action["action"] == "get2" {
            assert_eq!(action["contract_and_store_unchanged"], true);
            assert_eq!(action["matches_accepted_original_pure_helper"], true);
            assert_eq!(call.return_value, bytes(&action["encoded"]));
            let decoded =
                ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap();
            let keys: Vec<_> = action["keys"]
                .as_array()
                .unwrap()
                .iter()
                .map(|n| integer(&number(n)))
                .collect();
            let count = action["count"].as_u64().unwrap();
            assert_eq!(keys.len() as u64, count);
            let ordered = FateValue::List(
                keys.iter()
                    .map(|n| {
                        FateValue::Tuple(vec![
                            FateValue::Integer(n.clone()),
                            FateValue::String(b"order".to_vec()),
                        ])
                    })
                    .collect(),
            );
            assert_eq!(decoded, ordered);
            assert_eq!(
                ae_vm_fate::encoding::encode(&decoded, Default::default()).unwrap(),
                call.return_value
            );
            let sorted: Vec<BigInt> = (1..=count).map(BigInt::from).collect();
            if action["protocol"] == 4 && count == 33 {
                assert_ne!(keys, sorted);
            } else {
                assert_eq!(keys, sorted);
            }
        } else {
            assert_eq!(action["action"], "update_33");
            assert_eq!(action["unit_return"], true);
            assert_eq!(call.return_value, vec![0x3f]);
        }
        assert!(call.log.is_empty());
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
            (loaded.contract.version.vm, loaded.contract.version.abi),
            (5, 3)
        );
        assert_eq!(abi, 3.into());
        assert_eq!(expected["vm_version"], 5);
        assert_eq!(expected["abi_version"], 3);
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
    for (caller, nonce) in final_nonces {
        assert_eq!(
            trees.accounts.lookup(caller).unwrap().unwrap().nonce(),
            &nonce
        );
    }
}
fn transition(
    db: &Database,
    previous: &J,
    row: &J,
    reward_history: &rewards::History,
    vm_history: Arc<chain_history::Snapshot>,
    profile: &J,
) -> repo::Record {
    let view = db.view().unwrap();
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
    let mut recent: Vec<_> = reward_history
        .values()
        .map(|record| record.header.clone())
        .collect();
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
    check_history(&vm_history, &previous_key);
    let fees = configured(profile, vm_history, |config| match &current {
        Block::Key(header) => {
            // The same production candidate-state path as original native
            // apply_node_transactions; this intentionally does not admit PoW.
            let prepared =
                key::prepare(&trees, header, &parent, reward_history, config, &settings).unwrap();
            let gas = key::gas_fees(&trees.calls, settings.max_calls).unwrap();
            assert_eq!(integer(prepared.fees()), &parent.fees + integer(&gas));
            let next = prepared.trees();
            assert!(entries(next.calls.tree()).is_empty());
            assert_eq!(
                entries(next.contracts.tree()),
                entries(trees.contracts.tree())
            );
            let award = prepared.reward().unwrap();
            for (key, amount) in &award.beneficiaries {
                let balance = trees
                    .accounts
                    .lookup(*key)
                    .unwrap()
                    .map_or(0.into(), |account| account.balance().clone());
                let actual = next
                    .accounts
                    .lookup(*key)
                    .unwrap()
                    .map_or(0.into(), |account| account.balance().clone());
                assert_eq!(actual, balance.add(amount));
            }
            let fees = prepared.fees().clone();
            trees = prepared.into_trees();
            fees
        }
        Block::Micro(micro) => {
            assert_eq!(micro.transactions.len(), 1);
            let contract = hash(&row["map_observation"]["contract"]).0;
            let old_contract_leaves = entries(trees.contracts.tree());
            let old_contract = trees
                .contracts
                .lookup_with_code(contract, Default::default())
                .unwrap()
                .map(|(loaded, code)| (code, loaded.store.unwrap().contents().unwrap()));
            let TransactionLeaf::Contract(tx) = micro.transactions[0].transaction().leaf() else {
                panic!("contract transaction")
            };
            let before = trees.accounts.lookup(tx.signer()).unwrap().unwrap();
            let expected_gas = number(&row["contract_receipts"][0]["public"]["gas_used"]);
            let cost = integer(tx.fee()) + integer(tx.gas_price()) * integer(&expected_gas);
            let old_call_count = entries(trees.calls.tree()).len();
            let result =
                execution::pow_micro(micro, &mut trees, &parent, config, &settings.admission)
                    .unwrap_or_else(|error| {
                        panic!(
                            "Iris map transition {} ({}) failed: {error:?}",
                            row["phase"], row["hash"]
                        )
                    });
            assert!(!result.reported_fraud());
            assert_eq!(result.hash(), current.hash().unwrap());
            assert_eq!(result.fees(), &integer(&number(&row["fees"])));
            assert_ne!(result.fees().sign(), Sign::Minus);
            let after = trees.accounts.lookup(tx.signer()).unwrap().unwrap();
            assert_eq!(after.nonce(), &before.nonce().add(&1.into()));
            assert_eq!(integer(after.balance()) + cost, integer(before.balance()));
            let (loaded, code) = trees
                .contracts
                .lookup_with_code(contract, Default::default())
                .unwrap()
                .unwrap();
            assert_eq!(
                (loaded.contract.version.vm, loaded.contract.version.abi),
                (5, 3)
            );
            let new_store = loaded.store.unwrap().contents().unwrap();
            if let Some((old_code, old_store)) = old_contract {
                assert_eq!(code, old_code);
                if row["action_result"]["action"] == "get2" {
                    assert_eq!(new_store, old_store);
                    assert_eq!(entries(trees.contracts.tree()), old_contract_leaves);
                    assert_eq!(row["map_observation"], previous["map_observation"]);
                } else {
                    assert_eq!(row["action_result"]["action"], "update_33");
                    assert_ne!(new_store, old_store);
                    assert_eq!(previous["map_observation"]["count"], 32);
                    assert_eq!(row["map_observation"]["count"], 33);
                }
            } else {
                assert!(matches!(tx.operation(), ContractOperation::Create { .. }));
                assert!(old_contract_leaves.is_empty());
            }
            assert_eq!(entries(trees.calls.tree()).len(), old_call_count + 1);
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
    // The pre-write snapshot remains readable, but is dropped before owner reopen.
    let old_trees = old.roots.load(view.source().clone()).unwrap();
    verify(&old_trees, previous);
    receipts(&old_trees, previous);
    record
}

#[test]
fn vm5_map_listing_carries_32_and_33_entries_across_iris_and_owner_reopens() {
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], "erlang-iris-map-listing-v1");
    assert_eq!(fixture["scope"]["synthetic_state_and_headers"], true);
    assert_eq!(fixture["scope"]["candidate_state_key_execution"], true);
    for field in [
        "mainnet_global_roots",
        "pow_key_admission",
        "genesis_to_anchor_ancestry",
    ] {
        assert_eq!(fixture["scope"][field], false);
    }
    assert_eq!(fixture["scope"]["executed_fate_version"], 1);
    assert_eq!(fixture["scope"]["executed_transactions"], 5);
    assert_eq!(fixture["scope"]["successor_blocks"], 7);
    assert_eq!(fixture["scope"]["declared_unique_blocks"], 265);
    assert_eq!(fixture["scope"]["owner_reopens_per_profile"], 5);
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 8);
    assert_eq!(rows[0]["height"], ANCHOR);
    assert_eq!(rows[5]["height"], ANCHOR + 1);
    assert_eq!(rows[7]["height"], ANCHOR + 2);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(
            block(row).header().common().version,
            if index < 5 { 4 } else { 5 }
        );
        if matches!(index, 0 | 5 | 7) {
            assert!(matches!(block(row), Block::Key(_)));
        } else {
            assert!(matches!(block(row), Block::Micro(_)));
            assert_eq!(row["transactions"].as_array().unwrap().len(), 1);
            assert_eq!(row["contract_receipts"].as_array().unwrap().len(), 1);
        }
    }
    for pair in rows.windows(2) {
        let previous = block(&pair[0]);
        let current = block(&pair[1]);
        assert_eq!(
            current.header().common().previous_hash,
            previous.hash().unwrap().0
        );
        let previous_key = match previous {
            Block::Key(ref key) => Header::Key(key.clone()).hash().unwrap().0,
            Block::Micro(ref micro) => micro.header.common.previous_key_hash,
        };
        assert_eq!(current.header().common().previous_key_hash, previous_key);
    }
    let secret = ae_crypto::Ed25519SecretKey::from_seed(
        &bytes(&fixture["fixture_signing_seed"]).try_into().unwrap(),
    );
    let owner = secret.public_key();
    assert_eq!(rows[0]["trees"]["accounts"].as_array().unwrap().len(), 1);
    for name in NAMES.into_iter().skip(1) {
        assert!(rows[0]["trees"][name].as_array().unwrap().is_empty());
    }
    let Block::Micro(created) = block(&rows[1]) else {
        panic!("create")
    };
    let TransactionLeaf::Contract(create) = created.transactions[0].transaction().leaf() else {
        panic!("create")
    };
    let contract = contract_id(owner, Nonce::Number(create.nonce())).0;
    let ContractOperation::Create {
        code,
        call_data,
        version,
        deposit,
    } = create.operation()
    else {
        panic!("create")
    };
    assert_eq!((version.vm, version.abi), (5, 3));
    assert_eq!(deposit, &0.into());
    assert_eq!(*code, bytes(&fixture["original_wrapper"]));
    assert_eq!(*call_data, bytes(&fixture["original_init_calldata"]));
    let initial_map = (1u64..=32)
        .map(|n| {
            (
                FateValue::Integer(n.into()),
                FateValue::String(b"order".to_vec()),
            )
        })
        .collect();
    assert_eq!(
        *call_data,
        ae_vm_fate::abi::create_calldata(
            b"init",
            vec![
                FateValue::Object(
                    ObjectKind::Contract,
                    ObjectPayload::Bytes(contract.to_vec())
                ),
                FateValue::Map(initial_map)
            ],
            Default::default()
        )
        .unwrap()
    );
    let original = ae_codec::sophia::SophiaCode::decode(code).unwrap();
    assert_eq!(original.byte_code, bytes(&fixture["original_bytecode"]));
    let original_code =
        ae_vm_fate::code::Code::decode(&original.byte_code, Default::default()).unwrap();
    assert!(
        original_code
            .functions
            .contains_key(ae_vm_fate::code::INIT_ID.as_slice())
    );
    let stored_bytes = bytes(&rows[1]["contract_receipts"][0]["contract"]["code"]);
    let stored = ae_codec::sophia::SophiaCode::decode(&stored_bytes).unwrap();
    assert_eq!(stored.version, 3);
    assert_eq!(stored.source_hash, original.source_hash);
    assert_eq!(stored.compiler_version, Some(b"unknown".to_vec()));
    let stored_code =
        ae_vm_fate::code::Code::decode(&stored.byte_code, Default::default()).unwrap();
    let mut stripped = original_code.clone();
    stripped.strip_init().unwrap();
    assert_eq!(stored_code, stripped);
    assert_ne!(stored_bytes, *code);
    let gas = [1401, 85, 185, 87, 2657];
    for (nonce, index) in [1usize, 2, 3, 4, 6].into_iter().enumerate() {
        let row = &rows[index];
        let Block::Micro(micro) = block(row) else {
            unreachable!()
        };
        let TransactionLeaf::Contract(tx) = micro.transactions[0].transaction().leaf() else {
            panic!("contract")
        };
        assert_eq!(tx.signer(), owner);
        assert_eq!(tx.nonce(), &Unsigned::from(nonce as u64 + 1));
        assert_eq!(tx.ttl(), &0.into());
        assert_eq!(tx.amount(), &0.into());
        let prefix = if index == 1 { "create" } else { "call" };
        assert_eq!(tx.fee(), &number(&fixture[format!("{prefix}_fee")]));
        assert_eq!(tx.gas(), &number(&fixture[format!("{prefix}_gas")]));
        assert_eq!(
            tx.gas_price(),
            &number(&fixture[format!("{prefix}_gas_price")])
        );
        assert_eq!(
            row["contract_receipts"][0]["public"]["gas_used"],
            gas[nonce]
        );
        assert_eq!(
            row["contract_receipts"][0]["contract"]["code"],
            rows[1]["contract_receipts"][0]["contract"]["code"]
        );
        if let ContractOperation::Call {
            contract: target,
            abi_version,
            call_data,
        } = tx.operation()
        {
            assert_eq!(*target, Id::new(IdTag::Contract, contract));
            assert_eq!(abi_version, &3.into());
            let label = if index == 3 { "update_33" } else { "get2" };
            assert_eq!(
                *call_data,
                bytes(&fixture["original_calls"][label]["calldata"])
            );
            let (name, args) = if index == 3 {
                (
                    b"update".as_slice(),
                    vec![
                        FateValue::Integer(33.into()),
                        FateValue::Integer(33.into()),
                        FateValue::String(b"order".to_vec()),
                    ],
                )
            } else {
                (b"get2".as_slice(), vec![])
            };
            assert_eq!(
                *call_data,
                ae_vm_fate::abi::create_calldata(name, args, Default::default()).unwrap()
            );
        }
    }
    let before = &rows[4]["action_result"];
    let after = &rows[6]["action_result"];
    assert_eq!(bytes(&rows[2]["action_result"]["encoded"]).len(), 258);
    assert_eq!(bytes(&before["encoded"]).len(), 266);
    assert_eq!(bytes(&after["encoded"]).len(), 266);
    assert_ne!(before["encoded"], after["encoded"]);
    assert_eq!(
        before["keys"],
        serde_json::json!([
            15, 31, 16, 27, 6, 5, 14, 30, 17, 20, 32, 21, 33, 2, 19, 22, 26, 29, 18, 3, 13, 24, 28,
            12, 11, 9, 7, 10, 23, 1, 8, 25, 4
        ])
    );
    assert_eq!(
        after["keys"],
        serde_json::json!((1..=33).collect::<Vec<_>>())
    );
    let network = NetworkProfile::mainnet();
    let original_overrides: Vec<_> = fixture["original_override_table"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (bytes(&pair[0]), bytes(&pair[1])))
        .collect();
    let native_table: Vec<_> = network
        .pre_iris_map_ordering()
        .iter()
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect();
    assert_eq!(original_overrides, native_table);
    let overrides = Overrides::from_encoded(
        network.pre_iris_map_ordering().iter().copied(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(overrides.entries().len(), 1);
    for index in [1usize, 3] {
        let input = ae_vm_fate::encoding::decode(
            &bytes(&rows[index]["map_observation"]["map_encoded"]),
            Default::default(),
        )
        .unwrap();
        assert!(!overrides.entries().any(|(key, _)| key == &input));
    }
    let profiles = fixture["profiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 2);
    assert_ne!(profiles[0], profiles[1]);
    let mut executions = 0;
    for profile in profiles {
        let (mut rewards, mut vm) = history(fixture["context"].as_array().unwrap());
        assert_eq!(rewards.len() + rows.len() - 1, 265);
        let identity = Identity::new(
            &network,
            genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
            blake2b_256(&serde_json::to_vec(profile).unwrap()),
        );
        let directory = Temp::new();
        let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
        seed(&db, &rows[0]);
        verify_stored(&db, &rows[..1]);
        {
            let view = db.view().unwrap();
            let record = read_record(&db, hash(&rows[0]["hash"]));
            let trees = record.roots.load(view.source().clone()).unwrap();
            let account = trees.accounts.lookup(owner).unwrap().unwrap();
            assert_eq!(account.nonce(), &0.into());
            assert_eq!(
                account.balance(),
                &number(&fixture["fixture_signing_balance"])
            );
        }
        let mut reopens = 0;
        for index in 1..rows.len() {
            let record = transition(
                &db,
                &rows[index - 1],
                &rows[index],
                &rewards,
                Arc::new(vm.clone()),
                profile,
            );
            if let Block::Key(key) = block(&rows[index]) {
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
            if matches!(index, 1 | 3 | 4 | 5 | 7) {
                // Last-owner teardown before queries, before/after activation, and closing.
                db = reopen(db, &directory, &identity, &rows[..=index]);
                reopens += 1;
            }
            executions += 1;
        }
        assert_eq!(reopens, 5);
        verify_stored(&db, rows);
        for row in fixture["context"].as_array().unwrap().iter().take(257) {
            assert!(db.db.get(marker(hash(&row["hash"]))).unwrap().is_none());
        }
        let view = db.view().unwrap();
        let record = read_record(&db, hash(&rows[7]["hash"]));
        let trees = record.roots.load(view.source().clone()).unwrap();
        assert_eq!(
            trees.accounts.lookup(owner).unwrap().unwrap().nonce(),
            &5.into()
        );
        assert_eq!(
            trees
                .accounts
                .lookup(AccountPublicKey(contract))
                .unwrap()
                .unwrap()
                .balance(),
            &0.into()
        );
        assert!(entries(trees.calls.tree()).is_empty());
        check_history(&vm, &key_header(&rows[7]));
    }
    assert_eq!(
        executions, 14,
        "seven carried transitions under each unnormalized native profile"
    );
}

fn configured<R>(
    profile: &J,
    history: Arc<chain_history::Snapshot>,
    f: impl FnOnce(&transactions::Config<'_>) -> R,
) -> R {
    let network = NetworkProfile::mainnet();
    assert_eq!(profile["word_size"], 64);
    let atoms = profile["atoms"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                Atom::from_name(row[0].as_str().unwrap()).unwrap(),
                u32::try_from(row[1].as_u64().unwrap()).unwrap(),
            )
        })
        .collect();
    let order = Otp26::new(WordSize::Bits64, Mixing::Crc32c, atoms).unwrap();
    assert_eq!(
        u64::from(
            order
                .hash(&FateValue::Integer(0.into()), Default::default())
                .unwrap()
        ),
        profile["hash_zero"].as_u64().unwrap()
    );
    let vm = machine::Context {
        current_contract: [0; 32],
        vm_version: ae_vm_fate::types::Version::One,
        in_auth: false,
        on_chain: true,
        reserved_gas: 0.into(),
        arithmetic_word_size: WordSize::Bits64,
        unicode_profile: ae_vm_fate::unicode::Profile::Otp26Unicode15,
        bls_profile: ae_crypto::bls::Profile::Mcl11976beLlvm64VintArm64,
    };
    let overrides = Overrides::from_encoded(
        network.pre_iris_map_ordering().iter().copied(),
        Default::default(),
    )
    .unwrap();
    // Production key/micro execution binds the actual header environment.
    // Both engines retain the same explicit synthetic ancestry snapshot.
    let environment = machine::program::remote::context::Environment {
        auth_tx_hash: None,
        origin: [0; 32],
        gas_price: 0.into(),
        fee: 0.into(),
        beneficiary: [0; 32],
        timestamp: 0.into(),
        difficulty: 0.into(),
        block_gas_limit: 6_000_000.into(),
        network_id: network.network_id().to_vec(),
        consensus: machine::program::remote::context::Consensus::Pow,
        key_hash: [0; 32],
    };
    let fate = fate::Config {
        control: None,
        context: &vm,
        order: &order,
        overrides: &overrides,
        environment: &environment,
        history: history.clone(),
        auth_tx: None,
        metering_floor: None,
        diagnostic_profile: ae_vm_fate::diagnostic::Profile::Test,
    };
    let aevm = aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash: [0; 32],
            history: history.clone(),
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
        fate: Some(&fate),
        aevm: Some(&aevm),
        ..transactions::Config::primitives(&network)
    })
}
