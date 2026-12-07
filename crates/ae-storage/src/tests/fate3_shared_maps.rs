// Original fa2a6d7 VM8/FATE3 candidate-state execution with synthetic state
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
    value::Value as FateValue,
};
use num_bigint::{BigInt, Sign};
use serde_json::Value as J;
use std::collections::BTreeMap;

const FIXTURE: &str = include_str!("../../tests/fixtures/erlang_fate3_shared_maps.json");
const DIGEST: &str = "6c81c50b3446c0e328b3c657f5bc9189be45913dad944a266de3b80081a8f45c";
const FIRST: u64 = 942868;
const ANCHOR: u64 = 943124;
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
        b"test/fate3-shared-maps-candidate-state/".as_slice(),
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
    shared_maps(trees, &row["shared_observation"]);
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
fn state_map(state: &J) -> BTreeMap<FateValue, FateValue> {
    state
        .as_array()
        .unwrap()
        .iter()
        .map(|outer| {
            let rows = outer["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| {
                    let cells = row["cells"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|cell| {
                            (
                                FateValue::Integer(integer(&number(&cell["z"]))),
                                FateValue::Integer(integer(&number(&cell["value"]))),
                            )
                        })
                        .collect();
                    (
                        FateValue::Integer(integer(&number(&row["y"]))),
                        FateValue::Map(cells),
                    )
                })
                .collect();
            (
                FateValue::Integer(integer(&number(&outer["x"]))),
                FateValue::Map(rows),
            )
        })
        .collect()
}
fn child_for(observation: &J, x: u64) -> &J {
    observation["persistent_children"]
        .as_array()
        .unwrap()
        .iter()
        .find(|child| {
            child["aliases"]
                .as_array()
                .unwrap()
                .iter()
                .any(|alias| alias.as_u64() == Some(x))
        })
        .unwrap()
}
fn shared_maps<S: NodeReader + Clone>(trees: &Trees<S, S>, expected: &J) {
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
        (8, 3)
    );
    let backend = loaded.store.unwrap();
    let store = backend.contents().unwrap();
    let decode = |raw: &[u8]| ae_vm_fate::encoding::decode(raw, Default::default()).unwrap();
    let registers = expected["register_bytes"].as_array().unwrap();
    assert_eq!(registers.len(), 4);
    for (index, raw) in registers.iter().enumerate() {
        let key = vec![0, u8::try_from(index + 1).unwrap()];
        assert_eq!(store[&key], bytes(raw));
        if index < 3 {
            assert_eq!(decode(&store[&key]), FateValue::Integer(5.into()));
            assert_eq!(expected["dimensions"][index], 5);
        }
    }
    let register = decode(&store[&vec![0, 4]]);
    let FateValue::StoreMap {
        id: parent_id,
        cache,
    } = &register
    else {
        panic!("persistent outer map")
    };
    assert!(cache.is_empty());
    let parent = &expected["parent"];
    assert_eq!(*parent_id, integer(&number(&parent["logical_id"])));
    assert_eq!(parent["refcount"], 1);
    assert_eq!(store[&vec![0, 0]], bytes(&expected["metadata_bytes"]));
    let children = expected["persistent_children"].as_array().unwrap();
    let descriptors: Vec<_> = std::iter::once(parent).chain(children.iter()).collect();
    let metadata: BTreeMap<_, _> = descriptors
        .iter()
        .map(|entry| {
            (
                FateValue::Integer(integer(&number(&entry["logical_id"]))),
                FateValue::Tuple(vec![
                    FateValue::Integer(integer(&number(&entry["raw_id"]))),
                    FateValue::Integer(integer(&number(&entry["refcount"]))),
                    FateValue::Integer(integer(&number(&entry["size"]))),
                ]),
            )
        })
        .collect();
    assert_eq!(metadata.len(), descriptors.len());
    assert_eq!(decode(&store[&vec![0, 0]]), FateValue::Map(metadata));
    let raw_ids: std::collections::BTreeSet<_> = descriptors
        .iter()
        .map(|entry| integer(&number(&entry["raw_id"])))
        .collect();
    assert_eq!(raw_ids.len(), descriptors.len());
    let mut stores = ae_vm_fate::store::Stores::new(ae_vm_fate::store::Version::Ceres);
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
    let mut decoded_maps = BTreeMap::new();
    let mut map_rows = BTreeMap::new();
    for entry in descriptors {
        let id = integer(&number(&entry["logical_id"]));
        let raw_id = integer(&number(&entry["raw_id"]));
        let prefix = ae_vm_fate::store::map_prefix(&raw_id);
        assert_eq!(prefix.as_slice(), bytes(&entry["prefix"]));
        assert_eq!(store[prefix.as_slice()], bytes(&entry["marker"]));
        assert_eq!(store[prefix.as_slice()], [0]);
        let raw = backend.subtree(&prefix).unwrap();
        assert_eq!(
            raw.iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<Vec<_>>(),
            pairs(&entry["entries"])
        );
        let decoded: BTreeMap<_, _> = raw
            .iter()
            .map(|(key, value)| (decode(key), decode(value)))
            .collect();
        assert_eq!(decoded.len() as u64, entry["size"]);
        assert_eq!(
            stores.map_size(&contract, &id, Default::default()).unwrap(),
            FateValue::Integer(decoded.len().into())
        );
        for (key, expected) in &decoded {
            let (value, gas) = stores
                .map_lookup(
                    &contract,
                    &id,
                    key,
                    ae_vm_fate::store::Gas::Unmetered,
                    Default::default(),
                )
                .unwrap();
            assert_eq!(value.as_ref(), Some(expected));
            assert_eq!(gas, ae_vm_fate::store::Gas::Unmetered);
        }
        assert!(decoded_maps.insert(id, decoded).is_none());
        assert!(
            map_rows
                .insert(prefix.as_slice().to_vec(), vec![0])
                .is_none()
        );
        for (key, value) in raw {
            let mut full = prefix.as_slice().to_vec();
            full.extend_from_slice(&key);
            assert!(map_rows.insert(full, value).is_none());
        }
    }
    let actual_map_rows: BTreeMap<_, _> = store
        .iter()
        .filter(|(key, _)| key.first() == Some(&1))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(map_rows, actual_map_rows);
    assert_eq!(
        store.len(),
        map_rows.len() + 5,
        "metadata, four registers and exact map namespace only"
    );
    let state = state_map(&expected["state"]);
    assert_eq!(state.len(), 5);
    let parent_values = &decoded_maps[parent_id];
    assert_eq!(parent_values.len(), state.len());
    let mut aliases: BTreeMap<BigInt, Vec<BigInt>> = BTreeMap::new();
    let mut inline_children = Vec::new();
    for (key, expected_child) in &state {
        let FateValue::Integer(x) = key else {
            unreachable!()
        };
        let FateValue::Map(middle) = expected_child else {
            unreachable!()
        };
        assert_eq!(middle.len(), 5);
        for inner in middle.values() {
            assert!(matches!(inner, FateValue::Map(cells) if cells.len() == 5));
            assert!(
                ae_vm_fate::encoding::encode(inner, Default::default())
                    .unwrap()
                    .len()
                    < 100
            );
        }
        match &parent_values[key] {
            FateValue::StoreMap { id, cache } => {
                assert!(cache.is_empty());
                assert_eq!(&FateValue::Map(decoded_maps[id].clone()), expected_child);
                aliases.entry(id.clone()).or_default().push(x.clone());
            }
            FateValue::Map(inline) => {
                assert_eq!(&FateValue::Map(inline.clone()), expected_child);
                let encoded =
                    ae_vm_fate::encoding::encode(expected_child, Default::default()).unwrap();
                assert!(encoded.len() < 100);
                let found = expected["inline_children"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|entry| integer(&number(&entry["x"])) == *x)
                    .unwrap();
                assert_eq!(encoded, bytes(&found["encoded"]));
                inline_children.push(x.clone());
            }
            other => panic!("unexpected shared child {other:?}"),
        }
    }
    assert_eq!(aliases.len(), children.len());
    for child in children {
        let id = integer(&number(&child["logical_id"]));
        let actual = &aliases[&id];
        let expected_aliases: Vec<_> = child["aliases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| integer(&number(x)))
            .collect();
        assert_eq!(actual, &expected_aliases);
        assert_eq!(actual.len() as u64, child["refcount"]);
    }
    assert_eq!(
        inline_children,
        expected["inline_children"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| integer(&number(&entry["x"])))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        ae_vm_fate::encoding::encode(&FateValue::Map(state), Default::default())
            .unwrap()
            .len() as u64,
        expected["logical_serialized_bytes"]
    );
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
                assert_eq!((version.vm, version.abi), (8, 3));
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
        if matches!(tx.operation(), ContractOperation::Create { .. }) {
            // Original successful constructor receipt is empty, not encoded unit.
            assert!(call.return_value.is_empty());
            assert!(row["action_result"].is_null());
        } else if row["action_result"]["entrypoint"] == "getState" {
            let query = &row["action_result"];
            assert_eq!(query["contract_and_store_unchanged"], true);
            assert_eq!(call.return_value, bytes(&query["encoded"]));
            let decoded =
                ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap();
            assert_eq!(
                decoded,
                FateValue::Tuple(vec![
                    FateValue::Integer(5.into()),
                    FateValue::Integer(5.into()),
                    FateValue::Integer(5.into()),
                    FateValue::Map(state_map(&query["state"])),
                ])
            );
            assert_eq!(
                ae_vm_fate::encoding::encode(&decoded, Default::default()).unwrap(),
                call.return_value
            );
        } else {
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
            (8, 3)
        );
        assert_eq!(abi, 3.into());
        assert_eq!(expected["vm_version"], 8);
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
            let contract = hash(&row["shared_observation"]["contract"]).0;
            let old_contract_leaves = entries(trees.contracts.tree());
            let old_contract = trees
                .contracts
                .lookup_with_code(contract, Default::default())
                .unwrap()
                .map(|(loaded, code)| (code, loaded.store.unwrap().contents().unwrap()));
            let mut charged: BTreeMap<AccountPublicKey, (Unsigned, BigInt)> = BTreeMap::new();
            for (transaction, expected) in micro
                .transactions
                .iter()
                .zip(row["contract_receipts"].as_array().unwrap())
            {
                let TransactionLeaf::Contract(tx) = transaction.transaction().leaf() else {
                    panic!("contract transaction")
                };
                let (count, cost) = charged.entry(tx.signer()).or_insert((0.into(), 0.into()));
                *count = count.add(&1.into());
                *cost += integer(tx.fee())
                    + integer(tx.gas_price()) * integer(&number(&expected["public"]["gas_used"]));
            }
            let old_accounts: BTreeMap<_, _> = charged
                .keys()
                .map(|key| (*key, trees.accounts.lookup(*key).unwrap().unwrap()))
                .collect();
            let result =
                execution::pow_micro(micro, &mut trees, &parent, config, &settings.admission)
                    .unwrap_or_else(|error| {
                        panic!(
                            "shared-map transition {} ({}) from {} failed under {:?}, maximum advances {}: {error:?}",
                            row["phase"], row["hash"], previous["hash"], config.fate_limits, config.maximum_fate_steps
                        )
                    });
            assert!(!result.reported_fraud());
            assert_eq!(result.hash(), current.hash().unwrap());
            assert_eq!(result.fees(), &integer(&number(&row["fees"])));
            assert_ne!(result.fees().sign(), Sign::Minus);
            let (loaded, code) = trees
                .contracts
                .lookup_with_code(contract, Default::default())
                .unwrap()
                .unwrap();
            assert_eq!(
                (loaded.contract.version.vm, loaded.contract.version.abi),
                (8, 3)
            );
            let new_store = loaded.store.unwrap().contents().unwrap();
            assert_eq!(micro.transactions.len(), 1);
            if let Some((old_code, old_store)) = old_contract {
                assert_eq!(code, old_code);
                let prefix_rows = |store: &BTreeMap<Vec<u8>, Vec<u8>>, prefix: &[u8]| {
                    store
                        .iter()
                        .filter(|(key, _)| key.starts_with(prefix))
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect::<Vec<_>>()
                };
                let before = &previous["shared_observation"];
                let after = &row["shared_observation"];
                // Existing unrelated branches retain their exact raw entries.
                for x in [4, 5] {
                    let old = child_for(before, x);
                    assert_eq!(child_for(after, x), old);
                    let prefix = bytes(&old["prefix"]);
                    assert_eq!(
                        prefix_rows(&new_store, &prefix),
                        prefix_rows(&old_store, &prefix)
                    );
                }
                let action = &row["action_result"];
                if action["alias_count_two"] == true {
                    let shared = &action["shared_child"];
                    assert_eq!(shared, child_for(after, 1));
                    assert_eq!(shared, child_for(after, 2));
                    assert_eq!(child_for(before, 2)["logical_id"], shared["logical_id"]);
                    assert_eq!(child_for(before, 2)["refcount"], 1);
                    assert_eq!(shared["refcount"], 2);
                    let prefix = bytes(&shared["prefix"]);
                    assert_eq!(
                        prefix_rows(&new_store, &prefix),
                        prefix_rows(&old_store, &prefix)
                    );
                }
                if action["copy_on_write"] == true {
                    let original = &action["original_child"];
                    let new = &action["new_child"];
                    assert_eq!(child_for(before, 1), child_for(before, 2));
                    assert_eq!(child_for(before, 1)["refcount"], 2);
                    assert_eq!(original, child_for(after, 2));
                    assert_eq!(new, child_for(after, 1));
                    assert_eq!(original["refcount"], 1);
                    assert_eq!(new["refcount"], 1);
                    assert_ne!(original["logical_id"], new["logical_id"]);
                    assert_ne!(original["raw_id"], new["raw_id"]);
                    let prefix = bytes(&original["prefix"]);
                    assert_eq!(
                        prefix_rows(&new_store, &prefix),
                        prefix_rows(&old_store, &prefix)
                    );
                    let created_prefix = bytes(&new["prefix"]);
                    assert!(!old_store.keys().any(|key| key.starts_with(&created_prefix)));
                    assert!(new_store.keys().any(|key| key.starts_with(&created_prefix)));
                }
                if !action["deleted_child"].is_null() {
                    let removed = &action["deleted_child"];
                    assert_eq!(removed, child_for(before, 2));
                    assert_eq!(removed["refcount"], 1);
                    let prefix = bytes(&removed["prefix"]);
                    assert!(old_store.keys().any(|key| key.starts_with(&prefix)));
                    assert!(!new_store.keys().any(|key| key.starts_with(&prefix)));
                    let metadata =
                        ae_vm_fate::encoding::decode(&new_store[&vec![0, 0]], Default::default())
                            .unwrap();
                    let FateValue::Map(metadata) = metadata else {
                        panic!("metadata")
                    };
                    assert!(!metadata.contains_key(&FateValue::Integer(integer(&number(
                        &removed["logical_id"]
                    )))));
                    let raw_id = FateValue::Integer(integer(&number(&removed["raw_id"])));
                    assert!(metadata.values().all(
                        |value| matches!(value, FateValue::Tuple(fields) if fields[0] != raw_id)
                    ));
                    let modified = child_for(before, 1);
                    assert_eq!(child_for(after, 1), modified);
                    let prefix = bytes(&modified["prefix"]);
                    assert_eq!(
                        prefix_rows(&new_store, &prefix),
                        prefix_rows(&old_store, &prefix)
                    );
                    assert_eq!(&action["original_x3_now_shared"], child_for(after, 2));
                    assert_eq!(child_for(after, 2), child_for(after, 3));
                    assert_eq!(
                        child_for(after, 3)["logical_id"],
                        child_for(before, 3)["logical_id"]
                    );
                    assert_eq!(child_for(after, 3)["refcount"], 2);
                    let prefix = bytes(&child_for(before, 3)["prefix"]);
                    assert_eq!(
                        prefix_rows(&new_store, &prefix),
                        prefix_rows(&old_store, &prefix)
                    );
                    for key in [
                        "logical_metadata_absent",
                        "raw_marker_and_entries_absent",
                        "modified_sibling_unchanged",
                    ] {
                        assert_eq!(action[key], true);
                    }
                }
                if action["entrypoint"] != "getState" {
                    assert_ne!(
                        new_store, old_store,
                        "copy/write/drop changes carried storage"
                    );
                } else {
                    assert_eq!(
                        new_store, old_store,
                        "getState does not finalize a changed store"
                    );
                    assert_eq!(entries(trees.contracts.tree()), old_contract_leaves);
                    assert_eq!(after, before);
                }
            } else {
                assert!(
                    matches!(micro.transactions[0].transaction().leaf(), TransactionLeaf::Contract(tx) if matches!(tx.operation(), ContractOperation::Create { .. }))
                );
            }
            // Every prior receipt remains in this single generation until the
            // closing key; querying does not erase earlier calls.
            assert_eq!(
                entries(trees.calls.tree()).len(),
                entries(old.roots.load(view.source().clone()).unwrap().calls.tree()).len() + 1
            );
            for (caller, (count, cost)) in charged {
                let before = &old_accounts[&caller];
                let after = trees.accounts.lookup(caller).unwrap().unwrap();
                assert_eq!(after.nonce(), &before.nonce().add(&count));
                assert_eq!(integer(after.balance()) + cost, integer(before.balance()));
            }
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
    // This snapshot was opened before execution and kept through the write.
    // Old roots/calls/store remain readable; it is dropped before owner reopen.
    let old_trees = old.roots.load(view.source().clone()).unwrap();
    verify(&old_trees, previous);
    receipts(&old_trees, previous);
    record
}

#[test]
fn vm8_shared_maps_copy_on_write_and_last_reference_reclamation_survive_owner_reopens() {
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], "erlang-fate3-shared-maps-v1");
    for field in [
        "synthetic_state_and_headers",
        "candidate_state_key_execution",
        "nested_last_reference_removal",
        "shared_persistent_aliases",
        "copy_on_write",
    ] {
        assert_eq!(fixture["scope"][field], true);
    }
    for field in [
        "mainnet_global_roots",
        "pow_key_admission",
        "genesis_to_anchor_ancestry",
        "hamt_order_discriminating",
        "physical_database_compaction",
    ] {
        assert_eq!(fixture["scope"][field], false);
    }
    assert_eq!(fixture["scope"]["executed_fate_version"], 3);
    assert_eq!(fixture["scope"]["executed_transactions"], 5);
    assert_eq!(fixture["scope"]["decoded_original_templates"], 0);
    assert_eq!(fixture["scope"]["total_signed_inputs"], 5);
    assert_eq!(fixture["scope"]["successor_blocks"], 6);
    assert_eq!(fixture["scope"]["declared_unique_blocks"], 264);
    assert_eq!(fixture["scope"]["owner_reopens_per_profile"], 5);
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    assert_eq!(rows[0]["height"], ANCHOR);
    assert_eq!(rows[6]["height"], ANCHOR + 1);
    assert!(matches!(block(&rows[0]), Block::Key(_)));
    assert!(matches!(block(&rows[6]), Block::Key(_)));
    for row in &rows[1..6] {
        assert!(matches!(block(row), Block::Micro(_)));
        assert_eq!(row["height"], ANCHOR);
        assert_eq!(row["transactions"].as_array().unwrap().len(), 1);
        assert_eq!(row["contract_receipts"].as_array().unwrap().len(), 1);
    }
    for row in rows {
        assert_eq!(block(row).header().common().version, 6);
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
    let owner = ae_crypto::Ed25519SecretKey::from_seed(
        &bytes(&fixture["fixture_signing_seeds"]["owner"])
            .try_into()
            .unwrap(),
    )
    .public_key();
    let other = ae_crypto::Ed25519SecretKey::from_seed(
        &bytes(&fixture["fixture_signing_seeds"]["other"])
            .try_into()
            .unwrap(),
    )
    .public_key();
    assert_ne!(owner, other);
    assert_eq!(rows[0]["trees"]["accounts"].as_array().unwrap().len(), 2);
    assert!(rows[0]["trees"]["contracts"].as_array().unwrap().is_empty());
    let Block::Micro(created) = block(&rows[1]) else {
        panic!("constructor")
    };
    let TransactionLeaf::Contract(create) = created.transactions[0].transaction().leaf() else {
        panic!("constructor")
    };
    assert_eq!(create.signer(), owner);
    assert_eq!(create.nonce(), &1.into());
    assert_eq!(create.ttl(), &0.into());
    assert_eq!(create.fee(), &number(&fixture["create_fee"]));
    assert_eq!(create.gas(), &number(&fixture["create_gas"]));
    assert_eq!(create.gas_price(), &number(&fixture["create_gas_price"]));
    assert_eq!(create.amount(), &0.into());
    let ContractOperation::Create {
        code,
        call_data,
        version,
        deposit,
    } = create.operation()
    else {
        panic!("create")
    };
    assert_eq!((version.vm, version.abi), (8, 3));
    assert_eq!(deposit, &0.into());
    assert_eq!(*code, bytes(&fixture["original_wrapper"]));
    assert_eq!(*call_data, bytes(&fixture["original_init_calldata"]));
    assert_eq!(
        *call_data,
        ae_vm_fate::abi::create_calldata(b"init", vec![], Default::default()).unwrap()
    );
    let contract = contract_id(owner, Nonce::Number(create.nonce())).0;
    for (index, label, function, args) in [
        (2, "copy_alias", b"copy_l1".as_slice(), vec![1, 2]),
        (
            3,
            "write_alias",
            b"write_val".as_slice(),
            vec![1, 1, 1, 7777],
        ),
        (4, "drop_original", b"copy_l1".as_slice(), vec![2, 3]),
        (5, "get_state", b"getState".as_slice(), vec![]),
    ] {
        let Block::Micro(micro) = block(&rows[index]) else {
            unreachable!()
        };
        let TransactionLeaf::Contract(tx) = micro.transactions[0].transaction().leaf() else {
            panic!("call")
        };
        assert_eq!(tx.signer(), owner);
        assert_eq!(tx.nonce(), &Unsigned::from(index as u64));
        assert_eq!(tx.ttl(), &0.into());
        assert_eq!(tx.amount(), &0.into());
        assert_eq!(tx.fee(), &number(&fixture["call_fee"]));
        assert_eq!(tx.gas(), &number(&fixture["call_gas"]));
        assert_eq!(tx.gas_price(), &number(&fixture["call_gas_price"]));
        let ContractOperation::Call {
            contract: target,
            abi_version,
            call_data,
        } = tx.operation()
        else {
            panic!("call")
        };
        assert_eq!(*target, Id::new(IdTag::Contract, contract));
        assert_eq!(abi_version, &3.into());
        assert_eq!(
            *call_data,
            bytes(&fixture["original_calls"][label]["calldata"])
        );
        assert_eq!(
            *call_data,
            ae_vm_fate::abi::create_calldata(
                function,
                args.into_iter()
                    .map(|x| FateValue::Integer(x.into()))
                    .collect(),
                Default::default()
            )
            .unwrap()
        );
    }
    let gas = [49783, 7235, 18029, 7235, 609235];
    for (index, row) in rows.iter().enumerate().skip(1) {
        let obs = &row["shared_observation"];
        assert_eq!(hash(&obs["contract"]).0, contract);
        assert_eq!(obs["parent"]["raw_id"], 4);
        assert_eq!(
            obs["parent"]["logical_id"],
            match index {
                1 => 4,
                3 => 6,
                _ => 5,
            }
        );
        let children = obs["persistent_children"].as_array().unwrap();
        assert_eq!(children.len(), if index == 3 { 5 } else { 4 });
        for x in [4, 5] {
            assert_eq!(
                child_for(obs, x),
                child_for(&rows[1]["shared_observation"], x)
            );
        }
        if index == 1 {
            assert_eq!(obs["inline_children"].as_array().unwrap().len(), 1);
            assert_eq!(obs["inline_children"][0]["x"], 1);
        } else {
            assert!(obs["inline_children"].as_array().unwrap().is_empty());
        }
        for outer in obs["state"].as_array().unwrap() {
            let x = outer["x"].as_u64().unwrap();
            for middle in outer["rows"].as_array().unwrap() {
                let y = middle["y"].as_u64().unwrap();
                for cell in middle["cells"].as_array().unwrap() {
                    let z = cell["z"].as_u64().unwrap();
                    let source_x = if index >= 4 && x == 2 {
                        3
                    } else if index >= 2 && x == 1 {
                        2
                    } else {
                        x
                    };
                    let value = if index >= 3 && (x, y, z) == (1, 1, 1) {
                        7777
                    } else {
                        100 * source_x + 10 * y + z
                    };
                    assert_eq!(cell["value"], value);
                }
            }
        }
        for call in row["contract_receipts"].as_array().unwrap() {
            assert_eq!(call["contract"]["code"], fixture["original_wrapper"]);
            assert_eq!(call["public"]["gas_used"], gas[index - 1]);
            assert!(call["public"]["log"].as_array().unwrap().is_empty());
        }
    }
    assert_eq!(
        child_for(&rows[2]["shared_observation"], 1),
        child_for(&rows[2]["shared_observation"], 2)
    );
    assert_eq!(child_for(&rows[2]["shared_observation"], 1)["refcount"], 2);
    assert_ne!(
        child_for(&rows[3]["shared_observation"], 1)["logical_id"],
        child_for(&rows[3]["shared_observation"], 2)["logical_id"]
    );
    assert_eq!(rows[4]["action_result"]["deleted_child"]["logical_id"], 0);
    assert_eq!(rows[4]["action_result"]["deleted_child"]["raw_id"], 0);
    assert_eq!(
        rows[4]["action_result"]["deleted_child"]["prefix"],
        "0100000000"
    );
    assert_eq!(
        child_for(&rows[4]["shared_observation"], 2),
        child_for(&rows[4]["shared_observation"], 3)
    );
    assert_eq!(child_for(&rows[4]["shared_observation"], 3)["refcount"], 2);
    assert_eq!(bytes(&rows[5]["action_result"]["encoded"]).len(), 687);
    let profiles = fixture["profiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 2);
    assert_ne!(profiles[0], profiles[1]);
    let mut executions = 0;
    for profile in profiles {
        let (mut rewards, mut vm) = history(fixture["context"].as_array().unwrap());
        assert_eq!(rewards.len() + rows.len() - 1, 264);
        let identity = Identity::new(
            &NetworkProfile::mainnet(),
            genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
            blake2b_256(&serde_json::to_vec(profile).unwrap()),
        );
        let directory = Temp::new();
        let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
        seed(&db, &rows[0]);
        verify_stored(&db, &rows[..1]);
        let mut reopens = 0;
        {
            let view = db.view().unwrap();
            let record = read_record(&db, hash(&rows[0]["hash"]));
            let trees = record.roots.load(view.source().clone()).unwrap();
            for key in [owner, other] {
                let account = trees.accounts.lookup(key).unwrap().unwrap();
                assert_eq!(account.nonce(), &0.into());
                assert_eq!(
                    account.balance(),
                    &number(&fixture["fixture_signing_balance"])
                );
            }
        }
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
            if matches!(index, 1 | 2 | 3 | 4 | 6) {
                // Actual last-owner teardown before alias, write, drop and getState,
                // then after closing. No expected later row is ever seeded.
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
        let record = read_record(&db, hash(&rows[6]["hash"]));
        let final_trees = record.roots.load(view.source().clone()).unwrap();
        assert_eq!(
            final_trees.accounts.lookup(owner).unwrap().unwrap().nonce(),
            &5.into()
        );
        let untouched = final_trees.accounts.lookup(other).unwrap().unwrap();
        assert_eq!(untouched.nonce(), &0.into());
        assert_eq!(
            untouched.balance(),
            &number(&fixture["fixture_signing_balance"])
        );
        assert_eq!(
            final_trees
                .accounts
                .lookup(AccountPublicKey(contract))
                .unwrap()
                .unwrap()
                .balance(),
            &0.into()
        );
        assert!(entries(final_trees.calls.tree()).is_empty());
        shared_maps(&final_trees, &rows[6]["shared_observation"]);
        check_history(&vm, &key_header(&rows[6]));
    }
    assert_eq!(
        executions, 12,
        "six carried transitions under each actual unnormalized profile"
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
        vm_version: ae_vm_fate::types::Version::Three,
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
        // Caller work is cumulative across the nested List.foldl constructor.
        // Keep depth, bytes, steps and the external runner bounds unchanged.
        // This explicit fixture budget does not attest production defaults.
        fate_limits: ae_vm_fate::Limits {
            max_depth: 256,
            max_nodes: 8_000_000,
            max_bytes: 64 * 1024 * 1024,
        },
        ..transactions::Config::primitives(&network)
    })
}

#[path = "fate3_shared_maps/measurement.rs"]
mod measurement;
