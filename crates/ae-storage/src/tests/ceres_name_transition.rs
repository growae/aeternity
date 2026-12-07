// Original fa2a6d7 candidate-state execution across Ceres, with synthetic state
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
    names::{Name, NamePointerResolver, Pointer, PointerValue},
};
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_tx::{CanonicalTransaction, ContractOperation, NameOperation, TransactionLeaf};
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

const FIXTURE: &str = include_str!("../../tests/fixtures/erlang_ceres_name_continuous.json");
const DIGEST: &str = "1a25d4aae999601bbada14fa9a82a51433225017edc2d4848899671822961d0f";
const FIRST: u64 = 941442;
const ANCHOR: u64 = 941698;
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
    [b"test/ceres-name-candidate-state/".as_slice(), &hash.0].concat()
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
fn verify<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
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
    let expected = &row["name_observation"];
    let name_hash = hash(&expected["hash"]).0;
    let name = trees.names.name(name_hash).unwrap().unwrap();
    let raw = name.serialize().unwrap();
    assert_eq!(raw, bytes(&expected["encoded"]));
    assert_eq!(
        ae_codec::object::decode_envelope(&raw).unwrap().version,
        number(&expected["version"])
    );
    assert_eq!(name.hash, name_hash);
    assert_eq!(
        name.owner,
        Id::new(IdTag::Account, hash(&expected["owner"]).0)
    );
    assert_eq!(name.status, expected["status"].as_str().unwrap().as_bytes());
    assert_eq!(name.expires_by, number(&expected["ttl"]));
    assert_eq!(name.client_ttl, number(&expected["client_ttl"]));
    assert_eq!(
        trees
            .names
            .resolve_id(name_hash, b"contract_pubkey")
            .unwrap(),
        Id::new(IdTag::Contract, hash(&expected["contract_pointer"]).0)
    );
    let pointers = expected["pointers"].as_array().unwrap();
    assert_eq!(name.pointers.len(), pointers.len());
    for (pointer, expected) in name.pointers.iter().zip(pointers) {
        assert_eq!(pointer.key, expected["key"].as_str().unwrap().as_bytes());
        assert_eq!(
            pointer.key,
            api::decode_as(
                ApiType::Bytearray,
                expected["encoded_key"].as_str().unwrap()
            )
            .unwrap()
        );
        match &pointer.value {
            PointerValue::Id(id) => {
                assert_eq!(id.tag, IdTag::Contract);
                assert_eq!(
                    id.value.as_slice(),
                    api::decode_as(ApiType::ContractPubkey, expected["id"].as_str().unwrap())
                        .unwrap()
                );
            }
            PointerValue::Data(data) => assert_eq!(
                *data,
                api::decode_as(ApiType::Bytearray, expected["id"].as_str().unwrap()).unwrap()
            ),
        }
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
fn receipts<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    let Block::Micro(micro) = block(row) else {
        assert!(row["contract_receipts"].as_array().unwrap().is_empty());
        assert!(row["transactions"].as_array().unwrap().is_empty());
        return;
    };
    let expected_transactions = row["transactions"].as_array().unwrap();
    assert_eq!(micro.transactions.len(), expected_transactions.len());
    for (transaction, expected) in micro.transactions.iter().zip(expected_transactions) {
        assert!(transaction.transaction().layers().is_empty());
        assert_eq!(transaction.encode(), bytes(&expected["signed"]));
        assert_eq!(transaction.hash(), hash(&expected["transaction_hash"]));
        let raw = transaction.transaction().encode();
        assert_eq!(raw, bytes(&expected["unsigned"]));
        assert_eq!(
            ae_codec::object::decode_envelope(&raw).unwrap().version,
            number(&expected["version"])
        );
        match transaction.transaction().leaf() {
            TransactionLeaf::Contract(call) => {
                assert_eq!(expected["kind"], "aect_call_tx");
                assert_eq!(
                    trees
                        .accounts
                        .lookup(call.signer())
                        .unwrap()
                        .unwrap()
                        .nonce(),
                    call.nonce()
                );
            }
            TransactionLeaf::Name(update) => {
                assert_eq!(expected["kind"], "aens_update_tx");
                assert_eq!(expected["version"], 2);
                assert!(!update.valid_at_protocol(ae_protocol::Protocol::Iris));
                assert!(update.valid_at_protocol(ae_protocol::Protocol::Ceres));
                let NameOperation::Update {
                    name,
                    name_ttl,
                    client_ttl,
                    pointers,
                } = update.operation()
                else {
                    panic!("signed retarget")
                };
                assert_eq!(name_ttl, &100.into());
                let actual = trees.names.name(*name).unwrap().unwrap();
                assert_eq!(actual.owner, Id::new(IdTag::Account, update.account().0));
                assert_eq!(
                    actual.expires_by,
                    Unsigned::from(micro.header.common.height).add(name_ttl)
                );
                assert_eq!(actual.client_ttl, *client_ttl);
                assert_eq!(actual.pointers, *pointers);
                assert!(
                    pointers
                        .iter()
                        .any(|p| matches!(p.value, PointerValue::Data(_)))
                );
                assert_eq!(
                    trees
                        .accounts
                        .lookup(update.account())
                        .unwrap()
                        .unwrap()
                        .nonce(),
                    update.nonce()
                );
            }
            _ => panic!("only direct contract calls and the name update are in this fixture"),
        }
    }
    let expected = row["contract_receipts"].as_array().unwrap();
    let calls: Vec<_> = micro
        .transactions
        .iter()
        .filter(|tx| matches!(tx.transaction().leaf(), TransactionLeaf::Contract(_)))
        .collect();
    assert_eq!(expected.len(), calls.len());
    for (transaction, expected) in calls.into_iter().zip(expected) {
        assert_eq!(transaction.encode(), bytes(&expected["signed"]));
        assert_eq!(transaction.hash(), hash(&expected["transaction_hash"]));
        let TransactionLeaf::Contract(tx) = transaction.transaction().leaf() else {
            unreachable!()
        };
        let ContractOperation::Call {
            contract: target,
            abi_version,
            ..
        } = tx.operation()
        else {
            panic!("call")
        };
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
        assert_eq!(target.value, hash(&expected["target_hash"]).0);
        assert_eq!(target.value, hash(&expected["call_tree_prefix"]).0);
        assert_eq!(contract, hash(&expected["resolved_contract"]).0);
        let id = call_id(caller, tx.nonce(), target.value);
        assert_eq!(id, hash(&expected["call_id"]));
        let call = trees.calls.lookup(&target.value, id.0).unwrap().unwrap();
        assert_eq!(call.id, id.0);
        assert_eq!(call.target(), target.value.as_slice());
        if target.tag == IdTag::Name {
            assert_eq!(expected["target_kind"], "name");
            assert_ne!(target.value, contract);
            assert_eq!(call.call_target.as_deref(), Some(target.value.as_slice()));
            assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
            assert!(!tx.valid_at_protocol(ae_protocol::Protocol::Iris));
            assert!(tx.valid_at_protocol(ae_protocol::Protocol::Ceres));
        } else {
            assert_eq!(target.tag, IdTag::Contract);
            assert_eq!(expected["target_kind"], "contract");
            assert_eq!(target.value, contract);
            assert!(call.call_target.is_none());
        }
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
            abi_version,
            &Unsigned::from(u64::from(loaded.contract.version.abi))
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
            let expected_calls = row["contract_receipts"].as_array().unwrap();
            let previous_contracts: Vec<_> = expected_calls
                .iter()
                .map(|call| {
                    let contract = hash(&call["resolved_contract"]).0;
                    let (loaded, code) = trees
                        .contracts
                        .lookup_with_code(contract, Default::default())
                        .unwrap()
                        .unwrap();
                    (contract, code, loaded.store.unwrap().contents().unwrap())
                })
                .collect();
            let name_hash = hash(&row["name_observation"]["hash"]).0;
            let previous_pointer = trees
                .names
                .resolve_id(name_hash, b"contract_pubkey")
                .unwrap();
            let result =
                execution::pow_micro(micro, &mut trees, &parent, config, &settings.admission)
                    .unwrap();
            assert!(!result.reported_fraud());
            assert_eq!(result.hash(), current.hash().unwrap());
            assert_eq!(result.fees(), &integer(&number(&row["fees"])));
            assert_ne!(result.fees().sign(), Sign::Minus);
            for (contract, old_code, old_store) in previous_contracts {
                let (loaded, code) = trees
                    .contracts
                    .lookup_with_code(contract, Default::default())
                    .unwrap()
                    .unwrap();
                assert_eq!(code, old_code);
                let actual_store = loaded.store.unwrap().contents().unwrap();
                match loaded.contract.version.vm {
                    4 => assert_eq!(actual_store, old_store, "legacy AEVM call is a pure return"),
                    5 => assert_ne!(
                        actual_store, old_store,
                        "FATE1 must mutate carried registry state"
                    ),
                    _ => panic!("only old AEVM4 and FATE1 contracts"),
                }
            }
            if micro.transactions.len() == 3 {
                assert!(matches!(
                    micro.transactions[0].transaction().leaf(),
                    TransactionLeaf::Contract(_)
                ));
                assert!(matches!(
                    micro.transactions[1].transaction().leaf(),
                    TransactionLeaf::Name(_)
                ));
                assert!(matches!(
                    micro.transactions[2].transaction().leaf(),
                    TransactionLeaf::Contract(_)
                ));
                assert_eq!(
                    previous_pointer.value,
                    hash(&expected_calls[0]["resolved_contract"]).0
                );
                let next_pointer = trees
                    .names
                    .resolve_id(name_hash, b"contract_pubkey")
                    .unwrap();
                assert_eq!(
                    next_pointer.value,
                    hash(&expected_calls[1]["resolved_contract"]).0
                );
                assert_ne!(next_pointer, previous_pointer);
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
    record
}

#[test]
fn named_calls_and_retarget_carry_state_through_ceres_and_reopen() {
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["scope"]["synthetic_state_and_headers"], true);
    assert_eq!(fixture["scope"]["mainnet_global_roots"], false);
    assert_eq!(fixture["scope"]["pow_key_admission"], false);
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0]["height"], ANCHOR);
    assert_eq!(rows[3]["height"], 941700);
    assert_eq!(block(&rows[2]).header().common().version, 5);
    assert_eq!(block(&rows[3]).header().common().version, 6);
    assert_eq!(rows[5]["height"], 941701);
    assert_eq!(
        pairs(&rows[0]["trees"]["contracts"]),
        pairs(&fixture["initial_contracts"])
    );
    let seed_keys: Vec<_> = ["aevm_miner", "name_owner", "named_fate"]
        .into_iter()
        .map(|role| {
            ae_crypto::Ed25519SecretKey::from_seed(
                &bytes(&fixture["fixture_signing_seeds"][role])
                    .try_into()
                    .unwrap(),
            )
            .public_key()
        })
        .collect();
    assert_eq!(seed_keys.len(), 3);
    assert_eq!(rows[0]["trees"]["accounts"].as_array().unwrap().len(), 11);
    for account in fixture["initial_seed_accounts"].as_array().unwrap() {
        assert!(
            rows[0]["trees"]["accounts"]
                .as_array()
                .unwrap()
                .contains(account)
        );
    }
    assert_eq!(
        rows.iter()
            .map(|row| row["transactions"].as_array().unwrap().len())
            .collect::<Vec<_>>(),
        vec![0, 0, 1, 0, 3, 0]
    );
    assert_eq!(
        rows.iter()
            .map(|row| row["contract_receipts"].as_array().unwrap().len())
            .collect::<Vec<_>>(),
        vec![0, 0, 1, 0, 2, 0]
    );
    assert_eq!(
        bytes(&rows[2]["transactions"][0]["signed"]),
        api::decode_as(
            ApiType::Transaction,
            fixture["original_add_poll_signed"].as_str().unwrap()
        )
        .unwrap()
    );
    let name_setup = &fixture["name_setup"];
    let name_hash =
        ae_state::names::hashing::name_hash(name_setup["ascii"].as_str().unwrap().as_bytes()).0;
    assert_eq!(name_hash, hash(&rows[0]["name_observation"]["hash"]).0);
    let mut expected_name = Name::new(name_hash, seed_keys[1], number(&name_setup["absolute_ttl"]));
    expected_name.client_ttl = number(&name_setup["client_ttl"]);
    expected_name.pointers = vec![Pointer {
        key: b"contract_pubkey".to_vec(),
        value: PointerValue::Id(Id::new(
            IdTag::Contract,
            hash(&rows[0]["name_observation"]["contract_pointer"]).0,
        )),
    }];
    let mut names: ae_state::names::Names = Default::default();
    names.enter_name(&expected_name).unwrap();
    assert_eq!(entries(names.tree()), pairs(&rows[0]["trees"]["names"]));
    assert_eq!(
        entries(names.cache()),
        pairs(&rows[0]["trees"]["name_expiry"])
    );
    assert_eq!(
        expected_name.serialize().unwrap(),
        bytes(&rows[0]["name_observation"]["encoded"])
    );
    let profiles = fixture["profiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 2);
    assert_ne!(
        profiles[0], profiles[1],
        "actual atom IDs are not normalized"
    );
    let mut executions = 0;
    for profile in profiles {
        let (mut rewards, mut vm) = history(fixture["context"].as_array().unwrap());
        assert_eq!(rewards.len() + rows.len() - 1, 263);
        let identity = Identity::new(
            &NetworkProfile::mainnet(),
            genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
            blake2b_256(&serde_json::to_vec(profile).unwrap()),
        );
        let directory = Temp::new();
        let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
        seed(&db, &rows[0]);
        db = reopen(db, &directory, &identity, &rows[..1]);
        {
            let view = db.view().unwrap();
            let record = read_record(&db, hash(&rows[0]["hash"]));
            let trees = record.roots.load(view.source().clone()).unwrap();
            for key in &seed_keys {
                let account = trees.accounts.lookup(*key).unwrap().unwrap();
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
            if matches!(index, 3 | 5) {
                db = reopen(db, &directory, &identity, &rows[..=index]);
            }
            executions += 1;
        }
        verify_stored(&db, rows);
        for row in fixture["context"].as_array().unwrap().iter().take(257) {
            assert!(db.db.get(marker(hash(&row["hash"]))).unwrap().is_none());
        }
        let view = db.view().unwrap();
        let final_record = read_record(&db, hash(&rows[5]["hash"]));
        let final_trees = final_record.roots.load(view.source().clone()).unwrap();
        for key in &seed_keys {
            assert_eq!(
                final_trees.accounts.lookup(*key).unwrap().unwrap().nonce(),
                &1.into()
            );
        }
        let final_name = final_trees.names.name(name_hash).unwrap().unwrap();
        assert_eq!(
            final_name.expires_by,
            Unsigned::from(941700u64).add(&number(&name_setup["relative_update_ttl"]))
        );
        assert_eq!(
            final_name
                .resolve(name_setup["raw_pointer_key"].as_str().unwrap().as_bytes())
                .unwrap(),
            &PointerValue::Data(
                name_setup["raw_pointer_value"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .to_vec()
            )
        );
        check_history(&vm, &key_header(&rows[5]));
    }
    assert_eq!(
        executions, 10,
        "five carried transitions under each actual native profile"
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
        ..transactions::Config::primitives(&network)
    })
}
