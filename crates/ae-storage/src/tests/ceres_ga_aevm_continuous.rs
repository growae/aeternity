// Synthetic candidate-state execution; no PoW admission or public state-root claim.
use super::*;
use ae_chain::{
    block::Block,
    execution::{self, Parent, PreviousGeneration},
    key, rewards,
};
use ae_codec::{
    api::{self, ApiType},
    headers::KeyHeader,
    rlp::{self, Rlp},
};
use ae_consensus::target::Target;
use ae_execution::{chain_history, contracts::aevm, transactions};
use ae_state::calls::{ReturnType, ga_call_id};
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_tx::{CanonicalTransaction, TransactionKind, TransactionLeaf, Wrapper};
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, Sign};
use serde_json::{Value as J, json};
use std::collections::BTreeMap;

const FIXTURE: &str = include_str!("../../tests/fixtures/erlang_ceres_ga_aevm_continuous.json");
const DIGEST: &str = "926118ac75545487c62d5742417d0cb38b1a23be95cc23605735d797afb32f52";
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
fn marker(hash: Hash256) -> Vec<u8> {
    [b"test/ceres-ga-aevm-candidate-state/".as_slice(), &hash.0].concat()
}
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
    let raw = bytes(if row["block"].is_null() {
        &row["header"]
    } else {
        &row["block"]
    });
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

fn verify<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    // Both primary and expiry-cache roots come from the actual loaded/executed trees.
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
    let observation = &row["ga_observation"];
    let ga = trees
        .accounts
        .lookup(AccountPublicKey(hash(&observation["ga_account"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(ga.nonce(), &number(&observation["ga_nonce"]));
    assert_eq!(ga.balance(), &number(&observation["ga_balance"]));
    let contract = hash(&observation["contract"]).0;
    assert_eq!(ga.authorization().unwrap().contract.value, contract);
    let recipient = trees
        .accounts
        .lookup(AccountPublicKey(hash(&observation["recipient"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(
        recipient.balance(),
        &number(&observation["recipient_balance"])
    );
    let (loaded, _) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (6, 1)
    );
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(
        store.get(&vec![0]).unwrap(),
        &bytes(&observation["stored_word"])
    );
}

fn receipts<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    let Block::Micro(micro) = block(row) else {
        assert!(row["transactions"].as_array().unwrap().is_empty());
        assert!(row["auth_receipts"].as_array().unwrap().is_empty());
        assert!(entries(trees.calls.tree()).is_empty());
        return;
    };
    assert_eq!(micro.transactions.len(), 1);
    assert_eq!(row["transactions"].as_array().unwrap().len(), 1);
    assert_eq!(row["auth_receipts"].as_array().unwrap().len(), 1);
    let signed = &micro.transactions[0];
    let tx = signed.transaction();
    let expected = &row["transactions"][0];
    assert!(signed.signatures().is_empty());
    assert_eq!(signed.encode(), bytes(&expected["signed"]));
    assert_eq!(signed.hash(), hash(&expected["transaction_hash"]));
    assert_eq!(tx.encode(), bytes(&expected["unsigned"]));
    assert_eq!(
        ae_codec::object::decode_envelope(&tx.encode())
            .unwrap()
            .version,
        number(&expected["version"])
    );
    assert_eq!(tx.layers().len(), 1);
    let layer = tx.view().layer().unwrap();
    assert!(layer.inner_signatures().is_empty());
    let Wrapper::GaMeta(meta) = layer.wrapper() else {
        panic!("GA meta")
    };
    assert_eq!(meta.abi_version, 1.into());
    assert_eq!(meta.gas, 100_000.into());
    assert_eq!(meta.fee, number(&expected["fee"]));
    assert_eq!(meta.gas_price, number(&expected["gas_price"]));
    assert!(meta.ttl.is_none());
    assert_eq!(meta.auth_data, bytes(&expected["auth_data"]));
    assert_eq!(meta.auth_id(), hash(&expected["auth_id"]));
    let inner = tx.view().inner().unwrap();
    assert!(inner.layers().is_empty());
    assert_eq!(inner.encode(), bytes(&expected["inner_unsigned"]));
    assert!(matches!(inner.leaf(), TransactionLeaf::Spend(_)));
    let mut network_bytes = b"ae_mainnet".to_vec();
    network_bytes.extend_from_slice(&inner.encode());
    let pre_hash = blake2b_256(&network_bytes);
    let fee = meta.fee.as_bytes();
    let price = meta.gas_price.as_bytes();
    let envelope = rlp::encode(&Rlp::List(vec![
        Rlp::Bytes(&[3, 42]),
        Rlp::Bytes(&[1]),
        Rlp::Bytes(fee),
        Rlp::Bytes(price),
        Rlp::Bytes(&pre_hash.0),
    ]));
    assert_eq!(meta.serialize_auth_data(&network_bytes), envelope);
    let protocol = NetworkProfile::mainnet().scheduled_protocol_at(micro.header.common.height);
    let auth_hash = if protocol < ae_protocol::Protocol::Ceres {
        pre_hash
    } else {
        blake2b_256(&envelope)
    };
    assert_eq!(
        tx.view()
            .auth_hash(protocol, &NetworkProfile::mainnet())
            .unwrap(),
        auth_hash
    );
    assert_eq!(auth_hash, hash(&row["ga_observation"]["stored_word"]));

    let expected = &row["auth_receipts"][0];
    let public = &expected["public"];
    assert_eq!(signed.encode(), bytes(&expected["signed"]));
    assert_eq!(signed.hash(), hash(&expected["transaction_hash"]));
    assert_eq!(meta.auth_id(), hash(&expected["auth_id"]));
    assert_eq!(meta.account.0, hash(&expected["ga_account"]).0);
    let contract = hash(&expected["resolved_contract"]).0;
    let id = ga_call_id(meta.auth_id().0, contract);
    assert_eq!(id, hash(&expected["call_id"]));
    assert_eq!(hash(&expected["call_tree_prefix"]).0, meta.account.0);
    let call = trees.calls.lookup(&meta.account.0, id.0).unwrap().unwrap();
    assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
    assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
    assert_eq!(call.id, id.0);
    assert_eq!(call.caller.value, meta.account.0);
    assert_eq!(
        call.caller.value.as_slice(),
        api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(call.contract, contract);
    assert_eq!(
        call.contract.as_slice(),
        api::decode_as(
            ApiType::ContractPubkey,
            public["contract_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert!(call.call_target.is_none());
    assert_eq!(call.nonce, number(&public["caller_nonce"]));
    assert_eq!(call.height, number(&public["height"]));
    assert_eq!(call.gas_price, number(&public["gas_price"]));
    assert_eq!(call.gas_used, number(&public["gas_used"]));
    assert_eq!(call.gas_used, 820.into());
    assert_eq!(call.return_type, ReturnType::Ok);
    assert_eq!(
        call.return_value,
        api::decode_as(
            ApiType::ContractBytearray,
            public["return_value"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(call.return_value, [vec![0; 31], vec![1]].concat());
    assert!(call.log.is_empty());
    assert!(public["log"].as_array().unwrap().is_empty());
    assert_eq!(expected["inner_succeeded"], true);
    assert_eq!(
        transactions::accounting::used_gas(
            tx.view(),
            &micro.header.common.height.into(),
            protocol,
            trees
        )
        .unwrap(),
        integer(&number(&expected["used_gas"]))
    );
    assert_eq!(
        transactions::accounting::deep_fee(tx.view(), trees).unwrap(),
        integer(&number(&expected["deep_fee"]))
    );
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
        loaded
            .store
            .unwrap()
            .contents()
            .unwrap()
            .into_iter()
            .collect::<Vec<_>>(),
        pairs(&expected["store"])
    );
    assert_eq!(expected["auth_word"], row["ga_observation"]["stored_word"]);
}

fn event(event: &transactions::batch::Event) -> J {
    assert_eq!(event.transaction_type, TransactionKind::Spend);
    let (kind, account, to, amount, info) = match &event.value {
        transactions::Event::Primitive(ae_execution::Event::ContractDelta {
            account,
            amount,
            debit,
            info,
        })
        | transactions::Event::Contract(ae_execution::contracts::Event::Delta {
            account,
            amount,
            debit,
            info,
        }) => (
            "delta",
            *account,
            None,
            if *debit {
                -integer(amount)
            } else {
                integer(amount)
            },
            *info,
        ),
        transactions::Event::Primitive(ae_execution::Event::FeeDebit { account, amount }) => {
            ("delta", *account, None, -integer(amount), "Chain.fee")
        }
        transactions::Event::Primitive(ae_execution::Event::Spend { from, to, amount }) => {
            ("spend", *from, Some(*to), integer(amount), "Spend.amount")
        }
        other => panic!("unexpected GA event {other:?}"),
    };
    let mut value = json!({"kind":kind, "amount":amount.to_string(), "info":info,
        "transaction_type":"spend_tx", "transaction_hash":hex::encode(event.transaction_hash.0)});
    if let Some(to) = to {
        value["from"] = hex::encode(account.0).into();
        value["to"] = hex::encode(to.0).into();
    } else {
        value["account"] = hex::encode(account.0).into();
    }
    value
}

fn configured<R>(
    history: Arc<chain_history::Snapshot>,
    f: impl FnOnce(&transactions::Config<'_>) -> R,
) -> R {
    let network = NetworkProfile::mainnet();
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
    rewards: &rewards::History,
    history: Arc<chain_history::Snapshot>,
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
        Header::Micro(micro) => rewards[&Hash256(micro.common.previous_key_hash)]
            .header
            .clone(),
    };
    check_history(&history, &previous_key);
    let mut recent: Vec<_> = rewards.values().map(|r| r.header.clone()).collect();
    recent.sort_by_key(|k| k.common.height);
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
    let rules = rules();
    assert_eq!(rules.reward_delay, 180);
    let contract = hash(&row["ga_observation"]["contract"]).0;
    let (loaded, old_code) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    let old_store = loaded.store.unwrap().contents().unwrap();
    let fees = configured(history, |config| match &current {
        Block::Key(header) => {
            let prepared = key::prepare(&trees, header, &parent, rewards, config, &rules).unwrap();
            let gas = key::gas_fees(&trees.calls, rules.max_calls).unwrap();
            assert_eq!(integer(prepared.fees()), &parent.fees + integer(&gas));
            let next = prepared.trees();
            assert!(entries(next.calls.tree()).is_empty());
            assert_eq!(
                entries(next.contracts.tree()),
                entries(trees.contracts.tree())
            );
            assert!(row["events"].as_array().unwrap().is_empty());
            for (account, amount) in &prepared.reward().unwrap().beneficiaries {
                let before = trees
                    .accounts
                    .lookup(*account)
                    .unwrap()
                    .map_or(0.into(), |a| a.balance().clone());
                let after = next
                    .accounts
                    .lookup(*account)
                    .unwrap()
                    .map_or(0.into(), |a| a.balance().clone());
                assert_eq!(after, before.add(amount));
            }
            let fees = prepared.fees().clone();
            trees = prepared.into_trees();
            fees
        }
        Block::Micro(micro) => {
            let result =
                execution::pow_micro(micro, &mut trees, &parent, config, &rules.admission).unwrap();
            assert!(!result.reported_fraud());
            assert_eq!(result.hash(), current.hash().unwrap());
            assert_eq!(result.fees(), &integer(&number(&row["fees"])));
            assert_eq!(
                result.events().iter().map(event).collect::<Vec<_>>(),
                *row["events"].as_array().unwrap()
            );
            assert_eq!(result.events().len(), 4);
            let before = &previous["ga_observation"];
            let after = &row["ga_observation"];
            assert_eq!(
                integer(&number(&before["ga_balance"])) - integer(&number(&after["ga_balance"])),
                BigInt::from(2_000_820_000_007u64)
            );
            assert_eq!(
                number(&before["recipient_balance"]).add(&7.into()),
                number(&after["recipient_balance"])
            );
            Unsigned::from_field_bytes(&result.fees().to_bytes_be().1).unwrap()
        }
    });
    let (loaded, code) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(code, old_code);
    let new_store = loaded.store.unwrap().contents().unwrap();
    if matches!(current, Block::Micro(_)) {
        assert_ne!(new_store, old_store);
    } else {
        assert_eq!(new_store, old_store);
    }
    verify(&trees, row);
    receipts(&trees, row);
    let work = match &current {
        Block::Key(k) => old.difficulty.add(&Target(k.target).difficulty().unwrap()),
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
fn aevm6_ga_auth_store_continues_across_ceres_and_owner_reopens() {
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["scope"]["synthetic_state_and_headers"], true);
    assert_eq!(fixture["scope"]["mainnet_global_roots"], false);
    assert_eq!(fixture["scope"]["pow_key_admission"], false);
    assert_eq!(fixture["scope"]["ga_attach_executed"], false);
    assert_eq!(fixture["scope"]["fate_executed"], false);
    assert_eq!(fixture["profile"]["word_size"], 64);
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0]["height"], ANCHOR);
    assert_eq!(rows[3]["height"], 941700);
    assert_eq!(rows[5]["height"], 941701);
    assert_eq!(block(&rows[2]).header().common().version, 5);
    assert_eq!(block(&rows[3]).header().common().version, 6);
    assert_eq!(
        rows.iter()
            .map(|r| r["transactions"].as_array().unwrap().len())
            .collect::<Vec<_>>(),
        vec![0, 0, 1, 0, 1, 0]
    );
    assert_eq!(
        rows[2]["transactions"][0]["inner_unsigned"],
        rows[4]["transactions"][0]["inner_unsigned"]
    );
    assert_ne!(
        rows[2]["transactions"][0]["auth_id"],
        rows[4]["transactions"][0]["auth_id"]
    );
    assert_ne!(
        rows[2]["auth_receipts"][0]["call_id"],
        rows[4]["auth_receipts"][0]["call_id"]
    );
    let pre = bytes(&rows[2]["transactions"][0]["auth_data"]);
    let post = bytes(&rows[4]["transactions"][0]["auth_data"]);
    assert_eq!(pre.len(), 128);
    assert_eq!(pre[..96], post[..96]);
    assert_eq!(&pre[96..], &[vec![0; 31], vec![7]].concat());
    assert_eq!(&post[96..], &[vec![0; 31], vec![8]].concat());
    let initial = hex::encode([vec![0; 31], vec![7]].concat());
    let pre_word = fixture["expected_pre_auth_word"].as_str().unwrap();
    let post_word = fixture["expected_post_auth_word"].as_str().unwrap();
    assert_ne!(pre_word, post_word);
    assert_eq!(
        rows.iter()
            .map(|r| r["ga_observation"]["stored_word"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![
            initial.as_str(),
            initial.as_str(),
            pre_word,
            pre_word,
            post_word,
            post_word
        ]
    );
    let signer = ae_crypto::Ed25519SecretKey::from_seed(
        &bytes(&fixture["fixture_signing_seed"]).try_into().unwrap(),
    )
    .public_key();
    assert_eq!(key_header(&rows[0]).miner, signer.0);
    assert_eq!(rows[0]["trees"]["accounts"].as_array().unwrap().len(), 5);
    for name in NAMES {
        let original = pairs(&fixture["initial_trees"][name]);
        let actual = pairs(&rows[0]["trees"][name]);
        if name == "accounts" {
            assert_eq!(original.len(), 4);
            assert!(original.iter().all(|entry| actual.contains(entry)));
        } else {
            assert_eq!(actual, original);
        }
    }
    let (mut reward_history, mut vm) = history(fixture["context"].as_array().unwrap());
    assert_eq!(reward_history.len() + rows.len() - 1, 263);
    let identity = Identity::new(
        &NetworkProfile::mainnet(),
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
        blake2b_256(FIXTURE.as_bytes()),
    );
    let directory = Temp::new();
    let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    seed(&db, &rows[0]);
    db = reopen(db, &directory, &identity, &rows[..1]);
    {
        let view = db.view().unwrap();
        let trees = read_record(&db, hash(&rows[0]["hash"]))
            .roots
            .load(view.source().clone())
            .unwrap();
        let account = trees.accounts.lookup(signer).unwrap().unwrap();
        assert_eq!(
            account.balance(),
            &number(&fixture["fixture_signing_balance"])
        );
        assert_eq!(account.nonce(), &0.into());
    }
    for index in 1..rows.len() {
        let record = transition(
            &db,
            &rows[index - 1],
            &rows[index],
            &reward_history,
            Arc::new(vm.clone()),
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
            reward_history.insert(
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
    }
    verify_stored(&db, rows);
    for row in fixture["context"].as_array().unwrap().iter().take(257) {
        assert!(db.db.get(marker(hash(&row["hash"]))).unwrap().is_none());
    }
    check_history(&vm, &key_header(&rows[5]));
    // The final reopen is a real owner close/reopen; final drop is also exclusive.
    let weak = Arc::downgrade(&db);
    drop(db);
    assert!(weak.upgrade().is_none());
}

mod attach;
