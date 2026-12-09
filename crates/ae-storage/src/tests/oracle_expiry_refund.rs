// Original fa2a6d7 positive unanswered-query refund. Synthetic candidate
// storage only: neither PoW admission nor public mainnet root acceptance.
use super::*;
use ae_chain::{
    block::Block,
    execution::{self, Parent, PreviousGeneration},
    key, rewards,
};
use ae_codec::headers::KeyHeader;
use ae_consensus::target::Target;
use ae_execution::transactions;
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_tx::{OracleOperation, TransactionKind, TransactionLeaf};
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, Sign};
use serde_json::{Value as J, json};
use std::collections::BTreeMap;

mod lifecycle;

const FIXTURE: &str = include_str!("../../tests/fixtures/erlang_oracle_unanswered_refund.json");
// Filled only by the separately reviewed builder after actual native acceptance.
const DIGEST: &str = "38511f73332ca35d6d2fd2a48a2304a1dc83ab515402317abf31cead76f84f96";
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
        b"test/oracle-unanswered-refund-candidate-state/".as_slice(),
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
    verify_oracle(trees, &row["observation"]);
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

fn verify_oracle<S: NodeReader>(trees: &Trees<S, S>, observed: &J) {
    let sender = AccountPublicKey(hash(&observed["sender"]).0);
    let oracle_key = hash(&observed["oracle"]).0;
    let query_id = hash(&observed["query_id"]).0;
    let account = trees.accounts.lookup(sender).unwrap().unwrap();
    assert_eq!(account.balance(), &number(&observed["sender_balance"]));
    assert_eq!(account.nonce(), &number(&observed["sender_nonce"]));
    let owner = trees
        .accounts
        .lookup(AccountPublicKey(oracle_key))
        .unwrap()
        .unwrap();
    assert_eq!(owner.balance(), &number(&observed["oracle_balance"]));
    assert_eq!(owner.nonce(), &0.into());
    let oracle = trees.oracles.oracle(oracle_key).unwrap().unwrap();
    assert_eq!(oracle.expires_by, 20.into());
    assert_eq!(oracle.query_fee, 7000.into());
    assert_eq!(oracle.abi_version, 0.into());
    assert_eq!(
        oracle.serialize().unwrap(),
        bytes(&observed["oracle_encoded"])
    );
    let actual = trees.oracles.query(oracle_key, query_id).unwrap();
    if observed["query"].is_null() {
        assert!(actual.is_none());
    } else {
        let query = actual.unwrap();
        assert!(query.is_open());
        assert!(query.response.is_none());
        assert_eq!(query.expires_by, 11.into());
        assert_eq!(query.response_ttl, 2.into());
        assert_eq!(query.fee, 7000.into());
        assert_eq!(query.sender_nonce, 1.into());
        assert_eq!(query.sender.value, sender.0);
        assert_eq!(query.oracle.value, oracle_key);
        assert_eq!(query.query, b"ordinary unanswered query");
        assert_eq!(
            query.serialize().unwrap(),
            bytes(&observed["query"]["encoded"])
        );
        assert_eq!(observed["query"]["open"], true);
    }
}

fn oracle_events(events: &[ae_execution::Event]) -> J {
    J::Array(
        events
            .iter()
            .map(|event| {
                let ae_execution::Event::OracleRefund { account, amount } = event else {
                    panic!("unexpected expiry event");
                };
                json!({"kind":"delta","account":hex::encode(account.0),"amount":integer(amount).to_string(),
            "info":"Oracle.refund","type":"non_tx","transaction_hash":""})
            })
            .collect(),
    )
}

fn transition(
    db: &Database,
    previous: &J,
    row: &J,
    reward_history: &rewards::History,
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
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let settings = rules();
    assert_eq!(settings.reward_delay, 180);
    let fees = match &current {
        Block::Key(key_header) => {
            // A separate overlay of the actual predecessor; never an execution input.
            let mut diagnostic = old
                .roots
                .load(Overlay::new(
                    view.source().clone(),
                    OverlayLimits {
                        nodes: 10_000,
                        bytes: 16 * 1024 * 1024,
                    },
                ))
                .unwrap();
            diagnostic.calls.prune();
            let refunded = ae_execution::oracles::prune(
                &mut diagnostic.accounts,
                &mut diagnostic.oracles,
                key_header.common.height,
            )
            .unwrap();
            let expected = &row["isolated_prune"];
            assert_eq!(oracle_events(&refunded), expected["events"]);
            assert_eq!(diagnostic.roots().hash(), hash(&expected["state"]));
            for (name, tree) in collections(&diagnostic) {
                assert_eq!(entries(tree), pairs(&expected["trees"][name]));
            }
            // At TTL+1, direct query expiry emits exactly one refund. The
            // unchanged native/Rust key-pretransform APIs discard that vector.
            assert_eq!(refunded.len(), usize::from(key_header.common.height == 12));
            assert!(row["events"].as_array().unwrap().is_empty());
            let prepared = key::prepare(
                &trees,
                key_header,
                &parent,
                reward_history,
                &config,
                &settings,
            )
            .unwrap();
            assert!(
                prepared.reward().is_none(),
                "height remains before reward delay"
            );
            assert_eq!(Roots::of(prepared.trees()), Roots::of(&diagnostic));
            for ((name, primary), (other, isolated)) in collections(prepared.trees())
                .into_iter()
                .zip(collections(&diagnostic))
            {
                assert_eq!(name, other);
                assert_eq!(entries(primary), entries(isolated));
            }
            let fees = prepared.fees().clone();
            trees = prepared.into_trees();
            fees
        }
        Block::Micro(micro) => {
            assert_eq!(micro.transactions.len(), 1);
            let signed = &micro.transactions[0];
            assert!(signed.transaction().layers().is_empty());
            let TransactionLeaf::Oracle(query) = signed.transaction().leaf() else {
                panic!("oracle query");
            };
            assert_eq!(
                query.account(),
                AccountPublicKey(hash(&row["observation"]["sender"]).0)
            );
            assert_eq!(query.nonce(), &1.into());
            assert_eq!(query.fee(), &1_000_000.into());
            assert_eq!(query.ttl(), &0.into());
            let OracleOperation::Query {
                oracle,
                query: content,
                query_fee,
                query_ttl,
                response_ttl,
            } = query.operation()
            else {
                panic!("query operation");
            };
            assert_eq!(oracle.value, hash(&row["observation"]["oracle"]).0);
            assert_eq!(content, b"ordinary unanswered query");
            assert_eq!(query_fee, &7000.into());
            assert_eq!(query_ttl.delta(&10.into()).unwrap(), 1.into());
            assert_eq!(response_ttl, &2.into());
            assert_eq!(
                signed.hash(),
                hash(&row["transactions"][0]["transaction_hash"])
            );
            assert_eq!(signed.encode(), bytes(&row["transactions"][0]["signed"]));
            let prepared =
                execution::pow_micro(micro, &mut trees, &parent, &config, &settings.admission)
                    .unwrap();
            assert_eq!(prepared.hash(), current.hash().unwrap());
            assert!(!prepared.reported_fraud());
            assert_eq!(prepared.events().len(), 1);
            let event = &prepared.events()[0];
            assert_eq!(event.transaction_hash, signed.hash());
            assert_eq!(event.transaction_type, TransactionKind::OracleQuery);
            let transactions::Event::Primitive(ae_execution::Event::FeeDebit { account, amount }) =
                &event.value
            else {
                panic!("actual query fee debit");
            };
            assert_eq!(amount, &1_007_000.into());
            assert_eq!(
                json!([{"kind":"delta","account":hex::encode(account.0),"amount":format!("-{}", integer(amount)),
                "info":"Chain.fee","type":"oracle_query_tx","transaction_hash":hex::encode(signed.hash().0)}]),
                row["events"]
            );
            Unsigned::from_field_bytes(&prepared.fees().to_bytes_be().1).unwrap()
        }
    };
    verify(&trees, row);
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
    // This live pre-execution snapshot survives the real write and verifies
    // its full predecessor state before all handles are dropped for reopen.
    verify(&old.roots.load(view.source().clone()).unwrap(), previous);
    record
}

#[test]
fn unanswered_oracle_query_refunds_once_after_ttl_and_survives_owner_reopens() {
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], "erlang-oracle-unanswered-refund-v1");
    assert_eq!(
        fixture["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    let rows = fixture["rows"].as_array().unwrap();
    let context = fixture["context"].as_array().unwrap();
    assert_eq!((rows.len(), context.len()), (5, 11));
    assert_eq!(fixture["metadata"]["direct_query_expiry"], true);
    assert_eq!(fixture["metadata"]["oracle_deletion_tested"], false);
    assert_eq!(fixture["metadata"]["reopens"], 5);
    let sender = ae_crypto::Ed25519SecretKey::from_seed(
        &bytes(&fixture["input"]["sender_seed"]).try_into().unwrap(),
    )
    .public_key();
    let oracle = ae_crypto::Ed25519SecretKey::from_seed(
        &bytes(&fixture["input"]["oracle_seed"]).try_into().unwrap(),
    )
    .public_key();
    assert_ne!(sender, oracle);
    let mut history = rewards::History::new();
    let mut prior: Option<KeyHeader> = None;
    let mut work = Unsigned::from(0u64);
    for (index, row) in context.iter().enumerate() {
        let key = key_header(row);
        let id = Header::Key(key.clone()).hash().unwrap();
        assert_eq!(key.common.height, index as u64);
        assert_eq!(key.common.version, 1);
        if let Some(previous) = &prior {
            let hash = Header::Key(previous.clone()).hash().unwrap();
            assert_eq!(key.common.previous_hash, hash.0);
            assert_eq!(key.common.previous_key_hash, hash.0);
        } else {
            assert_eq!(
                Header::Key(key.clone()),
                genesis::header(Network::Mainnet).unwrap()
            );
        }
        work = work.add(&Target(key.target).difficulty().unwrap());
        assert_eq!(work, number(&row["cumulative_work"]));
        history.insert(
            id,
            rewards::Record {
                header: key.clone(),
                fees: Some(0.into()),
                reported_fraud: Some(false),
            },
        );
        prior = Some(key);
    }
    assert_eq!(context[10]["hash"], rows[0]["hash"]);
    let directory = Temp::new();
    let identity = Identity::new(
        &NetworkProfile::mainnet(),
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
        blake2b_256(b"oracle-unanswered-refund-v1"),
    );
    let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    seed(&db, &rows[0]);
    db = reopen(db, &directory, &identity, &rows[..1]);
    let mut reopens = 1;
    for index in 1..rows.len() {
        assert_eq!(
            block(&rows[index]).header().common().previous_hash,
            hash(&rows[index - 1]["hash"]).0
        );
        let record = transition(&db, &rows[index - 1], &rows[index], &history);
        if let Block::Key(key) = block(&rows[index]) {
            history.insert(
                hash(&rows[index]["hash"]),
                rewards::Record {
                    header: key,
                    fees: Some(record.fees),
                    reported_fraud: Some(false),
                },
            );
        }
        db = reopen(db, &directory, &identity, &rows[..=index]);
        reopens += 1;
    }
    assert_eq!(reopens, 5);
    for (index, row) in rows.iter().enumerate() {
        let o = &row["observation"];
        assert_eq!(hash(&o["sender"]).0, sender.0);
        assert_eq!(hash(&o["oracle"]).0, oracle.0);
        assert_eq!(
            number(&o["sender_nonce"]),
            Unsigned::from(u64::from(index > 0))
        );
        let debit: u64 = match index {
            0 => 0,
            1 | 2 => 1_007_000,
            _ => 1_000_000,
        };
        assert_eq!(
            integer(&number(&o["sender_balance"])),
            BigInt::from(1_000_000_000_000_000_000u64) - debit
        );
        assert_eq!(
            number(&o["oracle_balance"]),
            1_000_000_000_000_000_000u64.into()
        );
        assert_eq!(o["query"].is_null(), matches!(index, 0 | 3 | 4));
        assert_eq!(
            row["trees"]["oracles"].as_array().unwrap().len(),
            if matches!(index, 1 | 2) { 2 } else { 1 }
        );
        assert_eq!(
            row["trees"]["oracle_expiry"].as_array().unwrap().len(),
            if matches!(index, 1 | 2) { 2 } else { 1 }
        );
    }
    assert_eq!(rows[2]["height"], 11);
    assert_eq!(rows[3]["height"], 12);
    assert_eq!(rows[4]["height"], 13);
    assert_eq!(
        rows[3]["trees"], rows[4]["trees"],
        "no second refund or repeated deletion"
    );
    assert_eq!(
        rows[0]["observation"]["oracle_encoded"],
        rows[4]["observation"]["oracle_encoded"]
    );
    verify_stored(&db, rows);
    for row in &context[..10] {
        assert!(db.db.get(marker(hash(&row["hash"]))).unwrap().is_none());
    }
    let weak = Arc::downgrade(&db);
    drop(db);
    assert!(weak.upgrade().is_none());
}
