// Original fa2a6d7 naming transactions and selected expiry heights. Synthetic
// state only: this does not execute intervening blocks or import a native DB.
use super::*;
use ae_execution::{Context, Event, names, transactions};
use ae_protocol::Protocol;
use ae_state::names::{NameResolver, PointerValue};
use ae_trie::{MemoryStore, Nibbles, Trie, Value};
use ae_tx::{CanonicalTransaction, SignedTransaction, Transaction, TransactionLeaf};
use ae_types::{AccountPublicKey, Unsigned};
use serde_json::{Value as J, json};
use std::collections::BTreeMap;

const FIXTURE: &str = include_str!("../../tests/fixtures/erlang_name_auction_lifecycle.json");
const DIGEST: &str = "d77a9150c0e6ab8409f3fa655431fa61a1cfaddbd1debbdf42fccfbbac2d4a76";
const TREE_NAMES: [&str; 8] = [
    "accounts",
    "calls",
    "channels",
    "contracts",
    "names",
    "oracles",
    "name_expiry",
    "oracle_expiry",
];

fn bytes(v: &J) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn hash(v: &J) -> Hash256 {
    Hash256(bytes(v).try_into().unwrap())
}
fn number(v: &J) -> Unsigned {
    Unsigned::from_decimal(v.to_string().trim_matches('"')).unwrap()
}
fn roots(row: &J) -> Roots {
    let [accounts, calls, channels, contracts, names, oracles, nc, oc] = row["roots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (!v.as_str().unwrap().is_empty()).then(|| hash(v)))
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
fn collections<S: NodeReader>(t: &Trees<S, S>) -> [&Trie<S>; 8] {
    [
        t.accounts.tree(),
        t.calls.tree(),
        t.channels.tree(),
        t.contracts.tree(),
        t.names.tree(),
        t.oracles.tree(),
        t.names.cache(),
        t.oracles.cache(),
    ]
}
fn entries<S: NodeReader>(tree: &Trie<S>) -> J {
    let mut values: Vec<_> = tree
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<_> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Value::Bytes(value) = value else {
                panic!("raw state leaf")
            };
            (key, value)
        })
        .collect();
    values.sort_by(|a, b| a.0.cmp(&b.0));
    json!(
        values
            .into_iter()
            .map(|(key, value)| { json!({"key":hex::encode(key),"value":hex::encode(value)}) })
            .collect::<Vec<_>>()
    )
}
fn verify<S: NodeReader>(t: &Trees<S, S>, row: &J, case: &J) {
    assert_eq!(Roots::of(t), roots(row), "{}", row["phase"]);
    assert_eq!(t.roots().hash(), hash(&row["state"]));
    for (name, tree) in TREE_NAMES.into_iter().zip(collections(t)) {
        assert_eq!(entries(tree), row["trees"][name], "{} {name}", row["phase"]);
    }
    let key = hash(&case["name_hash"]).0;
    let name = t.names.name(key).unwrap();
    if row["name"].is_null() {
        assert!(name.is_none());
    } else {
        let name = name.unwrap();
        let expected = &row["name"];
        assert_eq!(name.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(name.owner.value, hash(&expected["owner"]).0);
        assert_eq!(name.status, expected["status"].as_str().unwrap().as_bytes());
        assert_eq!(name.expires_by, number(&expected["ttl"]));
        assert_eq!(name.client_ttl, number(&expected["client_ttl"]));
        if !name.pointers.is_empty() {
            assert_eq!(name.pointers[0].key, b"account_pubkey");
            let recipient = AccountPublicKey(hash(&case["actors"][2]).0);
            if name.status == b"claimed" {
                assert_eq!(t.names.resolve_account(key).unwrap(), recipient);
            }
            assert_eq!(
                name.pointers.len(),
                if case["protocol"].as_u64().unwrap() >= 6 {
                    2
                } else {
                    1
                }
            );
            if let Some(pointer) = name.pointers.get(1) {
                assert_eq!(pointer.key, b"description");
                assert_eq!(
                    pointer.value,
                    PointerValue::Data(b"ordinary auction winner".to_vec())
                );
            }
        }
    }
    let auction = t
        .names
        .auction(ae_state::names::hashing::auction_hash(key))
        .unwrap();
    if row["auction"].is_null() {
        assert!(auction.is_none());
    } else {
        let auction = auction.unwrap();
        let expected = &row["auction"];
        assert_eq!(auction.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(auction.bidder.value, hash(&expected["bidder"]).0);
        assert_eq!(auction.bid, number(&expected["bid"]));
        assert_eq!(auction.started, number(&expected["started"]));
        assert_eq!(auction.expires_by, number(&expected["ttl"]));
    }
}
fn event(event: Event) -> J {
    let (account, amount, debit, info) = match event {
        Event::FeeDebit { account, amount } => (account, amount, true, "Chain.fee"),
        Event::NameDebit { account, amount } => (account, amount, true, "Name.lock"),
        Event::NameRefund { account, amount } => (account, amount, false, "Name.refund"),
        Event::NameFeeLocked { amount } => (AccountPublicKey::ZERO, amount, false, "Chain.lock"),
        _ => panic!("unexpected name event"),
    };
    let amount = (num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, amount.as_bytes())
        * if debit { -1i32 } else { 1i32 })
    .to_string();
    json!({"account":hex::encode(account.0),"amount":amount,"info":info})
}
fn add_nodes(into: &mut BTreeMap<Hash256, Vec<u8>>, from: &BTreeMap<Hash256, Vec<u8>>) {
    for (hash, bytes) in from {
        assert_eq!(blake2b_256(bytes), *hash);
        if let Some(previous) = into.insert(*hash, bytes.clone()) {
            assert_eq!(previous, *bytes);
        }
    }
}
fn marker(index: usize) -> Vec<u8> {
    format!("test/name-auction-lifecycle/{index}").into_bytes()
}
fn write(db: &Database, index: usize, roots: Roots, nodes: BTreeMap<Hash256, Vec<u8>>) {
    assert!(nodes.len() <= 10_000);
    assert!(nodes.values().map(Vec::len).sum::<usize>() <= 16 * 1024 * 1024);
    let mut batch = WriteBatch::default();
    for (hash, bytes) in nodes {
        batch.put(repo::key(repo::NODES, hash.0), bytes);
    }
    // Private test marker, never a canonical chain record or a DB import API.
    batch.put(
        marker(index),
        repo::Record {
            roots,
            difficulty: 0.into(),
            fees: 0.into(),
            fraud: false,
            fork: Hash256::ZERO,
        }
        .encode(),
    );
    db.db.write_opt(batch, &write_options()).unwrap();
}
fn stored(db: &Database, index: usize) -> Roots {
    let record = repo::Record::decode(&db.db.get(marker(index)).unwrap().unwrap()).unwrap();
    assert_eq!(record.fees, 0.into());
    assert_eq!(record.difficulty, 0.into());
    assert!(!record.fraud);
    assert_eq!(record.fork, Hash256::ZERO);
    record.roots
}
fn seed(db: &Database, case: &J) {
    let row = &case["initial"];
    let mut nodes = BTreeMap::new();
    let expected = roots(row);
    for (name, root) in TREE_NAMES.into_iter().zip(expected.array()) {
        let mut tree = Trie::<MemoryStore>::default();
        for entry in row["trees"][name].as_array().unwrap() {
            tree.put(
                &Nibbles::from_bytes(&bytes(&entry["key"])),
                Value::Bytes(bytes(&entry["value"])),
            )
            .unwrap();
        }
        assert_eq!(tree.root_hash(), root);
        add_nodes(&mut nodes, tree.store().nodes());
    }
    write(db, 0, expected, nodes);
}
fn transition(db: &Database, index: usize, previous: &J, row: &J, case: &J) {
    let view = db.view().unwrap();
    let old = stored(db, index - 1);
    let mut trees = old
        .load(Overlay::new(
            view.source().clone(),
            OverlayLimits {
                nodes: 10_000,
                bytes: 16 * 1024 * 1024,
            },
        ))
        .unwrap();
    verify(&trees, previous, case);
    let protocol = Protocol::try_from(case["protocol"].as_u64().unwrap() as u32).unwrap();
    let height = row["height"].as_u64().unwrap();
    let events = if row["operation"] == "transaction" {
        let signed = SignedTransaction::<Transaction>::decode(&bytes(&row["signed"])).unwrap();
        assert_eq!(signed.encode(), bytes(&row["signed"]));
        assert_eq!(signed.hash(), hash(&row["transaction_hash"]));
        assert_eq!(signed.transaction().encode(), bytes(&row["transaction"]));
        assert!(signed.transaction().layers().is_empty());
        let TransactionLeaf::Name(tx) = signed.transaction().leaf() else {
            panic!("name transaction")
        };
        assert_eq!(
            tx.account().0,
            hash(&case["actors"][row["actor"].as_u64().unwrap() as usize - 1]).0
        );
        assert_eq!(tx.nonce(), &number(&row["nonce"]));
        assert_eq!(tx.fee(), &number(&row["fee"]));
        assert_eq!(tx.ttl(), &0.into());
        let network = NetworkProfile::mainnet();
        let receipt = transactions::execute_signed(
            &signed,
            &mut trees,
            &Context::transaction(height, protocol),
            &transactions::Config::primitives(&network),
        )
        .unwrap();
        assert_eq!(receipt.transaction_hash, Some(signed.hash()));
        assert_eq!(receipt.gas, number(&row["gas"]));
        assert!(receipt.call.is_none());
        receipt
            .events
            .into_iter()
            .map(|value| {
                let transactions::Event::Primitive(value) = value else {
                    panic!("name primitive event")
                };
                event(value)
            })
            .collect::<Vec<_>>()
    } else {
        assert_eq!(row["operation"], "prune");
        names::prune(&mut trees.accounts, &mut trees.names, height, protocol)
            .unwrap()
            .into_iter()
            .map(event)
            .collect()
    };
    assert_eq!(J::Array(events), row["events"], "{}", row["phase"]);
    verify(&trees, row, case);
    let mut nodes = BTreeMap::new();
    for tree in collections(&trees) {
        add_nodes(&mut nodes, tree.store().pending());
    }
    write(db, index, Roots::of(&trees), nodes);
    verify(&old.load(view.source().clone()).unwrap(), previous, case);
}
fn reopen(
    db: Arc<Database>,
    directory: &Temp,
    identity: &Identity,
    rows: &[&J],
    case: &J,
) -> Arc<Database> {
    let weak = Arc::downgrade(&db);
    drop(db);
    assert!(
        weak.upgrade().is_none(),
        "all database and snapshot owners dropped"
    );
    let db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    let view = db.view().unwrap();
    assert!(view.status().tip.is_none(), "fixture never admits a chain");
    for (index, row) in rows.iter().enumerate() {
        verify(
            &stored(&db, index).load(view.source().clone()).unwrap(),
            row,
            case,
        );
    }
    drop(view);
    db
}
fn run(finish: &str) {
    assert_eq!(hex::encode(ae_crypto::sha256(FIXTURE.as_bytes()).0), DIGEST);
    let data: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(data["cases"].as_array().unwrap().len(), 10);
    let mut cases = 0;
    for case in data["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["finish"] == finish)
    {
        let protocol = case["protocol"].as_u64().unwrap();
        assert_eq!(protocol, 4 + cases);
        let extension = if protocol < 6 { 480 } else { 240 };
        assert_eq!(case["extension"], extension);
        assert_eq!(
            case["auction_expiries"],
            json!([531, 530 + extension, 529 + 2 * extension])
        );
        let directory = Temp::new();
        let network = NetworkProfile::mainnet();
        let identity = Identity::new(
            &network,
            genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
            Hash256::ZERO,
        );
        let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
        seed(&db, case);
        let mut rows = vec![&case["initial"]];
        db = reopen(db, &directory, &identity, &rows, case);
        let steps = case["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 18);
        for row in steps {
            transition(&db, rows.len(), rows.last().unwrap(), row, case);
            rows.push(row);
            db = reopen(db, &directory, &identity, &rows, case);
        }
        let view = db.view().unwrap();
        let final_state = stored(&db, 18).load(view.source().clone()).unwrap();
        assert!(final_state.names.root_hash().is_none());
        assert!(final_state.names.cache_root_hash().is_none());
        let balance = Unsigned::from_decimal("1000000000000000000000000000000").unwrap();
        let fee = Unsigned::from(100_000_000_000u64);
        let bid = number(&case["bids"][2]);
        for (actor, fees) in [(0, 5), (1, 1), (2, if finish == "revoke" { 2 } else { 1 })] {
            let account = final_state
                .accounts
                .lookup(AccountPublicKey(hash(&case["actors"][actor]).0))
                .unwrap()
                .unwrap();
            let spent = fee
                .mul_u64(fees)
                .add(&if actor == 0 { bid.clone() } else { 0.into() });
            assert_eq!(account.balance(), &balance.checked_sub(&spent).unwrap());
            assert_eq!(account.nonce(), &fees.into());
        }
        let locked = final_state
            .accounts
            .lookup(AccountPublicKey::ZERO)
            .unwrap()
            .unwrap();
        assert_eq!(locked.balance(), &bid);
        assert_eq!(locked.nonce(), &0.into());
        println!(
            "Name auction protocol {protocol}, {finish}: 18 transitions, 19 database-owner reopens, all eight trees retained"
        );
        cases += 1;
    }
    assert_eq!(cases, 5);
}

#[test]
fn signed_auction_transfer_and_revocation_match_native_across_reopens() {
    run("revoke");
}

#[test]
fn signed_auction_transfer_and_natural_expiry_match_native_across_reopens() {
    run("expire");
}
