// Original signed Roma lifecycle through candidate block execution and storage.
// Synthetic accounts/context; this does not admit PoW or public mainnet state.
use super::*;

const FIXTURE: &str = include_str!("../../../tests/fixtures/erlang_oracle_lifecycle.json");
const DIGEST: &str = "22fcc5724c099d210cec8b756589f5e5ba0622263a1b4d1c2d55d12c2acdf84b";

fn verify<S: NodeReader + Clone>(trees: &Trees<S, S>, row: &J) {
    assert_eq!(Roots::of(trees), roots(row), "{}", row["phase"]);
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
    let o = &row["observation"];
    for label in ["sender", "oracle"] {
        let account = trees
            .accounts
            .lookup(AccountPublicKey(hash(&o[label]).0))
            .unwrap()
            .unwrap();
        assert_eq!(account.balance(), &number(&o[format!("{label}_balance")]));
        assert_eq!(account.nonce(), &number(&o[format!("{label}_nonce")]));
    }
    let oracle_key = hash(&o["oracle"]).0;
    let oracle = trees.oracles.oracle(oracle_key).unwrap();
    if o["oracle_object"].is_null() {
        assert!(oracle.is_none());
    } else {
        let oracle = oracle.unwrap();
        assert_eq!(
            oracle.serialize().unwrap(),
            bytes(&o["oracle_object"]["encoded"])
        );
        assert_eq!(oracle.expires_by, number(&o["oracle_object"]["ttl"]));
        assert_eq!(oracle.abi_version, 0.into());
        assert_eq!(oracle.query_fee, 7000.into());
    }
    for (label, nonce, text) in [
        ("answered", 1u64, b"ordinary answered query".as_slice()),
        ("unanswered", 2, b"ordinary unanswered query".as_slice()),
    ] {
        let observed = &o["queries"][label];
        let query = trees
            .oracles
            .query(oracle_key, hash(&o["query_ids"][label]).0)
            .unwrap();
        if observed.is_null() {
            assert!(query.is_none());
        } else {
            let query = query.unwrap();
            assert_eq!(query.serialize().unwrap(), bytes(&observed["encoded"]));
            assert_eq!(query.is_open(), observed["open"].as_bool().unwrap());
            assert_eq!(query.expires_by, number(&observed["ttl"]));
            assert_eq!(query.fee, 7000.into());
            assert_eq!(query.response_ttl, 2.into());
            assert_eq!(query.sender_nonce, nonce.into());
            assert_eq!(query.sender.value, hash(&o["sender"]).0);
            assert_eq!(query.oracle.value, oracle_key);
            assert_eq!(query.query, text);
            assert_eq!(
                query.response.as_deref(),
                (!query.is_open()).then_some(b"ordinary oracle response".as_slice())
            );
        }
    }
}

fn reopen(db: Arc<Database>, directory: &Temp, identity: &Identity, rows: &[J]) -> Arc<Database> {
    let weak = Arc::downgrade(&db);
    drop(db);
    assert!(
        weak.upgrade().is_none(),
        "all database and snapshot owners dropped"
    );
    let db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    let view = db.view().unwrap();
    assert!(
        view.status().tip.is_none(),
        "candidate fixture never admits a chain"
    );
    for row in rows {
        let record = read_record(&db, hash(&row["hash"]));
        assert_eq!(record.fees, number(&row["fees"]));
        assert_eq!(record.difficulty, number(&row["cumulative_work"]));
        assert!(!record.fraud);
        assert_eq!(
            record.fork,
            genesis::header(Network::Mainnet).unwrap().hash().unwrap()
        );
        verify(&record.roots.load(view.source().clone()).unwrap(), row);
    }
    drop(view);
    db
}

fn seed(db: &Database, row: &J) {
    assert!(row["trees"]["oracles"].as_array().unwrap().is_empty());
    assert!(row["trees"]["oracle_expiry"].as_array().unwrap().is_empty());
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

fn transaction(signed: &ae_tx::SignedTransaction<ae_tx::Transaction>, row: &J) -> TransactionKind {
    assert!(signed.transaction().layers().is_empty());
    assert_eq!(
        signed.hash(),
        hash(&row["transactions"][0]["transaction_hash"])
    );
    assert_eq!(signed.encode(), bytes(&row["transactions"][0]["signed"]));
    let TransactionLeaf::Oracle(tx) = signed.transaction().leaf() else {
        panic!("oracle transaction");
    };
    assert_eq!(tx.fee(), &1_000_000.into());
    assert_eq!(tx.ttl(), &0.into());
    let o = &row["observation"];
    let is_query = matches!(tx.operation(), OracleOperation::Query { .. });
    assert_eq!(
        tx.account(),
        AccountPublicKey(hash(&o[if is_query { "sender" } else { "oracle" }]).0)
    );
    match tx.operation() {
        OracleOperation::Register {
            query_format,
            response_format,
            query_fee,
            oracle_ttl,
            abi_version,
        } => {
            assert_eq!(tx.nonce(), &1.into());
            assert_eq!(query_format, b"opaque");
            assert_eq!(response_format, b"opaque");
            assert_eq!(query_fee, &7000.into());
            assert_eq!(oracle_ttl.delta(&10.into()).unwrap(), 8.into());
            assert_eq!(abi_version, &0.into());
        }
        OracleOperation::Extend { delta } => {
            assert_eq!(tx.nonce(), &2.into());
            assert_eq!(delta, &4.into());
        }
        OracleOperation::Query {
            oracle,
            query,
            query_fee,
            query_ttl,
            response_ttl,
        } => {
            let answered = row["phase"] == "signed_answered_query";
            assert_eq!(tx.nonce(), &Unsigned::from(if answered { 1u64 } else { 2 }));
            assert_eq!(oracle.value, hash(&o["oracle"]).0);
            assert_eq!(
                query.as_slice(),
                if answered {
                    b"ordinary answered query".as_slice()
                } else {
                    b"ordinary unanswered query".as_slice()
                }
            );
            assert_eq!(query_fee, &7000.into());
            assert_eq!(query_ttl.delta(&10.into()).unwrap(), 4.into());
            assert_eq!(response_ttl, &2.into());
        }
        OracleOperation::Response {
            query_id,
            response,
            response_ttl,
        } => {
            assert_eq!(tx.nonce(), &3.into());
            assert_eq!(query_id, &bytes(&o["query_ids"]["answered"]));
            assert_eq!(response, b"ordinary oracle response");
            assert_eq!(response_ttl, &2.into());
        }
    }
    tx.operation().kind()
}

fn transition(db: &Database, previous: &J, row: &J, history: &rewards::History) -> repo::Record {
    let view = db.view().unwrap();
    let old = read_record(db, hash(&previous["hash"]));
    let overlay = || {
        Overlay::new(
            view.source().clone(),
            OverlayLimits {
                nodes: 10_000,
                bytes: 16 * 1024 * 1024,
            },
        )
    };
    let mut trees = old.roots.load(overlay()).unwrap();
    verify(&trees, previous);
    let previous_header = block(previous).header();
    let previous_key = match &previous_header {
        Header::Key(key) => key.clone(),
        Header::Micro(micro) => history[&Hash256(micro.common.previous_key_hash)]
            .header
            .clone(),
    };
    let mut recent: Vec<_> = history.values().map(|r| r.header.clone()).collect();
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
    let fees = match &current {
        Block::Key(header) => {
            let mut diagnostic = old.roots.load(overlay()).unwrap();
            diagnostic.calls.prune();
            let events = ae_execution::oracles::prune(
                &mut diagnostic.accounts,
                &mut diagnostic.oracles,
                header.common.height,
            )
            .unwrap();
            assert_eq!(events.len(), usize::from(header.common.height == 15));
            assert_eq!(oracle_events(&events), row["isolated_prune"]["events"]);
            assert_eq!(
                diagnostic.roots().hash(),
                hash(&row["isolated_prune"]["state"])
            );
            for (name, tree) in collections(&diagnostic) {
                assert_eq!(entries(tree), pairs(&row["isolated_prune"]["trees"][name]));
            }
            assert!(row["events"].as_array().unwrap().is_empty());
            let prepared =
                key::prepare(&trees, header, &parent, history, &config, &settings).unwrap();
            assert!(prepared.reward().is_none());
            assert_eq!(Roots::of(prepared.trees()), Roots::of(&diagnostic));
            let fees = prepared.fees().clone();
            trees = prepared.into_trees();
            fees
        }
        Block::Micro(micro) => {
            assert_eq!(micro.transactions.len(), 1);
            let signed = &micro.transactions[0];
            let kind = transaction(signed, row);
            let prepared =
                execution::pow_micro(micro, &mut trees, &parent, &config, &settings.admission)
                    .unwrap();
            assert_eq!(prepared.hash(), current.hash().unwrap());
            assert!(!prepared.reported_fraud());
            let events: Vec<_> = prepared
                .events()
                .iter()
                .map(|event| {
                    assert_eq!(event.transaction_hash, signed.hash());
                    assert_eq!(event.transaction_type, kind);
                    let transactions::Event::Primitive(value) = &event.value else {
                        panic!("primitive oracle event");
                    };
                    let (account, amount, debit, info) = match value {
                        ae_execution::Event::FeeDebit { account, amount } => {
                            (account, amount, true, "Chain.fee")
                        }
                        ae_execution::Event::OracleQueryFee { account, amount } => {
                            (account, amount, false, "Oracle.queryfee")
                        }
                        _ => panic!("unexpected oracle transaction event"),
                    };
                    let kind = match kind {
                        TransactionKind::OracleRegister => "oracle_register_tx",
                        TransactionKind::OracleExtend => "oracle_extend_tx",
                        TransactionKind::OracleQuery => "oracle_query_tx",
                        TransactionKind::OracleResponse => "oracle_response_tx",
                        _ => unreachable!(),
                    };
                    json!({"kind":"delta","account":hex::encode(account.0),
                    "amount":(integer(amount) * if debit { -1i32 } else { 1i32 }).to_string(),
                    "info":info,"type":kind,"transaction_hash":hex::encode(signed.hash().0)})
                })
                .collect();
            assert_eq!(J::Array(events), row["events"]);
            Unsigned::from_field_bytes(&prepared.fees().to_bytes_be().1).unwrap()
        }
    };
    verify(&trees, row);
    let record = repo::Record {
        roots: Roots::of(&trees),
        fees,
        fraud: false,
        fork: old.fork,
        difficulty: match &current {
            Block::Key(key) => old
                .difficulty
                .add(&Target(key.target).difficulty().unwrap()),
            Block::Micro(_) => old.difficulty,
        },
    };
    assert_eq!(record.fees, number(&row["fees"]));
    assert_eq!(record.difficulty, number(&row["cumulative_work"]));
    let mut nodes = BTreeMap::new();
    for (_, tree) in collections(&trees) {
        add_nodes(&mut nodes, tree.store().pending());
    }
    write(db, current.hash().unwrap(), record.clone(), nodes);
    verify(&old.roots.load(view.source().clone()).unwrap(), previous);
    record
}

#[test]
fn signed_oracle_lifecycle_matches_native_blocks_and_survives_all_owner_reopens() {
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], "erlang-oracle-lifecycle-v1");
    assert_eq!(
        fixture["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    let rows = fixture["rows"].as_array().unwrap();
    let context = fixture["context"].as_array().unwrap();
    assert_eq!((rows.len(), context.len()), (20, 11));
    assert_eq!(fixture["metadata"]["executed_transactions"], 5);
    assert_eq!(fixture["metadata"]["oracle_deletion_tested"], true);
    assert_eq!(fixture["metadata"]["reopens"], 20);
    let mut history = rewards::History::new();
    let mut prior: Option<KeyHeader> = None;
    let mut work = Unsigned::from(0u64);
    for (index, row) in context.iter().enumerate() {
        let key = key_header(row);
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
            hash(&row["hash"]),
            rewards::Record {
                header: key.clone(),
                fees: Some(0.into()),
                reported_fraud: Some(false),
            },
        );
        prior = Some(key);
    }
    assert_eq!(context[10]["hash"], rows[0]["hash"]);
    for label in ["sender", "oracle"] {
        let key = ae_crypto::Ed25519SecretKey::from_seed(
            &bytes(&fixture["input"][format!("{label}_seed")])
                .try_into()
                .unwrap(),
        )
        .public_key();
        assert_eq!(key.0, hash(&rows[0]["observation"][label]).0);
    }
    let directory = Temp::new();
    let identity = Identity::new(
        &NetworkProfile::mainnet(),
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
        blake2b_256(b"oracle-lifecycle-v1"),
    );
    let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    seed(&db, &rows[0]);
    db = reopen(db, &directory, &identity, &rows[..1]);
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
    }
    assert_eq!(
        rows[18]["trees"], rows[19]["trees"],
        "no repeat refund or deletion"
    );
    assert!(rows[19]["trees"]["oracles"].as_array().unwrap().is_empty());
    assert!(
        rows[19]["trees"]["oracle_expiry"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        number(&rows[19]["observation"]["sender_balance"]),
        999_999_999_997_993_000u64.into()
    );
    assert_eq!(
        number(&rows[19]["observation"]["oracle_balance"]),
        999_999_999_997_007_000u64.into()
    );
    for row in &context[..10] {
        assert!(db.db.get(marker(hash(&row["hash"]))).unwrap().is_none());
    }
    let weak = Arc::downgrade(&db);
    drop(db);
    assert!(weak.upgrade().is_none());
}
