use super::{
    mainnet_rewards::{apply, block, verify},
    *,
};
use ae_trie::{NodeReader, Trie, Value};
use ae_tx::TransactionKind;
use std::collections::BTreeMap;

type Entries = BTreeMap<String, String>;
type Expected = BTreeMap<String, Entries>;

fn data() -> J {
    serde_json::from_str(include_str!(
        "../fixtures/erlang_mainnet_channel_prefix.json"
    ))
    .unwrap()
}

fn entries<S: NodeReader>(tree: &Trie<S>) -> Entries {
    tree.iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<_> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Value::Bytes(value) = value else {
                panic!("expected serialized tree entry")
            };
            (hex::encode(key), hex::encode(value))
        })
        .collect()
}

fn expected(anchor: &J) -> Expected {
    anchor["trees"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, values)| {
            let pairs: Entries = values
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| {
                    (
                        entry["key"].as_str().unwrap().to_owned(),
                        entry["value"].as_str().unwrap().to_owned(),
                    )
                })
                .collect();
            assert_eq!(pairs.len(), values.as_array().unwrap().len());
            (name.clone(), pairs)
        })
        .collect()
}

fn advance(expected: &mut Expected, row: &J) {
    let mut previous = None;
    for change in row["tree_changes"].as_array().unwrap() {
        let name = change["tree"].as_str().unwrap();
        let key = change["key"].as_str().unwrap();
        let order = (name, key);
        assert!(previous.is_none_or(|previous| previous < order));
        previous = Some(order);
        let tree = expected.get_mut(name).unwrap();
        assert_eq!(tree.get(key).map(String::as_str), change["before"].as_str());
        assert_ne!(change["before"], change["after"]);
        if let Some(value) = change["after"].as_str() {
            tree.insert(key.to_owned(), value.to_owned());
        } else {
            assert!(change["after"].is_null());
            assert!(tree.remove(key).is_some());
        }
    }
}

fn verify_trees(view: &repo::View<ae_storage::Snapshot<'_>>, row: &J, expected: &Expected) {
    let trees = view
        .trees(block(row).hash().unwrap(), Default::default())
        .unwrap();
    assert_eq!(expected.len(), 7);
    for (name, tree) in [
        ("contracts", trees.contracts.tree()),
        ("calls", trees.calls.tree()),
        ("channels", trees.channels.tree()),
        ("names", trees.names.tree()),
        ("name_expiry", trees.names.cache()),
        ("oracles", trees.oracles.tree()),
        ("oracle_expiry", trees.oracles.cache()),
    ] {
        assert_eq!(
            &entries(tree),
            &expected[name],
            "height {} {} tree {name}",
            row["height"],
            row["kind"]
        );
    }
}

fn bootstrap_to_anchor(db: &Database, anchor: &J) {
    let rewards = super::mainnet_rewards::data();
    let naming: J =
        serde_json::from_str(include_str!("../fixtures/erlang_mainnet_naming.json")).unwrap();
    bootstrap(db, Network::Mainnet);
    let rewards = rewards["rows"].as_array().unwrap();
    verify(db, &rewards[0]);
    for row in rewards
        .iter()
        .skip(1)
        .chain(naming["rows"].as_array().unwrap())
    {
        apply(db, row);
    }
    assert_eq!(
        naming["rows"].as_array().unwrap().last().unwrap()["block"],
        anchor["block"]
    );
    assert_eq!(anchor["kind"], "key");
    assert_eq!(anchor["height"], 501);
    verify(db, anchor);
}

fn verify_channel(db: &Database, row: &J, data: &J) {
    let key = hex::decode(data["channel_create"]["key"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    let view = db.view().unwrap();
    let trees = view
        .trees(block(row).hash().unwrap(), Default::default())
        .unwrap();
    let channel = trees.channels.lookup(key).unwrap().unwrap();
    assert_eq!(channel.object_version, 1);
    assert_eq!(channel.channel_amount, 100_000.into());
    assert_eq!(channel.initiator_amount, 50_000.into());
    assert_eq!(channel.responder_amount, 50_000.into());
    assert_eq!(channel.channel_reserve, 10.into());
    assert_eq!(channel.round, 1.into());
    assert_eq!(channel.lock_period, 3.into());
    assert!(channel.is_active());
}

#[test]
fn genuine_mainnet_channel_and_naming_generations_match_global_roots_through_key_4051() {
    let data = data();
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(data["format"], "mainnet-global-tree-deltas-v1");
    assert_eq!(data["restart_equal"], true);
    assert_eq!(data["native_repeat_equal"], true);
    assert_eq!(rows.len(), 4276);
    assert_eq!(data["total_rows"], 4798);
    let directory = Temp::new();
    let id = identity(Network::Mainnet);
    let mut db = Database::open(&directory.0, id.clone()).unwrap();
    bootstrap_to_anchor(&db, &data["anchor"]);
    let mut expected = expected(&data["anchor"]);
    verify_trees(&db.view().unwrap(), &data["anchor"], &expected);
    let mut counts = BTreeMap::<&str, u64>::new();
    let mut microblocks = 0;
    let mut channel_rollback = false;
    for (index, row) in rows.iter().enumerate() {
        let candidate = block(row);
        let mut channel_transaction = None;
        if let Block::Micro(micro) = &candidate {
            microblocks += 1;
            for tx in &micro.transactions {
                assert!(tx.transaction().layers().is_empty());
                let kind = tx.transaction().view().kind();
                *counts.entry(kind.native_name()).or_default() += 1;
                if kind == TransactionKind::ChannelCreate {
                    assert!(channel_transaction.replace(tx.hash()).is_none());
                }
            }
        }
        let before_trees = channel_transaction.map(|_| expected.clone());
        apply(&db, row);
        advance(&mut expected, row);
        verify_trees(&db.view().unwrap(), row, &expected);
        if let Some(tx_hash) = channel_transaction {
            assert!(!channel_rollback);
            channel_rollback = true;
            assert_eq!(row["height"], 1208);
            assert_eq!(
                tx_hash.0.to_vec(),
                api::decode_as(
                    ApiType::TxHash,
                    data["channel_create"]["public_transaction"]
                        .as_str()
                        .unwrap()
                )
                .unwrap()
            );
            verify_channel(&db, row, &data);
            let previous = &rows[index - 1];
            assert_eq!(previous["kind"], "key");
            assert_eq!(previous["height"], 1208);
            let before_trees = before_trees.unwrap();
            assert!(before_trees["channels"].is_empty());
            let pinned = db.view().unwrap();
            let status = pinned.status();
            let rollback = db
                .rollback(
                    repo::rollback::Target::Key(block(previous).hash().unwrap()),
                    Default::default(),
                )
                .unwrap();
            assert_eq!(rollback.change().old_tip, status.tip);
            assert_eq!(rollback.change().removed.len(), 1);
            assert_eq!(pinned.status(), status);
            verify_trees(&pinned, row, &expected);
            assert_eq!(
                pinned.location(tx_hash).unwrap(),
                Some(candidate.hash().unwrap())
            );
            assert!(db.view().unwrap().location(tx_hash).unwrap().is_none());
            assert!(
                db.view()
                    .unwrap()
                    .record(candidate.hash().unwrap())
                    .unwrap()
                    .is_none()
            );
            verify(&db, previous);
            verify_trees(&db.view().unwrap(), previous, &before_trees);
            drop(pinned);
            drop(db);
            db = Database::open(&directory.0, id.clone()).unwrap();
            verify(&db, previous);
            verify_trees(&db.view().unwrap(), previous, &before_trees);
            apply(&db, row);
            verify_trees(&db.view().unwrap(), row, &expected);
            verify_channel(&db, row, &data);
        }
        if (row["kind"] == "key" && [1655, 1656, 4051].iter().any(|h| row["height"] == *h))
            || (row["kind"] == "micro" && [3203, 3208].iter().any(|h| row["height"] == *h))
        {
            let status = db.view().unwrap().status();
            drop(db);
            db = Database::open(&directory.0, id.clone()).unwrap();
            assert_eq!(db.view().unwrap().status(), status);
            verify(&db, row);
            verify_trees(&db.view().unwrap(), row, &expected);
        }
    }
    assert!(channel_rollback);
    assert_eq!(microblocks, 726);
    assert_eq!(counts.values().sum::<u64>(), 5775);
    assert_eq!(
        counts,
        BTreeMap::from([
            ("channel_create_tx", 1),
            ("name_claim_tx", 1),
            ("name_preclaim_tx", 174),
            ("name_update_tx", 1),
            ("spend_tx", 5598),
        ])
    );
    assert_eq!(rows.last().unwrap()["height"], 4051);
    assert_eq!(rows.last().unwrap()["kind"], "key");
    verify_channel(&db, rows.last().unwrap(), &data);
}
