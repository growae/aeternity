use super::*;
use ae_types::{AccountPublicKey, Unsigned};

fn number(value: &J) -> Unsigned {
    Unsigned::from_decimal(value.as_str().unwrap()).unwrap()
}

pub(super) fn data() -> J {
    serde_json::from_str(include_str!("../fixtures/erlang_mainnet_rewards.json")).unwrap()
}

pub(super) fn block(row: &J) -> Block {
    let bytes = hex::decode(row["block"].as_str().unwrap()).unwrap();
    let block = Block::decode(&bytes, Default::default()).unwrap();
    assert_eq!(block.encode().unwrap(), bytes);
    assert_eq!(hex::encode(block.hash().unwrap().0), row["hash"]);
    assert_eq!(block.header().common().height, row["height"]);
    block
}

pub(super) fn verify(db: &Database, row: &J) {
    let block = block(row);
    let hash = block.hash().unwrap();
    let view = db.view().unwrap();
    assert_eq!(view.status().tip, Some(hash));
    let record = view.require_record(hash).unwrap();
    assert_eq!(record.fees, number(&row["fees"]));
    assert!(!record.fraud);
    assert_eq!(record.fork, identity(Network::Mainnet).genesis);
    assert_eq!(
        record.roots.state.hash().0,
        block.header().common().state_hash
    );
    assert_eq!(hex::encode(record.roots.state.hash().0), row["state"]);
    assert_eq!(
        record
            .roots
            .array()
            .map(|root| root.map_or_else(String::new, |h| hex::encode(h.0))),
        row["roots"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r.as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
            .as_slice()
    );
    let trees = view.trees(hash, Default::default()).unwrap();
    assert_eq!(Roots::of(&trees), record.roots);
    for change in row["accounts"].as_array().unwrap() {
        let key = AccountPublicKey(
            hex::decode(change["key"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let account = trees.accounts.lookup(key).unwrap().unwrap();
        let expected = &change["after_state"];
        assert_eq!(hex::encode(account.serialize().unwrap()), expected["bytes"]);
        assert_eq!(account.balance(), &number(&expected["balance"]));
        assert_eq!(account.nonce(), &number(&expected["nonce"]));
    }
    if let Block::Micro(micro) = block {
        for tx in micro.transactions {
            assert_eq!(view.location(tx.hash()).unwrap(), Some(hash));
        }
    }
    view.verify_tip().unwrap();
}

pub(super) fn apply(db: &Database, row: &J) {
    let view = db.view().unwrap();
    let before = view.status();
    let trees = view.trees(before.tip.unwrap(), Default::default()).unwrap();
    for change in row["accounts"].as_array().unwrap() {
        let key = AccountPublicKey(
            hex::decode(change["key"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let account = trees.accounts.lookup(key).unwrap();
        let expected = &change["before"];
        if expected.is_null() {
            assert!(account.is_none());
        } else {
            let account = account.unwrap();
            assert_eq!(hex::encode(account.serialize().unwrap()), expected["bytes"]);
            assert_eq!(account.balance(), &number(&expected["balance"]));
            assert_eq!(account.nonce(), &number(&expected["nonce"]));
        }
    }
    let network = profile(Network::Mainnet);
    let block = block(row);
    let update = ledger::prepare(
        &view,
        &block,
        &transactions::Config::primitives(&network),
        &rules(Network::Mainnet),
        Default::default(),
    )
    .unwrap_or_else(|error| panic!("height {} {}: {error:?}", row["height"], row["kind"]));
    let committed = db.commit(update).unwrap();
    assert_eq!(committed.change().old_tip, before.tip);
    assert_eq!(committed.change().attached, vec![block.hash().unwrap()]);
    assert!(committed.change().detached.is_empty());
    assert_eq!(view.status(), before);
    verify(db, row);
}

fn key(rows: &[J], height: u64) -> &J {
    rows.iter()
        .find(|r| r["kind"] == "key" && r["height"] == height)
        .unwrap()
}

#[test]
fn complete_mainnet_generations_execute_through_first_rewards_and_reopen() {
    let data = data();
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 199);
    assert_eq!(data["reward_delay"], 180);
    assert_eq!(data["restart_equal"], true);
    assert_eq!(block(&rows[0]), Block::Key(genesis_key(Network::Mainnet)));
    let directory = Temp::new();
    let id = identity(Network::Mainnet);
    let mut db = Database::open(&directory.0, id.clone()).unwrap();
    bootstrap(&db, Network::Mainnet);
    verify(&db, &rows[0]);
    let mut microblocks = 0;
    let mut transactions = 0;
    for row in &rows[1..] {
        if let Block::Micro(micro) = block(row) {
            microblocks += 1;
            transactions += micro.transactions.len();
        }
        apply(&db, row);
        if row["kind"] == "key" && [180, 181, 182, 186].iter().any(|h| row["height"] == *h) {
            let status = db.view().unwrap().status();
            drop(db);
            db = Database::open(&directory.0, id.clone()).unwrap();
            assert_eq!(db.view().unwrap().status(), status);
            verify(&db, row);
        }
    }
    assert_eq!((microblocks, transactions), (12, 15));
    for row in rows
        .iter()
        .filter(|r| r["kind"] == "key" && r["height"].as_u64().unwrap() <= 180)
    {
        assert!(row["accounts"].as_array().unwrap().is_empty());
    }
    let first = &key(rows, 181)["accounts"];
    assert_eq!(first.as_array().unwrap().len(), 1);
    assert!(first[0]["before"].is_null());
    assert_eq!(first[0]["after_state"]["balance"], "1000000000000000000");
    let split = &key(rows, 182)["accounts"];
    assert_eq!(split.as_array().unwrap().len(), 2);
    assert_eq!(split[0]["after_state"]["balance"], "1000000000000060609");
    assert_eq!(split[1]["key"], first[0]["key"]);
    assert_eq!(split[1]["after_state"]["balance"], "1000000000000040405");
}

#[test]
fn mainnet_reward_boundary_rejects_wrong_delay_and_replays_after_rollback() {
    let data = data();
    let rows = data["rows"].as_array().unwrap();
    let directory = Temp::new();
    let id = identity(Network::Mainnet);
    let db = Database::open(&directory.0, id.clone()).unwrap();
    bootstrap(&db, Network::Mainnet);
    let network = profile(Network::Mainnet);
    let config = transactions::Config::primitives(&network);
    for row in &rows[1..] {
        if row["kind"] == "key" && row["height"] == 181 {
            let view = db.view().unwrap();
            let before = view.status();
            for delay in [179, 181] {
                let mut rules = rules(Network::Mainnet);
                rules.reward_delay = delay;
                let Err(ledger::InsertError::Key(error)) =
                    ledger::prepare(&view, &block(row), &config, &rules, Default::default())
                else {
                    panic!("wrong reward delay admitted")
                };
                assert!(matches!(*error, ae_chain::key::Error::StateHash { .. }));
                assert_eq!(db.view().unwrap().status(), before);
                verify(&db, key(rows, 180));
            }
        }
        apply(&db, row);
    }
    let pinned = db.view().unwrap();
    let old = pinned.status();
    let before_rewards = block(key(rows, 180)).hash().unwrap();
    let rollback = db
        .rollback(
            repo::rollback::Target::Key(before_rewards),
            Default::default(),
        )
        .unwrap();
    assert_eq!(rollback.change().old_tip, old.tip);
    assert_eq!(rollback.change().new_tip, before_rewards);
    assert_eq!(rollback.change().removed.len(), 8);
    assert_eq!(pinned.status(), old);
    for row in rows.iter().filter(|r| r["height"].as_u64().unwrap() > 180) {
        let hash = block(row).hash().unwrap();
        assert_eq!(
            hex::encode(pinned.require_record(hash).unwrap().roots.state.hash().0),
            row["state"]
        );
        assert!(db.view().unwrap().record(hash).unwrap().is_none());
    }
    verify(&db, key(rows, 180));
    drop(pinned);
    drop(db);
    let db = Database::open(&directory.0, id).unwrap();
    verify(&db, key(rows, 180));
    for row in rows.iter().filter(|r| r["height"].as_u64().unwrap() > 180) {
        apply(&db, row);
    }
    verify(&db, key(rows, 186));
}
